# PostgreSQL clients on Amphora (lane PG1, 2026-11-23)

Ada, 2026-11-23: "I'm not opposed to also supporting Postgres wire protocol. That just means we have
to do a lot of work to support Postgres as well (latest version). If you can manage that, then do
it." And her bar for it: "I expect order of magnitude better Postgres performance from us at all
scales."

Amphora stays SQLite underneath: SQLite's five value types, its storage, its engine. Supporting
PostgreSQL means a PostgreSQL client and its tools (psql, pgbench, libpq, JDBC, psycopg, pgx,
node-postgres, ORMs) work against Amphora as they would against the latest PostgreSQL: its wire
protocol, its SQL dialect, types and semantics, its catalog (`pg_catalog`, `information_schema`),
its error codes and its transaction behaviour. Never by trading correctness for speed: where
Amphora can't yet do what PostgreSQL does, it refuses with PostgreSQL's own SQLSTATE (`0A000`,
feature_not_supported) and says what is missing.

This record opens the network-listener choice that [client-protocol.md](client-protocol.md) left
open, for PostgreSQL's protocol only, and meets the condition that record set for it (section 2).
Lane P adds a SQLite-rows request to `amphora serve`'s own protocol for the bench; both front ends
share one admission and execution path (section 2) and touch different files.

The sources' words are in [docs/research/postgres.md](../research/postgres.md). PostgreSQL's source
is cited as `path:line` at tag `REL_19_0` (commit `5c839a2a0`, a clone at `~/Projects/postgres`);
pganalyze's libpg_query as `libpg_query/path:line` at branch `18-latest` (`7663e07`, at
`~/Projects/libpg_query`); Amphora's code as `crates/...:line` at `78fa9fdb`.

## 1. The target is PostgreSQL 19.0 and protocol 3.2, and it moves with each major release

**The decision.** The target is PostgreSQL 19.0, released 2026-11-19 (postgresql.org's versioning
page: "19 / 19.0 / Yes / November 19, 2026"). Its protocol is 3.2: `PG_PROTOCOL_LATEST` is
`PG_PROTOCOL(3,2)` (`src/include/libpq/pqcomm.h:95`), the earliest it serves is 3.0 (`:94`), and
3.2 arrived in PostgreSQL 18 with a cancel key "enlarged from 4 bytes to a variable length field"
(`doc/src/sgml/protocol.sgml`, table "Protocol versions"). libpq still asks for 3.0 unless told
otherwise (`src/interfaces/libpq/fe-connect.c:2145-2153`), so Amphora serves both, as PostgreSQL 19
does.

What 19 changed that a reimplementation must match: protocol greasing (version 3.9999 and the
option `_pq_.test_protocol_negotiation` are reserved, and a server must answer both with
NegotiateProtocolVersion and carry on, `pqcomm.h:115`, `protocol.sgml:274`, `:370`);
`standard_conforming_strings` always on (`doc/src/sgml/release-19.sgml:161-168`); new syntax
(`INSERT ... ON CONFLICT DO SELECT`, `REPACK`, `WAIT FOR LSN`, `IGNORE NULLS` on window functions,
`COPY ... TO` as JSON); new types and functions (`oid8`, `regdatabase`, casts between `bytea` and
`uuid`, `random(min, max)` over dates and timestamps, `base64url` and `base32hex` encodings); no
change to the `pg_catalog` tables, only to statistics views.

"Latest" moves: when PostgreSQL ships a new major release, the target becomes that release on the
day it ships. Its grammar and catalog data are regenerated from its tag (section 3), its regression
suite becomes the measure (section 10), and the difference between the two releases' suites is the
backlog.

**Falsified by.** A PostgreSQL release later than 19.0 on postgresql.org's versioning page, or a
protocol version above 3.2 in its `pqcomm.h`.

## 2. A PostgreSQL listener on Amphora's execution path, event-driven, one session a state machine

**The decision.** A PostgreSQL listener in the `amphora` binary, beside `amphora serve`'s, speaking
protocol 3.0 and 3.2 as PostgreSQL 19 does:

- **Startup.** SSLRequest (80877103) answered `S` or `N`, GSSENCRequest (80877104) answered `N`;
  direct TLS (libpq's `sslnegotiation=direct`) only with ALPN `postgresql` (`pqcomm.h:189`),
  refused without it as PostgreSQL refuses it (`src/backend/tcop/backend_startup.c:472-476`).
  StartupMessage at 3.0 or 3.2; a newer minor or any `_pq_.` option answered with
  NegotiateProtocolVersion listing them (`backend_startup.c:834`, `:883`). A startup length out of
  range closes the connection with nothing sent and is logged, as PostgreSQL logs it and closes
  (`backend_startup.c:566-571`, COMMERROR), so a client can't tell Amphora from PostgreSQL by it.
- **The database a session names.** `PgCatalog` (`postgres/catalog.rs`) keeps the control group's committed
  database list (`epoch`, `BTreeMap<String, Arc<DatabaseRow>>`), where each `DatabaseRow` pairs a PostgreSQL
  OID (`postgres` is OID `5`, `home: GroupId(1)`) with its home Raft `GroupId`, preferred leader `NodeId`,
  explicit `DatabaseState` (`Creating`, `Ready`, `Dropping`), a `RangeMap` (`table_oid -> TableRanges`
  carrying `KeyMap`, `Directory`, `leads`, and `Epoch`), and `local_holders: BTreeSet<GroupId>` (non-home
  groups holding `KeyMap::Local` rows; when both `ranges` and `local_holders` are empty, all tables reside
  at `home` with `range_epoch == 0`). Node-side `PgDatabases` (`postgres/databases.rs`) holds the
  `postgres` control database directly and tracks live sessions per database via RAII `DatabaseTarget` handles
  (incrementing on login bind and decrementing on `Drop`). One unified path (`listener::open_pg_executor`,
  shared by standalone `amphora postgres`, standalone `amphora start`, and replicated `amphora start` across
  TCP, UDS, and `--pg-shm`) resolves `(startup.database, startup.user)` **once at login**, after the role is
  authenticated (`InitPostgres`, `src/backend/utils/init/postinit.c`): exact database name match first, else
  role-name default resolves to `postgres`, else fatal `3D000` (`database "x" does not exist`); `Creating`,
  `Dropping`, or not-yet-open databases refuse fatal `57P03` (`cannot_connect_now`). Sessions query their bound
  database via `SELECT current_database()` (`name` OID `19`) and the node's live catalog via
  `pg_catalog.pg_database` (18 PostgreSQL 19 columns plus `psql` `\l` compatibility helpers). A file served by
  `amphora postgres --database app.db` is no name a client may ask for.
- **Authentication.** SCRAM-SHA-256 and SCRAM-SHA-256-PLUS (RFC 5802, RFC 7677), with channel
  binding `tls-server-end-point` (RFC 5929), the only type PostgreSQL uses
  (`src/backend/libpq/auth-scram.c:20-21`); the user name inside SCRAM ignored as PostgreSQL ignores
  it. Verifiers are kept as PostgreSQL keeps them, with its default 4096 iterations
  (`src/include/common/scram-common.h:50`, the floor RFC 7677 sets). OAUTHBEARER, PostgreSQL 18
  and later's OAuth (RFC 7628, `src/backend/libpq/auth-oauth.c`), is a unit of section 11; MD5 is
  refused (Choices for Ada, decided).
- **Session.** The 15 ParameterStatus values PostgreSQL 19 reports (`application_name`,
  `client_encoding`, `DateStyle`, `default_transaction_read_only`, `in_hot_standby`,
  `integer_datetimes`, `IntervalStyle`, `is_superuser`, `scram_iterations`, `search_path`,
  `server_encoding`, `server_version`, `session_authorization`, `standard_conforming_strings`,
  `TimeZone`; flagged `GUC_REPORT` in `src/backend/utils/misc/guc_parameters.dat`). `in_hot_standby`
  reflects live recovery state (`off` on standalone and the replicated leader, `on` on followers,
  learners, fenced or leaderless members, forwarded through `ObservedStatements` in the daemon) and
  re-reports before `ReadyForQuery` whenever that state changes across both simple/extended queries
  and `bind_execute`'s paired/pipelined fast paths (`Session::ready` gates `bind_execute` on
  `hot_standby_reported == in_recovery`, bypassing the self-RFQ fast path once per role transition
  so `report_and_ready` emits `ParameterStatus` and then resuming fast-path execution immediately;
  `docs/design/replication.md`, `W16C-D1`, `REV-L114-L116` Blocker #2). BackendKeyData
  with a 4-byte key at 3.0 and PostgreSQL's 32 bytes at 3.2 (`MAX_CANCEL_KEY_LENGTH`,
  `src/include/storage/procsignal.h:63`, `src/backend/tcop/postgres.c:4364`). ReadyForQuery with
  `I`, `T` or `E`.
- **Queries.** The simple protocol (several statements in one Query run as one implicit
  transaction) and the extended protocol (Parse, Bind, Describe, Execute, Close, Flush, Sync; named
  and unnamed statements and portals; Execute with a row limit and PortalSuspended; after an error,
  every message skipped until Sync; pipelining). Text and binary formats, binary by each type's
  `typsend`/`typreceive` as `src/include/catalog/pg_type.dat` names them.
- **COPY.** CopyIn and CopyOut, text, CSV and binary, Flush and Sync ignored during copy-in as
  PostgreSQL ignores them. CopyBoth is replication's and out of this record.
- **CancelRequest** on a new connection, keys of 4 to 256 bytes under 3.2, no reply.
- **LISTEN/NOTIFY.** NotificationResponse only outside a transaction, delivered in commit order from
  Amphora's commit stream, never before the notifying transaction is durable.
- **Errors.** ErrorResponse and NoticeResponse with PostgreSQL's fields (`S`, `V`, `C`, `M`, `D`,
  `H`, `P`, ...), every refusal a SQLSTATE from `src/backend/utils/errcodes.txt`.

The protocol is a pure core (CLAUDE.md §9): bytes in, messages out, no socket and no clock. The
shell is event-driven on hyper-rt, as Amphora's rules require of new product code: a socket's
readiness, a commit, a lock's release or a notification wakes a session, and time enters only as
PostgreSQL's own timeouts (`statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout`,
off unless set, as in PostgreSQL). A session is a state machine with its memory charged to the
process budget; a session refused for room is refused with `53300` (too_many_connections) or
`53200` (out_of_memory), typed, never dropped.

**Transports.** One loop, `listener.rs`'s `serve_pg_session`, drives a session over each of these,
with the same SCRAM, `max_connections` and memory budget. TCP and Unix sockets are served on the shards that
answer soonest, and a session that waits for its client moves there (docs/design/daemon.md section 1):

| Flag (`amphora start`, `amphora postgres`) | Client connects to | Platforms |
|---|---|---|
| `--pg <addr>`, `--listen <addr>` | TCP, plain or TLS | all |
| `--pg-unix-dir <dir>` | `<dir>/.s.PGSQL.<port>` | macOS, Linux |
| `--pg-shm <path>` | a shared-memory ring pair handed out at `<path>` (`hyper_rt::shm::ShmChannel::connect`; `crates/amphora-pq-shm` for `libpq` clients) | all |

`off` or `none` leaves a local transport unserved, as leaving its flag out does.

- **One read and one write a query.** A read shorter than its buffer took all the client had sent, so
  the answer leaves at once and the session waits, and the wait asks the socket nothing it just told
  (epoll(7), question 9): the next bytes are an edge of the shard's driver, and so is the client's end,
  which the driver keeps when it came in the last bytes' own edge. The bytes that wake it are taken in one
  read of up to 8 KiB into a buffer the shard lends, on TCP as on a Unix socket: fewer than 128 go to a buffer
  in the session, so a single `Bind`, `Execute` and `Sync` takes no heap buffer and no charge for one, and a
  longer message, or a fuller burst, keeps the 8 KiB buffer, charged.
- **How a socket waits.** A shard that has served a client and has nothing left to run looks for more before it
  sleeps: it asks its driver without blocking (`kevent64` with `KEVENT_FLAG_IMMEDIATE`, `epoll_wait` with a
  zero timeout, `GetQueuedCompletionStatusEx` with one), and asks again as long after each ask as it took. It
  looks for at most twice the CPU a sleep costs it, the bound spin-then-block holds a wait to (Karlin and
  others, SOSP 1991), and only while looking pays. A look that finds work earns the sleep it saved and the wake
  the client would have waited for, less what it spent; one that runs out costs a sleep's worth; and a shard
  looks while it has a sleep's worth, of two at most. Waits slept through are judged the same way, so it starts
  again when clients answer soon. An idle shard sleeps and stays asleep.
- **A session whose client is the only one its shard serves looks for that client's next request by reading it**
  (`hyper_rt::tcp::TcpStream::look`, called from `read_when_ready`), under the same rule and in the place of the
  shard's own look. The driver would say only that the socket is readable, and a second call would then take the
  bytes; the read takes them itself. It matters because a client that waits in `select` or `poll`, as libpq's do,
  sleeps unless its answer is there by the time it asks, and one that slept waited about 4 µs for a core
  again. Whatever else the shard has to run goes first. Another client served in between, time running out or, on
  macOS, another shard awake ends the look, and the session waits for its driver as before. TLS sessions are
  looked for through the driver. Stock `pgbench -S -M prepared` with one client over a Unix socket went from
  118k to 145k queries a second (M5 Max, 2026-12-11, medians of 12 alternating pairs of 2 s on a host other
  builds kept busy, so a smoke run and not a recorded benchmark); over TCP, and with 2 to 32 clients, it was level
  (`vendor/hyper-raft`, patch `0030`). How much it gains falls with the work a query is: a server of no work
  answered that client at 274k, one of 1 µs at 105k, behind one that slept (120k). What would show it wrong is a
  recorded run where one client is level or behind.
- **On macOS a shard looks only while every other shard sleeps.** Each call that names a descriptor takes the
  process's one descriptor-table lock there, so a shard that looks slows the others' reads and writes: with one
  at a time looking beside 32 clients the server answered 0.92 of what it did with none. Each shard says in a
  flag of its own whether it is awake. Linux and Windows share no such lock, so every shard may look there.
- **What a sleep costs is measured now and then.** Measuring it takes two reads of the thread's CPU clock, each a
  system call, so past a warm-up of 59 sleeps one is measured in each sample window, and a query over a socket
  takes three system calls where it took five. Windows counts a thread's CPU in cycles
  (`QueryThreadCycleTime`), which do not convert to time, so a look is charged in cycles as a sleep is
  (`vendor/hyper-raft`, patch `0028`). Neither Linux nor Windows is measured.
- **Shared memory.** The client must run as the server's OS user (the kernel's word, not the client's);
  any other is closed unanswered. A channel holds two 32 KiB rings, one a direction: room for two of
  PostgreSQL's 8 KiB sends and their headers, rounded up to the power of two a ring takes. It is charged
  to the sessions' budget with its header page and one more ring, for a frame longer than the read that
  meets it, as it is accepted, so each shard maps at most one channel not yet charged: one there is no
  room for is closed unanswered, and one past `max_connections` is told `53300` like any other. An accept the
  system refuses (no descriptor, socket buffer or memory left) ends no shard's accept loop: it says so on
  standard error and accepts again once a channel of its own closes or after the 0.1 s PostgreSQL's postmaster
  waits then (REL_19_0 `src/backend/libpq/pqcomm.c`, `AcceptConnection`), for no event tells that whoever holds
  the descriptors let one go (`t_pg_shm_accepts_again_once_the_process_has_descriptors`). A side makes a system call only to sleep, or to wake
  a peer that sleeps. The bytes are the v3 protocol's, so a driver needs a transport for the ring, not a
  new protocol. Bare `libpq` connects over TCP or Unix sockets; Amphora ships a standalone drop-in
  cross-OS shared-memory interposer and launcher (`crates/amphora-pq-shm`, `amphora-pq-shm-run`; see
  [postgres-shm-client.md](postgres-shm-client.md)) that transparently upgrades unmodified local `libpq`
  clients (`psql`, `pgbench`, and drivers) over Unix sockets or loopback TCP onto the shared-memory rings
  across macOS arm64, Linux glibc/musl amd64/arm64, and Windows amd64/arm64 (falling back to regular OS
  sockets when no matching `.shm` listener exists).
- **How a ring waits.** A side that finds its ring empty looks again for as long as sleeping would cost it,
  in CPU it measured on itself, then sleeps in the kernel at no CPU.
  It says in shared memory that it sleeps, and only then does the other side ring it, once a sleep, with a
  byte on the local socket they share; that socket also ends when a side is killed, which ends the other's
  sleep. So while both keep up, an exchange makes no system call.
- **When a ring does not look.** Looking pays only where the answer comes sooner than a sleep costs. A client
  that pipelines waits for a whole batch, so after two answers running that came later a side sleeps at once,
  and says so in shared memory, where its peer does the same; two that come sooner start both looking again.
  A side that rings says when it did and since when it had been awake, so a wait slept through is judged by
  the time the answer took and not by the peer's own wake (`vendor/hyper-raft`, patches `0025`, `0027` and
  `0028`).
- **Which shard serves a ring.** Each shard accepts, and a new client goes to the accepting shard with the
  fewest rings open, as a socket's does.
- **Use the rings for speed.** One client program, over each in turn against one server, made 1.05M point
  SELECTs a second over the rings to the Unix socket's 126k at one client (8.4 times it), and 5.15M to 418k
  at 32 (12.3 times). In pipelines of 64 at 32 clients the rings made 17.4M to the socket's 16.5M, 1.05 times
  it and more in each of 3 rounds; a second run of shorter rounds gave 1.02, behind in one of its 4. They were
  level or behind (0.98 to 1.00 in four runs) while both sides looked for answers that came after they slept.
  A pipeline gains least because its 64 queries cost far more than the two messages that carry them. These
  are medians of alternating rounds on an M5 Max otherwise idle (2026-12-10), a smoke run and not a recorded
  benchmark, and neither Linux nor Windows is measured. What would show it wrong is a recorded run where the
  socket is level.
- **The path.** Each local listener removes a socket no one listens on before it binds (macOS and Linux;
  Windows refuses any file there), refuses a path that holds anything else, and unlinks its own when it
  stops.

Execution is shared with lane P's SQLite-rows request and with `amphora serve`: requests are
admitted by `Admission` (`crates/amphora/src/database.rs:79`), which charges queues to the memory
budget and refuses `Full`; reads run on readers (`Database::query`, `database.rs:1624`), and a
session's transaction is a transaction of the versioned storage, committed through the group commit
(engine.md §4 and §5, store.md §1). `Database::call` (`database.rs:1544`) runs one closure once on
the writer; a PostgreSQL session holds its transaction across messages, so it needs a session-held
transaction API on `Database`. Whichever of lanes P and PG1 adds that API first owns it, and the
other uses it; neither edits the other's protocol files.

### Interactive transactions never hold the writer

Every PostgreSQL client runs transactions across round trips (`BEGIN`, statements, `COMMIT`);
pgbench's TPC-B script is seven of them. A session that held Amphora's writer across those round
trips would let one slow client stall every writer in the process, which fails the 10x bar at every
scale past one client. So a session's transaction runs on the versioned storage's optimistic path:
it reads from its snapshot (each statement's, under READ COMMITTED, section 8), its writes are its
own uncommitted versions held per session, and it is validated at COMMIT and made durable by the
group commit, with serializable behaviour exactly where PostgreSQL promises it (SERIALIZABLE) and
PostgreSQL's weaker rules where it promises those. A conflict waits only on the row it is about
(section 8's wait queue), never on another session's round trips. The writer-holding design is
the A/B's other arm (section 11): both run 1 to 10,000 sessions, with clients that answer at once and
clients that pause between statements, reporting throughput and p50, p99 and p99.9; the versioned
path stays unless the numbers say otherwise.

**What is built** (lane PG20). The listener opens one database of the PostgreSQL dialect on the engine's versioned
storage (`execute::Database`) and gives each session a connection of its own. A transaction's writes are row
versions of that connection, so one open across its client's round trips holds no writer (T-PG.9.3's two sessions
write in two open transactions at once). A transaction that changes the schema holds the pager's header lock until
it ends, and a second one is refused `40001`. A row another open transaction wrote keeps the statement that changes
it waiting for that transaction's end (section 8, lane PG21). Rowids: PostgreSQL's rows have none, so the dialect numbers a table's rows
apart from any snapshot (`Dialect::next_rowid`), or two sessions' inserts would meet on one. Statements run on the
listener's one thread, each to its end with its answer held whole: the next subsection and an event loop per core
are not built.

### Answers stream

PostgreSQL sends a result as DataRow messages with no cap on their number or total size, so
Amphora streams them too: rows go out as the statement steps, each chunk of output charged to the
session's memory budget at its real size while it waits for the socket and released when the socket
takes it. A reader slower than its result stops its own statement's stepping until its socket can
take more (a writability event, never a timer); while stopped, the statement holds no reader (the
next subsection), so it slows nothing else, and there is no fixed result-size refusal. A snapshot held open by a long result keeps its versions as PostgreSQL's
would, charged to the engine's version budget and spilled as engine.md §10 and §14 say.

### Portals and long reads hold no connection between fetches

A requirement (the coordinator, 2026-11-23): a read that spans round trips runs on a snapshot
cursor that holds no connection between fetches, no reader and never the writer, so a slow or
pausing client can't stall anyone else. That covers Execute with a row limit and the
PortalSuspended that follows it, `DECLARE ... CURSOR` with `FETCH` and `MOVE` (in a transaction,
and `WITH HOLD` past it), and a result stopped on a slow socket. Between fetches the cursor keeps
only its snapshot, pinned and charged to the engine's version budget as a long result's is today,
and its place in the plan: where each scan resumes, and the output of any blocking step (a sort,
an aggregate, a hash join's build) spilled and charged to the session's budget. Each fetch takes a
reader, resumes on the same snapshot, steps until the row limit or the session's output budget,
records its place and gives the reader back. The rows are 19's, in 19's order, as if the portal had
held its connection. The same cursor serves Amphora's own protocol for a read that outlives a
request deadline (lane P4 left that to this record). Section 11's unit 9b builds it.

**Falsified by.** A session whose portal is suspended, or whose client has stopped reading, holding
a reader or the writer between fetches; or a fetch resumed on another snapshot, or at another row,
than the one the portal stopped at.

**The client-protocol record's condition.** client-protocol.md §1 left the network listener open,
to be "judged first on whether it can carry an unknown outcome typed". PostgreSQL carries it in its
own vocabulary: a client reads `pg_current_xact_id()` before COMMIT and, after a lost answer,
`pg_xact_status(xid)` reports `committed`, `aborted` or `in progress`; PostgreSQL's documentation
names exactly this use, "to determine whether their transaction committed or aborted after the
application and database server become disconnected while a COMMIT is in progress"
(`doc/src/sgml/func/func-info.sgml:2877`). Amphora answers both from its commit records, so a
PostgreSQL client can learn an unknown outcome without Amphora replaying anything.

**Against the 10x bar.** PostgreSQL runs "a process per user" (`doc/src/sgml/arch-dev.sgml:118`): a
connection costs a fork and a cold backend. An Amphora session is a state machine on an event loop
with one thread a core, so connection setup and 10,000 or more clients pay neither a process nor a
thread each. `amphora serve` today runs a thread a connection (`crates/amphora/src/serve.rs:557`);
the PostgreSQL listener doesn't copy that.

**Falsified by.** A PostgreSQL 19 client that connects to PostgreSQL 19 and fails to connect to
Amphora with the same options; or a measured case where a session waits on a timer rather than an
event.

## 3. The parser is PostgreSQL 19's own grammar and scanner tables, driven by flat Rust loops

**The decision.** Ada's direction: start from PostgreSQL 19's own parser and optimize from there.
Amphora runs PostgreSQL's own build tools on PostgreSQL's own files, as PostgreSQL builds itself:
bison on `src/backend/parser/gram.y` (20,077 lines; `%expect 0` at `gram.y:216`, so the grammar has
no conflicts) and flex on `scan.l` (1,421 lines) with PostgreSQL's flags `-CF -p -p` and no backing
up (`src/backend/parser/Makefile:60-61`, `meson.build:33`). A generator script lifts the numeric
tables bison and flex produce into checked-in Rust constants; flat Rust loops drive them (an LR
parse loop with explicit state and value stacks under a counted budget, and a DFA scan loop); each
grammar rule's action is ported to Rust and builds Amphora's arena parse tree bottom-up on reduce.
`parser.c`'s one-token lookahead filter (`NOT_LA`, `NULLS_LA`, `WITH_LA`, `WITHOUT_LA`, `FORMAT_LA`,
`UIDENT`/`USCONST`; `src/backend/parser/parser.c:93-254`, 527 lines) is ported as written. Bison
3.8.2 on 19's grammar reports 3,477 productions, 744 nonterminals, 546 terminals and 6,574 states.

**The options compared, on exact parity with 19 and on staying current.**

| | Exact parity with 19 | Staying current | Amphora's rules | Cost |
|---|---|---|---|---|
| A. libpg_query vendored (the base case) | Exact for the release it wraps; it wraps 18.6 (`libpg_query/Makefile:10`), and has no 19 branch | pganalyze's schedule: 47, 99, 1 and 237 days after PostgreSQL 15, 16, 17 and 18 (its `CHANGELOG.md`) | C behind FFI (`unsafe`); recursive output walks (`src/pg_query.c:269`); a mocked `proc_exit` that calls `exit(1)` (`scripts/extract_source.rb:540`) | Least to start |
| B. sqlparser-rs's PostgreSQL dialect | Not exact by its own account: it "accepts queries that specific databases would reject" (its README) | Community-driven, no parity target | Hand-written recursive descent | Low, but never exact |
| C. A Rust LR generator (grmtools, lalrpop) over gram.y | Presumed only: another table construction can resolve precedence and default reductions differently from bison | Regenerate, port changed actions | Fits | All 3,477 actions ported |
| D. PostgreSQL's own bison and flex tables, Rust drivers (chosen) | By construction for acceptance and for where an error is reported: the same tables from the same files with the same tools | Bump the pin, regenerate the tables, port only the rules that changed | Fits: no `unsafe`, no C, no recursion, every table read by `.get()` | All 3,477 actions ported once, then each release's diff |

libpg_query is how PostgreSQL's parser is usually taken out of PostgreSQL: libclang keeps the code
`raw_parser` reaches (`scripts/extract_source.rb:599`), 44 backend functions are mocked
(`:577`), and the Makefile applies 15 patches to the release tarball before generating the grammar
(`Makefile:124-146`). A parse through it creates and deletes a memory context
(`src/pg_query.c:112-133`), redirects stderr with `pipe`, `dup` and `dup2` in release builds
(`src/pg_query_parse.c:24-40`), enters `PG_TRY` (setjmp), runs `raw_parser`, walks the tree again to
JSON or protobuf (`pg_query_outfuncs_protobuf.c:252`), copies the result, and the Rust binding then
decodes the protobuf into Rust values (pg_query.rs `src/query.rs:51`). D keeps the one part of that
which is PostgreSQL's (the scan and the table-driven parse) and drops the rest: no context, no
syscall, no setjmp, no second walk, no encode and decode. Measured on 19's regression statements
(51,739 that 18.6's grammar parses), on a loaded machine and so inconclusive in absolute terms: the
raw parse took 1.2 to 2.4 µs a statement and parse with protobuf 6.5 to 11 µs, and in every run the
protobuf step cost 3 to 5 times the parse
([bench/records/2026-11-23-mbp2-perf-postgres.md](../../bench/records/2026-11-23-mbp2-perf-postgres.md)).
The Rust parser's bar is the raw parse, rerun idle beside it on the same statements.

**Kept exact, release after release.** The generator numbers every production and records the hash
of its C action text beside it; each Rust action names the hash it was ported from. A new rule, or a
rule whose action changed, fails the build (an exhaustive match over the rule enum, and a hash
mismatch), so nothing from a new release slips through unported. Until a statement kind's actions
are ported, the parser accepts exactly what 19 accepts and refuses the unported statement with
`0A000` naming it. The `ereport(ERROR` calls inside `gram.y`'s actions (89 of them) are ported with
their SQLSTATEs. The oracle, used only in tests, is PostgreSQL 19's own `raw_parser`, unpatched,
taken out of `REL_19_0` with libpg_query's extraction machinery (its libclang walk and its output
functions) but not its patches: those don't apply to 19 (patch 04 fails at `scan.l`), and several
change what is accepted (patches 01, 09 and 16 allow `$n` parameters in more places and remove 19's
"trailing junk after parameter" rule, so a patched oracle accepts `NOTIFY ch, $1` and `SELECT $1abc`,
which 19 refuses; patch 04 makes comments tokens; patch 15 moves node locations). Building that
oracle is a unit of its own (section 11). Every statement of 19's regression SQL, and a
grammar-driven fuzzer's output, must then give the oracle's verdict, error position and parse tree.
The oracle's answers are checked in, so `cargo test` holds the Rust parser to 19 with no C:
`crates/pg-oracle/corpus.digest` keeps, for each regression statement by file and statement index,
an FNV-1a 64 hash of 19's tree and of the tokens its grammar reads, or each refusal's SQLSTATE and
cursor (54,978 statements: 54,448 parsed, 485 refused by the grammar, 45 by the scanner; 4 that
aren't UTF-8 are never sent). `scripts/postgres-digest.sh` builds the oracle from the vendored
commit and regenerates it; kiln CI's `postgres-oracle` workflow fails whenever vendor/postgres
changes and the digest is no longer the oracle's answer.

**Vendoring.** One entry in `vendor/MANIFEST.toml`: `postgres` at `REL_19_0` (`5c839a2a0`), the
files `src/backend/parser/{gram.y,scan.l,parser.c,scansup.c}`, `src/include/parser/kwlist.h`,
`src/include/nodes/{parsenodes.h,primnodes.h}`, `src/include/catalog/*.dat` (section 4),
`src/backend/catalog/information_schema.sql` (section 9), `src/backend/utils/errcodes.txt` and
`src/timezone/data/tzdata.zi` (section 5), taken by `scripts/vendor.py` with local changes recorded
in `vendor/patches/postgres/` (none planned). PostgreSQL's licence is permissive
(`COPYRIGHT:8`, "Permission to use, copy, modify, and distribute this software"); bison's output may
be used "in nonfree programs" (the Bison manual's Conditions page). The generator pins bison 3.8.2 and
flex and writes the tables to checked-in `.rs` files; `scripts/vendor.py check` proves the vendored
files are upstream's, and a doc-truth test proves the tables are the generator's output for them.

**Against the 10x bar.** A statement's parse is one scan and one table loop writing into an arena
reused across statements. Parsing is skipped entirely where the text was seen before: Amphora
already keeps prepared statements validated between executes (store.md §34, §36), and the extended
protocol parses a named statement once.

**Falsified by.** The differential corpus finding a parse tree that differs from the oracle's and
traces to the tables rather than a ported action; bison's tables differing across bison versions in
what they accept; or PostgreSQL moving off bison.

## 4. PostgreSQL's semantics in a front end that lowers into Amphora's planner

**The decision.** The front end is PostgreSQL's own pipeline up to the plan: parse (section 3), then
analysis against the catalog (section 9): names resolved through `search_path` (section 7), every
operator, function and cast resolved by PostgreSQL's rules (exact match; binary-coercible; unknown
literals take their partner's type; most exact matches; the preferred type of the category,
`typcategory` and `typispreferred`; implicit casts, `castcontext 'i'`; assignment casts on INSERT
and UPDATE), ambiguity refused with `42725`. Analysis gives a typed tree with every column's OID and
typmod, which lowers into the engine's existing planner and bytecode, so Amphora's join search,
statistics, learned weights, morsel scans and columnar copies all serve PostgreSQL's statements.

The engine already has the seam: a `Dialect` trait (`crates/engine/dialect/mod.rs:28`) that owns
parsing, stored table text (`POSTGRES_TABLE_SQL_PREFIX`, `:19`), catalog registration and function
resolution, with only `SqliteDialect` implemented (`dialect/sqlite.rs:35`). The PostgreSQL dialect
implements it. Two changes to the seam: `Dialect::parse` gains the session (search path and catalog
version), because re-preparing after a schema change (`crates/engine/vdbe/execute.rs:5016`) must
resolve names as the session would; and `Func` (`crates/engine/function.rs:1587`) gains
`Func::Pg(ProcOid)`, a dense table index, because `Func::Dialect(String)` (`:1603`) matches a string
on every call.

Casts, operators and functions come from PostgreSQL's own catalog data, vendored: `pg_type.dat`,
`pg_proc.dat`, `pg_operator.dat`, `pg_cast.dat`, `pg_amop.dat`, `pg_opclass.dat`, `pg_aggregate.dat`,
turned into static tables at build. Each `prosrc` (`int4pl`, `numeric_div`, ...) maps to a pure
Rust function written from PostgreSQL's C and raising its SQLSTATEs (`int4pl` overflow `22003`, never
a REAL; division by zero `22012`, never NULL; bad input `22P02`). A function with no Rust body yet
still appears in `pg_proc`; resolving to it refuses at analysis with `0A000` naming it, never at run
time. A doc-truth test counts the bodies against the rows.

**What analysis has so far** (unit 8, lane PG16): `crates/pg-analysis`, pure, over the static tables
`scripts/postgres-catalog.py` lifts from 19's `.dat` files (`PG_OPERATOR`, `PG_CAST`, `PG_PROC`,
`PG_RANGE` and `TYPES` in `crates/pg-catalog/src/data.rs`).

- Operators (`resolve::operator`, parse_oper.c), functions (`resolve::function`, parse_func.c),
  casts (`coerce::pathway` and `can_coerce`, parse_coerce.c) and parameters (parse_param.c) resolve
  over every built-in row, polymorphic candidates included. Choosing an operator whose arguments are
  polymorphic refuses `0A000`: `enforce_generic_type_consistency` isn't ported.
- Statements: SELECT of expressions over at most one table with a WHERE, UPDATE of one column, INSERT
  of one VALUES row. Those are what the parser's ported rules read; every other clause refuses `0A000`.
- Bodies (`func.rs`): the operators and casts of int4, int8, text, bpchar, `"char"`, timestamp,
  timestamptz, bool, oid and regclass, but LIKE and regular expressions, text search, and what gives
  an interval. A timestamp's text is read in ISO form only.
- The `TimeZone` (`tz.rs`) is read from 19's own tzdata.zi as its zic compiles it. POSIX and INTERVAL
  settings refuse `0A000`.
- The expected answers are a 19.0 server's, checked in and regenerated by
  `scripts/postgres-answers.sh` (T-PG.8.1, T-PG.8.2).

**What lowering has so far** (unit 9, lane PG19): `crates/pg-analysis/src/lower.rs` writes the engine's
canonical SQL text with every constant a bound parameter (`Dialect::parse` takes it, so a re-preparation
is the same text), and the engine's planner runs it.

- A comparison over stored integers, text (a `bpchar`'s as stored, without its trailing spaces) and
  timestamps is the engine's own operator. Any other function over a column is `pg_proc_<OID>(...)`, which
  the PostgreSQL dialect runs by `amphora_pg_analysis::call` (`crates/engine/dialect/postgres.rs`); it is
  found by its name on each call, until `Func::Pg(ProcOid)` (above) replaces it. What reads the session's
  `TimeZone` or `search_path` over a column is refused `0A000`: the engine's dialect has no session.
- An expression with no column in it is computed once, at lowering, a parameter with its Bind's value;
  `CURRENT_TIMESTAMP` is the transaction's start.
- The wire core (`crates/amphora/src/postgres/session.rs`) runs a session's Query through a `Statements`, which
  it opens once the role is authenticated, where PostgreSQL opens the session's database. `postgres/execute.rs`
  is one over an engine connection of the PostgreSQL dialect. Its transaction blocks are xact.c's: none, implicit
  (several statements in one Query), the client's, and failed; `BEGIN`, `COMMIT`, `END`, `ROLLBACK` and `ABORT` do
  in each what 19 does, inside a Query of several statements too.
- Utility statements (lane PG20, `crates/pg-analysis/src/utility.rs`): CREATE TABLE of columns of the unit's types
  with NOT NULL and `fillfactor`, and ALTER TABLE ADD PRIMARY KEY over NOT NULL columns, as a unique index named
  as 19 names it. Every other clause refuses `0A000`.
- Checked by T-PG.9.1 (the wire core) and T-PG.9.3 (the listener, over a socket) against a 19.0 server: pgbench's
  tables and rows, TPC-B's script on two sessions statement by statement, `ROLLBACK`, the comparisons, refusals
  with their positions, several statements in one Query; and by `scripts/postgres-clients.sh`, where the
  postgres:19 image's own psql and pgbench run on both. `a_expr`'s `<`, `>`, `<=`, `>=`, `<>`, `=`, `+`, `-` and `/`
  are the ported operators (section 3's unit 6). An error's DETAIL and HINT aren't made.

**What the extended protocol has so far** (unit 10, lane PG23): the wire core reads Parse, Bind, Describe,
Execute, Close, Sync and Flush (`crates/amphora/src/postgres/extended.rs`), a session keeps its prepared statements and
portals (`portal.rs`), and each message does what REL_19_0's `src/backend/tcop/postgres.c` does with it.

- A prepared statement is the raw tree and its parameters' types, given or deduced by analysis
  (`parse_analyze_varparams`). It keeps its analysis (`CachedPlanSource`'s query tree), made at Parse or its first
  Bind, while the schema generation it was made at stands (`RevalidateCachedQuery`): a Bind first takes up any schema
  another session committed, and an analysis is kept only when the schema stood until it ended. A Bind after a change
  analyzes again and is refused `0A000` ("cached plan must not change result type") when its columns' names, types or
  typmods changed (`equalRowTypes`); a table made again with the same columns serves it, its portals describing the
  new table's columns. It also
  keeps the engine program its last finished run compiled (`CachedPlan`), by the lowered text and the generation the
  program was compiled at, charged to the session's budget from its compile (`53200` without room) and let go with the
  statement, on a schema change, or at the session's end.
- The messages since the last Sync are one transaction (xact.c's `TBLOCK_STARTED`, then from the first message after an
  Execute `TBLOCK_IMPLICIT_INPROGRESS`): the engine's begins before the first of them that changes anything, commits at
  Sync, and is the client's once a BEGIN is among them. An error ends it at once, every message until Sync is skipped,
  and its portals go (in a client's block they fail, and go at its end).
- A SELECT's portal has its Bind's snapshot (`PortalStart`, src/backend/tcop/pquery.c), so it runs at its Bind and keeps its
  rows, charged to the session's budget, for the Executes that fetch them: between fetches it holds no reader and never
  the writer. Section 11's unit 9b is to keep a snapshot and a place instead of the rows. An INSERT's or UPDATE's runs at its
  Execute, on that statement's snapshot, and waits for a row as a Query's does.
- 19's planner computes what is immutable (`eval_const_expressions`), so such an expression over constants and parameters is
  refused at Bind; a stable function's refusal is the Execute's.
- Text and binary formats, each by its type's `typreceive` and `typsend` (`crates/pg-analysis/src/binary.rs`): bool, `"char"`,
  int4, int8, text, `char(n)`, `name`, oid, regclass, timestamp and timestamptz. A type 19 has no binary function for is refused
  `42883` as there; one Amphora has no values of (numeric among them) `0A000`.
- A prepared statement and a portal are charged to the process's budget, refused `53200` when it has no room for them.
- Not built: FunctionCall, a plan kept between Binds, an ErrorResponse's CONTEXT but a Bind parameter's.
- Checked against a 19.0 server: T-PG.10.1 (the wire core, 252 steps, every message of each), T-PG.10.2 and T-PG.10.3 (the
  listener, over sockets), and `scripts/postgres-clients.sh`, where the postgres:19 image's own pgbench runs TPC-B at
  `-M extended` and `-M prepared` and its psql runs `\bind`, `\parse`, `\bind_named` and pipelines on both.

**What COPY and `pgbench -i` have so far** (unit 11, lane PG24): pgbench's default steps `dtgvp`, and `G`, run as on a
19.0 server; the statements it sends and no others (`crates/pg-analysis/src/{copy,reloptions,utility}.rs`,
`crates/amphora/src/postgres/copy.rs`).

- COPY FROM STDIN in text, CSV or binary format, FREEZE, a list of columns: `copyfromparse.c`'s readers (line ends found
  on the first line, backslash escapes, `\N`, `\.`; CSV's quotes; binary's signature, header and field lengths) over data in
  pieces of any size; each row is converted as it comes, held once while it is (a line that ends what the reader holds
  is moved out of its buffer, each field is reserved at its raw length, and a text field becomes its value without a
  copy), and held in a wave charged to the session's memory budget before it is held, each wave one bulk insert, so the first of several refusals is 19's, with its CONTEXT; a row the budget has no
  room to add to a wave goes in on its own (`crates/amphora/src/postgres/copy.rs`). A wave spans CopyData messages (see
  "COPY waves span CopyData messages" below). WHERE, files, programs and COPY TO
  refuse `0A000`. While it goes on, Flush and Sync are ignored and any other
  message ends the connection as 19 does; a COPY of a Query, the statements after it, and one of the extended protocol, work.
  FREEZE is refused where 19 refuses it (`55000`, `25000`) and changes nothing else: Amphora's rows are visible to no one
  before their transaction commits, where 19's frozen rows are.
- TRUNCATE is every row deleted as row versions, in the transaction that keeps them or not: other sessions' reads go on over
  their snapshots, which 19's ACCESS EXCLUSIVE lock would hold up. RESTART IDENTITY changes nothing here (no column has a
  sequence); CASCADE refuses `0A000` (`crates/pg-analysis/src/utility.rs`). A table a key of a table outside the list
  references is refused `0A000`, as 19's `heap_truncate_check_FKs`; the list's rows then go with no key checked or
  acted on, as 19's do, so a key of a table referencing itself or a cycle among the list never refuses them. DROP TABLE
  of a table a key of a table outside its list references is refused `2BP01` (`reportDependentObjects`), CASCADE
  included: the analysis does not carry it, and the engine would delete the referencing rows where 19 drops the key.
- VACUUM checks its tables and the block and leaves dead versions to the versioned storage, which reclaims its own.
  ANALYZE (`ANALYZE t, u`, or every table with none named), alone or VACUUM's option, runs the engine's `ANALYZE` of
  each table named once, which writes the `sqlite_stat1` rows (rows, and rows per key of each index) the engine's
  planner picks indexes by. Its tag is ANALYZE alone and VACUUM as VACUUM's option (`CreateCommandTag`); ANALYZE runs in
  a transaction block and a READ ONLY one (`ClassifyUtilityCommandAsReadOnly`), VACUUM refuses a block `25001`. FULL,
  FREEZE, VERBOSE, a column list, a parenthesized option list (the grammar's action isn't ported) and a plain VACUUM of
  every table refuse `0A000`. Checked by `t_pg_9_3_analyze_and_vacuum_analyze_lower_to_the_engines_analyze`
  (`crates/pg-analysis/src/utility.rs`) and `analyze_and_vacuum_analyze_write_the_engines_statistics`
  (`crates/amphora/tests/pg_olap_joins.rs`).
- `CREATE TABLE ... PRIMARY KEY (c1, c2, ...)` (via ported `TableElement: TableConstraint`, rule `497` in
  `crates/pg-parser/src/gram.rs`) and `ALTER TABLE ADD PRIMARY KEY` over one or more columns (up to PG 19
  `INDEX_MAX_KEYS = 32`, raising `54011` above 32, `42701` on duplicate key columns, `42P16` on a second key,
  `42P01` on a missing table, `42703` on a missing column, `23505` on duplicate rows; nullable columns are
  rewritten `NOT NULL`, raising `23502` if existing rows contain NULLs) create a unique index named
  `<table>_pkey` in exact key order (`Catalog::read_primary_key` parses multi-column lists via quote- and
  paren-safe `parse_index_key_columns`). `CREATE [UNIQUE] INDEX [IF NOT EXISTS]` lowers btree column indexes (with optional `ASC`/`DESC`),
  checking table (`42P01`), system catalogs (`42501`), PG 19 `INDEX_MAX_KEYS` (`32`, raising `54011` before column
  validation or creation), columns (`42703`), duplicate relations (`42P07`, or NOTICE with SQLSTATE `42P07` and no-op
  when `IF NOT EXISTS`) across both `Catalog::index_in_namespace` (wired in `crates/amphora/src/postgres/execute.rs`)
  and table-local lookup, auto-suffixing anonymous index names (`<table>_<cols>_idx1`, ...) on collision,
  disambiguating repeated columns (`k`, `k1`, ...) and truncating `(table, joined_cols)` per PG 19
  `ChooseIndexName`/`makeObjectName` to 63 bytes while preserving `_idx[N]`, reserving index names ending in `"_pkey"`
  (ASCII case-insensitively) for primary keys (`0A000`, because `execute.rs` identifies a table's primary key by
  `<table>_pkey`), and refusing unsupported options (`CONCURRENTLY`, `INCLUDE`, `WHERE`, non-btree, expressions) with
  `0A000`. `DROP TABLE IF EXISTS` notices retain PG 19 SQLSTATE `00000`.
- CREATE TABLE's `WITH`: a heap's 26 storage parameters checked by name, type and range as `reloptions.c` does, none of
  which changes anything here; `toast.`'s refuse `0A000`.
- generate_series of integers in FROM, aliased or not by a column list, its bounds and step constants or parameters: the
  engine's rows of a recursive query, so one whose next value would pass the largest bigint refuses `0A000`. INSERT of a
  SELECT is of one series.
- Checked by T-PG.11.1 (178 messages' steps, message by message) and T-PG.11.2, and by `scripts/postgres-clients.sh`, where
  `pgbench -i -s 1` of the postgres:19 image leaves the same rows on both, its keys refuse the same rows, and TPC-B at `-c 8`
  on its tables does the same transactions. `pg_index` and `pg_constraint` aren't served (the keys are checked by what they
  refuse). Unit 12 has the built-in scripts' start-up queries.

**COPY waves span CopyData messages** (RES-SCALE10-AND-PG19-GAPS §1.5 L2). pgbench's `PQputline` sends one row per
CopyData message (REL_19_0 `src/bin/pgbench/pgbench.c:5068-5075`, `src/interfaces/libpq/fe-exec.c:2750`), so a wave
flushed at the end of each message made one bulk-insert program per row; a profile of `pgbench -i -s 10`
(`scale_10_init`) against the release build put that flush, each row's program built, run and dropped, at f = 0.469 of
COPY's wall time. 19 buffers rows across messages too and flushes them as one multi-insert (`copyfrom.c:65`, `:71`,
`:448`). A wave now lives across messages and is flushed only when:

- its staging would pass `wave_cap` (`copy.rs`): one core's L2 cache as the machine reports it (`MachineProfile`,
  `crates/engine/storage/machine_profile.rs`), else its L1d, else the engine's page. Rows are decoded into the wave and
  read back by the sorted insert, so a wave within L2 is read back from it. No count of rows or bytes is picked: 19's
  1000 tuples and 64 KiB are its own picks;
- the session's budget refuses the wave room to grow (AC-MB.1.2), or the input room to be held;
- a row is refused as it is read or converted: the wave before it is flushed first, so an earlier row's `CHECK`,
  `NOT NULL` or unique refusal, with its CONTEXT line, comes before the later row's;
- CopyDone or the stream's end. A CopyFail drops the wave unflushed, and the COPY's statement is undone.

A wave's charge doubles as its rows grow, so its charges stay O(log) of its bytes, and stops doubling at `wave_cap`: a
COPY holds at most its wave's per-table and largest-row scratch charge plus the cap. A row streamed alone (a table off
the bulk path, or a row whose wave the budget refused) is inserted at once, and its charge goes back at the end of its
message: only a wave of buffered rows holds budget between messages.

Evidence: `copy_one_row_per_copydata_message_runs_waves_spanning_messages` (`crates/amphora/tests/postgres_copy_bulk.rs`)
sends 2,000 one-row messages and holds that they run no more bulk waves than the same rows in one message, where each
message ran its own before; `copy_bulk_wave_charge_never_grows_past_the_wave_cap` and
`copy_streaming_row_by_row_holds_no_budget_between_copydata_messages` hold the charges above, each with a second
session's COPY fitting beside the first in the budget they share. What would falsify the cap: a paired `scale_10_init` run where waves bounded by the budget
alone, or by a larger cache level, load faster with no worse tail or peak memory than waves bounded by L2.

**What the start-up queries have so far** (unit 12, lane PG25): pgbench's built-in scripts (`-b tpcb-like`,
`simple-update`, `select-only`) start and run as on a 19.0 server. They ask `GetTableInfo`'s queries first
(REL_19_0 src/bin/pgbench/pgbench.c:5411): the count of the branches and the partition query.

- FROM is one or more items (comma-separated items lower as implicit `CROSS JOIN`), or INNER, CROSS and LEFT joins of
  them with ON (`transformFromClauseItem`, parse_clause.c:1056), over a range table whose names resolve by
  parse_relation.c's rules: a join's condition sees its two sides, a LATERAL item its left ones, and what can't be
  referenced is refused as 19 refuses it. RIGHT, FULL, NATURAL, USING, an aliased join and a join on the right of a
  join refuse `0A000`.
- Projection, filtering, grouping, CTEs, subqueries, expressions, types and DML (W4-B4a2):
  - `SELECT *` and `SELECT t.*` (`A_Star`, `42601` with no FROM, `42P01` for missing alias), `SELECT DISTINCT`
    (`42P10` when `ORDER BY` is not in the select list, with structural `SubLink` equality comparing range-table
    aliases, target names, and local `WITH` CTE declarations and bindings; `DISTINCT ON` refuses `0A000`), and `HAVING`
    (aggregates allowed, `HAVING` without `GROUP BY`/aggregates lowered as single-group aggregate, `42803` grouping
    check over targets, `HAVING`, correlated subqueries, and outer-referenced aggregates including nested aggregates
    and `GROUP BY` sublinks). Outer-owned aggregates inside `SubLink`s—and grouped queries containing correlated local
    `WITH` CTEs—are lifted iteratively into a derived table (`__pg_lagg`) for uncorrelated blocks, or for correlated
    ungrouped blocks pre-evaluated in `WHERE` after eligible aggregate-independent `HAVING` predicates and before
    aggregate-dependent `HAVING` and projection conditionals (`CASE`/`COALESCE`) while preserving empty-group semantics
    (refusing grouped correlated lifted blocks `0A000`). Both `bpchar` `DISTINCT` wrappers and `ORDER BY`-only
    aggregates preserve single-group cardinality (`HAVING count(*) >= 0`) whenever folding or target elision leaves no
    emitted aggregate in the select list.
  - `CASE WHEN ... THEN ... ELSE ... END` (searched & simple, `42804` type unification with `ELSE`-first precedence
    matching `parse_expr.c:1740`, PG 19 `FigureColnameInternal` weak/strong output naming including scalar subqueries,
    constant-branch pruning, and left-to-right surviving-branch constant folding including under `LIMIT 0` while keeping
    transaction-`STABLE` `CURRENT_TIMESTAMP` and non-immutable functions/casts distinct from `IMMUTABLE` plan-time
    constants and binding their values at execution), `COALESCE(...)` (`42804`, constant-argument pruning and
    left-to-right surviving-argument folding), `BETWEEN` / `NOT BETWEEN` / `[NOT] BETWEEN SYMMETRIC`, `LIKE` / `ILIKE` /
    `NOT LIKE` / `NOT ILIKE` (+ `ESCAPE`, PG 19 post-`%` wildcard scanning and `22025` trailing-escape checks when text
    is exhausted after post-`%` wildcards, unconstrained `bpchar` per-branch padding preserved through
    `CASE`/`COALESCE`/`NULLIF`, CTEs, scalar subqueries, grouped/ungrouped `DISTINCT`, and `ORDER BY` while
    equality/grouping/ordering/`COUNT(DISTINCT)` remain blank-insensitive via `rtrim1`), `IN (list)` / `NOT IN (list)`
    (PG 19 `transformAExprIn`: partitions RHS by current-query-level `Var` references rather than constancy; when `> 1`
    non-Var RHS items share a common array type, builds `ScalarArrayOpExpr` ahead of Var RHS items and evaluates all
    non-constant array elements eagerly before remaining comparisons so constant errors and multi-row subquery `21000`
    cardinality errors fire before DML mutations while `>= 2` non-Var items short-circuit later Var RHS errors; `<= 1`
    non-Var item preserves source order), strict-NULL constant simplification (folding constant children left-to-right
    before simplifying strict ops/functions with a known `NULL` argument to typed `NULL`), left-to-right boolean
    operand folding before `AND`/`OR` constant short-circuiting, enclosing-expression folding before surviving
    `SubLink` planning, `NULL`, `IS NULL` / `IS NOT NULL`, `IS [NOT] TRUE/FALSE/UNKNOWN`, `IS [NOT] DISTINCT FROM`
    (bare untyped `NULL` lowered as `NullTest` so untyped `$1 IS DISTINCT FROM NULL` raises `42P18`), `rpad` up to
    PG 19 `MaxAllocSize`, and `NULLIF`.
  - Non-recursive `WITH` CTEs (`CommonTableExpr`, column aliases, chained and lexically scoped nested `WITH` inside CTE
    bodies and `SubLink`s with inner shadowing and outer-scope visibility emitting correlated nested CTEs in local
    `WITH` clauses, upfront `42712` duplicate name check across the `WITH` clause before body analysis, `42P10` too
    many aliases, collision-free internal names `__pg_cte_<i>`/`__pg_series`/`__pg_tgt`/`__pg_snap`/`__pg_lagg`,
    syntactic CTE reference counting before dead-branch pruning so multiply-referenced CTEs always materialize and plan
    upfront before their parent in declaration order, single-reference inlinable CTE use-order planning and pull-up
    constant substitution respecting query boundaries such as `LIMIT` and outer-join nullability, single-reference
    column-demand propagation eliding unused outputs—including unused aggregate targets while preserving single-group
    cardinality—while preserving full evaluation for multiply-referenced or `DISTINCT` CTEs, pruned reachability
    omitting dead CTEs and unpulled `LIMIT 0` / `WHERE false` / `LEFT JOIN ... ON false` `generate_series` while still
    running plan-time constant folding on surviving `LIMIT 0` subqueries, demanded CTE outputs, and post-order `JOIN ON`
    predicates finishing each condition's `SubLink`s before subsequent `ON`/`WHERE` quals and deferring live zero-step
    `22023` to execution, CTE column origin propagation; `RECURSIVE` and `[NOT] MATERIALIZED` refuse `0A000`) and
    `SubLink` subqueries (`EXISTS` with PG 19 `simplify_EXISTS_query` limit eligibility dropping targets and `GROUP BY`
    only when there is no `LIMIT` or a constant `NULL`/positive `LIMIT` and neither the `EXISTS` query nor an ancestor
    owns an unrewritten aggregate, `x IN (SELECT ...)` planning left-side `SubLink`s before the right query, and scalar
    `(SELECT ...)` preserving `ORDER BY` and row-1/row-2 target evaluation error ordering before `21000` cardinality
    violation including correlated `SELECT DISTINCT`, `42601` on wrong column count, and `FigureColname` target-name
    propagation), analyzed, planned, and lowered on explicit heap stacks with zero Rust call-stack recursion.
  - `BOOL` and `VARCHAR`/`VARCHAR(n)` columns (with `22001` overflow check and trailing-space trimming on assignment,
    plus text and binary wire codecs). `FLOAT4`, `FLOAT8`, `NUMERIC`/`DECIMAL`, and `DATE` parse and resolve through
    `pg_catalog` but refuse `0A000` when stored or returned because `crates/engine/dialect/postgres.rs` (`to_engine`/
    `from_engine`) does not yet store those OIDs.
  - Multi-column `UPDATE ... SET a = ..., b = ...` (`42601` duplicate target; subqueries in `SET` supported—self-reading
    `UPDATE` subqueries materialize a pre-write `"__pg_snap"` CTE and force a pre-write probe so later rows see the
    pre-statement snapshot even if row 1 skips a branch; subqueries in `UPDATE`'s `WHERE` refuse `0A000` because
    `RowRecheck` in `crates/engine/translate/emitter/update.rs` does not yet re-evaluate subqueries after
    `Insn::LockRow`), single- and multi-row `INSERT INTO t [(cols)] VALUES (...), (...)` (omitted column lists allow
    prefix value lists padded with defaults/NULLs; explicit column lists enforce exact arity `42601`), `DELETE` with
    correlated/uncorrelated `WHERE` subqueries, and `INSERT ... ON CONFLICT [(cols) | ON CONSTRAINT name] DO NOTHING /
    DO UPDATE SET ... [WHERE ...]` (`42702` bare-column ambiguity vs `excluded`, `42601` duplicate SET, `42704` unknown
    constraint, `42P10` when the arbiter columns match no `PRIMARY KEY` or `UNIQUE` index in `execute.rs`,
    collision-free `"__pg_tgt"` target alias isolating aliased tables including a table literally named
    `excluded`; multi-row `INSERT ... ON CONFLICT DO UPDATE` reading the target table inside `DO UPDATE` `SET`/`WHERE`
    fails closed with `0A000` because `crates/engine/translate/insert.rs` materializes `with_for_returning` CTEs lazily
    on the first conflict after earlier non-conflicting rows have written).
  - `SELECT ... FOR UPDATE` row locking selects the first unshadowed physical rowid alias (`rowid`, `_rowid_`, `oid`,
    ASCII case-insensitively; refusing `0A000` before locking if all three are shadowed by user columns), preserves
    table aliases and `WITH` CTEs, emits `RETURNING` binds before the trailing `?{rowid}` parameter matching
    `execute.rs`, and fails closed with `0A000` when `WHERE` contains a subquery
    (same `RowRecheck` engine boundary as `UPDATE ... WHERE`). Remaining wire-executor boundaries (refused `0A000`): DML
    `RETURNING` (`execute.rs`/`portal.rs` discard non-SELECT rows), `SELECT ... FOR UPDATE` through Extended `Bind`
    (`portal.rs:1627`, though `pg-analysis` analyzes and lowers parameterized `FOR UPDATE`), and subqueries inside
    `UPDATE`/`FOR UPDATE`'s `WHERE` clause (`RowRecheck`). Checked by `t_pg_9_2_olap2_lowering_and_sqlstates`,
    `t_pg_9_2_w4_b4a2_fix1_pg19_differential_regressions`, `t_pg_9_2_w4_b4a2_fix2_pg19_differential_regressions`,
    `t_pg_9_2_w4_b4a2_fix3_r3_regressions`, `t_pg_9_2_w4_b4a2_fix4_r4_regressions`,
    `t_pg_9_2_w4_b4a2_r5_followup_regressions`, `t_pg_9_2_deep_case_coalesce_and_sublink_take_no_stack`,
    `t_pg_9_2_deep_lifted_aggs_and_nested_with_take_no_stack`,
    `t_pg_9_2_deep_r4_planner_and_cte_equality_take_no_stack`,
    `t_pg_9_2_deep_r5_followup_takes_no_stack` (`crates/pg-analysis/src/lower.rs`),
    `t_pg_9_3_index_namespace_and_long_generated_names`, `t_pg_9_3_w4_b4a2_fix3_index_naming_and_pkey_guard`,
    `t_pg_9_3_w4_b4a2_fix4_index_max_keys` (`crates/pg-analysis/src/utility.rs`),
    `olap2_expressions_ctes_sublinks_ddl_and_dml_match_pg19_over_wire`,
    `olap2_fix1_pg19_differential_regressions_over_wire`, `olap2_fix2_pg19_differential_regressions_over_wire`,
    `olap2_fix3_r3_pg19_differential_regressions_over_wire`,
    `olap2_fix4_r4_pg19_differential_regressions_over_wire`, and
    `olap2_r5_followup_pg19_and_catalog_seam_over_wire` (`crates/amphora/tests/pg_olap_joins.rs`).
- A LATERAL subquery is a SELECT of expressions alone, which the writer puts in its columns' place, as 19's planner does
  (`pull_up_simple_subquery`). One of more, and one under an outer join, refuse `0A000`.
- The aggregates are those the engine computes into a value of 19's result type that section 5 stores: `count(*)` and
  `count(any)` (`int8`), `sum` of `int2` and `int4` (`int8`, as `int4_sum`: past `i32::MAX` without overflow), and `min` and
  `max` of `int4`, `int8`, `text`, `oid`, `timestamp` and `timestamptz` (their argument's type), each with DISTINCT where it is
  written (`aggdistinct`). Over no rows `count` is 0 and the rest NULL, as the engine's. `avg` and `sum` of `int8` are
  `numeric`, of which the engine's dialect stores no value (`to_engine`/`from_engine`, `crates/engine/dialect/postgres.rs`),
  so they refuse `0A000` rather than answer a rounded float; `min` and `max` of `bpchar` refuse too, as the stored value has
  lost the padding 19's keeps. A call's arguments are analyzed before it, then its nesting of another aggregate and its
  level and place (`42803`, parse_agg.c's), and only then its own `0A000`: `avg(sum(aid))` is `42803`, `sum(avg(aid))`
  `0A000`. The select list is analyzed before WHERE, and GROUP BY and ORDER BY by position, name or expression and the
  columns neither grouped by nor of a table whose primary key is (`check_functional_grouping`, parse_clause.c's and
  parse_agg.c's) are checked after it, so a select list with an aggregate that refuses `0A000` refuses so first:
  `SELECT aid, avg(aid)` and `SELECT avg(aid) ... WHERE avg(aid) > 1` are `0A000` where 19 raises `42803`. FILTER,
  ORDER BY in a call, window functions and grouping sets refuse `0A000`. Checked by
  `t_pg_9_2_aggregates_lower_to_the_engines_with_19s_types` (`crates/pg-analysis/src/lower.rs`).
- The engine runs them: its joins, its `count`, `sum`, `min` and `max` (DISTINCT among them), GROUP BY, ORDER BY (NULLS
  LAST as 19 has them) and LIMIT.
- `left op ANY (array)` and `left op ALL (array)` are `make_scalar_array_op`'s (parse_oper.c): the operator is resolved
  against the array's element type, an untyped `$1` taking the array of the left side's type (`aid = ANY($1)` types `$1`
  `int4[]`), and refused as 19 refuses it (`42809` for no array or no boolean). Of constants and parameters alone it is
  computed once as `ExecEvalScalarArrayOp` computes it (a NULL array NULL, an empty one FALSE for ANY and TRUE for ALL
  whatever the scalar, a NULL element NULL unless another decides). Over a column, with the array of constants and
  parameters, the array is computed at Bind and the engine's own predicate gives the same values: `= ANY` an `IN` list
  of its distinct non-NULL elements (a NULL element a NULL in the list) the planner seeks the key of for each, `<> ALL`
  `NOT IN`, `<`/`<=` ANY and `>`/`>=` ALL one comparison with the largest element, `>`/`>=` ANY and `<`/`<=` ALL with the
  smallest, `<> ANY` and `= ALL` that comparison of one distinct element or a NULL test of several, and a NULL element
  `OR NULL` (ANY) or `AND NULL` (ALL). The left side is a table's own column, or one cast between `text` and `varchar`
  (`vc = ANY($1)` is an `IN`): read with no error to raise, it may go unread where the array alone decides. An operator
  the engine doesn't compare as 19 does, a left side that isn't such a column (a subquery's column among them: 19
  computes its expression, and raises its errors, before it looks at the array), and an array over a column refuse
  `0A000`. Checked by `t_pg_9_2_any_and_all_*` (`crates/pg-analysis/src/lower.rs`) and
  `any_and_all_of_bound_arrays_answer_19s_truth_table_and_seek_the_key` (`crates/amphora/tests/pg_olap_joins.rs`).
- An array (`crates/pg-analysis/src/array.rs`) is read and written in text and in binary as arrayfuncs.c does, and stored under section
  5's key. Built: its element types are the unit's, but `char(n)`'s; `ARRAY[...]` of one dimension (`transformArrayExpr`:
  its elements' common type, or cast to the element type of `ARRAY[...]::type[]`; none is `42P18`). Not built: a column of
  an array type, a cast from one element type to another, a multidimensional `ARRAY[...]` (one with an `ARRAY[...]` or
  any element of an array type but `int2vector` and `oidvector`, as `transformArrayExpr`'s `multidims`, parse_expr.c:2077)
  and an `ARRAY[...]` over a column (`0A000`), subscripts and the array operators.
- `current_schemas` is the session's search path, computed once; `array_position` is a function of the engine's dialect,
  its call named by its OID and its arguments' types (`pg_proc_3277_1003_19`), since its parameters are polymorphic
  (`enforce_generic_type_consistency`, the anycompatible family only).
- Checked by T-PG.12.1 (237 steps, message by message), T-PG.12.2, and by `scripts/postgres-clients.sh`, where the postgres:19 image's own
  pgbench runs each built-in script at `-M simple`, `extended` and `prepared`, `-c 1` and `-c 8`, its start-up vacuum and truncate with it, on both servers.
- `ALTER TABLE ... ADD [CONSTRAINT ...] FOREIGN KEY`, step `f` of `pgbench -i` among them, lowers to the engine's key
  (PG-W3A), and a session's keys are enforced from its start: an orphan row and a change of a referenced key are refused
  `23503`, and `ON UPDATE CASCADE` carries a parent's new key (T-PG.9.3, over a socket). DELETE parses to 19's
  DeleteStmt (T-PG.6.3), and a DELETE of one table, with or without a WHERE and its parameters, ONLY, an alias or a
  qualified name, is analyzed (`transformDeleteStmt`) and lowered to the engine's DELETE: completed `DELETE <n>`, its
  `$n` typed at Parse, refused `25006` in a READ ONLY transaction (T-PG.9.2). Non-recursive `WITH` CTEs on `DELETE` are
  supported; `WITH RECURSIVE`, `USING`, and `RETURNING` refuse `0A000`.
  A DELETE's `ON DELETE` actions are the engine's. TRUNCATE of a table referenced from outside its list is
  refused `0A000` (`heap_truncate_check_FKs`), and DROP TABLE of one `2BP01`.

**Against the 10x bar.** Arithmetic and comparison on the hot path lower to the engine's own
instructions (integer add with an overflow check that raises `22003`; comparisons of stored keys,
section 5), not function calls; the rest dispatch through `Func::Pg`'s table. Analysis and planning
run once per prepared statement, with Amphora's custom-then-generic plan rule (planner.md, lane
pl12), where PostgreSQL's simple protocol parses, analyzes and plans every statement anew.

**Falsified by.** A statement whose resolved operator, function, cast or result type differs from
PostgreSQL 19's on the same catalog (the regression suite shows it as a diff), or a hot statement
whose profile shows per-row string dispatch.

## 5. Every PostgreSQL value stored on SQLite's five types under a key the engine already orders

**The decision.** Each PostgreSQL type is stored on one of SQLite's five storage classes in a key
whose SQLite order (INTEGER numeric order, TEXT under BINARY, BLOB by memcmp) is exactly the type's
PostgreSQL btree order and equality. So B-tree indexes, ORDER BY, DISTINCT, GROUP BY, joins and
UNIQUE need no new comparator: the engine's record comparison (`crates/engine/types.rs:2703`) stays
as it is. What PostgreSQL shows but does not compare (a numeric's display scale, an interval's three
fields, a jsonb's text) is kept beside the key, from the column's typmod where that fixes it, else
in a hidden companion column (`ColDefFlags::Hidden`, `crates/engine/schema.rs:5671`) that analysis
never lets into a comparison. The table's PostgreSQL definition is the one copy, stored behind
`POSTGRES_TABLE_SQL_PREFIX`; the engine's table and `pg_attribute` both derive from it. PostgreSQL
columns carry no SQLite affinity, so SQLite never converts a value.

| Type (OID) | Stored as | The key, and why its order is PostgreSQL's |
|---|---|---|
| bool (16), int2 (21), int4 (23), int8 (20), oid (26), regclass (2205) | INTEGER | Native order; ranges checked on write (`22003`); reg* types print names through `search_path` |
| float4 (700), float8 (701) | REAL; NaN as one fixed BLOB | REAL compares -0 = 0 as PostgreSQL does; every NaN is one BLOB, and SQLite orders numbers before BLOBs, so NaN = NaN and NaN sorts above everything, as `float8_cmp_internal` does. The engine stores NaN as NULL (`types.rs:678`), so NaN never takes the REAL path |
| numeric (1700) | BLOB | An ascending decimal key with trailing zeros folded into the exponent (CockroachDB's layout), so 1.0 and 1.00 are one key; -Infinity, finite, +Infinity, NaN in PostgreSQL's order. Display scale from `numeric(p,s)`'s typmod, else a hidden INTEGER |
| text (25), varchar (1043), name (19) | TEXT | BINARY, which is PostgreSQL's order under the `C` and builtin `C.UTF-8` collations; lengths checked on write (`22001`) |
| bpchar (1042) | TEXT | Trailing spaces stripped, as bpchar compares; `char(n)` padded back to n on output, and a `bpchar` without a length keeps the text as written in a hidden column, since PostgreSQL shows its spaces |
| bytea (17), uuid (2950) | BLOB | memcmp, PostgreSQL's order for both |
| date (1082), time (1083), timestamp (1114), timestamptz (1184) | INTEGER | Days or microseconds from 2000-01-01, PostgreSQL's own epoch; plus and minus infinity as the integer extremes, as PostgreSQL stores them. timestamptz is UTC; the session's `TimeZone` applies on input and output, from the vendored tz database |
| timetz (1266) | BLOB | `time + zone` in microseconds (the zone in seconds west of UTC, not wrapped to a day), then the zone, exactly as `timetz_cmp_internal` computes them (`src/backend/utils/adt/date.c:2570`, `:2582-2585`) |
| interval (1186) | BLOB | The 128-bit span PostgreSQL compares (`interval_cmp_value`: a month is 30 days, a day 24 hours), so '1 mon' = '30 days'; the three fields in a hidden BLOB |
| json (114) | TEXT | The text as written; PostgreSQL gives json no btree order either |
| jsonb (3802) | BLOB | PostgreSQL's jsonb order (object > array > boolean > number > string > null, counts before members), with its one exception kept: a top-level empty array sorts below every top-level scalar (`src/backend/utils/adt/jsonb_util.c:248-262`, `doc/src/sgml/json.sgml:593`); strings escaped and terminated, numbers as numeric keys; the text in a hidden column |
| arrays (`_int4` 1007, `_text` 1009, ...) | BLOB | Element keys in order, NULL after every value as `array_cmp` orders it, then dimensions and lower bounds |
| enum | BLOB | A fractional key between its neighbours, so `ALTER TYPE ... ADD VALUE BEFORE` never renumbers; `pg_enum.enumsortorder` derived from it |

Every encoder and decoder is a flat loop with an explicit stack bounded by the input's length
(CLAUDE.md §11). Hostile input to every decoder is a test (CLAUDE.md §6).

### Numbers as text: due when the frontend returns values (lane G11 note, checked by G12; not built)

The SQLite dialect writes a REAL by floatingpoint.html (15 digits when they convert back, else 17;
`crates/engine/numeric/fp.rs`). None of that may reach a PostgreSQL session (RULES 5f): each item
below goes through the `Dialect` hook (`crates/engine/dialect/mod.rs`) once the frontend renders
values, each with a test quoting PostgreSQL 19's sentence and a corpus run against PostgreSQL 19.
Lane G12 checked each item against postgresql.org/docs/19/datatype-numeric.html and
runtime-config-client.html (fetched 2026-11-23 18:40Z) and the source at tag `REL_19_0` (5c839a2a08);
the quotes below are verbatim.

- **float8 and float4 output follow `extra_float_digits`.** runtime-config-client.html: "If the value
  is 1 (the default) or above, float values are output in shortest-precise format; see Section
  8.1.3. The actual number of digits generated depends only on the value being output, not on the
  value of this parameter. At most 17 digits are required for float8 values, and 9 for float4
  values." and "If the value is zero or negative, then the output is rounded to a given decimal
  precision. The precision used is the standard number of digits for the type (FLT_DIG or DBL_DIG as
  appropriate) reduced according to the value of this parameter." The setting runs from -15 to 3
  ("For historical compatibility, values up to 3 are permitted"; `guc_parameters.dat:1085-1092`,
  `boot_val => '1'`). Code: `float8out_internal` (`float.c:578-590`) calls
  `double_to_shortest_decimal_buf` when `extra_float_digits > 0`, else `pg_strfromd(ascii, 32,
  DBL_DIG + extra_float_digits, num)`. The setting is per session (`SET`, startup options,
  `ParameterStatus` only where PostgreSQL reports it).
- **Shortest is not Rust's shortest at a midpoint (G11's note corrected).** datatype-numeric.html
  §8.1.3: "the decimal value produced is closer to the true stored binary value than to any other
  value representable in the same binary precision. (However, the output value is currently never
  exactly midway between two representable values, in order to avoid a widespread bug where input
  routines do not properly respect the round-to-nearest-even rule.)" PostgreSQL's Ryu is built with
  `STRICTLY_SHORTEST 0` (`src/common/ryu_common.h:46`), so `acceptBounds = false`
  (`src/common/d2s.c:363-368`) for every mantissa. Rust's `{:e}`, which fp.rs's normal-double path
  uses, accepts the bounds for even mantissas, so it may print the midpoint where PostgreSQL prints
  one more digit. G11 said the shortest digits are "what fp.rs's normal-double path already asks
  Rust's `{:e}` for"; that holds except at the bounds. The Postgres dialect needs a shortest search
  with open bounds, checked against PostgreSQL 19 on doubles whose shortest text is a midpoint.
- **Layout.** Fixed notation while the display exponent is from -4 to 14, else `d.ddde+XX` with at
  least two exponent digits: "The thresholds for fixed-point output are chosen to match printf
  defaults." (`d2s.c:801-806`, `if (exp >= -4 && exp < 15)`; the exponent at `d2s.c:934-956`). So
  `1e15` prints `1e+15` (SQLite: `1.0e+15`), and a whole value prints no `.0`.
- **float4 is its own type.** Text in and out at single precision (`float4out` and `f2s.c`, at most 9
  digits; 0 and below round to `FLT_DIG + extra_float_digits`, 6 by default, `float.c:364-366`);
  storage as REAL is lossless for it, its output from a widened double is not.
- **Special values in PostgreSQL's spelling.** Output `NaN`, `Infinity`, `-Infinity`, and `-0` for
  negative zero (`copy_special_str`, `ryu_common.h:95-113`), not SQLite's `Inf`, `-Inf`,
  `9.0e+999`, `null`. Input: "On input, these strings are recognized in a case-insensitive manner.
  The infinity values can alternatively be spelled inf and -inf." The code also takes `+Infinity`
  and `+inf` (`float.c:475-509`, `pg_strncasecmp`), which the page does not name; the page does not
  forbid them, so the dialect takes them too and a test names the page's silence. Leading and
  trailing whitespace is skipped (`float.c:443`, `:541-552`).
- **float input errors.** Out of range: `22003`, `"%s" is out of range for type double precision`
  (`float.c:527-530`; `real` for float4, `:326-328`), raised when `strtod` reports `ERANGE` and the
  result is zero or infinite. That includes underflow to zero (§8.1.3: "Numbers too close to zero that
  are not representable as distinct from zero will cause an underflow error."), which G11's note left
  out; a subnormal result is accepted (`float.c:512-520`). Malformed text: `22P02`, `invalid input
  syntax for type %s: "%s"` (`float.c:536-537`, `:550-551`). Never SQLite's longest-prefix CAST or
  its 0.0.
- **numeric is exact decimal.** datatype-numeric.html §8.1.2: "When rounding values, the numeric type
  rounds ties away from zero, while (on most machines) the real and double precision types round
  ties to the nearest even number." and "If the scale of a value to be stored is greater than the
  declared scale of the column, the system will round the value to the specified number of
  fractional digits. Then, if the number of digits to the left of the decimal point exceeds the
  declared precision minus the declared scale, an error is raised." Output at the value's display
  scale (the key's hidden scale above), with `NaN`, `Infinity`, `-Infinity`; "an infinity can only
  be stored in an unconstrained numeric column". Never routed through binary64.
- **Casts.** float8 to int2, int4 and int8 round with `rint()` (half to even under the default
  rounding mode) and error `22003` outside the type: `smallint out of range` (`dtoi2`,
  `float.c:1280-1295`), `integer out of range` (`dtoi4`, `float.c:1255-1270`), `bigint out of range`
  (`dtoi8`, `int8.c:1338-1353`), unlike SQLite's truncating, saturating CAST.
- **numeric compared with float8 (G11's note corrected).** PostgreSQL 19 has no operator between
  numeric and float8 (`pg_operator.dat` has none). numeric to float8 is an implicit cast
  (`castcontext => 'i'`, `pg_cast.dat:79-80`) and float8 to numeric only an assignment cast
  (`'a'`, `:69-70`), so `numeric = float8` resolves to `float8 = float8` with the numeric converted
  to float8. G11 said "compares as PostgreSQL's cross-type operators do"; there are none, and the
  dialect must convert as the parser does.

**Why not a new comparator (the other candidate).** The other design kept exact bytes and taught
the record comparator PostgreSQL's operator classes, a `Pg(PgOpClass)` beside `CollationSeq`
(`crates/engine/translate/collate.rs:27`). It must then reach every place the engine orders or equates
values, and those are scattered (`types.rs:2703`, `vdbe/execute.rs:404`, `vdbe/hash_table.rs:85`,
min and max, IN lists, window partitions, statistics, columnar copies): one missed site is a silent
wrong answer. Keys the engine already orders can't be missed, and compare as integers or one memcmp,
which is also the faster path for the 10x bar. What the key design can't express is refused: a
nondeterministic (case-insensitive) collation and a user `CREATE OPERATOR CLASS` are `0A000` until a
key for them is designed. ICU and libc collations are in scope (Choices for Ada, decided): each
comes with its key design and is refused `0A000` until then.

**Falsified by.** Any value pair whose order or equality in Amphora differs from PostgreSQL 19's
(a differential test over -0, NaN, 1.5 and 1.50, '1 mon' and '30 days', trailing spaces, enum values
added BEFORE, jsonb, arrays and NULLs, through ORDER BY, DISTINCT, GROUP BY, UNIQUE, joins, min and
max, and windows); or -0 lost in a record's round trip.

## 6. Sequences, serial and identity outside the caller's transaction, as PostgreSQL keeps them

**The decision.** PostgreSQL's `nextval` is not transactional: a rollback never returns a value,
another session sees the advance at once, and a crash may skip values. Amphora's sequences today are
transactional (`crates/engine/translate/sequence.rs`), which is wrong for PostgreSQL. A PostgreSQL
sequence is a row of its own tree, advanced in memory under the sequence's latch and made durable
ahead of use by its own commit through the group commit, `SEQ_LOG_VALS` (32) values at a time as
PostgreSQL does (`src/backend/commands/sequence.c:58`), so a crash skips at most what PostgreSQL's
would. `nextval` records no read and so never causes `40001`. `serial` is int4 plus an owned
sequence plus `DEFAULT nextval('t_c_seq'::regclass)`; identity columns keep `attidentity` `a` or `d`
and refuse an explicit value into `GENERATED ALWAYS` with `428C9` unless `OVERRIDING SYSTEM VALUE`.

**Against the 10x bar.** One durable write per 32 values, shared with other commits by the group
commit, as PostgreSQL's.

**Falsified by.** A rolled-back `nextval` whose value comes back, or a crash that skips more values
than PostgreSQL 19's would.

## 7. Schemas and search_path resolved in analysis, statements lowered fully qualified

**The decision.** Namespaces are PostgreSQL's: `pg_catalog` (OID 11), `public` (2200),
`information_schema`, `pg_toast`, `pg_temp` and user schemas. Resolution happens only in analysis, in
PostgreSQL's order (`src/backend/catalog/namespace.c:4308-4320`): `pg_catalog` first unless
`search_path` names it; `pg_temp` first for relations unless `search_path` names it, then at its
listed place, and never for functions or operators; then `search_path`'s entries, `"$user"` as the
role's schema. Statements lower fully qualified, so the engine never guesses: its own resolution
checks temp first unconditionally (`crates/engine/translate/emitter/mod.rs:1020-1076`), which is
not PostgreSQL's rule. The engine resolves unqualified names through a search path
(`crates/engine/connection.rs:178`), with `public` mapped to `main` (`emitter/mod.rs:1072-1074`); PostgreSQL schemas
are engine schemas, and `pg_temp` is the connection's temp schema, so temporary tables end with the
session as in PostgreSQL. User object OIDs start at `FirstNormalObjectId` (16384, PostgreSQL's
`src/include/access/transam.h:197`) from a durable counter. A prepared statement's cache key holds
the search path and the catalog version.

**Where the next OID lives** (Ada's decision, built by lane PG14). The counter is PostgreSQL's
`nextOid` (REL_19_0 `src/backend/access/transam/varsup.c:554-613`). In memory it is outside every
transaction, as `nextOid` is, so a rolled-back CREATE TABLE spends its OID while the database is
open. Its durable copy is the database header's `pg_next_oid` (`crates/engine/storage/sqlite3_ondisk.rs`),
four of the twenty bytes at offset 72 that SQLite reserves and keeps zero, so a SQLite dialect's
file is unchanged. It is the analogue of PostgreSQL's control file.

- **Written in the CREATE TABLE's own transaction.** Each CREATE TABLE of a PostgreSQL table sets
  it to the OID after its table's (`Cookie::PgNextOid`, `Dialect::next_oid_after`). The same
  transaction already writes the header for the schema cookie, so the counter adds no page and no
  sync, and it commits or rolls back with the table.
- **Read at open.** An open loads it (`Dialect::load_next_oid`, from the pager's header and from
  MVCC recovery's). A reopen continues from it, never from the OIDs live tables hold, so a dropped
  table's OID is not given again until the counter wraps.
- **Why the header.** CREATE TABLE writes it anyway, and nothing drops it. A row in an internal table
  would add a b-tree page to every CREATE TABLE and a table to keep out of `pg_class`. A value kept
  in the tables' own definitions would be dropped with the newest table.
- **The engine's own tables take none.** A table the engine makes for itself under a reserved name
  (`schema::is_system_table`, as `PRAGMA journal_mode = mvcc` makes `__turso_internal_mvcc_meta`)
  stores no OID, so it has no `pg_class` row and spends none. The first table a client creates
  takes `FirstNormalObjectId`, as PostgreSQL's first CREATE TABLE does after initdb (varsup.c:578-605).
  T-PG.7.10.
- **The wrap.** As GetNewObjectId (varsup.c:578-596) inside GetNewOidWithIndex's loop
  (`src/backend/catalog/catalog.c:489-535`, which GetNewRelFileNumber runs on `pg_class` for a new
  relation, catalog.c:598-645 and `src/backend/catalog/heap.c:1578`). Past 4294967295 the counter
  wraps through zero. Below `FirstNormalObjectId` it starts again there. An OID a live table holds is
  spent and passed over: the CREATE TABLE reads its transaction's tables' OIDs from `sqlite_schema`,
  where `pg_class` is served from, as PostgreSQL probes `pg_class`'s OID index.

**A rolled-back CREATE TABLE.** In PostgreSQL its OID stays spent. GetNewObjectId advanced
`nextOid` in shared memory. The XLOG_NEXTOID record covering it was logged up to `VAR_OID_PREFETCH`
(8192) OIDs ahead (varsup.c:598-603), outside the transaction (XLogPutNextOid, `xlog.c:8196-8221`),
so the abort doesn't take it back. A shutdown checkpoint stores `nextOid` exactly (`xlog.c:7280-7282`)
and replay believes a NEXTOID record exactly (`xlog.c:8444-8460`). A rolled-back OID comes back
only when a crash loses that record before anything flushed it, since an abort doesn't flush
(`src/backend/access/transam/xact.c:1836`). Amphora matches this while the database is open: the
next CREATE TABLE takes the OID after the rolled-back one (T-PG.7.9). Across a reopen it does not.
The rollback takes back the header write, so a rolled-back OID with no committed CREATE TABLE after
it is given again after the reopen. No object holds it, so OIDs stay unique among live objects,
which is all PostgreSQL promises, but a client comparing OIDs across a restart can tell. Closing the
gap needs a write outside the caller's transaction, at the rollback or at close as PostgreSQL's
shutdown checkpoint does: a choice for Ada (Choices for Ada).

**Falsified by.** A name that resolves to a different object than PostgreSQL 19 resolves it to under
the same `search_path`.

## 8. Isolation: PostgreSQL's three levels exactly, with the engine work each needs

**The decision.** Each PostgreSQL level is given exactly; where the engine can't yet, the gap is
named and counted, never hidden.

The versioned storage defaults to `Validation::Precision` (HyPer's precision locking) for the
storage-level API, while PostgreSQL sessions choose validation per transaction from the session's
isolation level (`Level::rules` in `crates/engine/storage/versioned/switch.rs`, wired through
`Txn::isolate` / `Rules` in `crates/engine/storage/versioned/version.rs`):

- **SERIALIZABLE** validates per transaction with `Validation::Ssi` (Cahill, Röhm, Fekete, SIGMOD
  2008; Ports & Grittner, PVLDB 5(12) 2012) over `version.rs`'s row/span read sets
  (`Reads { points, spans }`, escalating a tree's reads to the whole tree on budget overflow via
  `Reads::keep`) and refuses dangerous `in -> pivot -> out` structures with `40001`, never aborting
  on a single read-write antidependency alone. Each `SERIALIZABLE` transaction marks
  `Txn::siread = true` so its read sets remain kept past commit for concurrent SSI transactions
  (even if a catalog change escalates its own commit via `Txn::validate_fully`), and read-only
  transactions record `Committed::in_at = txn.start` so a read-only `in` completes a dangerous
  structure only when `out` committed before its snapshot. Remaining gaps vs PostgreSQL 19 (and
  Choice #3 below):
  - The shipped `SERIALIZABLE` path validates row/span read sets (escalating to whole-tree on budget
    overflow) rather than PostgreSQL 19's tuple/page/relation `SIREAD` predicate-lock grain, so
    isolation specs driven by page- or relation-grain `SIREAD` false positives can differ.
  - `SERIALIZABLE READ ONLY DEFERRABLE` does not yet wait for a safe snapshot on the shipped path.
  - `ssi_raw::PostgresSsi` (`crates/engine/storage/versioned/ssi_raw.rs`), which implements
    PostgreSQL's three-granularity `Row -> LeafPage -> Relation` `SIREAD` lock table and
    event-driven `READ ONLY DEFERRABLE` safe-snapshot tracking, is implemented and tested as a
    standalone module (`crates/engine/tests/versioned_ssi_raw.rs`) and is not yet wired into the
    shipped PostgreSQL path.
- **REPEATABLE READ** validates per transaction with `Validation::Snapshot` (`waits: true`,
  `follows: false` in `Level::rules`), keeping one transaction-start snapshot across the block. A
  writer hitting a row held by an open transaction waits on the holder's end event
  (`Clock::wait_for`, with `deadlock_timeout` refusing `40P01` and `lock_timeout` refusing `55P03`),
  fails with `40001` if the holder commits, and proceeds if the holder rolls back.
- **READ COMMITTED** (PostgreSQL's default, and `READ UNCOMMITTED`'s execution level) validates per
  transaction with `Validation::Snapshot` (`waits: true`, `follows: true` in `Level::rules`). Each
  statement renews its snapshot (`Switch::renew`, pinning `durable_published` when clean at `FULL`
  or deferred sync and taking `latest` via `Clock::renew` when a schema change, `SyncMode::Off`, or
  an undurable read floor applies; section 12), and takes its schema again only when a commit changed the catalog
  after its pager read began (`Switch::catalog_moved`, `catalog_changed_at` against `header_at`, read again after the
  snapshot is taken), whether the transaction is open in the storage or only in a pager read begun by a statement
  that opened no table there (a catalog table such as `pg_namespace`, or a plan from the relation cache;
  `Switch::renews`); the schema's snapshot is then taken under the schema hold, so it has no table the schema lacks,
  and a transaction that has written nothing is checked from that read on (`Connection::renew_snapshot`); a writer or
  `SELECT ... FOR UPDATE` hitting a row held by an open transaction waits on the holder's end event, and when the holder commits re-reads
  the newest version and re-tests `WHERE` (EvalPlanQual via `Clock::follow` and `Insn::LockRow`),
  applying or skipping without `40001`. Remaining gaps vs PostgreSQL 19: `DELETE`, `LOCK TABLE`, and
  advisory locks are not yet wired on this path.

**What is built** (lane PG21, unit 14). The level is the session's: BEGIN and START TRANSACTION ISOLATION
LEVEL and SET TRANSACTION ISOLATION LEVEL choose it (`Level`, `crates/engine/storage/versioned/switch.rs`), SHOW
transaction_isolation names it (READ UNCOMMITTED by its own name, run as READ COMMITTED, as 19 does), and READ
COMMITTED is the default. Each transaction has its validation and whether it waits (`Rules`,
`crates/engine/storage/versioned/version.rs`): READ COMMITTED and REPEATABLE READ run `Snapshot`,
and SERIALIZABLE runs per-transaction SSI (`Validation::Ssi` over row/span read sets, with `Txn::siread` keeping
read sets past commit and read-only `Committed::in_at = txn.start` refinement). READ COMMITTED's snapshot moves when a
statement starts (`Switch::renew`: `Clock::renew_durable` to `durable_published` when clean at `FULL` or deferred sync,
and `Clock::renew` to every commit published on a schema change, `SyncMode::Off`, or an undurable read floor; section 12),
lock-free: `WorkerTable::renew_txn_snapshot` publishes the new
timestamp into the transaction's own worker slot, so collection sees the old snapshot or the new,
never neither. A header write keeps the snapshot it was made against (`Txn::header_base`): a commit
of another's header after that one is a lost update its commit refuses (`WriteWriteConflict`),
however far a renewal moved its snapshot since. A statement that comes to a row another open
transaction changed waits for that transaction's end, told of it by a waker (`Clock::wait_for`, called as it ends by
`Clock::forget`), with no timer. The listener's other sessions run meanwhile. A statement
that changes the catalog (CREATE TABLE, ALTER TABLE) is validated by the storage's own validation at any level
(`Txn::validate_fully`), since an index it built beside a commit that added rows would lack them (19 locks the table
against the writers); and a transaction that wrote rows and stayed open while another session's schema change
committed is refused at COMMIT, as before (PG20).

**A table dropped beside its readers** (REV-PG-W1B-R7, `AC-NS.2.5`). DROP TABLE commits without waiting for the
transactions reading the table, where 19 takes `AccessExclusiveLock` on it and so waits for their
`AccessShareLock`s (`RemoveRelations`, src/backend/commands/tablecmds.c). The storage keeps the dropped table's
tree for every snapshot that began before the drop committed (`Versioned::drop_tree_at`, engine.md decision 12), so a
REPEATABLE READ or SERIALIZABLE transaction, or a READ COMMITTED statement whose snapshot was taken before the drop,
reads the table as its snapshot saw it, never `XX000`; a snapshot begun at or after the drop is refused the tree, and
a statement whose schema is taken after it answers `42P01` (a READ COMMITTED statement takes its schema again when the
catalog moved before its snapshot). The difference from 19 is that the drop does not wait: the readers keep reading.

**EvalPlanQual, deadlocks and lock_timeout** (lane PG22, unit 15). 19's rule, read in REL_19_0: `ExecUpdate` calls
`table_tuple_update`, which waits for the transaction that holds the row; where that one committed a change
(`TM_Updated`), a READ COMMITTED statement locks the row's last version and runs the plan's quals on it alone
(`EvalPlanQual`, src/backend/executor/execMain.c:2686), computing the new row from that version where it still
qualifies and passing it by where it doesn't or was deleted (src/backend/executor/nodeModifyTable.c:2645-2735);
the statement's scan goes on at its own snapshot, and what it changed before stays. `table_tuple_lock` keeps the lock
it took to the transaction's end, so a row passed by stays locked, and a lock is no change: a REPEATABLE READ update
of the row after the locker's commit is not refused. REPEATABLE READ is refused at `TM_Updated` (`40001`). As built:

- `Insn::LockRow` comes before an UPDATE reads the row it is to change (only on a connection whose transactions wait,
  `Connection::locks_rows`). `VTree::lock` takes the row as a change does, before the statement judges it, so no other
  session changes it in between. It answers that the row is as the statement's snapshot sees it, or that a later commit
  changed or removed it. After a change, the WHERE, all of it and read from the table's cursor whatever index found the
  row, is judged on that version (`RowRecheck`, `crates/engine/translate/emitter/update.rs`); the assignments and the
  index entries that go are that version's too.
- A row of an open transaction yields the statement there: the same instruction runs again once the holder has ended.
  The session's `Executor` keeps the statement, and its Query goes on from it.
- The statement reads at its snapshot to its end while its changes are made against the commits it followed
  (`Txn::reading`, `Clock::follow`); the snapshot stays counted open, so nothing it sees is collected.
- A row locked at a later version and then passed by is put back unchanged at the commit (`put_back_unwritten`).
- A wait that its holder's end doesn't end has 19's two deadlines (`ProcSleep`, src/backend/storage/lmgr/proc.c), each
  once, from when the wait began. At `deadlock_timeout` (1 s) the session looks for a ring of waits its own closes
  (`Clock::deadlock`) and is refused `40P01` if there is one, with `DeadLockReport`'s detail and hint; a session that
  looked and found none waits on. So the victim is the session whose check finds the ring. At `lock_timeout` (0, none)
  it is refused `55P03`. The listener's timer is hyper-rt's, armed for the two deadlines alone.
- `deadlock_timeout` (a superuser's to set, `PGC_SUSET`) and `lock_timeout` are set with SET, SET LOCAL and RESET and
  named by SHOW, in guc.c's units, and follow the transaction that set them (`crates/amphora/src/postgres/settings.rs`).
  Like every setting there, a startup packet may give them (section 12, `synchronous_commit`).
- A refusal in a block ends the engine's transaction at once, as `AbortCurrentTransaction` does: who waits for a row of
  it goes on before the client's ROLLBACK.

What differs from 19: a unique key another open transaction inserted (an INSERT's, or an UPDATE's index entry) still
undoes the statement and runs it again; sessions that wait for one row go on in the order they come back to it, where
19 queues them by the tuple's lock; a refusal has no CONTEXT, since 19's names a ctid; and DELETE, which takes rows the
same way, runs the engine's DELETE (T-PG.9.2) with its wait on a row another open transaction holds not yet held to 19's.

**Transaction modes** (CC-2.INT-PG, CC-2.INT-PARSER). `default_transaction_isolation` is the level a transaction that
names none begins at: SET, SET LOCAL and RESET of it follow the transaction that set them, SHOW names it, and a value 19
doesn't name is refused `22023` (`crates/amphora/src/postgres/settings.rs`). BEGIN, START TRANSACTION and SET
TRANSACTION take gram.y's whole `transaction_mode_list`: `ISOLATION LEVEL`, `READ ONLY`, `READ WRITE`, `DEFERRABLE` and
`NOT DEFERRABLE`, with or without commas, each set in the order written as 19 sets them, the last of a kind standing.
SHOW `transaction_read_only` and `transaction_deferrable` name the open transaction's (`off` out of one). A READ ONLY
transaction refuses `25006` (`cannot execute INSERT in a read-only transaction`) every statement 19's
`ExecCheckXactReadOnly` and `PreventCommandIfReadOnly` refuse: INSERT, UPDATE, CREATE TABLE, ALTER TABLE, DROP TABLE,
TRUNCATE TABLE, COPY FROM and every `SELECT ... FOR UPDATE`, `FOR NO KEY UPDATE`, `FOR SHARE` and `FOR KEY SHARE`, named by
19's command tag (`SELECT FOR UPDATE`); through Bind too, where a READ ONLY transaction's INSERT skips the fused INSERT
path so Bind refuses it. SET TRANSACTION READ WRITE after a query of a READ ONLY transaction is refused `25001`, as is
SET TRANSACTION [NOT] DEFERRABLE after any query. DEFERRABLE is kept and shown, and does nothing more: although
Amphora's SERIALIZABLE now runs per-transaction SSI (`Validation::Ssi` over row/span read sets, read-only
`Committed::in_at` refinement, and `Txn::siread`), safe-snapshot waiting for `SERIALIZABLE READ ONLY DEFERRABLE`
exists only in standalone `ssi_raw::PostgresSsi` and is not yet wired into the shipped PostgreSQL path, so such a
transaction is not yet kept from `40001`.

**SELECT ... FOR UPDATE** (CC-2.INT-PARSER). gram.y's `for_locking_clause` is ported whole: `FOR UPDATE`, `FOR NO KEY
UPDATE`, `FOR SHARE`, `FOR KEY SHARE`, `OF` tables, `NOWAIT`, `SKIP LOCKED`, several clauses (the strongest strength and
wait policy standing, as `applyLockingClause` keeps them), before or after LIMIT, and `FOR READ ONLY` as none. Analysis
refuses as 19's `CheckSelectLocking` and `transformLockingClause` do: `0A000` with GROUP BY or aggregates, `42P01` for an
`OF` table not in FROM, `42601` for a qualified one; a FROM of a join is refused `0A000` here. The SELECT runs as 19's
`ExecLockRows` (src/backend/executor/nodeLockRows.c) runs: candidate rows are stepped one at a time at the statement's
snapshot in its order, without its LIMIT, each with its rowid; each is then taken by an UPDATE of it to the value it has
(`RowLock`, `crates/pg-analysis/src/lower.rs`), which takes the row through `Insn::LockRow` as any UPDATE does, and gives
the SELECT's columns of the version it took, stopping as soon as LIMIT rows are taken (charging buffered taken rows to
the session's `Use::Sessions` budget). A row a later commit changed is judged again on
that version under READ COMMITTED and given as it now is, or passed by; under REPEATABLE READ and SERIALIZABLE it is
refused `40001`. A row another open transaction holds is waited for (the statement runs again from its start once that
one ends, what it took before kept by the transaction), refused `55P03` at once under NOWAIT (`could not obtain lock on
row in relation "t"`), or passed by under SKIP LOCKED, the next row taken in its place. The row's UPDATE is written so
the engine keeps it a statement journal, which alone undoes the statement a held row left suspended: the rowid as a
range and the WHERE behind `IS TRUE`, so no point lookup, and the rowid as the column set, a unique key that may abort
(`usesStmtJournal = isMultiWrite && mayAbort`, `crates/engine/vdbe/builder.rs`). Out of a transaction block the
statement's transaction is its own and ends without its writes, since the locks were all it took.

What differs from 19 here: every strength takes the row as FOR UPDATE does, so two `FOR SHARE` or `FOR KEY SHARE`
lockers of one row wait for each other where 19 lets them share it, and `FOR KEY SHARE` holds back an UPDATE of non-key
columns 19 lets through; the lock is the UPDATE's change (recording the locked row in `Txn::changed` unless/until
lock-only rows are tracked outside `changed`), so (1) a REPEATABLE READ transaction that changes the row after a locker
in a block committed is refused `40001`, where 19's lock-only `xmax` refuses nothing, and (2) under SERIALIZABLE,
`Validation::Ssi` treats the locker as a writer of the row and can raise an extra `40001` on a single read-write
antidependency where PostgreSQL 19's lock-only `xmax` (`heap_lock_tuple`, which does not call
`CheckForSerializableConflictIn`) does not; the rows are taken one statement each; and Bind refuses a SELECT that locks
with `0A000`, the simple Query protocol alone running it.

An error inside a transaction block puts the session in PostgreSQL's aborted state (`25P02` until
ROLLBACK); SAVEPOINT and ROLLBACK TO map to the engine's savepoints (`crates/engine/translate/rollback.rs`).

**Against the 10x bar.** Contended rows (TPC-B's branch row, TPC-C's district row) are where
PostgreSQL's per-row locks and process wake-ups cost it most; Amphora's wait queue wakes the next
waiter on the commit event itself.

**Falsified by.** pgbench's TPC-B script at its defaults, at any client count, reporting a failed
transaction against Amphora that it doesn't report against PostgreSQL 19; or the isolation suite's
READ COMMITTED and REPEATABLE READ specs differing.

## 9. The catalog served from Amphora's schema, one source of truth

**The decision.** `pg_catalog`'s relations are internal virtual tables the PostgreSQL dialect
registers on every schema build (`Dialect::register_catalog`, `Schema::register_internal_vtab`,
`crates/engine/schema.rs:992`; `turso_types_vtab.rs:23` is a working example), derived each time from
the engine's schema and the tables' stored PostgreSQL definitions, never copied:

- **First, what pgbench and psql read** (`src/bin/pgbench/pgbench.c:5458-5468`, `:868`;
  `src/bin/psql/describe.c:1512-1516`, `:1651-1656`, `:1952-2045`, `:4165-4289`): `pg_class`,
  `pg_namespace`, `pg_attribute`, `pg_type`, `pg_attrdef`, `pg_index`, `pg_constraint`,
  `pg_inherits` and `pg_partitioned_table` (empty until partitioning), `pg_am`, `pg_collation`,
  `pg_description`, `pg_depend`, `pg_trigger`, `pg_policy`, `pg_statistic_ext`, `pg_rewrite`,
  `pg_publication`, `pg_publication_rel` and `pg_publication_namespace` (present, empty, with every
  column), `pg_roles`, `pg_database`, `pg_settings`; the casts `regclass`, `regnamespace` and
  `regtype`; and the functions those queries call: `format_type`, `pg_get_expr`,
  `pg_get_indexdef`, `pg_get_constraintdef`, `pg_get_statisticsobjdef_columns`, `pg_get_viewdef`,
  `pg_get_userbyid`, `pg_table_is_visible`, `pg_relation_is_publishable`, `col_description`,
  `obj_description`, `current_schemas`, `array_position`, `= any(array)`, and the `~` operator,
  which is PostgreSQL's regular expressions (Spencer's ARE engine, ported as a flat, bounded loop:
  Rust's `regex` crate is a different language). psql sends every describe query for a plain table
  to a 19 server (foreign keys, extended statistics and publications among them,
  `src/bin/psql/describe.c:2640`, `:2826`, `:3091`) and stops printing at the first that fails, so
  `\d` needs all of them.
- **Static rows** for `pg_proc`, `pg_operator`, `pg_cast`, `pg_opclass`, `pg_amop` from the vendored
  `.dat` files, plus user rows.
- **`information_schema`** is PostgreSQL's own `information_schema.sql`, vendored and run through the
  front end: its views are SQL over `pg_catalog`, so running it is also a coverage test.

**Where a table's OID lives** (decided by lane PG12). In the table's stored definition, after
`POSTGRES_TABLE_SQL_PREFIX`: `/* pg_class.oid 16384 */ CREATE TABLE ...`. That text is the table's
one durable copy (section 5), so the OID is written, renamed and dropped in the same `sqlite_schema`
row as the table, with no second structure to keep in step, and is the same after a reopen. The
dialect's counter is section 7's: durable in the database header, written by each CREATE TABLE's
own transaction, so a reopen continues from it and a dropped table's OID doesn't come back until
the counter wraps, where it passes over the OIDs live tables hold. Every engine path that rewrites a table's text goes through the dialect:
`Dialect::format_rewritten_table_sql` receives the stored text and carries the OID (RENAME TABLE,
RENAME COLUMN, ALTER's rewrites); ADD COLUMN and DROP COLUMN (`Dialect::format_altered_table_sql`)
and VACUUM's replay (`Dialect::table_sql_for_replay`) refuse a PostgreSQL table with a typed error
until they carry it.

**Signed integer primary keys alias `rowid` with zero `sqlite_autoindex`** (lane W2-pg-rowid-pk).
SQLite only treats literal `INTEGER PRIMARY KEY` as a `rowid` alias, so `CREATE TABLE items (id BIGINT PRIMARY KEY, ...)`
previously allocated a redundant `sqlite_autoindex_items_1` B-tree: every PK lookup paid two B-tree
descents instead of one, every write maintained an extra index, and `SELECT id FROM items WHERE body LIKE ? ORDER BY id LIMIT 20`
walked `sqlite_autoindex_items_1` doing random table seeks.

- **Layout rule (`PrimaryKeyLayout::Postgres`, `crates/engine/schema.rs`).** Newly created PostgreSQL
  tables with a single-column ascending `PRIMARY KEY` of a signed integer type (`SMALLINT`/`INT2`,
  `INTEGER`/`INT`/`INT4`, `BIGINT`/`INT8`, non-array, non-composite, non-`DESC`, non-`WITHOUT ROWID`,
  resolved through `amphora_pg_catalog::column_type`) set `ColDefFlags::RowIdAlias` and create no PK
  `sqlite_autoindex` (`collect_autoindexes` in `crates/engine/translate/schema.rs`). Each `BTreeTable`
  carries its `pk_layout: PrimaryKeyLayout`. `SqliteDialect` keeps `PrimaryKeyLayout::Sqlite`
  unchanged.
- **Stored tag, legacy compatibility, and one-way deploy (`crates/engine/dialect/postgres.rs`).** Every
  newly created PostgreSQL table with a `PRIMARY KEY` writes `/* pg_class.oid <oid>; pk=pg */ ` in
  `sqlite_schema.sql` and preserves it across rewrites (`format_rewritten_table_sql`); tables without
  a `PRIMARY KEY` keep the untagged header byte-identical. Pre-existing untagged tables load under
  `PrimaryKeyLayout::PostgresLegacy`: they keep legacy SQLite `RowIdAlias` selection and do **not**
  flip untagged legacy PK columns to `NOT NULL`, so existing `sqlite_autoindex_<table>_1` B-trees stay
  attached, existing untagged `INTEGER PRIMARY KEY` tables keep omitted-PK and `NULL`-PK auto-rowid,
  and restored backups holding pre-existing `NULL` PK values still pass `PRAGMA integrity_check`
  (`crates/amphora/src/backup/check.rs`). Creating a `; pk=pg` table is a **one-way on-disk change**:
  an older pre-commit binary fails closed on open with `LimboError::Corrupt` for the whole database
  because `"16384; pk=pg".parse::<u32>()` rejects the tag; unknown tags likewise fail closed with
  `LimboError::Corrupt`. Upgrade all readers before creating `; pk=pg` tables; rolling back to a
  pre-commit binary after a `; pk=pg` table commits requires restoring a pre-upgrade backup.
- **PostgreSQL `NOT NULL` semantics (`23502`).** PostgreSQL's `CREATE TABLE` specification defines a
  `PRIMARY KEY` constraint as forcing every participating column to be `NOT NULL`
  (`postgresql.org/docs/19/sql-createtable.html`, `PRIMARY KEY` constraint: equivalent to `UNIQUE`
  plus `NOT NULL`; `postgresql.org/docs/19/ddl-constraints.html#DDL-CONSTRAINTS-PRIMARY-KEYS`). Under
  `PrimaryKeyLayout::Postgres` (`; pk=pg`), every `PRIMARY KEY` column sets `NOT NULL` and
  `pk_layout.forbids_null_rowid_alias() == true`: `INSERT` (`crates/engine/translate/insert.rs`),
  `ON CONFLICT DO UPDATE` (`crates/engine/translate/upsert.rs`), and `UPDATE`
  (`crates/engine/translate/emitter/update.rs`) never auto-generate a `rowid` on `NULL` or omitted
  defaultless PKs and never raise `datatype mismatch` on `SET pk = NULL`: they evaluate a PK `DEFAULT`
  when omitted and raise `NOT NULL constraint failed: <table>.<col>` (`SQLITE_CONSTRAINT_NOTNULL`,
  mapped to SQLSTATE `23502` by `crates/amphora/src/postgres/execute.rs`). Tables without a PK keep
  internal rowid generation via `Dialect::next_rowid`.
- **`ALTER TABLE ... ALTER COLUMN` on primary keys, `UNIQUE` columns, and indexed columns
  (`crates/engine/translate/alter.rs`, `crates/engine/vdbe/execute.rs`, `crates/engine/schema.rs`).**
  Compatible `ALTER COLUMN` rewrites that keep a `PRIMARY KEY` column's declared type and effective
  collation while adding or updating constraints or defaults (such as online schema change's
  `ALTER COLUMN id TO id int4 NOT NULL`, `id bigint CHECK (id > 0)`, or
  `code text CHECK (length(code) > 0)`) preserve inline or table-level `PRIMARY KEY` and `UNIQUE`
  constraints verbatim (including `ON CONFLICT` clauses, without duplicating table-level
  constraints), `RowIdAlias`, and implied `NOT NULL` in both `sqlite_schema` and in-memory schema
  across both dialects, validating new `NOT NULL`/`CHECK` constraints against the real values.
  Declared type changes on non-PK `UNIQUE` columns remain supported in both dialects (the rewrite
  path coerces existing values, rebuilds affected `sqlite_autoindex` B-trees, and refuses
  post-conversion `UNIQUE` collisions with rollback; affinity-changing index rebuilds fail closed in
  MVCC mode as for any indexed column). Attempts to change a `PRIMARY KEY` column's type, mark an
  implicitly non-null PK `NULL`, make a PK or `UNIQUE` column generated, alter inline
  `PRIMARY KEY`/`UNIQUE` options, or change effective collation on any `PRIMARY KEY` column,
  `UNIQUE` column, or explicitly indexed column (`CREATE [UNIQUE] INDEX`, including expression
  indexes, partial-index `WHERE` clauses, and indexes on dependent generated columns, whenever an
  explicit index-column `COLLATE` override is absent or matches the column's own explicit collation)
  fail closed with `LimboError::ParseError` (or parser `Error::Custom` for inline `PRIMARY KEY` /
  `UNIQUE` syntax in `ALTER COLUMN`), reinforced by `PostgresDialect::format_rewritten_table_sql`.
- **Evidence.** Verified by `crates/engine/tests/pg_rowid_pk.rs`
  (`pg_integer_pk_types_use_rowid_alias_and_zero_autoindex`,
  `pg_non_qualifying_pks_keep_autoindex_and_separate_unique_works`,
  `pg_rowid_pk_enforces_not_null_on_insert_upsert_and_update`,
  `pg_rowid_pk_dml_boundaries_fk_rename_and_catalog_parity`,
  `sqlite_dialect_semantics_stay_unchanged`,
  `pg_legacy_on_disk_bigint_pk_stays_backward_compatible`,
  `pg_alter_column_on_pk_preserves_rowid_alias_values_and_refuses_incompatible_changes`,
  `pg_and_sqlite_alter_column_refuses_pk_and_unique_collation_changes`,
  `pg_alter_column_preserves_unique_and_refuses_incompatible_changes`,
  `sqlite_alter_column_on_pk_and_unique_preserves_constraints_and_layout`,
  `pg_and_sqlite_alter_column_type_change_on_non_pk_unique_rebuilds_index`, and
  `pg_and_sqlite_alter_column_collation_on_explicit_indexes`),
  `dialect::postgres::tests::pg_stored_pk_tag_parses_and_fails_closed`,
  `schema::tests::test_pg_primary_key_layout_rowid_alias_and_not_null`, and
  `schema::tests::test_merge_altered_column_definition_preserves_pk_and_unique_order`.
- **Falsified by.** Any newly created PostgreSQL single-column ascending signed integer PK creating
  a `sqlite_autoindex`; any `NULL` or omitted defaultless `; pk=pg` PK write succeeding or raising
  `datatype mismatch` instead of `NOT NULL` (`23502`); any `ALTER COLUMN` on a PK or `UNIQUE`
  column dropping `PRIMARY KEY`/`UNIQUE`/`RowIdAlias`, returning `NULL` for existing PK rows in
  session or after reopen, refusing a supported non-PK `UNIQUE` type change in WAL mode, leaving a
  stale or orphaned `sqlite_autoindex` or explicit index across reopen, or accepting a collation
  change on a PK, `UNIQUE`, or inherited explicit index without rebuilding it; any change to
  `SqliteDialect`'s `BIGINT PRIMARY KEY` autoindex, `INTEGER PRIMARY KEY` auto-rowid, or non-PK
  `UNIQUE` type-change behavior; or any legacy untagged on-disk PostgreSQL table reading `rowid`
  instead of its stored PK column, losing `INTEGER PRIMARY KEY` auto-rowid, or failing
  `PRAGMA integrity_check` on pre-existing `NULL` PKs.

Served so far (`crates/engine/pg_catalog_vtab.rs`): `pg_namespace`, `pg_type`, `pg_class`,
`pg_attribute`, `pg_partitioned_table` and `pg_inherits` (the last two empty), each scan reading
`sqlite_schema` through the connection's transaction. A name in `pg_catalog` resolves against 19's own definitions of
these (`amphora_pg_catalog::CATALOGS`), since only the catalogs bootstrap writes itself have a row of `pg_class` in 19's
data; the others have none here yet. A user
table's rows are 19's own rows for a plain heap table with the table's facts in place; not yet: its
row type (`reltype` is 0), its TOAST table (`reltoastrelid` is 0), temporary tables and user schemas.

**Against the 10x bar.** psql's describe queries and pgbench's start-up query are joins over the
catalog; served from the in-memory schema, they cost what reading memory costs.

**Falsified by.** A describe or start-up query whose rows differ from PostgreSQL 19's for the same
objects; or a table whose `pg_class.oid` changes across a rename, an ALTER, a VACUUM
or a reopen, or two live tables sharing one.

## 10. Done when: PostgreSQL's own suites pass, the drivers' suites pass, and 10x PostgreSQL at every scale

Ada's goal form: a plain requirement, when it is done, the benchmark against competitors, and where
to stop.

**Compatibility, the requirement.** A PostgreSQL 19 client can't tell Amphora from PostgreSQL 19 by
what it answers.

- **PostgreSQL's regression suite.** Upstream `pg_regress --use-existing` against Amphora, each of
  the 243 files of 19's `src/test/regress/parallel_schedule` (29 groups) compared byte for byte with
  19's expected output or one of its `_0` to `_9` variants (`pg_regress.c:1349`, `:1469`). The
  database is made as `pg_regress --no-locale` makes it, `LOCALE='C' LOCALE_PROVIDER='builtin'`
  (`pg_regress.c:2043-2047`). Reported per file, pass or fail, with the diff's size. Done when 243
  of 243 pass, and the isolation suite's 139 specs (`src/test/isolation/isolation_schedule`) pass.
  The suite assumes what a PostgreSQL server has: C functions from `regress.so` (`test_setup.sql`
  `:250-253`; 18 files load it), COPY from files on the server's disk (`:137-138`; 13 files name
  `abs_srcdir`, 15 with `abs_builddir`), an in-place tablespace (`:27-28`) and a superuser (Choices
  for Ada, decided: the four C functions written natively).
- **The drivers' own suites,** at pinned versions: libpq (PostgreSQL's `libpq_pipeline` binary,
  called directly with a conninfo and `max_protocol_version=latest`, its usage at
  `src/test/modules/libpq_pipeline/libpq_pipeline.c:2156`, its traces compared by our harness, since
  its TAP script starts a PostgreSQL of its own, `t/001_libpq_pipeline.pl:24-26`), pgjdbc,
  psycopg 3, pgx v5, node-postgres, and after them lib/pq, asyncpg and Npgsql. Done when each
  suite's pass and fail sets against Amphora equal its sets against PostgreSQL 19 on the same machine
  (CockroachDB runs the same suites with lists of expected failures, its `orm_helpers.go`; ours is
  empty: the reference is PostgreSQL itself).
- **pgbench is correct:** `pgbench -i` with its default steps `dtgvp` (`pgbench.c:163`) and with
  server-side generation `G`, then the TPC-B-like script (`pgbench.c:793-805`) in all three `-M`
  modes; done when no transaction fails at any client count and the four balances agree (accounts,
  tellers and branches each sum to history's deltas).
- **The competitors** for compatibility, as published: DoltgreSQL 39.38% of 25,080 regression tests
  (dolthub.com, 2025-07-08); pgrust "all 46,066 tests" of PostgreSQL 18.6's 231 files (its README at
  `79ad992e`), at 728 TPC-B transactions a second against PostgreSQL 18.4's 6,365 (datapace.ai);
  CockroachDB runs 189 files at `REL_16_0` with expected diffs and publishes no rate. The bar is
  pgrust's 100%, at 10x PostgreSQL's speed rather than a ninth of it.

**Performance, the requirement (Ada: "order of magnitude better Postgres performance from us at all
scales").** Amphora over PostgreSQL's protocol is about 10x PostgreSQL 19.0, on the same machine,
through the same client, at every scale.

- **Workloads:** pgbench's TPC-B-like and select-only scripts (`pgbench.c:821-824`) in `-M simple`,
  `extended` and `prepared`; a TPC-C load by BenchBase, whose transactions are client-side SQL sent
  through pgjdbc's prepared statements (its `NewOrder.java`), where HammerDB's PostgreSQL TPROC-C
  runs as server-side PL/pgSQL functions ("by default the 5 TPROC-C transactions are implemented
  using PostgreSQL functions", hammerdb.com docs ch04s09) and so would compare procedural languages,
  not servers (HammerDB joins once PL/pgSQL is in scope); TPC-H and JOB (the IMDB data of "How Good
  Are Query Optimizers, Really?") through the same driver Amphora's bench already uses against
  PostgreSQL (`bench/src/pg.rs`, the `postgres` crate); connection setup per second; and
  prepared-statement throughput (Parse once, Bind and Execute many).
- **Scales:** 1 client to 10,000 and more; data from what fits in a CPU cache to larger than the
  machine's memory (pgbench scale, TPC-H scale factor and TPC-C warehouses chosen from the machine's
  measured memory, recorded with each run).
- **Reported:** throughput and latency at p50, p99 and p99.9 per workload and scale (pgbench's
  per-transaction log, BenchBase's latency histogram), with the load average, both binaries'
  commits and the configuration beside each run (CLAUDE.md §7).
- **PostgreSQL tuned as it runs in production** (benchmark checklist question 2): memory settings
  sized to the machine, and at 1,000 clients and more both PostgreSQL alone and PostgreSQL behind
  PgBouncer in transaction pooling, the ratio taken against the faster. Durability equal: both make
  each commit durable before answering by the platform's full flush (PostgreSQL with `fsync`,
  `synchronous_commit` and `full_page_writes` on; on macOS `wal_sync_method=fsync_writethrough`,
  matching Amphora's `F_FULLFSYNC`).
- **The floors physics sets, measured and shown with every ratio:** a stub server that speaks the
  protocol and answers each message at once gives the most any server can reach through that client
  on that machine (the client's own work, the kernel and the loopback round trips); the platform's
  full-flush latency bounds one client's durable commits; the client's SCRAM key derivation (4096
  rounds of PBKDF2, done by the client) and the TLS handshake bound connection setup; the device's
  random-read latency bounds reads larger than memory. A workload whose floor already leaves less
  than 10x room says so, with the numbers, rather than hiding it.
- **Where the 10x must come from,** by workload:

| Workload | PostgreSQL's cost Amphora removes | Floor shown beside it |
|---|---|---|
| Connection setup | A forked backend per connection, warmed from cold (`arch-dev.sgml:118`) | Client SCRAM rounds, TCP and TLS handshakes |
| Select-only, simple | Parse, analysis and planning of every statement; buffer pins and visibility checks | One loopback round trip per statement; the client's CPU |
| Select-only, prepared; prepared throughput | Executor start-up per execute; snapshot taking across all backends | As above |
| TPC-B | Heap tuple versions and WAL insertion locks; row-lock waits that wake processes | One full flush per commit at one client, shared by group commit above it |
| TPC-C | The lock manager under contended district and warehouse rows | Full flush per commit group |
| TPC-H, JOB | A planner without learned weights or bushy search; tuple-at-a-time execution with few workers | Memory bandwidth; device reads past memory |
| 10,000 clients | A process and its memory per client | The kernel's per-socket work |

**Done when** every workload at every scale reaches 10x PostgreSQL 19.0 on throughput and on p50, p99
and p99.9, measured on the part either server can change: (PostgreSQL's time less the floor) over
(Amphora's time less the floor) is at least 10, with the raw ratio printed beside it.

**The diminishing-returns stop.** A workload stops when it is done, or when Amphora's time less the
floor is within the floor's own run-to-run noise (nothing is left for a server to remove), with the
numbers recorded. Ada declared nothing out of scope (Choices for Ada), so a failing regression
file is reported as failing, never removed from the count, and worked until it passes.

## 11. The order of delivery: one-hour units, each ending in its check

The first useful milestone is psql and pgbench connecting and pgbench's TPC-B-like script running
correctly. A unit that outgrows its hour splits at its check.

| Unit | What | The check that ends it |
|---|---|---|
| 1 | The wire core, sans-IO: startup at 3.0 and 3.2, NegotiateProtocolVersion (grease included), SSLRequest and GSSENCRequest answered `N`, SCRAM-SHA-256, the 15 ParameterStatus values, BackendKeyData, simple Query framing with each statement refused `0A000`, Terminate | A protocol-level test client written in the test: RFC 7677's SCRAM vectors, a 3.9999 start-up negotiated down, a wrong password refused `28P01`, a Query answered ErrorResponse then ReadyForQuery `I`; hostile input to every message parser |
| 2 | The listener shell on hyper-rt, sessions charged to the memory budget, admission shared with lane P | psql and pgbench connect, authenticate, and get `0A000` for a statement; a refused session is `53300` |
| 3 | The oracle: 19's own `raw_parser` taken out of `REL_19_0` by libpg_query's extraction, without its patches, with tree output, in a test-only crate | It refuses `SELECT $1abc` and `NOTIFY ch, $1` as 19 does, and gives a verdict for every statement of 19's regression SQL |
| 4 | The scanner: flex tables from 19's `scan.l` (11 exclusive start conditions, `yyless`), the Rust scan loop, its actions, `parser.c`'s filter | Every statement of 19's regression SQL scans to the oracle's tokens; fuzzed input never panics |
| 5 | The grammar tables from 19's `gram.y`, the Rust LR loop, every rule refusing `0A000` | Every statement of 19's regression SQL accepted or rejected as the oracle does, at the same position |
| 6 | Actions for the statements pgbench and psql send (SELECT, INSERT, UPDATE, DELETE, BEGIN, END, COPY, CREATE and DROP TABLE, TRUNCATE, VACUUM, ALTER TABLE ADD PRIMARY KEY, SET, SHOW) | Their parse trees equal the oracle's; DELETE's does (T-PG.6.3), and analysis takes a DELETE of one table with or without a WHERE or non-recursive WITH (T-PG.9.2), refusing WITH RECURSIVE, USING, and RETURNING `0A000` |
| 7 | The catalog core: the vendored `.dat` tables, `pg_namespace`, `pg_class`, `pg_attribute`, `pg_type`, OIDs, `search_path` | Built-in `pg_type` rows equal 19's; name resolution tests |
| 8 | Analysis for int4, int8, text, char(n), `"char"`, timestamp, timestamptz (and the assignment cast between them under the session's `TimeZone`), `regclass`, and their operators and casts, with SQLSTATEs | `SELECT 1` is int4; `2147483647 + 1` is `22003`; `$1::pg_catalog.regclass` resolves a table; results typed as 19 types them |
| 9 | Lowering into the planner and the keys of section 5 for those types; RowDescription and DataRow in text | TPC-B's statements on a small table give 19's rows |
| 9b | Snapshot cursors (section 2, "Portals and long reads hold no connection between fetches"): a statement's read parked between fetches on its pinned snapshot and its place, with no reader and never the writer; resume by re-seek, blocking steps spilled; serving Execute's row limit, `DECLARE`/`FETCH`, a result stopped on a slow socket, and Amphora's own reads past a request deadline | More sessions than the process has readers, each with its client stopped mid-result or its portal suspended, and another session's `SELECT` still runs; each parked read then resumes to 19's rows in 19's order on its own snapshot |
| 10 | The extended protocol and binary formats for those types | pgbench `-M extended` and `-M prepared` statement flows, and step `g`'s `PQexecParams` relkind query (`pgbench.c:868`), through the test client |
| 11 | COPY FROM STDIN with `FREEZE` (sent to servers reporting 14 or later, `pgbench.c:5050-5052`), TRUNCATE, VACUUM, `ALTER TABLE ADD PRIMARY KEY`, `CREATE TABLE ... WITH (fillfactor)`, `generate_series` in FROM | `pgbench -i` (steps `dtgvp`, and `G`) leaves the tables 19 leaves |
| 12 | The start-up query's catalog: `pg_partitioned_table`, `pg_inherits`, LATERAL, `current_schemas`, `array_position`, text[] | pgbench's partition query returns 19's row; TPC-B at one client runs with no failure and the balances agree (milestone one at one client) |
| 13 | psql's describe catalog, casts and functions (section 9's list), and PostgreSQL's regular expressions | `\dt` and `\d pgbench_accounts` print what 19 prints |
| 14 | The validation chosen per transaction, statement snapshots and the row-lock wait queue (section 8) | Two sessions updating one row: the second waits and then sees the first's value |
| 15 | EvalPlanQual recheck, deadlock refusal, `lock_timeout` | TPC-B at 32 clients: no failed transaction, balances agree (milestone one) |
| 16 | The bench harness: PostgreSQL 19 and Amphora on one machine, the stub server, the flush floor, percentiles | The first 10x table for TPC-B and select-only at 1 to 10,000 clients, floors beside each ratio |
| 17 | The regression harness: upstream `pg_regress --use-existing`, per-file results kept in `bench/records/` | The first per-file pass table for 19's 243 files |
| 18 | The A/B of section 2: session transactions on the versioned path against a writer held per session | Both arms at 1 to 10,000 sessions, clients prompt and pausing between statements: throughput, p50, p99 and p99.9 recorded, and the design kept or changed by them |

After milestone one, units follow the regression suite's failing files and the benchmark's largest
server-attributable gaps, alternating, with TLS (SCRAM-PLUS, direct TLS), CancelRequest,
LISTEN/NOTIFY and OAuth each a unit with a driver-suite check.

The OAuth unit is OAUTHBEARER as PostgreSQL 18 and later serve it (RFC 7628,
`src/backend/libpq/auth-oauth.c`; the `oauth` method, `src/include/libpq/hba.h:41`): offered in
AuthenticationSASL to a role whose login names it, the client's `auth=Bearer` token taken from its
initial response, and a client that sends no token answered with PostgreSQL's discovery error (the
issuer's `openid-configuration` and the scope) so libpq's device flow can start. PostgreSQL checks a
token through a validator module it loads (`oauth_validator_libraries`); Amphora checks it through a
validator seam of its own, with a simulator and a conformance suite (CLAUDE.md §9). Its check: libpq
19 logs in with `oauth_issuer` and `oauth_client_id` against a test issuer, and a bad, expired or
wrong-audience token is refused `28000` as PostgreSQL refuses it.

## 12. A commit's answer waits on the group-commit flush, never on a thread

**Decision.** A session on the versioned storage whose listener commits with the engine's own
`COMMIT` (`Committer::new`) commits at deferred sync: the commit is made and visible at once, its
redo buffered, and nothing on the event loop waits for the disk. What waits is the answer: before
each message the listener takes the newest commit the session's answers depend on
(`Statements::mark`), and after it asks what the answers just written depend on
(`Statements::fence`: the engine's `last_dependency_ts`, which a commit, a read past
`durable_published` and a refusal each raise). An answer that depends on a commit not yet durable is fenced
(`listener.rs`, `Fences`): every answer of its cycle (from past the last ReadyForQuery written, so
the BindComplete, rows and CommandComplete an Execute wrote before the Sync that commits them) and
every answer after it stay in the output until the commit is durable, so no answer leaves before one
asked earlier, and none acknowledges (BindComplete, CommandComplete, rows, ReadyForQuery) or refuses
on the strength of a commit that a crash could still lose. When the session has read all it was
sent (`Next::Need`, or a Flush), when its output reaches `PQ_SEND_BUFFER_SIZE`, when its client
closes its side, and before a statement waits for a row another open transaction holds
(`Next::Wait`, section 8), the listener writes what may leave and waits once, on the storage's
flusher (`Statements::poll_durable`, through `Storage::register_durable_waker`, which wakes the
flusher if it sleeps), for the first fence (`listener.rs`, `send`); one flush makes every commit of
the pipeline durable, and its answers leave in one write. A row lock is held for as long as its
holder likes while a flush already asked for ends on its own, so what was answered before a
statement that waits leaves while the holder is still open. Before a statement waits for its own
off-thread commit (`Next::WaitCommit`, the off-thread path under Scope, which ends without the
client), nothing leaves, so a burst of autocommit writes leaves in at most two writes
(docs/design/daemon.md, "One write per burst"). Durability is learned only from `poll_durable`,
never assumed: `Statements` has no default for `mark`, `fence`, `durable`, `poll_durable`,
`bind_execute` or `copy`, so a wrapper such as the daemon's `ObservedStatements` (`amphora start
--pg`) forwards each or does not compile, and the daemon holds a session's in-flight place
(`Lifecycle`) until the session is idle and no commit its answers depend on still waits on the
flush (its own, or another session's that a read here saw: `ObservedStatements::release_if_settled`
asks both `durable` and `fence`), so a graceful drain never ends while an answer waits on the flush.

**What an answer waits on.** An answer is fenced on the newest commit its snapshot may show
(`Switch::read_at`), so the snapshot a statement takes decides whether it waits. At deferred sync,
clean explicit READ COMMITTED / READ UNCOMMITTED (`Level::statement_snapshots`) transaction
openings and renewals pin `durable_published` (`Switch::needs_latest_statement_snapshot`) when the
connection has no undurable read floor (`Switch::has_undurable_read_floor`: its own unflushed
commit, a commit one of its answers already depended on, an external `OFF` commit, a reparse, a
catalog or header change, or an escrow registration past `durable_published`), so their answers
wait on no other session's flush:
- statements after the first renew via `Switch::renew` (`Clock::renew_durable` unless schema
  renewal, `txn.max_seen_ts() > durable_ts`, `SyncMode::Off` or `Async`, or an undurable read
  floor applies);
- a clean read-only first statement (`Opening::InTransaction`, `for_write == false`) begins at
  `durable_published` in `Switch::txn_locked`;
- a clean write first statement — opened by its statement savepoint (`Switch::begin_statement`, run
  before the statement's first cursor) or its direct write (`Switch::begin_direct_write_txn`) as
  `Opening::InTransactionWrite` — begins at `durable_published` in `Switch::txn_locked`.

All other deferred openings take every commit published (`Switch::needs_latest_snapshot`) and fence
on that snapshot until durable: autocommit reads (`Opening::Autocommit`, matching
`Switch::read_rowid_point_fast` and `Switch::own_snapshot`), SQLite default (`level: None`,
autocommit and explicit `BEGIN`), `REPEATABLE READ`, `SERIALIZABLE`, and a cursor or named savepoint
opening a write-capable transaction (`CursorIntent::opens_write_txn` / `Switch::push_named` as
`Opening::InTransaction`). A write that
meets a row a commit newer than its snapshot changed follows it
(`Clock::follow`, section 8), and its answer then depends on that commit; an INSERT that meets a
key such a commit inserted is undone and run again (`Switch::refused`), at the latest snapshot, and
answers `23505`. Before this opening, pgbench's `simple_update` (BEGIN, UPDATE, SELECT, INSERT, END)
at 32 clients waited about half a flush at its UPDATE (5.4–6.2 ms) and none at the SELECT and
INSERT (0.3–0.6 ms; CP25-FIX-1 live pgbench `-c 32 -M prepared -r`, 2026-12-07, macOS arm64 under
load); with it, the UPDATE waits only when it meets a row another session's unflushed commit
changed (not yet measured live). `switch.rs`
`cp25_3b_deferred_read_committed_statements_read_durable_until_they_depend` checks the renewal,
and `cp25_s3_read_committed_first_write_statement_uses_durable_snapshot_when_clean` the opening.

**Why.** PostgreSQL acknowledges a commit only once its WAL is flushed (`XLogFlush` in
`RecordTransactionCommit`, REL_19_0 src/backend/access/transam/xact.c) and lets concurrent commits
share a flush (`CommitDelay`, `XLogFlush`'s group flush). Before this, each autocommit statement and
each Sync's commit went to the off-thread pool (`Committer`) and its session stopped
(`Flow::Committing`) until its own `F_FULLFSYNC` returned, so a pipeline of 64 UPDATEs paid 64
flushes in turn: 1,758 UPDATEs/s against PostgreSQL 19.0's 3,515 on the same machine, while the
SQLite wire on the same storage, which fences the same way, answered 212,299/s (CP2 telemetry,
2026-12-06, `cp2_2026_12_06_14_48.metrics`: 91,674 samples in `__psynch_cvwait`).

**Failure.** A flush that fails (`durable_wait_error`, or the waker's registration refused) makes
every held answer a refusal `58030` (`io_error`, as a commit whose redo write the device refuses is;
`Session::refuse_held`): nothing held that acknowledges or answers on the strength of the commit
(rows, CommandComplete, CopyInResponse, an earlier refusal) leaves, while what only says a message
was read (ParseComplete, BindComplete, a description) does up to the first answer dropped in its
cycle: the refusal answers that message and nothing after it up to the Sync, as 19 ignores every
message after an ErrorResponse until Sync (`[Bind, Execute, Bind, Execute, Sync]` is answered
BindComplete, ErrorResponse, ReadyForQuery). Each ReadyForQuery held is sent after a
refusal, reporting `E` where it reported a
transaction block, and the last reports the block the session is in once the refusal has ended its
statement as any refusal does (`Statements::refuse`: an implicit block ended, an explicit one
failed), so ReadyForQuery and the executor agree; answers after the last ReadyForQuery, of extended
messages whose Sync is still to come (a Flush sent them), are refused once and the messages up to
that Sync skipped, so a client waiting on its Flush reads the ErrorResponse. When none of a
cycle's answers rested on the commit, whether a Sync ends the cycle (`[Parse, Sync]`, `[Close,
Sync]`, `[Parse, Bind, Describe, Sync]`) or a Flush sent it (a Parse and Flush), the refusal alone
answers its first message, the ParseComplete, CloseComplete or description held dropped with the
rest (`[Parse, Sync]` is answered ErrorResponse, ReadyForQuery), so no message is answered twice. A COPY FROM STDIN whose CopyInResponse was held ends with the
refusal: a Query's then answers ReadyForQuery, an Execute's skips to its Sync, and the session
leaves COPY either way (`protocol.sgml`, "COPY Operations"). So does a statement a row-lock wait
stopped when answers of its cycle were held, or when it began inside the transaction block the last
held ReadyForQuery reported: a Query's or a Sync's then answers ReadyForQuery, an Execute's or a
Flush's skips to its Sync, and the wait ends there, so its cycle is refused once and never resumed
to answer nothing; inside the block, that cycle is refused as the others are and the statement's
own refusal fails the block. That Sync is answered
ReadyForQuery alone, as 19 answers the Sync that ends `ignore_till_sync` (REL_19_0 `postgres.c:440-443`,
`:4839`, `:5054-5065`): a step begun while the session skips to Sync (a skipped message, the input
running out, the Sync that ends the skip) runs nothing, and unless it commits it waits on no commit
(`Session::fence`), so the refusal its cycle already had is not sent again. The session goes on,
and every later commit on the storage is refused `58030` too, where the SQLite wire closes its
connection after `FrameWriter::refuse_held`.

**`synchronous_commit`** (W11-PG-WRITES-10X, 2026-12-11; built). A session may have its commits
answered before they are durable, as 19 does (REL_19_0 src/backend/utils/misc/guc_parameters.dat,
`PGC_USERSET`: any role sets it). It is `on` unless set, and `on` is all the rest of this section.

| Value (and 19's other spellings) | What a commit's answer waits for on one node |
|---|---|
| `on` (`true`, `yes`, `1`), `local`, `remote_write`, `remote_apply` | the flush that makes the commit durable |
| `off` (`false`, `no`, `0`) | nothing; the flusher is asked for that flush at once |

- **Set by** SET, SET LOCAL, RESET, and the startup packet: as a parameter, or by an `options`
  switch, `-c name=value` or `--name=value`, which is how `PGOPTIONS` reaches a server
  (`Settings::at_startup`, after `process_startup_options`). RESET goes back to what the session
  started with; a rollback undoes a SET. The other settings of `settings.rs` are taken from the
  startup packet the same way; one Amphora does not have is still passed over there.
- **Which commits.** The value in force as the commit runs, so a SET LOCAL decides for its own
  transaction and no other. `Executor::change_settings` moves the connection between
  `SyncMode::Deferred` and `SyncMode::Async` (`switch.rs`) whenever the value in force changes; the
  commit path itself is the same one. A commit that drops a table always waits, as 19's does.
- **What stays.** Every commit is logged, ordered, isolated and checked as at `on`. At `Async` the
  commit raises `unflushed_external_ts` in place of `last_dependency_ts`: no answer of its session
  waits on it, and every later snapshot of every session takes it, those that would pin
  `durable_published` among them, so a client told of a commit finds it wherever it looks.
- **What a crash can undo.** The commits the flusher had yet to write: at most those made during
  the flush under way and the one before it (about 9 ms of them where a flush takes 4.3), where 19
  promises three times `wal_writer_delay` (600 ms). Records reach the disk in commit order, so what
  is left is a prefix, and none is torn. A clean stop loses none: the flusher makes what it was
  asked for durable before it ends (`DurableFlusher::run_loop`).
- **Beside sessions at `on`.** Such a session still answers nothing a crash could undo, so a read of
  its own that shows another session's commit at `off` waits for that commit's flush. 19's does not
  wait there.
- **A replicated cluster** takes the setting and shows it, and every value waits for the quorum: it
  decides whether the transaction committed at all, so there is nothing to answer before it.
- **Memory.** Redo awaiting a flush is bounded as all redo is: a commit waits for a checkpoint once
  the log, flushed or not, reaches twice the live data (`Database::checkpoint_when_due`).

Autocommit INSERTs at `off` skip the coalescer, which exists to share a flush they do not wait for.

**Flushes are not overlapped, and their writes are not moved ahead of them** (2026-12-11, Apple M5
Max). Sampling the flusher under pgbench at `on` (32 and 64 clients, scale 10) found 71–87% of its
time in `F_FULLFSYNC`, 1–3% in `pwrite`, at most 0.4% in extending the file, and 10–26% waiting for
the clients the last flush released (`Regroup`): the round trips of their next transactions. A flush's records do not exist
while the flush before it runs, because their clients are waiting for it, so there is nothing to
write early. The drive serves `F_FULLFSYNC`s in turn (two at once took 8.5 ms each, one alone 4.3),
and one takes 4.0–4.3 ms whether it follows an append, a first write to blocks set aside, or a
rewrite of written ones, buffered or not. On a drive that does serve flushes side by side this
would be worth measuring again.

**Scope.** A pool with a stand-in runner (`Committer::with_runner`, the tests that hold or fail a
commit) keeps the off-thread path, and so does the autocommit INSERT coalescer, whose commits are on
its own connection. A connection not on the versioned storage has no fence and nothing deferred.

**Evidence.** `tests/postgres_wire_1000x.rs`
`pipelined_autocommit_updates_answer_at_once_fenced_on_one_flush`: 64 pipelined autocommit UPDATEs
each answer at Sync without `Flow::Committing`, no flush runs for them, the answers are fenced on the
newest commit, and one wait makes all 64 durable in one flush. `tests/postgres_async_commit.rs`
`pipelined_updates_over_tcp_are_acknowledged_in_order_and_survive_reopen` (64 over TCP, all there
after a reopen), `a_commit_the_disk_refuses_is_refused_58030_and_never_acknowledged` (the real
storage refusing every write: each held answer refused `58030`, no CommandComplete, none of the
refused rows there after a reopen) and `an_extended_commit_the_disk_refuses_leaks_no_answer`
(Bind/Execute/Sync refused after its BindComplete, with no CommandComplete; a SELECT held behind
it and sent by Flush refused with no row and skipped to its Sync; no `T` after a refusal),
`pipelines_held_behind_a_commit_the_disk_refuses_answer_each_message_once` (two Executes before one
Sync, with and without Describes; a Parse and Flush; a pipelined Query's COPY FROM STDIN, the
session answering the next Query) and `session.rs`
`a_refusal_of_held_answers_answers_each_message_once`. `listener.rs`
`a_commit_at_sync_holds_back_the_answers_of_its_whole_cycle`, `tests/postgres_listener.rs`
`t_pg_14_3_a_write_pipelined_before_a_lock_wait_is_answered_while_the_holder_is_open` (an UPDATE
pipelined before one that waits on another session's open transaction is answered before that
transaction commits), `t_pg_14_3_a_query_waiting_for_a_lock_refused_by_an_earlier_commit_is_answered_once`,
`t_pg_14_3_an_execute_waiting_for_a_lock_refused_by_an_earlier_commit_is_answered_once` and
`t_pg_14_3_an_execute_waiting_for_a_lock_in_a_block_refused_by_an_earlier_commit_is_answered_at_its_flush`
(a statement waiting on a row lock behind a commit the disk refuses answered by one ErrorResponse
while the holder is open, a Query's with ReadyForQuery, an Execute's at its Flush and then skipped
to its Sync), and `tests/daemon_lifecycle.rs`
`an_acknowledged_pg_commit_survives_an_abrupt_kill_of_the_daemon` (`amphora start --pg`: a Query's
and a Bind/Execute/Sync's acknowledged UPDATEs there after `SIGKILL`) and
`a_pipelined_burst_is_answered_in_order_in_at_most_two_writes` (64 prepared INSERTs sent in one
write over TLS, answered in order in at most two).

`tests/pg_synchronous_commit.rs` holds `synchronous_commit` to 19: its values, hint and
transactions; startup packets; which answers wait (`a_commit_waits_by_the_value_in_force_as_it_runs`);
every session reading a commit at `off` once it is answered; a `SIGKILL` under 24 mixed sessions,
which loses no commit answered at `on` and leaves a gapless prefix of each session at `off`; and a
clean stop that loses none. `durable.rs`
`a_stop_flushes_what_was_asked_for_while_the_flusher_slept` checks that stop with no timing in it,
and `tests/postgres_replicated.rs`
`replicated_pg_a_commit_at_synchronous_commit_off_waits_for_its_quorum` the cluster.

**What would falsify it.** An acknowledgement read by a client at `on` for a commit absent after a
crash (the reopen tests); a commit at `off` missing from a later read, or from a database stopped
cleanly, or present after a crash without one its session made before it; a pipeline whose commits take one flush each (the flush count above); an
answer that leaves before one asked earlier (the in-order assertions); an answer written before a
row-lock wait that the client reads only once the lock's holder ends; or a statement waiting on a
row lock behind a commit the disk refuses that is answered twice or never (T-PG.14.3).

## 13. A prepared point SELECT answers from the engine's borrow of its row

**Decision.** A Bind of the unnamed portal followed in the same input by an Execute of all its rows
(`max_rows` not positive), with a Describe of that portal between them where the client sends one,
is one unit (`extended.rs`, `Paired`; `Session::ready` offers it whole to
`Statements::bind_execute`). Where its statement is a SELECT and its transaction hasn't failed, the
executor runs the unit's Bind exactly as alone (`Executor::bound`, `Executor::planned`,
`Executor::compiled`: the Bind's checks, its parameters, the kept analysis and the kept program), writes
BindComplete and the Describe's RowDescription, and then runs the program with
`Statement::try_stream_point_fast`: where the engine serves it as a point lookup (a rowid, or a
unique integer index, on the versioned storage), no VDBE instruction runs and each column is written
into the output from the engine's borrow of the row (`write_direct`: `int4` in range, `int8`, `bool`,
`text`, and `varchar` as text, as `int4out`/`int4send`, `int8out`/`int8send`, `boolout`/`boolsend` and
`textout`/`textsend` write them; any other column through the same conversion a row alone takes,
`Executor::column`), then `SELECT 1` or `SELECT 0`. A program the engine doesn't serve that way is
stepped as alone (`collect`): its rows, held until they are sent, are charged as a Bind alone
charges them (with a portal's own bytes where none is kept), and where the budget has no room the
unit is refused `53200` at its Bind with nothing else of it answered, as the Bind alone is
(AC-MB.1.2). No row is kept in a portal. The unnamed
portal is left as the three messages alone leave it, an exhausted portal under a charge, except
where nothing can name it before it is gone: outside a transaction block, with a Sync or another
Bind of the unnamed portal next. There the unit holds no portal and a point read takes no charge, so a pipeline
of 64 point reads reads the memory budget's limit (`Budget::room`, the host's `System::read`) at
most once, where each Bind alone read it at least once.

**Why.** CP2's profile of PostgreSQL's `select_only` at 32 clients and pipelines of 64 (Amphora
543K/s against PostgreSQL 19.0's 2.75M/s, 2026-12-06) put 212 of 540 samples (39.3%) in the
portal's charge (`Executor::define`, `Budget::take`, `Budget::room`, three system calls a Bind) and
238 (44.1%) in `portal::collect` stepping the program and boxing its row three times (engine value,
`PgValue`, bytes). The unit removes the charge from every unit, and the stepping and boxing from
every point read the engine serves (see Scope): Amdahl's bound for the two together is
1/(1 - 0.834) = 6.0x, modelled, not measured: no benchmark has run on this change.

**Scope.** A named portal, an Execute of at most some rows, a Describe of the statement, a fused
INSERT batch held, or a failed transaction run a message at a time. The engine serves the point
lookup inside a transaction as well as outside one (`Switch::read_rowid_point_in_txn` beside
`Switch::read_rowid_point_fast`, `crates/engine/storage/versioned/switch.rs`), so every unit's lookup
runs without the VDBE: units each ended by a Sync, a libpq pipeline of 64 units and one Sync, and
units inside an explicit `BEGIN`..`COMMIT`. The one program a pipeline under one Sync runs is the
`BEGIN` of the implicit transaction `start_command` begins once it has run an Execute: measured on
`609c0bc95`, 6 VDBE instructions for 64 units and one Sync and none for 64 units inside
`BEGIN`..`COMMIT` (REV-W2-4C-R2-GEMINI Case 5). A cached program's Bind still lowers the statement's
text (`lower`) to find it.

**Evidence.** `tests/postgres_wire_1000x.rs`:
`paired_point_selects_answer_from_the_row_with_no_charge_and_no_program` (64 Bind/Execute/Sync
units, text and binary: all paired, at most one budget reading, no VDBE instruction, every byte equal
to each message alone, the edge rows' hand-worked bytes),
`paired_units_with_a_describe_of_the_portal_answer_as_each_message_alone` (libpq's shape, one Sync:
64 units run no more VDBE instructions than 2),
`what_is_not_a_paired_unit_answers_as_each_message_alone` (the shapes run alone, a block's portal a
later Describe and Execute name, a failed block's `25P02`), and
`a_paired_read_is_fenced_as_a_read_alone_and_follows_the_schema` (sessions at deferred sync: the
row another session's undurable commit changed, and a miss, each fenced on that commit as a read
alone is, section 12; a schema change).

**What would falsify it.** A byte a paired unit answers that the same messages alone don't (the
differential tests); a budget reading or a VDBE instruction per unit of a pipeline of point reads
each ended by a Sync; or a paired read's answer leaving before the commit it read is durable.

## 14. Unified zero-alloc `WireTemplate`, inline `FormatSpec`, zero-byte direct engine txn controls, and `Budget::lease`

**Decision.** Extended-protocol execution shares one unified zero-alloc hot path across `SELECT`,
DML (`UPDATE`, `INSERT`, `DELETE`), and plain transaction-control (`BEGIN`, `START TRANSACTION`,
`COMMIT`, `ROLLBACK`):

1. **Inline `FormatSpec` (`extended.rs`).** Replaces heap-allocated `Formats(Vec<i16>)` with an
   inline enum (`AllText`, `AllBinary`, `MixedBits { given: u8, bits: u64 }`, `Single(i16)`, and
   `PerCol(Box<[i16]>)` only past `u64::BITS` mixed columns or multi-code custom lists), validating
   `count * 2 <= remaining` wire bytes before any `Vec::with_capacity` allocation and charging
   `FormatSpec::heap_bytes()` on `Portal` (released in `Portal::fail()`), giving zero per-`Bind`
   heap allocation on common queries while preserving wire count validation (`08P01`) and exact
   column codes (`22023`, `RowDescription`).
2. **Pre-compiled `WireResultMeta` + `WireTemplatePlan` (`portal.rs`).** Once per schema generation
   (`Connection::schema_generation`), `Analyzed` caches:
   - `WireResultMeta`: immutable pre-encoded `RowDescription` wire frames for `AllText` and
     `AllBinary` (copied straight to `out` on `Describe` with zero re-encoding, falling back cleanly
     for mixed/custom formats; invalidated immediately on DDL / schema-generation advance).
   - `WireTemplatePlan`: a fail-closed, structurally verified engine SQL string and `ParamBinding`
     map (`DirectWire`, `Const`, `CurrentTimestamp`, `CurrentTimestampLocal`), rejecting CTEs
     (`with_clause` / `table.oid == 0`), FROM-subqueries (`table.outputs`), `generate_series`, set
     operations (`op != 0`), row locking, dynamic SQL, volatile functions, `CASE`/`COALESCE`/
     sublinks (`__pg_*`), `LIMIT` referencing parameters or timestamps, any function over a
     parameter-bearing expression (including `bpchar` and `varchar(n)` coercions), any non-leaf
     parameter-bearing expression lacking a runtime node (`Var`/`Agg`, tracking `has_runtime`
     bottom-up as the exact dual of `Exprs::constant()` so compound constant expressions like
     `(1 + 9) < $1`, `(1 + 9) / $1`, `abs(-10) < $1`, and `ARRAY[500, (0 + 1) * $1]` can never be
     constant-folded under bind-slot identification markers), and unsupported `CURRENT_TIMESTAMP`
     wrappers. Strict-`NULL` safety (`null_safe`) propagates bottom-up across the topologically
     ordered `query.exprs` arena and clears whenever `SelectStmt::having_clause.is_some()` or
     `query.tables.len() > 1` (multi-table `JOIN` / `LEFT JOIN` / `UPDATE ... FROM` / `DELETE ... USING` /
     `INSERT ... SELECT`) so direct, nested, `HAVING`, and multi-table `JOIN` cross-clause
     parameter-bearing expressions (e.g. `(10 / denom) + (amt + $1)`, `((amt + $1) IS NOT NULL)` in
     `AND`, `abs(amt + $1)`, `WHERE (10 / denom) = 1 ... HAVING amt = $1`, and `INNER`/`LEFT JOIN`
     `where_empty`/`on_empty`/`null_extended_tables` short-circuits) fall back to
     `lower_without_fields` when a wire parameter is `NULL` while single-table OLTP queries and
     non-`NULL` `HAVING`/`JOIN` executions stay templated with `lowers = 0`. `CURRENT_TIMESTAMP` binds raw UTC `began` (`CurrentTimestamp`) strictly for
     `TIMESTAMPTZ` targets and converts via `datetime::to_timestamp(began, &self.time_zone)`
     (`CurrentTimestampLocal`) strictly for `TIMESTAMP` targets (preserving zero-alloc templating
     for `pgbench_history.mtime` with exact DST behavior across all IANA per-session `TimeZone`
     configurations; if runtime `SET TIME ZONE` / `SET search_path` is added later, `Prepared::analyzed`
     must invalidate on timezone/search-path changes or reject `session_dependent` folded constants).
     For direct scalar wire types (`int4`, `int8`, `bool`, `text`, `varchar`), `Bind` decodes wire
     bytes into a reusable per-executor `stored_scratch` buffer, binds directly onto the cached
     engine `Statement`, and clears `stored_scratch` via an RAII guard on every exit path (normal,
     fallback, and error) while shrinking empty capacity on idle, doing **0** `lower_without_fields`
     calls, **0** SQL `String` allocations, **0** `Vec<Option<Value>>` allocations, **0**
     `"'...'".to_owned()` allocations, and **0** `format!` command-tag allocations
     (`wire::complete_count` + 5-byte pre-framed constants).
   - `Statements::bind_execute` unifies `PairedKind::{Select, Dml, Txn}` onto one paired execution
     seam while preserving `FusedBatch`/`Coalescer` pipelining for `Bind+Execute` `INSERT`s without
     `Describe`, closing statement savepoints on retry-materialization errors, dropping stack
     `portal_charge` before retry-portal allocation, and carrying `Undone` across multi-hop row-lock
     waits (`Ran::Waits` -> `RowTaken(Some)` -> `restore_undone_portal`) without dropping the unnamed
     portal or raising `55000`/`34000`.
3. **Zero-SQL-parse, zero-byte engine transaction controls (`crates/engine/connection.rs`,
   `execute.rs`, `coalesce.rs`).** Every production `conn.execute("BEGIN" / "COMMIT" / "ROLLBACK")`
   call on session, commit-worker, and coalescer paths calls `Connection::begin_deferred_txn()`,
   `Connection::commit_txn()`, and `Connection::rollback_txn()` directly with **0 SQL parses**,
   **0 per-connection cached `Statement` bytes** (`0 B` in `Use::Caches` per idle connection and
   `0 B` in `Coalescer::WaveScratch`), and zero heap allocations on clean `Versioned` transactions,
   delegating cleanly to `Connection::prepare_translated_stmt` for WAL/MVCC/CDC-commit-record/DDL/
   vtab/attached/temp edge cases while preserving 100% of PostgreSQL 19 `25P02`, `READ ONLY`,
   `PendingAck`, `ReadyForQuery` (`'I'`/`'T'`/`'E'`), and off-thread `Committer` semantics.
4. **Per-connection `Budget::lease` (`execute.rs`, `portal.rs`, `session.rs`, `listener.rs`,
   `AC-MB.1.2`).** Session charges (`Prepared`, `Analyzed`, `Portal` including
   `FormatSpec::heap_bytes`, `FusedBatch`, `LockedRows`, `DeferredBarrier`, collected rows) draw
   from one per-executor `Rc<Lease>` (`Use::Sessions`), eliminating steady-state global atomic and
   `Readings::read()` traffic across pipelines and explicit transaction blocks while enforcing
   deterministic `53200` refusals and returning all spare leased bytes on idle (`Parse`, `Close`,
   `end()`, `refused()`, `SimpleQuery` / `lock_rows` completion, `Flush`, `Sync` outside explicit
   transaction blocks, `COMMIT`/`ROLLBACK` after dropping the portal charge, `CoalesceSync` after
   dropping `row_portal`/`batch`, `finish_deferred_barrier` after dropping `_held`, and
   `listener::park()` via `Session::park()`) and drop so idle RSS stays `< 25.0 MiB` and
   `Budget::try_take` is never starved by idle sessions.

**Evidence.** `tests/postgres_wire_1000x.rs`:
`w4_b2a_wire_template_format_spec_parity_and_ddl_invalidation`,
`w4_b2a_budget_lease_zero_steady_readings_deterministic_53200_and_zero_leaks`,
`w4_b2a_txn_controls_state_transitions_and_read_only_semantics`,
`w4_b2a_tpcb_non_pipelined_and_pipelined_conservation_and_crash_reopen`,
`w4_b2a_cte_subquery_dst_nested_null_and_boundary_hardening`,
`w4_b2a_lease_release_scratch_cleanup_and_multihop_lock_wait_resume`,
`w4_b2a_tight_budget_evicts_txn_controls_so_wave2_bulk_insert_runs`, and
`w4_b2a_r2_const_param_fold_having_null_zero_byte_txn_and_spare_release`,
`w4_b2a_r3_join_strict_null_and_nonnull_templating`, and
`w4_b2a_r3_commit_txn_refusal_fence_changes_and_read_lock_parity`, plus
`extended::tests::format_spec_parses_inline_without_heap_and_preserves_wire_counts`.

**What would falsify it.** A non-zero per-`Bind` lowering or `RowDescription` re-encode count on
steady-state `SELECT`/DML/TPC-B or non-`NULL` `HAVING`/`JOIN`; a CTE or compound constant-parameter (`(1 + 9) < $1`,
`ARRAY[500, (0 + 1) * $1]`) fold or `LIMIT $1` bypass; a DST timestamp drift across IANA per-session
`TimeZone` settings; a `varchar(n)` `22001`, nested strict-`NULL` `22012`, cross-clause `HAVING`
strict-`NULL` `22012`, or multi-table `JOIN` strict-`NULL` `22012` divergence; stale `RowDescription`
table OIDs after DDL; non-zero `Use::Caches` bytes pinned by idle transaction controls or `>0`
per-connection txn-control statement compilations; missing `T-T1.3.1` durability-fence refusal
tracking or `changes()` drift on direct `commit_txn`/`begin_deferred_txn`/`rollback_txn` failures; unbounded `Readings::read()` per message inside a transaction or pipeline; retained
`stored_scratch` payload bytes after `Bind`; multi-hop lock-wait `55000`/`34000` errors; or stuck
`Lease::spare` bytes after `COMMIT+Flush`, `CoalesceSync`, `DeferredBarrier`, `SimpleQuery`,
`refused()`, `Close`, idle `Sync`, `park()`, or drop.

## 15. Per-session buffered point-`SELECT` AMAC batching, complete-buffered `TxnPlan` fusion, and `WHERE pk = ANY($1)` AMAC execution

**Decision.** Three unified buffered-execution optimizations build directly on section 14's
`WireTemplatePlan` and `Paired` seam without adding any new `Statements` trait method (so both
standalone `amphora postgres` and daemon `amphora start --pg`'s `ObservedStatements` execute the
exact same path):

1. **Per-session buffered point-`SELECT` AMAC pipeline batching (`extended.rs`, `session.rs`,
   `portal.rs`, `execute.rs`).** `Session::ready` attaches the remaining already-buffered bytes
   (`PipelineTail { rest, extra_consumed }`) onto `Paired` without changing `Statements::bind_execute`.
   When a clean autocommit session (`Block::None`, `conn.get_auto_commit()`) holds `>= 2`
   consecutive buffered `Paired` units for the same prepared single-key integer `DirectPlan::PointSelect`
   statement (`max_rows <= 0`, `INT4` or `INT8` `$1`, verified via
   `Statement::is_point_select_batch_eligible()`), `Executor::try_bind_paired_select_amac_batch`
   executes the entire run inside ONE per-session lock-free `ReadBurstGuard` +
   `Statement::try_stream_point_batch_fast_in_burst` AMAC wave:
   - Handles both per-operation `Sync` (`[Bind, [Desc], Exec, Sync]` × N) and libpq pipeline mode
     (`[Bind, [Desc], Exec]` × N `[+ Sync]`), streaming `BindComplete`, pre-encoded
     `RowDescription`, `DataRow` (text/binary/NULL), `SELECT 1`/`SELECT 0`, and `ReadyForQuery('I')`
     directly into `out` with zero VDBE steps and zero `begin_deferred_txn`/`commit_txn` calls.
   - Strictly releases `ReadBurstGuard` via `burst.finish()` before returning (never shared across
     connections or held across RTTs), preserving SSI validation, concurrent-writer linearizability,
     and `PendingAck` durability fencing (`Switch::begin_read_burst` calls `read_at_on(snap.start)`,
     so `Executor::fence` holds all batch replies behind any undurable snapshot).
   - Stops cleanly before any differing statement, `Flush`, `Execute(max_rows > 0)`, named portal,
     `NULL` key, or malformed parameter so the next step runs the single-operation path and enforces
     exact PG 19 error-to-`Sync` skip semantics. Under `REPEATABLE READ` / `SERIALIZABLE`, an
     unsynced prefix without a trailing `Sync` declines autocommit batching so any subsequent write
     before `Sync` shares the transaction snapshot and SSI read-set.
   - Charges batch scratch (`SelectBatchScratch`) persistently against the session's `Budget::lease`
     for exact allocated capacity plus `FormatSpec` heap bytes (zero picked batch-size constants),
     charging strictly before growth and shrinking empty scratch on OOM or idle
     (`release_idle_lease` / `park` / `retire` / explicit-transaction `Sync`) before releasing the
     charge.

2. **Complete-buffered multi-statement `TxnPlan` fusion (`portal.rs`, `execute.rs`).** When a clean
   session (`Block::None`) receives a `Paired` `BEGIN` / `START TRANSACTION`,
   `Executor::try_bind_paired_txn_plan` looks ahead strictly inside `PipelineTail::rest` (never
   waiting for a future network RTT — 100% safe for non-pipelined `pgbench` waiting per
   `ReadyForQuery` at `pgbench.c:3918`). Only when a complete `BEGIN; <Paired Select/Dml...>; COMMIT;`
   sequence is already buffered does it fuse the transaction into ONE direct engine transaction
   (`begin_deferred_txn` -> per-step zero-parse `WireTemplate` / `DirectPlan` execution without
   per-step `Portal` churn -> `commit_txn`) with ONE durability fence at `COMMIT`:
   - Under `READ COMMITTED`, refreshes the statement snapshot (`take_snapshot` / `renew_snapshot`)
     before every inner step so concurrent commits landing before step `i` are observed identically
     to serial execution, hoisting `take_snapshot` to step 0 only under `REPEATABLE READ` and
     `SERIALIZABLE`. Refreshes `schema_generation_now()` unconditionally before every inner step
     (a lock-free `has_no_open_transaction_state()` early return once an engine transaction is
     open) so concurrent DDL (`DROP TABLE` / `ALTER TABLE`) landing after a table-less step 0 such
     as `SELECT 1` revalidates cached analyses and returns PG 19 `42P01` rather than stale-plan
     `XX000`.
   - Preserves `CURRENT_TIMESTAMP` (`ParamBinding::CurrentTimestamp` / `CurrentTimestampLocal`),
     exact `BindComplete` / `RowDescription` / `NoData` / `DataRow` / `CommandComplete` /
     `ReadyForQuery` wire sequences, statement savepoints (`open_statement` / `close_statement`)
     with `Opening::InTransactionWrite` and `RowTaken`/EPQ retries, row-lock `Flow::Waiting`
     suspension and resume, off-thread `Flow::Committing` handoff, and mid-transaction rollback into
     `Block::Failed` (`25P02`) with exact skip-to-`Sync`.
   - Preserves `FusedBatch` bulk-`INSERT` pipelining by declining non-described fused-`INSERT` steps.

3. **`WHERE pk = ANY($1)` AMAC point-batch execution (`portal.rs`, `crates/engine/statement.rs`).**
   `Analyzed` caches an `AnyPointPlan` once per schema generation for single-table
   `SELECT <cols> FROM <t> WHERE <pk> = ANY($1)` over `int4[]` (`1007`) or `int8[]` (`1016`)
   without `ORDER BY`/`LIMIT`/`DISTINCT`/`GROUP BY`/`HAVING`/locking, rewriting the 1-element
   lowered predicate `IN (?1)` into `= ?1` and verifying `Statement::is_point_select_batch_eligible()`
   so non-PK / non-unique columns fail closed to `lower_without_fields`:
   - Decodes text and binary 1D integer arrays directly into `Executor::any_keys_scratch` after
     verifying wire-length bounds (`count * 4 <= rest.len()`) before any allocation (falling back
     cleanly with `0` bytes allocated to PG 19 `input`/`binary::receive` for truncated, malformed,
     multi-dimensional, or quoted payloads so `08P01`/`22P03`/`22P02` match PG 19 identically),
     charges scratch capacity persistently to `Budget::lease` (`53200` on OOM with `0` leaked or
     uncharged bytes), enforces running row-byte budget on non-paired collection, ignores `NULL`
     elements, sorts and deduplicates keys for exact PG 19 set semantics (`NULL` array, `{}`, and
     `{NULL}` return `0` rows; duplicate keys return each matching row once), and executes ONE AMAC
     batch via `try_stream_point_batch_fast_in_burst` (autocommit) or `try_stream_point_batch_fast`
     (in-transaction and non-paired portals) with `0` per-bind `lower()` calls.

**Evidence.** `tests/postgres_wire_1000x.rs`:
`w4_b2b_pipelined_point_select_amac_batch_parity_linearizability_and_budget`,
`w4_b2b_tpcb_txn_plan_fusion_concurrency_abort_25p02_and_crash_reopen`,
`w4_b2b_where_pk_any_array_amac_batch_semantics_and_oracle_parity`,
`w4_b2b_r2_rc_txnplan_ddl_hostile_any_and_scratch_budget`, and
`w4_b2b_r2_rr_serializable_txnplan_tableless_step0_ddl_and_catalog_sync`.

**What would falsify it.** A non-pipelined `BEGIN` stalling for a future RTT; an AMAC read batch
reading stale data across RTTs after a concurrent commit or leaking an undurable snapshot ahead of
its durability fence; a `READ COMMITTED` `TxnPlan` missing concurrent commits or mid-transaction
DDL before an inner step; a truncated huge-`length` binary `ANY($1)` payload allocating before
wire-length validation or returning `53200` instead of `08P01`; a `WHERE pk = ANY($1)` query
returning duplicate rows for `{1, 1}`, returning rows on `NULL`/`{}`/`{NULL}`, dropping rows on a
non-PK column, or invoking `lower_without_fields` on warm binds; a mid-`TxnPlan` error failing to
roll back earlier writes, skipping `25P02`, or diverging from PG 19's skip-to-`Sync` wire sequence;
or any uncharged or retained scratch or `Lease` bytes on idle, explicit-txn `Sync`, or `53200`
refusal.

## 16. Direct typed `pg_bridge` engine IR (zero SQL-string round-trip, lane W4-B4b)

**The decision.** Analyzed PostgreSQL 19 queries (`amphora_pg_analysis::Query`) lower directly into
typed Engine AST (`amphora_engine_parser::ast::Stmt`) and prepare directly on `Connection` without
formatting SQL text or invoking `amphora_engine_parser::Parser`.

```mermaid
flowchart LR
  PG["PG 19 Query (amphora-pg-analysis)"] --> IR["lower::ir::lower_ir[_without_fields] / any_point_select_ir (iterative IrBuilder)"]
  IR --> AST["pg_bridge::ir_stmt_to_ast (iterative AstConverter + MAX_EXPR_DEPTH)"]
  AST --> PREP["Connection::prepare_pg_ast[_shared] (PreparedProgram::bridged_ast + compile_cmd)"]
  PREP --> EXEC["DirectPlan / WireTemplate / AnyPointPlan / TxnPlan / VDBE"]
  PREP -. "PlanSource::Bridged (reprepare / choose_plan / BackgroundSearch)" .-> AST
```

1. **Typed lowering IR (`crates/pg-analysis/src/lower.rs`, `pub mod ir`) and iterative AST bridge
   (`crates/engine/translate/pg_bridge.rs`).**
   - `lower_ir`, `lower_ir_without_fields`, and `any_point_select_ir` reuse `lower.rs`'s planner
     (`plan_statement`, lifted aggregate rewrite, CTE pull-up/materialization, `SELECT ... FOR
     UPDATE` row-lock lowering, strict left-to-right `?1..=?N` bind ordering) through flat heap
     stacks (`IrBuilder`, zero runtime recursion) to emit typed `IrStmt` / `IrExpr` trees directly.
     `IrExpr` and `IrSelect` implement strictly iterative `Drop` and `PartialEq` (`CLAUDE.md §11`,
     including `IrTableRef::Subquery` on the explicit drop stack) and omit derived recursive
     `Clone`, so deep trees never recurse on the call stack.
   - `pg_bridge::ir_stmt_to_ast` (`AstConverter`, zero runtime recursion) lowers `IrStmt` directly
     into `ast::Stmt` using exact unquoted `Name::exact(...)` identifiers (preserving `excluded` in
     `ON CONFLICT` and avoiding double-quoted string fallback), escaped string literals matching
     `sanitize_string`, `Unary(Negative, Numeric)` matching `DirectPlan` recognition,
     `LIMIT -1 OFFSET N` whenever `IrSelect::offset` is present without `IrSelect::limit` (checking
     depth against `MAX_EXPR_DEPTH` for the synthesized `-1` wrapper), and fail-closed rejection of
     compound `union_all` limbs carrying `WITH`, nested `UNION ALL`, `ORDER BY`, `LIMIT`, or
     `OFFSET`.
   - **Bounded expression depth (`MAX_EXPR_DEPTH = 100`):** Both `pg_bridge::ir_stmt_to_ast` and
     `Connection::prepare_pg_ast_shared` (`check_ast_expr_depth`) enforce
     `amphora_engine_parser::MAX_EXPR_DEPTH` iteratively across all DML/SELECT AST shapes
     (including `SelectTable::Sub`, `FunctionTail::over_clause`, `OneSelect::Select::window_clause`,
     `FrameBound::{Preceding,Following}`, and `Expr::Cast::type_name::size`), fail closed with
     `LimboError::ParseError` on unsupported non-DML `ast::Stmt` variants, and dismantle rejected
     owned trees iteratively before dropping so untrusted callers never overflow the call stack.
     Both `Executor::lower_direct` and `execute.rs::engine()` map depth-exceeded `ParseError` to
     SQLSTATE `54000` (`program_limit_exceeded`).
   - **Eliminated `pg_proc_*` opacity barriers with 100% PG 19 semantic fidelity:**
     - Native Engine comparison operators (`=`, `<>`, `<`, `<=`, `>`, `>=`) emit directly for all
       non-`bpchar` exact-order PG types (`int4`, `int8`, `bool`, `text`, `varchar`, `oid`,
       `regclass`, `name`, `timestamp`, `timestamptz`; `"char"` OID 18 stays `pg_proc_*`)
       regardless of operand shape (including `HAVING count(*) > $1`, `sum(x) >= 10`, `a + b = 10`,
       `COALESCE(...) = ...`, and subquery comparisons), exposing clean predicates to the
       optimizer, index seek, `DirectPlan`, `copy_patch`, and columnar pushdown.
       `crates/engine/translate/expr/binary.rs` gates SQLite's `operands_beside_subquery`
       NULL short-circuit on `resolver.dialect.name() != "postgres"`, preserving PG 19 strict
       left-to-right evaluation (`21000` / `22012`) on comparisons and `||` beside `NULL`.
     - `bpchar` comparisons emit native operators only when both operands are stripped (`plain`),
       retaining `pg_proc_*` (`bpchar*`) whenever unstripped padding could affect equality or
       ordering; `expand_scalar_array_op` / `scalar_array_op` wrap unconstrained `bpchar` CTE
       columns in `pg_proc_401` (`rtrim1`) when `needs_plain && !plain(left)`.
     - Zero-cost storage-identity casts (`int48`, `oidtoi8`, `name_text`, `int4up`, `int8up`)
       unwrap directly and `textcat` lowers to native `||`.
     - Checked PG 19 arithmetic (`int4pl`/`int4mi`/`int4mul`/`int4div`/`int4mod`/`int4um`,
       `int8*`), `bpchar` length/padding checks, and special functions remain exact `pg_proc_<oid>`
       call nodes directly inside `ast::Expr::FunctionCall` (already recognized by `DirectPlan` and
       `copy_patch` JIT stencils), preserving bit-identical `22003` overflow, `22012`
       division-by-zero, `22001` truncation, and `21000` cardinality errors.

2. **Program-owned `BridgedAst`, DDL validation, and budget accounting (`crates/engine/vdbe/mod.rs`,
   `crates/engine/connection.rs`, `crates/engine/statement.rs`, `crates/engine/background_search.rs`).**
   - `Connection::prepare_pg_ast`, `Connection::prepare_pg_ast_shared`, and
     `Connection::prepare_pg_query` compile directly via `compile_cmd` with identical
     `PrepareOptions::fast_search` and `hand_off_exact_search()` semantics as `prepare_with_parser`,
     recording `pg_bridge_hits()` (and `pg_bridge_fallbacks()` if any statement falls back to
     `lower()`).
   - Each bridged `PreparedProgram` directly owns `bridged_ast: Option<Arc<BridgedAst>>` (holding
     the shared `Arc<ast::Stmt>`, exhaustive iterative `stmt_heap_bytes` including
     `Vec::capacity()` backing buffers, windows, casts, `USING`, and `TableStar`,
     `compiled_schema_fingerprint`, and `compiled_non_main_fingerprint`). There is no
     connection-global AST map and no synthetic SQL key in `parse_sql`: raw SQL with leading NUL
     bytes goes strictly through `Dialect::parse` and fails with `LexerError`.
   - `PreparedProgram::heap_bytes()` includes `bridged_ast.heap_bytes` directly into
     `Statement::memory_footprint_bytes()` -> `Use::Sessions` `Budget` (`AC-MB.1.2`), `portal.rs`
     deduplicates shared `Arc<ast::Stmt>` accounting between `Analyzed` and `Compiled`, and
     dropping the `Statement` / `PreparedProgram` frees the `Arc<BridgedAst>` deterministically
     with zero residual entries. `execute.rs::engine()` maps `LimboError::OutOfMemory` to SQLSTATE
     `53200` and `LimboError::SchemaUpdated` to `40001`.
   - `Statement::reprepare()`, `Statement::choose_plan()`, `compile_cmd` schema retry, and
     `BackgroundSearch` pass a typed `PlanSource::{Sql, Bridged}`. Zero-parse recompile
     unconditionally validates both the connection's `TEMP`/attached schema fingerprint
     (`non_main_ddl_fingerprint`) and the lazily cached canonical `Schema::ddl_fingerprint()`
     (an `OnceLock<u128>` initialized at prepare time so unchanged `Arc<Schema>` snapshots check
     it via a single atomic load with zero allocations, covering all tables, column
     `ty_params`/defaults/checks/collations/generated/flags, foreign keys, unique sets, PK
     layouts, indexes and `where_clause`/column expressions/index-method identity/states, views,
     triggers, sequences, and `type_registry`, excluding only `sqlite_stat1` and
     `__turso_internal_column_stats`). Removing any `schema_version` short-circuit closes
     `ROLLBACK` ABA and same-cookie `Versioned` generation swaps; any user/catalog DDL,
     `CREATE TEMP TABLE`, or `ATTACH DATABASE` fails closed with `LimboError::SchemaUpdated` so
     PG callers re-analyze against `pg_catalog`.

3. **Zero-SQL-round-trip wire execution (`crates/amphora/src/postgres/{execute.rs,portal.rs}`).**
   - Simple Query (`Executor::statement`, `SELECT ... FOR UPDATE`), `WireTemplatePlan` (probing
     typed `IrStmt` equality directly after verifying `pg_ir_to_ast`), `AnyPointPlan`
     (`any_point_select_ir` without string suffix editing), `FusedInsertPlan`, non-templated
     `Bind`, and `TxnPlan` all carry `StmtSource::Bridged` (`Arc<ast::Stmt>` shared directly with
     `PreparedProgram::bridged_ast` via `prepare_pg_ast_shared`, with exact `Budget::lease`
     accounting via `Connection::pg_stmt_heap_bytes`). `Executor::lower_direct` propagates
     `MAX_EXPR_DEPTH` `ParseError` directly as `54000` and falls back to `StmtSource::Sql` only on
     unsupported bridge conversions or `u32` bind-count overflow.

**Evidence.**
- `crates/pg-analysis/src/lower.rs`:
  `w4_b4b_lower_ir_eliminates_comparison_barriers_and_preserves_checked_ops` (plus all existing
  `amphora-pg-analysis` tests).
- `crates/amphora/tests/pg_olap_joins.rs`:
  `w4_b4b_pg_bridge_zero_sql_roundtrip_and_pg19_parity`,
  `w4_b4b_pg_bridge_direct_plan_wire_template_txn_plan_and_reprepare` (with non-vacuous assertions
  on `lowerings() == 0`, `txn_plan_commits() > 0`, `amac_any_batches() > 0`,
  `amac_select_batches() > 0`, and `stmt_status(Reprepare) > 0`),
  `w4_b4b_pg_bridge_hardening_regressions` (covering `MAX_EXPR_DEPTH` rejection without stack
  overflow, subquery-beside-`NULL` `21000`/`22012`, unconstrained `bpchar` CTE `ANY`/`ALL`,
  `OFFSET` without `LIMIT`, `"\0pg_bridge:1"` non-spoofing, reader `cache_size=200` 3,000-row
  `INSERT` + `Close` zero leak + `Use::Sessions` budget refund, and DDL `SchemaUpdated`
  invalidation on `Statement::reprepare`),
  `w4_b4b_pg_bridge_r2_ddl_temp_depth_and_drop_regressions` (covering `char`/`varchar` typmod,
  FK/DEFAULT/CHECK/COLLATE, `TEMP`/`ATTACH`, WAL partial-index `WHERE` invalidation, window/cast
  depth & heap accounting, and iterative `IrSelect::drop`/`PartialEq`), and
  `w4_b4b_pg_bridge_r3_aba_and_non_dml_dismantle_regressions` (covering `ROLLBACK` + DDL +
  `ANALYZE` same-`schema_version` ABA rejection across WAL and Versioned storage, and exhaustive
  non-DML `ast::Stmt` iterative dismantling at depth 50,000 on a 2 MiB thread stack).
- Full regression suites: `pg_olap_joins`, `postgres_wire_1000x`, `amphora --lib postgres::`,
  `amphora-engine --test direct_plan_oltp`, and `sqlite_wire_versioned`.

**What would falsify it.** Any bridged OLTP, OLAP, Join, `WireTemplate`, `AnyPointPlan`, `TxnPlan`,
or post-`ANALYZE` `reprepare()` statement incrementing `sql_parse_calls()` or `pg_bridge_fallbacks()`;
any `DirectPlan` regression on bridged `WHERE aid = $1` or `UPDATE ... SET abalance = abalance + $1
WHERE aid = $2`; any deep expression tree (`> MAX_EXPR_DEPTH`) overflowing the call stack; any
silent overflow (`22003`), division-by-zero (`22012`), cardinality (`21000`), 3VL `NULL`, `bpchar`
padding, `OFFSET`-without-`LIMIT`, or `ON CONFLICT` divergence from PostgreSQL 19; any synthetic
NUL-prefixed SQL string bypassing `Dialect::parse`; or any bridged statement recompiling a stale
catalog-baked AST across DDL instead of returning `LimboError::SchemaUpdated`.

## Decision (`RAFT-V7-S2B`, Blueprint V7 §S2b): Replicated PostgreSQL 19 on the unified `Versioned` Raft engine (2026-12-09; built)

### What was wrong

Previously, `<data_dir>/postgres.db` ran node-local only, so `Daemon::start` refused `ClusterMode::Replicated` + `pg_listen: Some(_)` with `DaemonStartError::ReplicatedPostgresUnsupported`.

### The decision

- **Unified `Versioned` Raft `Machine` in PostgreSQL 19 dialect (`db.rs`, `replication.rs`, `database/replicated.rs`):**
  - `Machine::open_with_dialect(..., MachineDialect::Postgres)` runs a dedicated PG Raft group (`<data_dir>/postgres.db` + `<data_dir>/postgres-raft.log`, started via `database::replicated::start_postgres` / `PgRuntime::open_replicated`).
  - `ReplicatedPostgresDialect` wraps `PostgresDialect` (`name() == "postgres"`), keeping internal `__amphora_*` Raft metadata tables out of `pg_class`/`pg_attribute` with zero `pg_next_oid` consumption (widening non-PK `INTEGER` columns on internal tables to `BIGINT` for 64-bit timestamps/indices) and giving hidden rowids from the node's own share (`RowidShare`): those whose remainder by the number of members is the node's rank among them, in the configuration its replica applied, past both the table's largest and the last it gave. So the members of one configuration never give the same rowid, whatever their `u64` node IDs. Two configurations don't meet either: the change between them is a log entry that no write prepared before it is rebased past (`readsets::Wrote::Opaque`). A rowid past the largest there is is refused (`DatabaseFull`).
  - Multi-group peer wire demux (`serve.rs`, `daemon.rs`) adds append-only `PG_RECORDS = b'P'` and `PG_CONTROL = b'G'` connection kinds authenticated via `HMAC(secret, nonce || kind)`, with outbound peer relays sharing learned `OutgoingBound` fairly across all active routes (`MemoryBudget`-bounded, independent `peer_disconnected` snapshot cancellation).
  - `DaemonStartError::ReplicatedPostgresUnsupported` is removed; CLI `amphora start --peers ...` keeps `--pg` disabled by default unless `--pg <addr>` is passed.
  - `postgres.db`'s group opens in the member's write class, the same as `state.db`'s: persisted by default, or `--durability replicated --fates NODE=FATE,... [--spanning N]`, checked before any file is opened (W36A; replication.md, "The class from `amphora start`").
- **Leader & follower PG writes through Raft quorum (`postgres/{execute.rs,portal.rs,copy.rs,runtime.rs,listener.rs}`):**
  - Standalone PG 19 hot paths (`self.replica.is_none()`) remain untouched (`Committer`, `Coalescer`, `FusedBatch`, `WireTemplate`, `AnyPointPlan`, `TxnPlan`, `DurableFence`).
  - In replicated mode (`Database::from_replicated`), every session opens with `set_versioned_deferred_sync(true)` (durability comes from Raft quorum, never local redo fsyncs; `mark()/fence()/durable()/poll_durable()` settle immediately).
  - Simple Query, Extended Query (`Parse`/`Bind`/`Describe`/`Execute`/`Flush`/`Sync`), explicit `BEGIN..COMMIT` / `ROLLBACK` / `25P02`, and `COPY FROM STDIN` execute mutations inside `ActiveTx::Speculative` aligned to `PublishedReadPoint`, extract a resolved `.v2` delta via `conn.finish_speculative()` + `Db::append_missing_made_tree_orders`, and commit asynchronously via Waker-driven `ReplicaHandle::propose_pg_prepared_async` (leader local + OCC/Escrow rebase; follower forwarded via `MsgPropose` + leader rebase) BEFORE acknowledging (`CommandComplete` / `ReadyForQuery`). Implicit single-query and extended-cycle output stays deferred (charged to `Use::Sessions`, refused `53200` on OOM) until Raft quorum succeeds. From an implicit transaction's first write on, every reply is held, `ParseComplete`, `BindComplete`, `RowDescription` and `NoData` with the rows and tags, and they leave in the order they were made by one place (`Executor::in_order`): a pipeline is answered on a replica byte for byte as on a standalone server. `Flush` (`H`) never drains uncommitted implicit write replies before `Sync`, so a client that waits for an answer to a `Flush` sent behind a write waits for its own `Sync`; an extended `BEGIN` transitioning to `Block::Explicit`, and the `CopyInResponse` of a COPY, send what is held at once. A refused statement's `ErrorResponse` follows the replies of the statements before it, as 19 sends them, and the transaction keeps nothing. A commit refused at a Simple Query's end answers with the error alone (`40001` on conflict/serialization, `08007` `transaction_resolution_unknown` per `vendor/postgres/src/backend/utils/errcodes.txt:110` on `Refusal::UnknownOutcome` so class-40 retry clients never double-apply). User SQL referencing reserved `__amphora_*` names is rejected at the PG parser boundary with SQLSTATE `42939` (`reserved_name`, `errcodes.txt:350`).
- **Aborted-DDL `spent_pg_next_oid` quorum durability:**
  - `Machine::apply` handles unconditional monotonic `PG_OID_FLOOR_MAGIC` (`b"amphora.pg_oid.v1\0"`) entries (treated as `Wrote::Empty` by `rebase_writes` so concurrent DML never conflicts) and preserves `HeaderDelta::BIT_PG_NEXT_OID` even on `on_base`-conflicted PG deltas.
  - Whenever an aborted PG DDL (`ROLLBACK`, statement/parse/protocol/commit-verdict/lock-timeout error entering `25P02`, `COPY` failure, or drop) consumes `pg_next_oid` above both its starting OID and committed `storage.header_metadata().pg_next_oid`, `Executor` commits `ReplicaHandle::advance_pg_next_oid_async(spent)` to Raft quorum BEFORE emitting `ROLLBACK` `CommandComplete` or `ErrorResponse`, eliminating OID reuse across immediate leader kill & election.
- **Wait-free `ReadIndex` MVCC reads, isolation levels, & catalog/portal invalidation:**
  - Under `READ COMMITTED`, every statement (autocommit, inside `Block::Explicit` without an open write overlay, and each extended `Parse`/`Bind`/`Describe`/`Execute` including after `Flush`) acquires a fresh non-blocking linearizable `ReadIndex` (`ReplicaHandle::read_index_async`) and executes read-only `SELECT`s wait-free via `conn.with_read_only_snap_at(rp.mvcc_ts, ...)` (safely reloading `PublishedReadPoint` across concurrent snapshot generation swaps).
  - What a `READ COMMITTED` commit is checked for is what 19 checks outside a statement's snapshot, never a statement's reads: two writes of one row; two writes of one unique key, compared by the index's columns on the leader (`claims_a_taken_key`), since an index entry ends in its row's rowid and two rows' entries differ as bytes (NULL keys are distinct); and the foreign-key probes (`LogicalReadSet::of_constraints`), a child's of its parent's key and a deleted parent's of its children. A transaction that changed the catalog is checked for everything it read at any level, as a standalone one is (`Executor::change_schema`): an index built beside a write would lack its row.
  - A `READ COMMITTED` block that has written reads a new snapshot for each statement too (`Executor::renew_capture`). Its `ReadIndex` comes first, then the open capture is frozen and the next one opens on what is applied now, with the block's own writes over it. The delta carries each snapshot's log index with the rows first written under it (`readsets::Step`), so the leader checks each row since the statement that wrote it, and a row another session changed before the block wrote it is no conflict. A delta of one snapshot has no steps and its bytes are unchanged. A block that changed the catalog keeps its snapshot from there on.
  - A refused `READ COMMITTED` transaction that the server began itself, one Simple Query or one Execute and its `Sync`, is run again (`Executor::try_again`): its replies are still held, so the client sees one answer. 19 waits there for the session that holds the row and judges the version it left. Each try follows another session's commit and starts with a `ReadIndex`, a quorum round trip, so none spins. No try begins once the group's operation deadline (`--deadline-ms`) has passed since the first refusal: the answer is then `40001`. What it meets when it runs again is answered as any statement's is, `23505` for a key another session has since committed.
  - What differs from 19 at `READ COMMITTED`: rows are locked on no other node, so a `BEGIN` block whose written or locked row another session changed first is refused `40001` at COMMIT, where 19 would have made that session wait. So are a pipeline of several statements and a COPY, which can't be run again.
  - Under `REPEATABLE READ` and `SERIALIZABLE`, the first statement in a transaction block opens `ActiveTx::Speculative` pinned at its `ReadIndex` `AppliedReadPoint` so every subsequent `SELECT` and write shares one exact snapshot and records its read keys/ranges in `SpeculativeReadSet` (skipping Raft proposal when read-only at `COMMIT`, and enforcing SSI write-skew conflict `40001` via Raft OCC validation).
  - `Machine::advance_with`, `Machine::apply_installed_state`, `apply_seed`, and `Actor::publish_status` sync `ReplicatedPostgresDialect.next_oid`, refresh `Database.schema`, and bump atomic `catalog_epoch`; `Executor::sync_replicated_catalog` invalidates `Catalog::answers`, `Prepared::{analyzed, compiled}` (`WireTemplatePlan`, `AnyPointPlan`, `BridgedAst`), `coalesce_cache`, and idle `portals` on any `catalog_epoch` or `storage_gen` change.
  - The session's connection adopts the change through `maybe_reparse_schema`, which refreshes its `Switch` to the current storage generation before reparsing. A forced rescan is not used here: without that refresh, its own `sqlite_schema` scan would answer `SchemaUpdated`. While a speculative write overlay (`replicated_spec`) is open, `sync_replicated_catalog` returns before it reads `catalog_epoch` or `storage_gen`. The open transaction keeps the schema it began with, and the invalidation runs at the first sync after the overlay ends: `succeed_commit`, or the next Simple Query or Extended Query message.
  - A prepared `SELECT *` whose result type changed under it answers `0A000` (`cached plan must not change result type`, `portal.rs`), as PostgreSQL 19's `RevalidateCachedQuery` does. A prepared statement whose result type is unchanged re-plans onto the new table OID and root page.

### Evidence

- `crates/amphora/tests/postgres_replicated.rs` (`--release`, real 3-node cluster tests covering leader + follower simple/extended/explicit-txn/`25P02`/`COPY FROM STDIN`, wait-free `ReadIndex` linearizability, catalog/prepared/portal invalidation across DDL + streaming snapshot `install()` + leader failover, aborted-DDL `spent_pg_next_oid` across immediate leader kill on both `ROLLBACK` and `25P02` error paths, SCRAM-SHA-256 role auth + `28P01` denial across leader & followers, and mid-workload leader crash with 0 loss / 0 duplicates). The DDL invalidation step drops and recreates the table with a third column (`DROP TABLE` + `CREATE TABLE` + `ALTER TABLE ... ADD PRIMARY KEY`), so the OID, the columns and the root page all change. `ALTER TABLE ... ADD COLUMN` isn't lowered yet: `pg-analysis`'s `add_constraint` takes only `ADD [CONSTRAINT] PRIMARY KEY | FOREIGN KEY`. On the stale prepared statements, the test asserts `0A000` for `SELECT *` and the recreated table's rows for `SELECT id, a`. Its killed nodes restart on their own ports with no bind retry.
- The same file holds `READ COMMITTED` to 19's answers with sessions on all three nodes at once: `replicated_pg_read_committed_statements_on_every_node_are_never_refused` (distinct inserts, keyed updates beside inserts, one shared row counted exactly, write skew still `40001` at `SERIALIZABLE`), `replicated_pg_a_refused_autocommit_execute_runs_again_whole` (the extended protocol, and one key raced by three nodes: one wins, two are refused `23505`), `replicated_pg_constraints_hold_between_nodes_at_read_committed` (a text unique key, foreign keys in both commit orders, an index built beside a write, `FOR UPDATE`), `replicated_pg_read_committed_block_reads_later_commits_after_its_own_write`, and `replicated_pg_pipelined_replies_keep_the_order_of_their_requests` (the exact message order, errors included).
- Unit tests: `rowid_shares_of_one_configuration_never_meet` (member IDs up to `u64::MAX`), `two_rows_under_one_unique_key_conflict_whatever_was_read`, `each_step_of_a_delta_conflicts_only_past_its_own_snapshot`, and `a_peer_with_another_secret_is_refused_and_the_log_says_why`.
- `crates/amphora/tests/daemon_lifecycle.rs::replicated_mode_supports_pg_listener_and_cli_peers_defaults_pg_off`.

## Decision (`PG-BIG-10B`): `Send` PostgreSQL `Session` & `Executor` (Zero `unsafe`) + Idle Migration Gate (2026-12-11; built)

### What was wrong

`Session` and `Executor` could not move between runtime shards when adaptive socket placement contracts or expands the active shard set because `Statements` and `Open` lacked `+ Send` and `Executor`/`portal.rs` held `!Send` `Rc<...>` wrappers (`Rc<Prepared>`, `Rc<Lease>`, `Rc<RefCell<...>>` scratch buffers, `Rc<Query>`/`Rc<WireTemplatePlan>`/`Rc<AnyPointPlan>`/`Rc<WireResultMeta>`/`Rc<FusedInsertPlan>`). A naive `s/Rc/Arc/g` was impossible without adding locks (because `Prepared`, `AnyPointPlan`, and `Lease` contain `Cell`/`RefCell`, which are `Send` but `!Sync`) and would have introduced atomic refcount traffic on every warm `Bind`/`Execute`.

### The decision

- **Single-owner `Send` arena and linear lease ownership (`postgres/{session.rs,execute.rs,portal.rs}`):**
  - `Statements: Send`, `Open: FnOnce(&Startup) -> Result<Box<dyn Statements>, PgError> + Send`, and `Executor.clock: Box<dyn Fn() -> i64 + Send>`.
  - All prepared statements live in a single-owner slab `PreparedStore` indexed by generation-checked `PreparedId` handles (`pins: Cell<u32>` tracks persistent owners only: `named`/`unnamed` tables, open `Portal`s, `FusedBatch`, `PendingFusedReplay`, and suspended `Stopped` waits — zero refcount traffic during warm stack execution).
  - `Analyzed` stores `Query`, `WireTemplatePlan`, and `AnyPointPlan` inline and is borrowed via `AnalyzedBorrow<'a>` (`Ref<'a, Analyzed>`), eliminating hot-path `Rc`/`Arc` clones on warm `Bind + Execute`. Immutable cross-owner metadata (`WireResultMeta`, `Columns = Arc<[Field]>`, `FusedInsertPlan`, `Prepared::tree: Arc<Tree>`) uses `Arc` only at `Parse`/slow-path boundaries.
  - `Executor` owns `Option<Lease>` directly (using `Lease::active_shard()` from `crates/amphora/src/memory.rs` for cross-shard credit migration) and tracks per-object charges with linear `#[must_use]` `HeldBytes`, stack RAII `ScopedLease<'a>`, and `ScratchCharge`/`ScopedScratch<'a>` with strict drop-before-refund ordering (`AC-MB.1.2`). All four per-session scratch buffers are inline `RefCell<...>` guarded by zero-allocation RAII guards.
  - Zero `unsafe`, zero new hot-path locks, and zero added heap allocations or atomic bumps on warm `Bind`/`Execute`.
  - In `listener.rs` and `daemon.rs`, duplicate `auth_done: Option<Rc<Cell<bool>>>` state is replaced by `Session::is_ready()`.
- **Explicit idle-migration gate (`Session::can_migrate(&self) -> bool`, `Statements::can_migrate(&self) -> bool`, `ObservedStatements::can_migrate(&self) -> bool`):**
  - Returns `true` **only** when `Phase::Ready { skip_to_sync: false, activity: Activity::Idle, .. }` (exhaustive match on `Phase` and `Activity`), `Executor::block == Block::None`, `conn.get_auto_commit()`, `portals.is_empty()`, `fused.is_none()`, `committing.is_none()`, `copying.is_none()`, `stopped.is_none()`, `wait_refused.is_none()`, no replicated speculative capture / read-point / deferred-out / lone-execute state is active, no daemon query observation is active (`started.is_none() && active_token.is_none()`), and no durable commit fence remains unsettled (`(mark.ts == 0 || mark <= durable) && fence(mark).is_none()`).
  - `listener.rs`'s `drive_pg_session` also sees an empty inbox (no unread or partial frame bytes) and outbox (no unsent reply bytes or pending wire fences) and a finished authentication before it moves a socket and its `Session` to another shard (docs/design/daemon.md section 1).

### Evidence

- Compile-time `Send` proofs (`assert_send::<Session>()`, `assert_send::<Executor>()`) in `crates/amphora/src/postgres/{session.rs,execute.rs}` and `crates/amphora/tests/pg_send_migration.rs`.
- `crates/amphora/src/postgres/session.rs::tests::can_migrate_is_true_only_when_ready_idle_and_settled`.
- `crates/amphora/tests/pg_send_migration.rs` (`session_and_executor_are_compile_time_send`, `can_migrate_gates_and_cross_thread_handoff_preserve_prepared_statements_and_budget`, `cross_thread_handoff_reuses_cached_templates_with_zero_reanalysis_or_relowering`, `unsettled_durable_fence_blocks_migration_until_settled_and_oom_migrates_cleanly`).

### What would falsify it

Any `!Send` regression on `Session` or `Executor`; any `unsafe` block or hot-path mutex/atomic refcount bump on warm `Bind`/`Execute`; `can_migrate()` returning `true` while authenticating, in an explicit/implicit/failed transaction, in `COPY IN`, holding a portal/fused batch/lock wait/off-thread commit/`skip_to_sync`, or waiting on an unsettled durable fence; any re-analysis/re-lowering/re-compile of an already-prepared statement after cross-thread migration; or any non-zero `Budget::held(Use::Sessions)` after dropping a migrated session.

## Decision (`W12C-SELECT-300NS`): Sub-300 ns Unified Prepared Point-`SELECT` Path (2026-12-11; built)

### What was wrong

Wave 12A (`19585a45`) proved a sharp client-sleep phase-transition cliff at `~400 ns` server work per prepared point `SELECT` (`SELECT abalance FROM pgbench_accounts WHERE aid = $1`) on unmodified stock `libpq`/`pgbench` over Unix sockets: `libpq` spends `~300–600 ns` between `send(Bind+Describe+Execute+Sync)` and calling `select()`, so `~600–700 ns` of server work forces the kernel to deschedule the client thread (`+4,000 ns` wakeup tax per query). Sampling `19585a45` under `--pg-shm 1:1` and bare UDS `c=1` decomposed that `~600–700 ns` across five avoidable walls:

1. Per-query `out` `Vec<u8>` `malloc(56)` + `realloc(112)` + `free` in `listener.rs` (`park()` dropped `out` on every query while `EXTENDED_SINGLE_ROW_MIN_BYTES = 56` omitted `RowDescription`), plus per-query `stored_scratch` `malloc`/`shrink_to_fit` in `portal.rs`/`execute.rs`.
2. Three `Session::step` iterations per single query (`Bind+Describe+Execute`, then `Sync` -> `commit_block` -> `end_returning_oid`, then empty-inbox `Need(5)`), plus `std::mem::replace` copying 136-byte `Phase::Ready { startup, .. }` out and back on every step.
3. Per-query `(self.clock)()` (`clock_gettime`/`gettimeofday`/`mach_absolute_time`), `Connection::renew_snapshot()` (`Switch::renew` mutex lock with no open transaction), `Statement::reset()` (`ProgramState::reset`) after `try_stream_point_fast`, and 5 `binary::text` + `from_utf8` scans across `Bind`/`Describe`/`Execute`/integer parameter parsing.
4. Copying the entire 100-byte leaf row payload into `Statement::fast_point_row` and parsing it through `ValueIterator` for single-column integer outputs.
5. Acquiring and returning `SHARD_RECV_BUF` from TLS on every `socket.look()` spin iteration in `listener.rs`.

### The decision

Collapse all five walls on **one unified cross-OS path** (macOS arm64, Linux amd64/arm64, Windows amd64/arm64) with zero new optimization toggles, zero arbitrary constants, and zero `unsafe`:

- **Shard-pooled `PQ_SEND_BUFFER_SIZE` output buffer + single-iteration flush (`listener.rs`):** Symmetric `SHARD_SEND_BUF` alongside `SHARD_RECV_BUF` (sized to PG 19's `PQ_SEND_BUFFER_SIZE = 8192`, returned on `park()` so idle connections hold 0 heap bytes, `AC-MB.1.2`); skip the dummy empty-inbox `Session::step(&[])` and redundant `Fences::answered` re-parse when flushing a clean unfenced reply immediately; hoist `SHARD_RECV_BUF` once outside `socket.look()` and return it before `readable().await`.
- **In-place `Phase::Ready` & canonical `Paired::read` (`session.rs`, `extended.rs`):** Store `startup: Option<Box<Startup>>` on `Session` so `Phase::Ready` is stepped in-place without moving `Startup`; match canonical PG v3 `Describe`/`Execute`/`Sync` byte slices inline (`read_after_bind` with cold general fallback) and expose `Paired::sync_len` plus `PreparedStore::lookup_cached` (1-entry bounded MRU cache).
- **Fused single-shot point-`SELECT` & pipelined DML burst batching (`portal.rs`, `execute.rs`, `wire.rs`):** Precompute `SingleIntSelectSpec` on `Analyzed` and prefix `wire::BIND_COMPLETE` onto `WireResultMeta::bind_and_row_desc_text`; in `Executor::try_bind_paired_select_single_fast`, handle both synced autocommit (`SingleFastMode::SyncedFromIdle`) and unsynced `READ COMMITTED` pipeline frames (`SingleFastMode::ReadCommittedPipeline`, opening `Block::Started` and retaining the completed unnamed SELECT `Portal` when `!portal_ends`), parse `$1` directly from raw ASCII/binary wire bytes (`parse_wire_int4_text`/`parse_wire_int8_text`), borrow `prepared.compiled` in-place, run `Statement::try_stream_point_key_fast(key, ...)` without `bind_at`/`Statement::reset`/`renew_snapshot`/`stored_scratch`, write single-column text integer/NULL `DataRow` + `COMPLETE_SELECT_1` (plus `RFQ` iff `with_sync`), and cache monotonic `durable_known` in `Executor::fence`. Any NULL/overflow/malformed input, concurrent DDL (`schema_generation_now()`), non-`READ COMMITTED` unsynced transaction, or VDBE fallback delegates seamlessly to the exact PG 19 general path. For consecutive buffered same-statement `PairedKind::Dml` frames (`>= 2`), `try_bind_paired_dml_batch` streams directly over `PipelineTail::rest` in O(1) memory under explicit `DmlBatchMode::{UnsyncedPipeline, PerOpSyncAutocommit}` (bypassing `has_fused && !describe` so `INSERT` pipelines still hit `FusedBatch`/`Coalescer`), checking out the compiled `Statement` once, binding direct wire parameters into `Statement::bind_at`, executing via 16-byte register-passed `StepOutcome`/`step_dml`, and preserving per-op `READ COMMITTED` snapshot renewal, savepoints, EPQ, lock-wait/`40P01` resume, Mode A `Flow::Refused` skip-to-`Sync`, and Mode B `ErrorResponse + ReadyForQuery('I') + Flow::Done`.
- **Zero-copy single-int record decode (`crates/engine/translate/direct.rs`, `crates/engine/statement.rs`):** `read_record_col_int_fast` and `PointSelectPlan::try_extract_single_int` decode single-column integer/NULL outputs (and `UniqueIntIndex` affine key verification) directly from the leaf payload inside `stream_point_fast` without copying the full row into `fast_point_row` or instantiating `ValueIterator`, preserving escrow overrides, `NULL`, non-int/varint fallbacks, `CancelRequest`, and `query_timeout`.

### Evidence

- Paired alternating A/B (5 rounds × 2 s, M5 Max, `19585a45` vs HEAD, load ~10–22):
  - Bare stock `pgbench` UDS `c=1`: `170,871 -> 219,216 QPS` (`x1.283` median pair; server `Session::ready` `~567 ns -> ~135 ns`, server instructions `-27%`).
  - Bare stock `pgbench` UDS `c=32` (16 procs): `594,341 -> 636,284 QPS` (`x1.029`; user CPU `-42%`).
  - Bare stock `pgbench` TCP `c=4`: `159,254 -> 175,150 QPS` (`x1.099`; user CPU `-32%`).
  - `--pg-shm 1:1`: `1,008,902 -> 1,457,071 QPS` (`x1.422` `[1.403..1.444]`; server `987 -> 686 ns`, instructions `15,053 -> 8,400`, `-44.2%`).
  - `--pg-shm 32:1`: `5,330,136 -> 8,299,071 QPS` (`x1.501` `[1.477..1.672]`; server `1,126 -> 730 ns`, instructions `-41.5%`).
  - `--pg-shm 32:64`: `18,096,124 -> 18,229,120 QPS` (`x1.027`; instructions `-16.6%`).
  - Fresh Idle RSS: `22.61 MiB` (`< 25.0 MiB`); post-load RSS: `70.64 -> 67.52 MiB`.
- Regression test: `crates/amphora/tests/postgres_wire_1000x.rs::w12c_single_shot_point_select_mvcc_ddl_edge_values_escrow_timeout_and_sqlstates`.

### What would falsify it

Any wire byte differing from standalone message-by-message execution; any stale read after concurrent `UPDATE`/`DELETE`/DDL/escrow mutation; any broken `REPEATABLE READ`/`SERIALIZABLE` snapshot isolation, `CancelRequest` (`57014`), `query_timeout`, or `Bind`/`Execute` SQLSTATE (`22P02`, `22003`, `22021`, `08P01`, `26000`, `0A000`); or any non-zero idle send-buffer retention (`AC-MB.1.2`).

## Decision (`W15A-PG-EVENT-C1-C4`): Pure Event-Driven Pipelined Durable Writes, Per-Session Prepared-Statement Plan Deduplication, Lock-Free `column_tree_mask`, & Event-Driven Placement Audit (2026-12-11; built)

### What was wrong

1. **Card 1 (`listener.rs`):** Whenever accumulated replies reached `PQ_SEND_BUFFER_SIZE` (`8192` bytes, ~49 `pgbench -N` replies) — or whenever the session reached `Next::Need` with pending durability fences — `serve_pg_session` called `send(...).await`, which blocked on the earliest durability fence (`F_FULLFSYNC`) and stopped reading incoming pipelined frames from the client socket. On `pipe128` (`synchronous_commit=on`), this capped `c=1` at `~42.2` commits/flush instead of `>= 120`, and at `c=32 -j 8` stalled `pgbench` clients inside `send()`, collapsing durable throughput to `~36k` TPS.
2. **Deep-pipeline prepared-statement RSS (`portal.rs`):** Deep pipelining workloads that prepare hundreds of identically-shaped named statements per session (`pipe128`: `640` named statements × `32` sessions = `20,480` statements) allocated a separate `Prepared` / `Tree` / `Analyzed` / `Compiled` (`Box<Statement>` -> `VersionedCursor` -> `Descender` -> `FastInnerCache`) per name, spiking server RSS to `1.54–3.3 GiB`.
3. **Card 4 (`version.rs`, `durable.rs`):** `Database::has_columns: AtomicBool` was database-wide. Once any small catalog or benchmark table (such as 10-row `pgbench_branches` after repeated `SELECT count(*)`) auto-rented a column copy (`keep_columns`), `fast_eligible` in `Database::commit_once` forced every write transaction on unrelated non-columnar tables (`pgbench_accounts`, `pgbench_history`) off the lock-free parallel publish path and onto `commit_logged_in_place` -> `Clock::lock_publish_exclusive` (`ShardedGate::write`), accounting for `69%` of `swtch_pri` yields in `simple_update` profiles.
4. **Event-driven active-shard fan-in audit (`listener.rs:518-545`, `vendor/hyper-raft/crates/hyper-rt/src/tcp/serve.rs:763-990`):** `SocketPlacement::record_request` receives server-only latency (`now_ns - ready_ns - waited_ns`), which increases when fewer sleeping shards pack more ready sockets per `kevent` wakeup even though aggregate throughput increases (`692.6k` vs `539k` QPS at `-j 4`). Passing client inter-arrival time from `listener.rs` alone is unsound because `hyper-rt`'s `Seat::answer` computes `spent_ns.wrapping_mul(spent_ns)` in `u64` (overflowing past `4.29 s` on idle/think-time connections) without a picked cap; the proper pure event-driven fix belongs in `hyper-rt`'s `Pace::close` (judging `Climb` by aggregate block throughput `block_wall_ns / block.requests`).

### The decision

All changes are **100% pure event-driven** (zero busy-polling, zero timers, zero picked constants, zero new optimization toggles, zero `unsafe` in `crates/amphora/src/**`):

- **Card 1 — Non-blocking fenced pipeline draining + event-driven dual wake (`crates/amphora/src/postgres/listener.rs`):**
  - When `out.len() >= PQ_SEND_BUFFER_SIZE`, flush any **unfenced / already-durable prefix** immediately via `send_ready()` so pure reads and durable prefixes never wait behind later writes.
  - While remaining bytes in `out` are fenced on an in-flight durability flush, **keep reading and executing** incoming pipelined frames, charging `out`'s excess capacity above `PQ_SEND_BUFFER_SIZE` to `Use::Sessions` (`charge_out` / `out_budget_bytes` / `release_oversized_out`, `AC-MB.1.1`/`AC-MB.1.2`). Fall back to blocking `send().await` only if the memory budget refuses further `out` growth.
  - On `Next::Need` with pending fences, drain non-blocking `try_read` first, then park in `wait_readable_or_durable()` — a pure event-driven `poll_fn` that wakes on **either** durability fence completion (`session.poll_durable(ts, cx)`, checked first) **or** OS socket readability (`TcpStream::readable` / `LocalStream::readable` / `AsyncTlsStream` `stream.readable` / `ShmStream::read`), emitting zero bytes of any fenced reply before its commit `ts` is durable.
- **Per-session prepared-statement plan deduplication (`crates/amphora/src/postgres/portal.rs`):**
  - Deduplicate canonical `(sql, requested_types, schema_generation)` entries inside `PreparedStore::by_spec` (FNV-1a hash + exact equality check), sharing one pinned `Prepared` / `Tree` / `Analyzed` / `Compiled` slot across identical named statements within a session while preserving per-name `42P05` collisions, `Close` semantics, schema invalidation, and `Use::Sessions` accounting (`NamedPrepared { id, held }`). Drop retained `Tree` for `What::Empty | What::Txn(_)`.
- **Card 4 — Lock-free per-tree `column_tree_mask` (`crates/engine/storage/versioned/{version.rs,durable.rs}`):**
  - Replace database-wide `has_columns: AtomicBool` with a conservative `column_tree_mask: AtomicU64` (`column_tree_bit(tree)`: exact bit `0..63` for `tree < 63`, overflow sentinel bit `63` for `tree >= 63`, zero false negatives), updated under `gate.write()` + `columns.write()`. `commit_once` keeps writes to non-columnar tables on the lock-free parallel publish path while routing any transaction touching a columnar (or `>= 63` overflow-set) tree through column-feed delivery.

### Evidence

- Paired A/B smoke (`scale=10`, 1 round, UDS, `libiotrace.dylib` `F_FULLFSYNC` telemetry, baseline `68f28fec` vs `cc/w15a-pg-event-c1-c4` `78b67775`, `/Users/adalundhe/.astack/amphora/logging/metrics/w15a_pg_event_c1_c4_2026_12_11/ab_results.json`):
  - `pipe128:uds:1:1:on` (durable): `7,457 -> 18,385 TPS` (**`2.47×`**), `42.2 -> 129.3` commits/flush (**`3.06×`**, beats `>= 120` target), RSS `259.2 -> 191.2 MiB`.
  - `pipe128:uds:32:8:on` (durable): `35,977 -> 166,410 TPS` (**`4.63×`**, beats `>= 140,000` target), `194.3 -> 776.7` commits/flush (**`4.00×`**), RSS **`1,544.1 -> 244.4 MiB`** (**`-84.2%` / `-1,300 MiB`**).
  - Fresh Idle RSS: `22.84 -> 22.88 MiB` (`< 25.0 MiB`).
  - Post-`pipe128` `sel:uds:32:4:on` RSS: `1,634.7 -> 245.4 MiB` (`-85.0%`).
- Deterministic tests:
  - `postgres::listener::tests::card1_pipeline_tests::{fenced_pipeline_past_send_buffer_keeps_reading_and_emits_zero_bytes_until_durable, fenced_pipeline_under_tight_budget_waits_for_flush_instead_of_oom, fenced_pipeline_past_send_buffer_flushes_unfenced_prefix_and_refuses_on_flush_error}`.
  - `postgres_wire_1000x::w15a_deep_pipeline_640_prepared_statements_share_plan_compile_and_keep_lean_budget`.
  - `storage::versioned::durable::tests::w15a_card4_column_tree_mask_keeps_unrelated_tables_lock_free_and_preserves_high_tree_feeds`.

### What would falsify it

Any byte of a fenced reply written to the socket before its commit `ts` is durable; unbounded `out` growth past `Use::Sessions` budget (`AC-MB.1.1`); any timer or busy-poll added to `wait_readable_or_durable`; stale plan reuse across DDL or mismatched parameter types; or any missed column-feed update for a columnar tree (including `tree_id >= 63`).

## Decision (`W15B-PG-166K-AND-IDLE-GAP`): Inline 64-Bit `RequestedTypes` Mask, Cross-Session Plan-Sharing Audit, & Unpipelined Idle-Drive Flush Gap Root Cause (2026-12-11; built + audited)

### What was wrong

1. **4-byte `Prepared::requested_types` overcharge (`portal.rs`):** Per-session prepared-statement deduplication (`5ca1393f`) stored `Prepared::requested_types: Box<[u32]>` alongside `Analyzed::params` to distinguish typed vs untyped `Parse` requests with the same SQL. On a 1-parameter typed statement (`INT4`), that extra `Box<[u32]>` added 4 bytes to `Prepared::bytes`, causing `postgres_wire_1000x::a_kept_analysis_is_charged_with_its_statement_53200` (`13288` vs `13292`) to fail.
2. **Unpipelined `simple_update c=32` `0.71–1.71 ms` idle-drive gap (`RESEARCH.md` vs PG 19's `0.104 ms`):** Sampling live `simple_update` (UDS and TCP) and `pipe128` (`synchronous_commit=on`) with `sample` + `libiotrace.dylib` separated the true physical mechanism from false leads:
   - **Single-wave vs two-wave physics (`Regroup`):** PostgreSQL 19 splits 32 unpipelined clients into two alternating waves of `~16` clients (`15.7` commits/flush, `8.71 ms` latency, `3,673` UDS / `3,480` TCP TPS), so wave B arrives during wave A's flush (`0.104 ms` idle-drive gap). Amphora's `Regroup` holds to coalesce all 32 clients into one wave (`31.5–32.0` commits/flush, `5.0–5.9 ms` latency, `6.0–7.0k` UDS / `5.4–5.9k` TCP TPS — nearly `2×` PG 19). Removing `Regroup` would drop Amphora toward PG 19's two-wave throughput.
   - **UDS vs TCP gap decomposition:** On UDS `c=32`, the `~0.71 ms` gap is `0.42 ms` transaction execution + `0.24 ms` `hold_for_returning` client arrival spread + `0.07 ms` `wake_ready` across 11 shards. On TCP `c=32`, the `~1.61 ms` gap is dominated by `1.26 ms` transaction execution + `0.15 ms` `wake_ready` across **17** active `hyper-rt` shards contending on macOS `fd_lock` (`0.57` total server cores spread across 17 threads because `SocketPlacement` in `vendor/hyper-raft/crates/hyper-rt/src/tcp/serve.rs` judges `Climb` on per-request latency rather than aggregate throughput).
   - **Pre-allocated circular redo ring (`redo_ring.rs`) audit:** As already measured on Apple M5 Max APFS (§12 above and `docs/design/engine.md`), `F_FULLFSYNC` takes `4.0–4.3 ms` identically for append, pre-allocated first write, and in-place rewrite (`pwrite` is `7–14 µs`, file extension `< 0.4%`, `Redo::cut` runs `ftruncate(0)` off `lane.ends`), so redo file growth is not the macOS idle-drive gap cause.
   - **`Switch::renew` lock wall on `pipe128` (`version.rs`, `switch.rs`):** Sampling `pipe128:uds:32:8:on` exposed `Executor::take_snapshot -> Switch::renew -> Clock::renew -> seal_if_dirty() -> ShardedGate::write()` consuming **`1,804 / 8,593` (`21.0%`)** of all server CPU (`1,553` exclusive write-lock samples). A lock-free `Clock::renew_at_visible` patch (plus deterministic `w4_b1a` barrier fix and `listener.rs` non-TLS short-read `try_read` skip) was prototyped and saved at `/Users/adalundhe/.astack/amphora/logging/metrics/w15b_pg_166k_idlegap_2026_12_11/w15b_renew_at_visible.patch` after wind-down prevented a second full release recompile gate.
3. **Cross-session prepared-statement plan sharing audit (`portal.rs`):** Per-session dedup (`5ca1393f`) already reduces 32 sessions × 640 statements (`20,480`) to `96` compiled statements (`~10 MiB` of `244.4 MiB` total server RSS; `~234 MiB` is scale-10 DB pages and 18 shards). `Compiled` owns a mutable `Box<Statement>` (`VersionedCursor` / `Descender` / `FastInnerCache`) that cannot be shared concurrently across sessions without locking; sharing only immutable `Tree`/`Analyzed` would save `< 1 MiB` while introducing cross-session `Arc` refcount churn and complex `AC-MB.1.1` `Use::Sessions` accounting. Kept per-session dedup without bolting on cross-session sharing.

### The decision

- **Inline `RequestedTypes` (`crates/amphora/src/postgres/portal.rs`, commit `81a07c825`):** Replace `Prepared::requested_types: Box<[u32]>` with `enum RequestedTypes { Inline { len: u8, given_mask: u64 }, Boxed(Box<[u32]>) }`. For up to 64 parameters whose requested OIDs are either `0` (unspecified) or identical to the resolved `Analyzed::params[i]`, store only `len` and a 64-bit `given_mask` inline (0 extra heap bytes), falling back to `Box<[u32]>` only for `> 64` parameters or differing OIDs (e.g., `UNKNOWN` `705`).
- **Mid-pipeline `request_durable` kick rejected:** Calling `kick_durable_flusher_through` at `out.len() >= PQ_SEND_BUFFER_SIZE` split single-client `pipe128:uds:1:1:on` mid-burst (`129.3 -> 64.8` commits/flush, `18.4k -> 5.98k` TPS) and regressed `su:tcp:32:8:on` coalescing (`31.7 -> 29.0` commits/flush); reverted cleanly.

### Evidence

- `postgres::portal::tests::requested_types_inline_mask_distinguishes_all_shapes_and_boxes_overflow` — PASS.
- `cargo test --locked --release -p amphora --test postgres_wire_1000x` — **40/40 PASS** on `81a07c825` (including exact 0-byte delta on `a_kept_analysis_is_charged_with_its_statement_53200`).
- Raw `sample` profiles, paired harness `bench_ab.py`, and saved `Clock::renew_at_visible` patch under `/Users/adalundhe/.astack/amphora/logging/metrics/w15b_pg_166k_idlegap_2026_12_11/`.

### What would falsify it

Any typed vs untyped `Parse` collision (including `UNKNOWN` `705` or `> 64` parameters) in `PreparedStore::by_spec`, any non-zero `Prepared::bytes` discrepancy in `a_kept_analysis_is_charged_with_its_statement_53200`, or cross-session sharing introducing hot-path `Arc`/lock contention or broken `Use::Sessions` attribution.

## Decision (`W16C-BARE-SOCKETS-ALL-OS`): Burst-Aware Throughput `SocketPlacement`, Zero-Spin Multi-Process macOS UDS Edge Falsification, & Cross-OS `hyper-rt` Socket Fast Paths (2026-12-12; D1 + D3 built, D2 falsified)

### What was wrong

1. **Latency-based `SocketPlacement` (`hyper-rt/src/tcp/serve.rs`, `crates/amphora/src/postgres/listener.rs`):** `SocketPlacement::record_request` judged shard counts on server-only request latency rather than aggregate throughput, scattering low-CPU workloads (`su:tcp:32:8` across 17 shards on macOS `proc_fdlock`) while cycle-average `work_ns / wall_ns` alone under-estimated active-core demand during flush-bound burst waves (`su:uds:32:8` collapsing to 1 shard).
2. **macOS `proc_fdlock` ceiling under high-concurrency UDS (`c=32 -j 16`, `c=32 -j 16 -p 16`):** XNU serializes concurrent socket syscalls within one process behind `proc_fdlock`. The prior `w12c_mux` prototype lifted `c=32 -j 16` (`352k -> 598k`) and `c=32 -j 16 -p 16` (`803k -> 941k`) across 4 helper processes only by running a `200 µs` busy-spin loop (`7.9` cores continuously spinning), which violates Amphora's pure event-driven (`0.0%` idle CPU, zero spin) mandate.
3. **Cross-OS native socket fast paths (`vendor/hyper-raft/crates/hyper-rt/`):** Linux shards used readiness-only `EpollDriver` (per-socket `recv`/`send` syscalls alongside `epoll_wait`) instead of batched `io_uring` completion I/O for TCP, while Windows `IocpDriver`/`Afd` called `WSAIoctl(SIO_BASE_HANDLE)` on every `WSAEWOULDBLOCK` re-arm, allocated a fresh `Vec<*mut Block>` per `wait()`, never enabled `FILE_SKIP_COMPLETION_PORT_ON_SUCCESS`, and drained only one `EVENTS_PER_WAIT` batch per turn.

### The decision

1. **Deliverable 1 — Burst-aware throughput `SocketPlacement` (`9a2e5fb9c`, vendor patch `0034`):**
   - `SocketPlacement::record_served(work, queue)` and `ready_and_now_ns()` drive pure event-driven throughput-based `Pace::close_at`, judging `Climb` on aggregate wall-clock pace (`wall_ns * 1_000 / requests`) and sizing directly to Little's-Law burst-aware active-core demand `ceil((work_ns + 2 * queue_ns) / wall_ns)`, with `CONVERGED_WIDTH_PERMILLE` sub-wave flush smoothing and self-stopping host-jitter protection.
2. **Deliverable 2 — Pure event-driven (zero-spin) multi-process macOS UDS SHM edge helper bridge: built, profiled, empirically falsified, and intentionally NOT shipped:**
   - A complete pure event-driven macOS UDS edge (`UdsEdgeParent` + `run_helper` on `kevent64(timeout=NULL)`, `0.0%` idle CPU, zero `spin_loop()`, zero `unsafe` in `crates/amphora/src/**`, zero idle helpers at startup, `EVFILT_PROC NOTE_EXIT` cleanup, `SOCK_STREAM` `SCM_RIGHTS` control channel, unidirectional `pipe()` doorbells with `BELLS=64` lazy drain, `ctrl_ready` gating, direct SHM ring write, flat `Vec` buffers) was built, profiled (`sample`/`ps`/`lsof`), optimized across 7 syscall/lock bottlenecks, and paired A/B tested against `prev-main-release` (`25d04117`).
   - **Measured result (`ab_d2_falsification.json`):** Every multi-client UDS cell where helpers activated (`h=4`) regressed substantially (`sel:uds:32:4`: `646.9k -> 502.9k`, `-22.3%`; `sel:uds:32:16`: `354.5k -> 278.4k`, `-21.5%`; `sel:uds:32:16:16`: `754.8k -> 487.8k`, `-35.4%`; `pipe128:uds:32:8`: `208.9k -> 186.7k`, `-10.6%`), while cells running direct (`h=0`, D1 alone) gained strongly (`sel:uds:1:1`: `+67.1%`; `sel:tcp:32:16`: `+19.0%` at `-35%` CPU).
   - **Physical proof:** Under strict zero-spin event-driven rules, both helper and parent park in `kevent64` between bursts; the parent's `k=4` shards still acquire parent `proc_fdlock` on every `write(pipe)` + `kevent64(pipe)` wake wave **and** add `+24–25 µs` of two-hop cross-process kernel wakeup RTT. Per `never-trade-functionality`, `no-bolt-ons`, and `relentless-ceiling`, the regressing 2-hop SHM bridge was reverted rather than shipped. Breaking the macOS `proc_fdlock` wall without busy-spinning requires a **1-hop** multi-process worker architecture (direct client socket + shared storage engine, like PostgreSQL backends) or a non-fd wakeup mechanism (`EVFILT_MACHPORT`) proven faster in paired A/B.
3. **Deliverable 3 — Cross-OS native socket fast paths (`725bb6303`, vendor patch `0035`, `vendor/hyper-raft/UPSTREAM.md`):**
   - **Linux (`uring.rs`, `uring_state.rs`, `driver.rs`, `epoll.rs`, `epoll_state.rs`, `shard.rs`, `shard_loop.rs`, `tcp/mod.rs`):** Adds `DriverKind::IoUring` (`IORING_SETUP_CLAMP | IORING_SETUP_SUBMIT_ALL | IORING_SETUP_TASKRUN_FLAG | IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN`) with automatic runtime fallback to `EpollDriver` on any setup/probe refusal (`ENOSYS`/`EPERM`/`ENOMEM`/`EINVAL`, kernels `< 6.1`, seccomp). Adds a lazy page-size-derived provided buffer ring (`IORING_REGISTER_PBUF_RING`, supporting 4 KiB and 64 KiB Linux x86_64/aarch64 kernels at `<= 1 MiB`/active shard and `0` bytes when idle or UDS-only) plus one-shot `IORING_OP_RECV` (`IOSQE_BUFFER_SELECT`, bounded to `buf.len()` so zero leftover bytes can strand on `into_parts`/`migrate`) and batched `IORING_OP_SEND` (`MSG_NOSIGNAL`) gated strictly to `TcpStream` (`self.unanswered.is_some()`), keeping Linux `AF_UNIX` `LocalStream` on readiness (`IORING_POLL_ADD_MULTI`/epoll) to avoid Linux's `AF_UNIX` `io-wq` fallback penalty. Cancels in-flight ops via `IORING_OP_ASYNC_CANCEL` on future drop and `Driver::deregister`.
   - **Windows (`afd.rs`, `iocp.rs`, `shard_loop.rs`, `interests.rs`):** Dynamically loads `SetFileCompletionNotificationModes` (`FILE_SKIP_COMPLETION_PORT_ON_SUCCESS | FILE_SKIP_SET_EVENT_ON_HANDLE`, Wine-safe fallback) so already-ready `IOCTL_AFD_POLL` calls complete immediately without an IOCP round-trip (`PollStart::Immediate` -> `ready_now` -> `has_pending()`), enables `persistent_sockets` for `DriverKind::Iocp` so `Driver::deregister` safely evicts a generation-validated `SIO_BASE_HANDLE` cache, reuses `completed_buf` across waits, and drains full `GetQueuedCompletionStatusEx` batches up to 4 non-blocking rounds. **Zero** deprecated `SIO_LOOPBACK_FAST_PATH`.

### Evidence

- **D1 M5 Max paired A/B (`9a2e5fb9c` vs `25d04117`, `w15c_pg_lockwall_placement_2026_12_11`):** `su:uds:32:8:on` `6,192 -> 6,749` (`+9.0%`, `-27%` CPU), `su:tcp:32:8:on` `5,340 -> 5,454` (`+2.1%`, `-47%` CPU), `pipe128:uds:32:8:on` `145.6k -> 156.2k` (`+7.3%`, `-67%` CPU), `sel:uds:32:4:on` `444k -> 471k` (`+6.0%`, `-26%` CPU), `sel:uds:32:16:on` `317k -> 330k` (`+3.9%`, `-29%` CPU), `sel:tcp:32:16:on` `152k -> 202k` (`+32.7%`, `-31%` CPU); `0.0%` idle CPU; Idle RSS @ 1M fds `23.25 MiB` (`< 25.0 MiB`).
- **D2 falsification artifact:** `/Users/adalundhe/.astack/amphora/logging/metrics/w16c_bare_sockets_2026_12_12_05_18_00/ab_d2_falsification.json`.
- **D3 cross-OS verification (`725bb6303`):** `hyper-rt` tests (`uring_state` 7/7 including 4 KiB/64 KiB `pbuf_ring_shape` and ABI `size_of`/`offset_of`, `epoll_state` 10/10, `tcp::serve` 13/13, `socket_placement` 11/11); `cargo clippy -p hyper-rt --lib --locked --target <T> -- -D warnings` **5/5 targets** (`aarch64-apple-darwin`, `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `x86_64-pc-windows-msvc`, `aarch64-pc-windows-msvc`); `cross-check.sh` **3/3** (`x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `aarch64-pc-windows-gnullvm`); `scripts/vendor.py check` `0 differences`; `scripts/check-production.sh` PASS (zero `unsafe` in `crates/amphora/src/**`).

### What would falsify it

Any Linux kernel failing to fall back to `EpollDriver` when `io_uring_setup` returns `ENOSYS`/`EPERM`/`ENOMEM`/`EINVAL`; any Linux `AF_UNIX` `LocalStream` entering `IORING_OP_RECV`/`IORING_OP_SEND` (`io-wq` regression); any leaked provided buffer or use-after-free on dropped `TcpRecvFuture`/`TcpSendFuture`; any stale cached `SIO_BASE_HANDLE` after Windows socket close/fd reuse; or any regression on stock PG 19 `pgbench` UDS/TCP/durable cells on macOS, Linux, or Windows native hosts.

## Decision (W17B-PG-TCP-UDS-AND-WRITE-SMASH)

### What was wrong

1. **Linux `io_uring` `IORING_OP_RECV` fast path bypassed in `postgres/listener.rs`:** `W16C` added provided-buffer `IORING_OP_RECV` (`IOSQE_BUFFER_SELECT`) inside `hyper_rt::net::TcpStream::read()`, but `postgres/listener.rs` (`wait_readable`) still drove every `PgTransport::Plain` socket through `readable().await` + `try_read()`, falling back to readiness polling on Linux TCP instead of submitting provided-buffer `IORING_OP_RECV`.
2. **Per-request wire, TLS, and clock overhead in the PostgreSQL hot path:**
   - `ObservedStatements` (`crates/amphora/src/daemon.rs`) called `Instant::now()` twice per query (two `clock_gettime` syscalls even on shard-local queries) and invoked `self.inner.mark()` + `self.inner.durable()` + `self.inner.fence(mark)` in `release_if_settled` before checking cheap local fields (`active_token`, `started`, `status`).
   - `Session::fence` (`crates/amphora/src/postgres/session.rs`) executed `statements.mark()` even when `self.skipped == false`, and `ready_for_query` routed a fixed 6-byte `Z` frame through `wire::message` length-backpatching.
   - `write_single_i64_text_row` (`crates/amphora/src/postgres/wire.rs`) pushed ASCII digits byte-by-byte with separate capacity checks instead of assembling the bounded `<= 51 B` frame on the stack and extending once.
   - `listener.rs` borrowed two separate thread-local buffers (`SHARD_RECV_BUF`, `SHARD_SEND_BUF`), unconditionally called `now_ns()` before `socket.look()`, moved the 8 KiB recv `Vec` out and back into TLS even on small `< 128 B` single-request frames, routed non-Linux TCP small replies through the full async `write_all` future instead of trying `try_write` first, and ran full fence/TLS/send-buffer checks after an immediate clean flush.
   - `CoalescerInner::publish_wave_outcomes` (`crates/amphora/src/postgres/coalesce.rs`) allocated a fresh `to_drop` `Vec` on every commit wave.

### The decision

- **Activate Linux `io_uring` `IORING_OP_RECV` on `PgTransport::Plain` (`crates/amphora/src/postgres/listener.rs`):** On `#[cfg(target_os = "linux")]`, `wait_readable` reads directly into the inline 128 B `inbox.peek_buf()` via `stream.read(peek).await` (zero parked heap bytes, automatic `EpollDriver` fallback when `io_uring` is unavailable, `AF_UNIX` `LocalStream` kept on readiness to avoid Linux `io-wq` fallback). On non-Linux TCP, `PgTransport::Plain::write` attempts synchronous `stream.try_write(bytes)` before falling back to `write_all`.
- **Single shard I/O TLS + in-place `take_ready` + immediate clean-flush fast exit (`listener.rs`):** Unified `SHARD_RECV_BUF` and `SHARD_SEND_BUF` into `SHARD_IO_BUFS`, deferred `now_ns()` and TLS borrow lazily inside `socket.look()`, copied `< 128 B` frames directly from `bufs.recv` into `inbox.peek` without moving the 8 KiB `Vec`, and fast-exited `drive_pg_session` on `immediate_clean_flush`.
- **Per-query clock, wire, session, and coalescer allocation trims (`daemon.rs`, `session.rs`, `wire.rs`, `coalesce.rs`):** Added shard-local `StartedAt` using `hyper_rt::futures::now_ns()` (with `Instant` fallback off-shard), short-circuited `release_if_settled` and `Session::fence`, wrote `ready_for_query` as a direct 6-byte slice, assembled `write_single_i64_text_row` on a `[u8; 51]` stack frame, and reused `WaveScratch::to_drop` across coalescer waves (shrunk on idle).
- **Reverted `crates/engine/storage/versioned/durable.rs` experiments (`kick_if_sleeping` CAS and `Regroup` two-wave merge):** Both were falsified by alternating A/B benchmarks (`ab_w17b_r1.json`, `ab_w17b_quiet.json`): Stage-1 `expected_until` split `tpcb:uds:32` waves (`-50%`), and `kick_if_sleeping` CAS + 2-wave `Regroup` caused `FULL/s` collapse on `su:uds:32` (`-64%`, `flush_p50` `4.07 -> 11.27 ms`). Reverted `durable.rs` completely to `b429b43eb870`.

### Evidence

- **Profile (`b429b43eb870`):** `/Users/adalundhe/.astack/amphora/logging/metrics/w17b_pg_sockets/PROFILE.md` (`libiotrace.dylib` + `sample`).
- **Final post-revert alternating A/B (`ab_w17b_final.json`, 2 rounds `base->cand->cand->base`, stock PG 19 `pgbench -n -M prepared`, scale 10):** Exact accounting and row-count parity (`hist_rows == expected`, `sum(abalance) == sum(delta)`) on all rounds; `0.000%` post-burst idle CPU; Idle RSS @ 1M fds `23.45 MiB` (`< 25.0 MiB`); server CPU cut **`-25% to -33%`** on pipelined durable writes (`pipe128:tcp` `18.44/16.47 -> 13.80/7.39 µs/tx`, `pipe128:uds` `19.11/16.00 -> 13.35/10.70 µs/tx`), with `su` flush rate fully restored (`su:uds:32` `199.0 FULL/s`, `5,610` vs `4,876` TPS in matched-load R2; `su:uds:64` `11,069` vs `9,587` TPS in R2; `su:tcp:32` `5,594` vs `5,243` TPS in R2; note host load swung `4.2 -> 11.9 -> 7.9` during R1).
- **Gates:** `cargo fmt --all --check`, `scripts/test_requirements.py`, `scripts/check-production.sh`, `cargo clippy --workspace --all-targets --locked -- -D warnings`, release non-replicated `postgres_*` / `pg_*` integration tests, `cross-check.sh` (`x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `aarch64-pc-windows-gnullvm`), and `astack-check-gates b429b43e..HEAD`.

### What would falsify it

Any Linux TCP session stalling or losing bytes across `wait_readable` -> `take_ready` / `migrate`, any partial `try_write` dropping tail bytes on non-Linux TCP, any `StartedAt::ShardNs` elapsed calculation wrapping or panicking when a session migrates across shards, any `su`/`tpcb`/`sel`/`pipe128` regression on an isolated quiet host, or any rise in idle CPU (`> 0.0%`) or Idle RSS @ 1M fds (`>= 25.0 MiB`).

## Decision (W18B-PG-WRITE-WALLS)

### What was wrong

Live `sample` profiles on `b429b43e` (`PROFILE.md`) exposed three concrete engine/coalescer write walls:
1. **`DurableFlusher::kick_if_sleeping` thundering-herd mutex convoy (`crates/engine/storage/versioned/durable.rs`):** `250` `swtch_pri` samples (`~29%` of lock wait on `su:uds:32`, `105` on `tpcb:uds:32`) because all `N` concurrent submitters saw `sleeping == true` until `amphora-vflush` woke and cleared it, slamming into `self.work.lock()`. A naive 1-bit `CAS(true -> false)` in `W17B` risked lost wakeups when racing `work_cv.wait()`.
2. **Single-tree `FastInnerCache` thrash & stale rightmost-leaf latching (`crates/engine/storage/versioned/blink.rs`, `pool.rs`):** `Descender` held a single `FastInnerCache` and single `last_write_leaf`. Every multi-table OLTP transaction (`simple_update`, `tpcb_like`, `pipe128`, or table + secondary indexes) alternating between `pgbench_accounts` and `pgbench_history` wiped `root_entry`, `pages`, leaf `FrameId` hints, and `last_write_leaf` on every statement, making `parse_fast_inner_snap_into` the #1 user-space CPU function (`180` samples on `pipe128`, `23` on `su`, `17` on `tpcb`) alongside 6 `Vec` alloc/frees per statement. Furthermore, cached rightmost leaves (`high_be == None`) stayed valid past concurrent right-edge splits, causing threads to acquire exclusive `frame.page.write()` latches on split-behind leaves, and `Pool::write_direct_hinted` acquired `frame.page.write()` before checking `frame.tag == page`.
3. **Double `WaveKey` heap clone on new coalescer buckets (`crates/amphora/src/postgres/coalesce.rs`):** Opening a new `PendingBucket` cloned `WaveKey` twice (`fifo_order` + `pending`), duplicating 4+ heap allocations per wave.

### The decision

- **Provably race-free 3-state Dekker `DurableFlusher::kick_if_sleeping` (`durable.rs`):** Replaced `sleeping: AtomicBool` with explicit 3-state `sleep_state: AtomicU8` (`FLUSHER_AWAKE = 0`, `FLUSHER_SLEEPING = 1`, `FLUSHER_WAKING = 2`) plus `FlusherWork::kicked: bool`. Under `work.lock()`, `run_loop` resets `kicked = false`, stores `FLUSHER_SLEEPING` (`SeqCst`), issues `fence(SeqCst)`, re-checks `owes_flush`/`has_waiters`, and calls `work_cv.wait()` only while `!work.kicked && !work.stop`. Submitters execute `fence(SeqCst)` + read-only `Acquire` pre-check + one-shot `CAS(SLEEPING -> WAKING, SeqCst, Acquire)`, so at most 1 of `N` threads ever acquires `work.lock()`, sets `work.kicked = true`, and notifies `work_cv` with zero lost wakeups.
- **Multi-tree `FastInnerCache` + rightmost-leaf freshness guard + optimistic right-hop (`blink.rs`, `pool.rs`):** Kept the active tree inline at the top of `FastInnerCache` (zero overhead on single-tree reads) while swapping inactive trees' metadata (`root_entry`, `last_leaf`, `last_read_leaf`, `last_write_leaf`) in place into a bounded `saved: Vec<SavedTreeFast>` (`<= COPIES`), preserving shared `pages` across tree switches tagged with `owner_uid` and globally monotonic `validation_gen`. Guarded cached open-right leaves (`high_be.is_none()`) against `inner_epoch`, advanced multi-hop right moves (`moves > 0`) optimistically via `try_read_optimistic` before acquiring `write_direct_hinted`, and checked `frame.tag.load(Acquire) == page` before taking `frame.page.write()` on frame hints in `Pool::write_direct_hinted`.
- **Single `Arc<WaveKey>` allocation per coalescer wave (`coalesce.rs`):** Stored `Arc<WaveKey>` in `pending` and `fifo_order` so opening a bucket clones `WaveKey` once instead of twice while retaining zero-alloc `&WaveKey` lookup on bucket joins.

### Evidence

- **Alternating fresh-instance A/B (`ab_w18b_final.json`, 2 rounds `base->cand->cand->base` vs `6a77f2a88cc7`, stock PG 19 `pgbench -n -M prepared`, scale 10):**
  - Raw artifact: `/Users/adalundhe/.astack/amphora/logging/metrics/w18b_pg_and_multiraft/ab_w18b_final.json`.
  - **`pipe128:uds:32:8`:** `172,593 -> 213,821 TPS` (**`+23.9%` median**, `1.24x`; R1 `164.5k -> 205.6k`, R2 `180.6k -> 222.0k`, latency `22.7 -> 18.5 ms`).
  - **Server CPU (`srv µs/tx`):** `tpcb:uds:32` `-32.7%` (`87.84 -> 59.09 µs/tx`), `tpcb:tcp:64` `-21.6%` (`115.23 -> 90.29 µs/tx`), `su:tcp:32` `-18.9%` (`89.75 -> 72.77 µs/tx`), `sel:uds:1` `+5.7%` TPS (`182.6k -> 193.1k`, `-4.6%` CPU), `sel:uds:32` `+1.0%` (`354.9k -> 358.5k`), `tpcb:tcp:32` `+1.6%` (R2 `3,940` vs `3,348`, `+17.7%`), `su:uds:64` R2 `12,619` vs `11,944` (`+5.6%`). Zero `FULL/s` collapse (`181–236 FULL/s`, `fl 3.5–4.1 ms`).
  - **Exact parity & resource guardrails:** `hist_rows == expected` and `sum(abalance) == sum(delta)` on all rounds (`989,051 == 989,051`); post-burst idle CPU `0.000%`; Idle RSS @ 1M fds `23.45 MiB` (identical to baseline `23.45 MiB`, `< 25.0 MiB`).
- **Concurrency & behavioral unit tests:** `w18b_dekker_three_state_kick_loses_zero_wakeups_under_burst_sleep_races` (`durable.rs`, 16 threads × 40 sleep-to-burst rounds mixing async wakers and blocking waiters, zero lost wakeups) and `w18b_fast_inner_cache_preserves_routes_and_write_hints_across_alternating_trees` (`blink.rs`).

### What would falsify it

Any lost wakeup or hang in `DurableFlusher` under `register_waker` or `wait_blocking`; any stale route or cross-tree page aliasing in `FastInnerCache` across concurrent inner/leaf splits or tree reuse; any regression on single-tree reads (`select_only`, `point-writes_{1t,18t}`); or any rise in post-burst idle CPU (`> 0.0%`) or Idle RSS @ 1M fds (`>= 25.0 MiB`).

## Decision 19B: Lock-Free Statement-Start Visibility (`Clock::seal_if_dirty`) & Remaining Bare-Socket Walls (W19B)

**Decision.** Eliminated the `Switch::begin_statement -> Database::rebegin_in_place -> Clock::seal_if_dirty -> ShardedGate::write` exclusive lock convoy on PostgreSQL pipelined write workloads (`pipe128`) and the `Clock::lock_publish_exclusive -> ShardedGate::write` shard-RMW storm on `tpcb` escrow commits via residue-partitioned lock-free `Clock::seal_if_dirty()` and zero-bounce atomic-counter `ShardedGate` (full mechanics and concurrency proofs in `docs/design/store.md`, Wave 19B).

**Measured PG 19 Bare-Socket Impact (`ab_w19b_d1.json`, `profile_{base,cand}.json`, vs `e1e3e86826c5`, scale 10):**
- `pipe128:uds:32:8`: `208.5k -> 250.3k TPS` median (`+20.0%`, R2 peak `302.3k TPS`); `ShardedGate::write` `2,682 -> 0` samples, `ShardedGate::read` `1,672 -> 10` samples, server CPU `14.74 -> 8.33–8.95 µs/tx` (`sys` CPU `6.04 -> 0.93 µs/tx`).
- `tpcb:uds:32:8`: `2,538 -> 4,633 TPS` (`+82.6%`), server CPU `133.24 -> 76.48 µs/tx` (`-42.6%`); `tpcb:tcp:64:16`: `5,621 -> 5,741 TPS` (`+2.1%`).
- `sel:uds:1`: `184.4k -> 196.6k TPS` (`+6.6%`); `sel:tcp:32`: `177.5k -> 188.6k TPS` (`+6.2%`).
- Exact parity (`hist_rows == expected`, `sum(abalance) == sum(delta)` 3/3 rounds), post-burst idle CPU `0.000%`, Idle RSS @ 1M fds `23.48 MiB` (`< 25 MiB`).

**Re-Profiled Next Bare-Socket Walls (Logged for Follow-Up; Reverted Naive `listener.rs` Per-Cycle Split):**
- Re-profiling `pipe128:uds:32:8` after D1 proved all 32 UDS sessions saturated only 4 shards (`hyper-rt-shard-0..3` at `92%` CPU, shards `4..17` at `0%`) because `listener.rs` reports one `Request::over` per 128-txn pipeline wave; naive per-`ReadyForQuery` splitting in `listener.rs` dropped `pipe128` to 1 shard (`169k TPS`) by triggering `hyper-rt`'s `workload_changed -> jump_to(demand)` down-step (`vendor/hyper-raft/crates/hyper-rt/src/tcp/serve.rs:1051`, outside W19B scope) and was reverted.
- Second remaining wall in `pipe128`: `388` samples (`8.2%`) in `Pool::write_direct_hinted -> RawRwLock::lock_exclusive_slow` on the single rightmost append leaf of `pgbench_history` (`blink.rs`/`pool.rs`, outside W19B scope).

**What would falsify it.** Any PG 19 `pgbench` balance/row parity failure (`sum(abalance) != sum(delta)` or `hist_rows != expected`), any read-after-write stale read across pipelined transactions, any rise in post-burst idle CPU (`> 0.0%`) or Idle RSS @ 1M fds (`>= 25 MiB`), or any regression on `sel`/`su`/`tpcb`/`pipe128`.

## Decision 20B: Galloping-Bisection `SocketPlacement`, `Request::sent` Mid-Pipeline Accounting, and Partitioned Anonymous Rowids (W20B)

**Decision.** Addressed `REV-L117-L120` sockets-engine P5 nits (`listener.rs` Linux `wait_readable` 128 B `peek` contract doc and shared `finish_turn_and_maybe_migrate` helper), fixed mid-pipeline `SocketPlacement` sample starvation in `listener.rs`, upgraded `hyper-rt` throughput-mode `SocketPlacement` (`vendor/patches/hyper-raft/0038-hyper-rt-galloping-bisection-socketplacement-for-saturated.patch`), and eliminated `pgbench_history`'s single rightmost append-leaf latch wall via shard-partitioned anonymous PG rowids (`docs/design/store.md`, Wave 20B):

1. **Galloping-bisection `SocketPlacement` (`vendor/hyper-raft/crates/hyper-rt/src/tcp/serve.rs`, patch `0038`):** Replaced linear `+1` upward probing with Bentley-Yao galloping (`stride` doubling on wins, starting at `kept` under active-shard saturation `2 * work_ns >= count * wall_ns`) plus binary bisection (`bound`) on overshoot; gated `stalled_above_demand` on `!saturated` so capacity-censored `work_ns / wall_ns <= count` never traps saturated shards; added `prev_open_cap` / `Climb::wake_for_more` for `open = 1 -> 32` transitions; preserved decisively resolved `Trying` windows across `adapt_throughput_length` aliasing; and narrowed mid-run `workload_changed` down-jumps to sub-half-core unqueued I/O (`demand == 1 && 2 * work_ns < wall_ns`).
2. **Mid-pipeline `Request::sent` tracking (`crates/amphora/src/postgres/listener.rs`):** When `pipe128` replies exceed `PQ_SEND_BUFFER_SIZE` (8 KiB) and mid-pipeline `send_ready()`/`send()` drains `out`, `Next::Need`'s `whole` check now includes `request.sent` so `Request::over` reports every completed pipeline turn to `SocketPlacement` instead of dropping samples when `out` drained early.

**Measured PG 19 Bare-Socket Impact (`ab_w20b_final.json`, vs `1562a1809ea7`, scale 10, host load `6.4–17.2`):**
- **Engine CPU & append-leaf wins:** `pipe128` `RawRwLock::lock_exclusive_slow` `1,009 -> 23` samples (`44×` cut), `pipe128` server CPU `10.12–11.93 -> 5.42–7.45 µs/tx` (`-28%` to `-38%`); R3 peak `pipe128:tcp:32:8` **`418,522 TPS`** (base `383.1k`), R3 peak `pipe128:uds:32:8` **`395,856 TPS`** (`2,018 c/fl`, base `388.5k`); `tpcb:uds:32:8` `3,511 -> 4,570 TPS` (`+30.2%`), `su:uds:32:8` `5,698 -> 5,874 TPS` (`+3.1%`).
- **Exact parity & resource guardrails:** `hist_rows == expected` (up to `3,323,009` rows) and `sum(abalance) == sum(delta)` 3/3 rounds both arms; post-burst idle CPU **`0.000%`**; Idle RSS @ 1M fds **`23.39 MiB`** (`< 25 MiB`).
- **Remaining shard-placement gap (logged honestly for next wave):** On sequential 4s `tpcb:tcp:64 -> pipe128:uds:32 -> pipe128:tcp:32` transitions under `load 11.5–17.2`, `cand` still used only `1.08–3.12` server cores (`pipe128:uds` median `302.2k` vs `338.3k`, `pipe128:tcp` median `334.5k` vs `383.1k`, R2 `pipe128:tcp` stayed at `1.08` cores / `198.4k TPS`) because `tpcb:tcp:64 -> pipe128:uds:32` keeps `open_cap == 18` (so `concurrency_grew` does not fire to clear `tpcb`'s exponential `rest` backoff and enlarged `length`), and brief `open` dips `32 -> 0 -> 1 -> 32` between consecutive `pgbench` runs clamp `count` to `1` during client connect ramp-up. Next wave should wake from `rest` whenever `saturated && count < open_cap` and avoid clamping `open_cap` on transient single-block connect ramps.

**What would falsify it.** Any PG 19 `pgbench` balance/row parity mismatch, any `vendor.py check` diff, any regression in `hyper-rt` `tcp::serve::tests` (16/16) or `socket_placement` (11/11), any post-burst idle CPU `> 0.0%`, or Idle RSS @ 1M fds `>= 25 MiB`.

## Decision 21B: Saturation-Wake, Connect-Ramp Debounce, and Bounded Block Length in `SocketPlacement` (W21B)

**Decision.** Closed the three remaining `SocketPlacement` throughput-mode traps identified in `W20B` and live `PACE_WIN` traces in `vendor/hyper-raft/crates/hyper-rt/src/tcp/serve.rs` (recorded cleanly as `vendor/patches/hyper-raft/0039-hyper-rt-wake-socketplacement-on-saturation-debounce-connect.patch` + `vendor/hyper-raft/UPSTREAM.md`, `vendor.py check` 0 differences) with zero new toggles, zero picked constants, and pure event-driven execution (`0.000%` idle CPU):

1. **Saturation-wake from `Stage::Keeping { rest }` at unchanged `open_cap` (`Climb::began_saturated`):** Records whether `Climb::began` was measured under active-shard CPU saturation (`2 * work_ns >= count * wall_ns`). When `saturated && count < open_cap` arrives while `Stage::Keeping` either from an unsaturated high-concurrency workload (`tpcb:tcp:64 -> pipe128:uds:32`, where `open_cap` stays `18`) or after a workload shift from a saturated contention knee (`sel:uds:32 -> pipe128`), immediately clears `rest`, resets `length = shortest_block().max(window_open)`, points `Toward::More` with galloping `stride = kept.max(1)`, and discards mixed high-spread transition windows (`width_permille > CONVERGED_WIDTH_PERMILLE`) so stale fast blocks never poison `Trying::against`. Steady-state saturated contention optima (`sel:uds:32` at 4 shards, `began_saturated == true && !workload_changed`) remain undisturbed and rest exponentially.
2. **Two-window connect-ramp `open_cap` debounce (`Pace::window_max_open` + `sustained_cap`):** Tracks peak open connections across all `BLOCKS` of a window (`window_max_open`) so closing-block teardown dips (`32 -> 1`) never under-report window concurrency, and requires a lower concurrency cap to persist across two consecutive windows (`sustained_cap = open_cap.max(prev_open_cap)`) before down-clamping `climb.count`. Transient `32 -> 0 -> 1 -> 32` connect ramps never collapse active shards, while scale-up reacts immediately on `open_cap` and sustained `c=1` (`sel:uds:1`) compacts cleanly to `1` shard in two windows.
3. **Bounded `adapt_throughput_length` (`BLOCKS * floor`) and converged `sub_half_core` gating:** Live `PACE_WIN` traces exposed that CLT random host-load jitter during `sel:uds:1` (`open=1`) and `pgbench -M prepared` `Parse` ratcheted `self.length` up to `2,048–7,552` requests/block (`10,240–37,760` per window), blinding placement for 3.8+ seconds on `pipe128`, while high-spread `Parse -> pipe128` transition windows (`wpm = 1,263`) triggered false `sub_half_core` drops to `1` shard. `adapt_throughput_length` now resets to `floor` when `sustained_cap <= 1`, caps power-of-two doubling at one base window (`BLOCKS * shortest_block().max(open)`), and pauses growth while resting (`rest > 0`) or scaling up under saturation (`urgent_scale_up`); mid-run `sub_half_core` down-jumps require a converged window (`width_permille <= CONVERGED_WIDTH_PERMILLE`).

**Measured PG 19 Bare-Socket Impact (`ab_w21b_final.json`, 2 alternating rounds vs `22624f600fc9`, scale 10, host load `8.7–13.6`):**
- `pipe128:uds:32:8`: `299,128 -> 337,615 TPS` median (**`+12.9%`**, R2 peak **`383,580 TPS`**, `1,955 c/fl`).
- `pipe128:tcp:32:8`: `275,528 -> 353,177 TPS` median (**`+28.2%`**, R1 peak **`366,233 TPS`**, `1,927 c/fl`).
- `pipe128:uds:64:16`: `368,309 -> 466,207 TPS` median (**`+26.6%`**, R2 peak **`498,136 TPS`**, `2,277 c/fl`).
- `pipe128:tcp:64:16`: `392,348 -> 511,108 TPS` median (**`+30.3%`**, R2 peak **`599,498 TPS`**, `2,892 c/fl`; steady 1s peak **`664,000 TPS`** in `task-196`).
- `sel:tcp:32`: `203,648 -> 219,210 TPS` (**`+7.6%`**, peak `222,776`); `sel:uds:32`: `352,044 -> 351,550` (`-0.1%`); `su:tcp:32`: `4,942 -> 4,975` (`+0.7%`); `su:uds:32`: `5,913 -> 5,803` (`-1.9%`); `sel:uds:1`: `179,796 -> 173,755` (`-3.4%`); `tpcb:uds:32`: `4,617 -> 4,157` (`-10.0%` at load 10–13); `tpcb:tcp:64`: `5,854 -> 5,449` (`-6.9%`, R1 `5,849`).
- **18-shard re-profile (`prof_d1_pipe128_tcp.sample.txt`, 997 Hz `sample`):** Confirmed **all 18 `hyper-rt-shard-0..17` threads active in parallel** (`shard-0..17` all serving, zero lock walls: `RawRwLock` gone, `ShardedGate::write` gone); `amphora-vflush` is `99.0%` busy (`95.1%` in Apple SSD `__fcntl(F_FULLFSYNC)`), showing the physical roofline on `c=32 pipe128` is now Little's Law over `F_FULLFSYNC` RTT (`4,096` txns in flight / `9.77 ms`), with `c=64` immediately breaking `511k–664k` durable `F_FULLFSYNC` TPS.
- **Exact parity & resource guardrails:** `hist_rows == expected` (up to `7,332,895` rows) and `sum(abalance) == sum(delta)` 2/2 rounds both arms; post-burst idle CPU **`0.000%`**; Idle RSS @ 1M fds **`23.44 MiB`** (base `23.41 MiB`, `< 25 MiB`, `0.000%` idle CPU).

**What would falsify it.** Any steady-state `sel:uds:32` re-probe regression, any `sel:uds:1` failure to compact to 1 shard, any PG 19 balance/row parity mismatch, any `vendor.py check` diff, any post-burst idle CPU `> 0.0%`, or Idle RSS @ 1M fds `>= 25 MiB`.

## Decision 22B: Exact Turn-Completion & Per-Poll `work_ns` Accounting + Allocation-Free `PreparedStore` & `TxnPlan` Lookup (W22B)

**Decision.** Closed `REV-L121-L124` P4 (`crates/amphora/src/postgres/listener.rs`) and eliminated `PreparedStore` `BTreeMap` / `Box<str>` lookup churn and duplicate Phase-2 `fetched_id` probes in `crates/amphora/src/postgres/portal.rs`:

1. **Single-source turn-completion predicate & exact per-poll active CPU `work_ns` (`listener.rs`):** Unified `turn_completed(inbox_empty, out_non_empty, had_sent)` across `Request::over` and `complete_turn`, removing the `had_sent` override divergence between buffered and mid-turn flushed partial-input replies. Replaced coarse `now_ns - start_ns - waited_ns` with an exact per-poll stopwatch (`Request::run_await` / `run_await_with_clock`) pausing across `Poll::Pending` (blocked `conn.write`, durability waits, lock waits, and sibling session polls) and restamping `look_began` per `look` poll with zero extra clock reads on synchronous writes. Covered by unit test `request_turn_completion_and_per_poll_work_ns_accounting` and live integration test `partial_trailing_input_matches_for_buffered_and_mid_turn_flushed_replies`.
2. **`HashMap` named prepared statements & cached `PreparedId` in `TxnStepRange` (`portal.rs`):** Replaced `PreparedStore::named` (`BTreeMap<String, NamedPrepared>`) and its thrashing single-entry `last_named: Option<(Box<str>, PreparedId)>` MRU cache (which allocated `Box::from(name)` on every multi-statement `pgbench` cycle) with `HashMap<String, NamedPrepared>`, and carried `prep_id: PreparedId` directly inside `TxnStepRange` from Phase 1 into Phase 2 of `try_bind_paired_txn_plan` (`81` samples in `pipe128`).

**What would falsify it.** Any divergence in turn-completion classification between buffered and flushed partial-input replies, any `work_ns` inflation from `Poll::Pending` write waits or sibling sessions, any `pg_uds_and_select_fast` (12/12) or `postgres::{listener,portal}` (13/13) test failure, or any PG 19 parity mismatch.

## Decision 24B: Standalone PG Alias Resolution, Legacy-File Refusal, and Atomic Startup Cleanup (W24B)

**Decision.** Closed all three standalone PostgreSQL storage-contract P2 findings from `REV-L125-L127` (`crates/amphora/src/postgres/runtime.rs`, `crates/amphora/src/daemon.rs`):

1. **Single-boundary standalone PG path resolution (`resolve_standalone_pg_path` in `postgres/runtime.rs`, `daemon.rs`):** Unified standalone PG validation and path selection in `resolve_standalone_pg_path(raw_path)` (invoked by both `prevalidate_standalone_pg` and `PgRuntime::open`). When `probe_versioned_paths(&resolved, raw_path)` finds a single unambiguous `Present { db_path, versioned_dir }`, `Daemon::launch` carries `db_path` through `PgRuntime::open` and `Daemon::pg_database_path()` so a `postgres.db` symlink opens and reports the existing physical versioned store without creating a second raw `postgres.db-versioned/` directory, while still refusing two distinct `-versioned/` directories as ambiguous.
2. **Fail-closed refusal of populated legacy `postgres.db` / `-wal` files (`check_no_populated_legacy_files` in `postgres/runtime.rs`):** When versioned storage is `Absent`, both standalone PG (`resolve_standalone_pg_path`) and replicated PG (`validate_replicated_storage`, deleting the dead `check_legacy_store: bool` bypass) probe `<db>`, `-wal`, and `-wal2` on both resolved and raw paths and refuse fail-closed with the conflicting path instead of silently serving an empty DB beside populated legacy data.
3. **Pre-creation directory accessibility check & positive-ownership `StartupCleanup` unwind (`check_versioned_dir_accessible` in `postgres/runtime.rs`, `StartupCleanup` + `AcquiredLock` in `daemon.rs`, `preflight_pg_unix_dir` in `postgres/unix.rs`, `prepare_pg_shm` in `postgres/shm.rs`):** Present `-versioned/` directories are verified for both traverse (`metadata(dir/.)`) and read (`read_dir(dir)`) access before `Daemon::launch` creates `data_dir`, `daemon.lock`, `secret`, or `state.db*`. Updated for `REV-MAIN-L128-L130` P1 & P2 and `REV-MAIN-L131-L133` P2 #1, P2 #2, P3 #1, & P3 #6: `StartupCleanup::acquire` acquires exclusive `DaemonLock` (`AcquiredLock` with atomic `create_new(true)`, Unix `(dev, ino)` verification, and a single-page `DAEMON_LOCK_MAX_BYTES = PAGE_SIZE` bounded read returning typed `DaemonStartError::LockFileTooLarge` on oversized lock files) BEFORE granting cleanup authority, holds `DaemonLock` THROUGH all storage rollbacks, validates all pure/read-only config (roles, TLS materials, existing `secret`) and preflights ALL listeners (TCP explicit and ephemeral ports, PG Unix socket directory type/ancestors/OS `sun_path` length/target availability/bindability, local owner socket path, and retained bound `PreparedPgShm`) BEFORE opening writable storage, binds and keeps the local owner socket before it too (W39A, `REV-MAIN-L134-L136` P3: it answers from then on, each session refused `Refused::Starting` until the daemon is ready, so a path it can't bind refuses the start with no storage file made), clears a socket's path only of the very dead socket it found there (`postgres::unix::look` and `reclaim`: a socket by its type, dead by a refused connection, the same one by device and inode, looked at again under its folder's lock; anything else is refused untouched, a path that holds nothing is bound with no unlink, and none is bound in a folder another user may write, where it couldn't be cleared again: docs/design/daemon.md section 2, W45A), tracks ONLY artifacts positively created by this locked attempt (eliminating directory-tree walks, `remove_dir_all`, external sibling deletion, and standalone inspection of unused `raft.log-versioned` paths), publishes `pid=<pid>\n` to `daemon.lock` as the last fallible transition before disarm, restores pre-existing `daemon.lock` bytes verbatim on rollback (or unlinks a self-created lockfile while still locked before non-recursive `remove_dir` of any self-created directory components), and leaves `data_dir` untouched when another daemon owns the lock.

**Evidence (`w24b_reads_pg_audit_sql`):**
- `versioned_pg_alias.py` (all 6 engine × spelling cases) -> **EXIT 0**.
- `standalone_storage_contract.py ... legacy` (default / store / versioned) -> **EXIT 0**.
- `standalone_storage_contract.py ... unreadable` (default / store / versioned + retry) -> **EXIT 0**.
- `engine_placement_reopen.py` -> **EXIT 0**.
- Unit test `standalone_pg_alias_legacy_refusal_and_unreadable_cleanup_contract` in `daemon.rs` and 3-target cross-OS check (`x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `aarch64-pc-windows-gnullvm`) pass 3/3.

**What would falsify it.** Any standalone PG alias opening an empty store or creating a raw `-versioned/` sibling; any populated legacy `postgres.db` or `postgres.db-wal` silently shadowed by an empty PG store; or any refused start leaving newly created `daemon.lock`, `secret`, or database files behind or modifying any pre-existing file.

## Decision 25B–26B: Post-Yield Ready-Queue Accounting in `listener.rs` for Sustained `pipe128` Core Scaling (W25B–W26B)

**Decision.** Eliminated W25B's `pipe128:64` shard-count collapse (`srv_cores` falling `7.07c -> 1.89c` despite `-47% srv_us`) by fixing post-yield ready-queue delay accounting in `crates/amphora/src/postgres/listener.rs` (`Request::run_await_with_clock`, `Request::found_after_yield`, and `read_when_ready`), alongside W25B's allocation-free portal/prepared-statement hot path (`crates/amphora/src/postgres/portal.rs`) and W26B's engine lock-free background GC + parallel commit publication (`docs/design/store.md` Wave 25B–26B), with zero new toggles and zero picked constants:

1. **Exact post-yield ready-queue attribution (`listener.rs`):** `SocketPlacement::demand_shards` scales shards from `ceil((work_ns + 2 * queue_ns) / wall_ns)`. Previously, `Request::run_await_with_clock` only recorded `queue_ns` on initial turn arrival (`found_since`), not when a session resumed after yielding inside `wait_readable_or_durable` (after every ~4 ms `F_FULLFSYNC` group flush) or across multi-poll `socket.look()` reads (`read_when_ready`). Once W25B cut per-tx `work_ns` by `-47%`, `pipe128` turns accumulated near-zero `queue_ns` while waiting behind dozens of sibling sessions woken simultaneously by the same flush, causing `SocketPlacement` to under-estimate shard demand and collapse onto 1–2 shards. `Request::run_await_with_clock` now adds `start.saturating_sub(ready)` from `placement.ready_and_now_ns()` on post-yield resumes (`yielded == true`), and `read_when_ready` calls `Request::found_after_yield` whenever `socket.look()` yielded (`look_polls > 1`).

**Evidence (`w26b_pipe128_1m_sql_3m`, vs `63f9d755571e`, Apple M5 Max 18c, full `F_FULLFSYNC`):**
- **997 Hz `sample` (`prof_w1_pipe128_tcp_64.sample.txt`):** Active shards expanded from a collapsed 1–2 shard staircase to 8–12 balanced shards (`shard-0..4` 76–78% active, `shard-5..8` 43–69% active, ~7.1 active cores even at host load 19).
- **3-round alternating PG A/B (`ab_pg_w26b.json`, `scale=10`, host load `10.2–15.1`):**
  - `pipe128:uds:64`: `510,552 -> 612,985 TPS` (**`+20.1%`, `1.20×`**, r3 peak **`683,963 TPS`**, `c/fl 2,440.6 -> 2,877.6`).
  - `pipe128:tcp:64`: `540,657 -> 564,295 TPS` (**`+4.4%`, `1.04×`**, r1 peak **`627,834 TPS`**, `c/fl 2,533.4 -> 2,945.6` **`+16.3%`**).
  - `sel:uds:32` `+1.6%`, `su:tcp:32` `+5.6%`, `tpcb:uds:32` `+2.2%`, `tpcb:tcp:64` `+0.1%`; noisy load-skewed cells `sel:uds:1` `-3.4%`, `sel:tcp:32` `-7.2%`, `pipe128:tcp:32` `-13.9%` (r3 cand load `13.5–15.1` vs base `10.5–11.5`; needs drained-host Clamber confirmation).
  - **100% exact parity & resource guardrails:** `hist_rows == expected` (up to `7,887,716` rows) and `sum(abalance) == sum(delta)` 6/6 runs; post-burst idle CPU **`0.000%`**; Idle @ 1M fds **`23.58 MiB`** RSS (`< 25 MiB`, base `23.70 MiB`) and **`0.000%`** CPU.
- **Rebased W38B 3-round alternating PG A/B (`ab_pg_w38b.json`, vs `4d536d95db42`, `scale=10`, host load `10.1–16.7`):**
  - `pipe128:uds:64`: `511,890 -> 543,597 TPS` (`+6.2%`, `2/3` wins, r2 peak **`684,537 TPS`**, `c/fl 2,262.9 -> 2,499.5` `+10.5%`).
  - `pipe128:tcp:64`: `634,341 -> 670,642 TPS` (`+5.7%`, `2/3` wins, r1 peak **`703,281 TPS`**, `c/fl 2,911.6 -> 2,976.3`).
  - `sel:tcp:32` `+7.0%`, `sel:uds:32` `-1.1%` (`2/3` wins), `su:tcp:32` `-1.3%`, `su:uds:32` `-3.5%` (`c/fl 31.7 -> 32.5`, NVMe flush `3.81ms -> 3.95ms`), `sel:uds:1` `-6.5%` (r2 `170.8k -> 169.2k` `-0.9%`); **6/6 exact parity** (`hist_rows == expected` up to `4,592,941` rows, `sum(abalance) == sum(delta)`), post-burst idle CPU **`0.000%`**, Idle @ 1M fds **`23.72 MiB`** RSS (`0.000%` CPU).

**What would falsify it.** Any `pipe128:64` shard-count collapse to `1–2` shards under sustained load, any `sel:uds:1` failure to stay compact, any post-burst or 1M-fd idle CPU `> 0.0%` or idle RSS `>= 25 MiB`, or any PG 19 balance/row parity or `pg_uds_and_select_fast` failure.


## Decision 38A: the replicated class answers a commit from the quorum's memory (W37A, W38A)

**Decision.** On a 3-process cluster started `--durability replicated --fates ...`, a PostgreSQL commit waits for the
quorum that holds it and no longer for its leader's log flush (`Actor::takes_pg_writes`; replication.md, "Decision
(W37A)"). The additions a transaction makes by `SET n = n + x` are looked up at the snapshot it already holds, which
ended the leak that fenced the leader under that pace (replication.md, "Decision (W38A)").

**Evidence** (M5 Max, PostgreSQL 19 `pgbench -M prepared`, one round of 2 s cells, load 4.41 to 5.4, so no bench
record; the latencies are in replication.md). Transactions a second, persisted then replicated:

- TCP: `tpcb_like:1` 84 -> 3,083 (36.5x); `tpcb_like:32` 1,238 -> 11,548 (9.3x); `tpcb_like:64` 2,349 -> 13,763 (5.9x); `select_only:32` 188,347 -> 179,842 (1.0x).
- Unix socket: `tpcb_like:1` 87 -> 3,983 (45.8x); `tpcb_like:32` 1,208 -> 14,505 (12.0x).
- `--pg-shm`: `tpcb_like:1` 92 -> 2,937 (31.8x); `tpcb_like:32` 1,174 -> 15,727 (13.4x).

**What would falsify it.** A replicated commit answered that the surviving members lack after its leader is killed; a
leader fenced by the load above; or balances that differ between members once the load ends.

## Decision 40A: a replicated statement wakes nobody, and a full log ends no session (W40A)

**Decision.** A session holds its replica behind one `Arc` of its own (`Executor::replica`), and a copy of the replica's
handle no longer rings the Raft owner as it drops. Every statement did, several times. While a member's log has no room, a
statement's read barrier, an OID floor and a commit wait for it, to the session's own deadline; a barrier used to be refused
"stalled for room in the log", which ended the client (replication.md, "Decision (W40A)").

**Evidence** (M5 Max, three processes, PostgreSQL 19 `pgbench -M prepared`, three alternating rounds of 1 s cells against
`a490fbcf`, load 5.0 to 7.9, so no bench record). Median transactions a second at 32 clients: `--pg-shm` `tpcb_like` 15,609 ->
19,601 and `simple_update` 18,416 -> 23,832; Unix socket `simple_update` 17,057 -> 19,929; TCP `tpcb_like` 10,831 -> 11,886.
`select_only` is unchanged: TCP 175,805 -> 176,546, shared memory 2,852,690 -> 3,040,577.

**What it doesn't do.** Two open transactions that change one row still conflict: the second is refused `40001` at its
commit, about 0.05% of transactions at 64 clients over 100,000 accounts. PostgreSQL's READ COMMITTED would have its `UPDATE`
wait for the first.

**What would falsify it.** A session told "stalled for room in the log", or a replicated statement that writes nothing and
wakes its member's Raft owner with the leader's lease held.

## Decision 42A: a follower's snapshot never stops its leader (W42A)

**Decision.** The walk that streams a table to a follower hands its rows on with no page held
(`Versioned::for_each_row_at`; replication.md, "Decision (W42A)"). It held each leaf's latch while it waited for the Raft owner
to take the last chunk, and the owner could be applying a commit to that leaf: the leader then answered no PostgreSQL client
again. A 64-client write load reaches it with every member healthy, as a log that fills sends a follower a few entries
behind a whole snapshot.

**Evidence.** With one follower slowed, this branch without the change hung in its first 64-client soak, and with it passed
4 of 4; no client was cut off. At 32 clients against
`main`, Decision 40A's gains included: `--pg-shm` `tpcb_like` 11,318 -> 16,839 and `simple_update` 18,100 -> 21,356
transactions a second, TCP 9,838 -> 10,753 and 12,615 -> 14,793. The soaks, the other cells and the conditions are in
replication.md.

**What would falsify it.** A replicated leader whose clients stop being answered while it streams a snapshot.

## Decision 41B: Dynamic Segmented `CreditLease` Table for `>64`-Client Pipelined PostgreSQL (W41B)

**Decision.** Eliminated the hardcoded 64-slot `CreditLease` table cap (`max(cores, SHARDS)` where `SHARDS = 64`) in `crates/engine/storage/versioned/{credit_lease.rs,version.rs,switch.rs}` that forced every 65th+ concurrent PostgreSQL session onto `lease = None` -> slow-path `begin_with_scratch` + 64-slot linear scan (`claim_slot_index`, `596 ns/tx`) on every transaction (`docs/design/store.md`, Wave 41B):

1. Replaced the flat `Box<[CreditSlot]>` table with doubling `CreditSegment` buckets (`HierarchicalBudget::with_source_segmented`, initial segment sized to host `available_parallelism()` = `self.shards.len().max(1)`, zero picked constants) with an O(1) lock-free per-segment `AtomicU64` free-slot bitmap (`trailing_zeros` + CAS) and `AtomicU32` `non_full_buckets` / `active_buckets` masks.
2. Charged every dynamically grown segment's exact byte footprint (`slots + bitmap + header`) to the database's memory budget before allocating (refusing budget exhaustion with typed `LimboError::MemoryBudget` via `TxnScratch::try_new` and `Clock::begin_inner`), and retired empty dynamic segments back to the OS and budget once concurrency falls back into bucket 0 or `reclaim_idle_credits()` / `Drop` runs.

**Evidence (`w41b_sql_dynamic_lease_sec_prefix`, vs `a490fbcf0063`, Apple M5 Max 18c, full `F_FULLFSYNC`):**
- **Post-fix 128-client 2s `sample` (`pg_w41b_d1_128c_live.sample.txt`):** `begin_with_scratch` dropped `825 -> 0` samples and `claim_slot` dropped `596 ns/tx -> 0` samples. Re-profiling pinned the next remaining 128c wall to `Clock::seal_if_dirty() -> wait_par_lane_past` (`839` samples across `wait_cv.wait` / `RawMutex::lock_slow` / `notify_waiters`, ~10% of shard time) alongside occasional `SocketPlacement` low-shard transitions.
- **5-round alternating paired PG A/B (`ab_pg_w41b.json`, stock PG 19 `pgbench -n -M prepared`, scale 10, host load `6.2–11.9`):**
  - `pipe128:uds:128:16`: **`433,658 -> 928,824 TPS`** median (**`+114.2%`, `2.14×`, `5/5` wins**, peak **`1,008,581 TPS`**, `c/fl 1,977.5 -> 4,374.4`, server CPU `12.34 -> 9.27 µs/tx` `-24.9%`, CV `31.3% -> 21.3%`).
  - `pipe128:uds:96:16`: **`509,976 -> 844,077 TPS`** median (**`+65.5%`, `1.66×`, `4/5` wins**, peak **`939,432 TPS`**, `c/fl 2,268.6 -> 3,831.5`, server CPU `10.29 -> 7.56 µs/tx` `-26.5%`).
  - `pipe128:uds:64:16`: **`622,476 -> 669,333 TPS`** median (**`+7.5%`, `1.08×`, `4/5` wins**, peak **`745,089 TPS`**, server CPU `9.04 -> 7.88 µs/tx`).
  - `sel:uds:1` `+1.6%` (`4/5`), `sel:uds:32` `+1.0%` (`3/5`), `su:uds:32` `-3.0%` (`c/fl 31.9 -> 31.8`); `pipe128:tcp:64` `612.7k -> 507.2k` (`3/5` wins, R2 `725.7k`, host load `9.5–10.9`).
  - **10/10 exact parity** (`hist_rows == expected` up to `11,708,783` rows, `sum(abalance) == sum(delta)`), post-burst idle CPU **`0.000%`** on all 10 runs, Idle RSS @ 1M fds **`23.62 MiB`** (`< 25 MiB`, base `23.53 MiB`, `0.000%` idle CPU).

**What would falsify it.** Any 65th–128th concurrent session losing `CreditLease` or `SpareTxn::Warm` in-place reuse (`w41b_dynamic_credit_lease_128_sessions_reuse_in_place`), any dynamic segment growth exceeding the shared memory budget or leaking bytes after drop, any `begin_with_scratch` sample at 128c, any PG 19 balance/row parity failure, or Idle RSS @ 1M fds `>= 25 MiB`.

## Decision 48A-1: `PgCatalog`, `PgDatabases`, `pg_database`, `current_database()`, and Shared Multi-Group `postgres-raft.log` (W48A-1)

**Decision.** Built the Option-B-ready multi-database foundations on one unified path across standalone and replicated modes (`R48 §4.1–4.2`, `§4.4`, `§4.6–4.7`):

1. **Pure sans-IO catalog (`crates/amphora/src/postgres/catalog.rs`):** `PgCatalog { epoch, databases }` and `DatabaseRow { oid, name, owner, state, home, lead, ranges }` separate PostgreSQL database OIDs (`postgres` = OID `5`) from monotonic Raft `GroupId`s (`postgres` = `GroupId(1)`) and carry an Option-B-ready serializable `RangeMap` (empty in Option A = all tables at `home`). Pure `resolve_login(database, user)` resolves exact matches first, role-name defaults to `postgres`, unknown names to fatal `3D000`, and `Creating`/`Dropping` states to fatal `57P03`.
2. **Node-side `PgDatabases` and RAII `DatabaseTarget` (`crates/amphora/src/postgres/databases.rs`, `daemon.rs`, `listener.rs`):** Replaced `DaemonContext`'s single `Option<PgRuntime>` and `Listener`'s standalone fields with `Arc<PgDatabases>` (`control` held directly for zero-map-lookup `postgres` logins, `catalog: RwLock<Arc<PgCatalog>>`, `open: RwLock<BTreeMap<GroupId, Arc<PgDatabase>>>`, and `shared_log: Option<SharedPgLog>` dropped last). Login resolves once in `open_pg_executor` (zero per-statement lookup overhead), binding an RAII `DatabaseTarget` held by `Executor` that keeps exact live session counts across disconnects and unwinds.
3. **Dynamic `pg_catalog.pg_database`, bare table aliases, and `current_database()` (`pg-parser/src/gram.rs`, `postgres/catalog.rs`, `execute.rs`, `portal.rs`):** Ports PostgreSQL 19's `alias_clause` (`ColId` and `ColId '(' name_list ')'`) and `table_ref: select_with_parens opt_alias_clause` natively in `amphora-pg-parser` (zero pre-parse SQL string rewriting). Rewrites `current_database()` (`name`, OID `19`), `pg_catalog.pg_database` / unshadowed unqualified `pg_database` via the reserved `__amphora_pg_database` CTE (18 PostgreSQL 19 `FormData_pg_database` columns driven by `PG_DATABASE_COLUMNS`, exposing `datfrozenxid`/`datminmxid` as unsigned 32-bit `oid` OID `26` until `pg-analysis` lowers native `xid` I/O), and `psql \l` helpers (`pg_get_userbyid` and `pg_encoding_to_char` with PG 19 `STRICT` `NULL -> NULL` and unknown-encoding `''` semantics; `array_to_string`/`array_length` on `datacl` and legacy `daticulocale` strictly scoped to aliases of rewritten `pg_database` relations while respecting lexical CTE shadowing) in the parsed AST after `refuse_reserved_amphora_names` (including CTE names), gated by an O(1) keyword pre-filter so user OLTP statements incur zero AST traversal.
4. **Shared multi-group `postgres-raft.log` (`database/replicated.rs`, `postgres/runtime.rs`):** `start_postgres` accepts `MemberOpen<'_>` directly; `SharedPgLog::open` reopens existing 1-group `Own` `postgres-raft.log` files in place with `max_groups = single_block_group_capacity(block)` (`(block - persist_len(0)) / PERSIST_GROUP_LEN` = `41` at 4 KiB blocks, `168` at 16 KiB blocks, derived from `hyper-log`'s persist-record layout with zero hardcoded constants) while keeping identical segment, cache, and `Waits::Never` settings (`docs/design/replication.md`).

**What would falsify it.** Reopening an existing 1-group `Own` `postgres-raft.log` failing to recover Group 1 or admit Group 2 (`w48a_a_one_group_log_reopens_holding_more`), any session leak in `PgDatabase::sessions()` on disconnect/unwind, stale `pg_database` rows after a `PgCatalog` update, real `psql` failing `SELECT current_database();`, `SELECT oid, datname FROM pg_database;`, or `\l`, or any single-database throughput/flush/RSS regression.

## Decision 48A-3: Live `CREATE DATABASE`, `DROP DATABASE`, `GroupHost`, & Per-Database Isolation (W48A-3)

**Decision.** Wired full PostgreSQL 19 multi-database lifecycle across standalone and replicated modes on one unified state machine (`R48 §4.1–4.4, §4.7`):

1. **Native PG 19 parser actions (`crates/pg-parser/src/{tree.rs, gram.rs}`):** Ported `CreatedbStmt` (`CREATE DATABASE name [WITH] [OWNER | ENCODING | TEMPLATE | CONNECTION LIMIT | TABLESPACE | ...]*`, Bison rules `1528..=1542`) and `DropdbStmt` (`DROP DATABASE [IF EXISTS] name [[WITH] (FORCE)]`, Bison rules `1550..=1556`), raising the verified PG 19 ported action count `579 -> 601`.
2. **Durable control-group catalog (`__amphora_pg_databases`, `postgres/catalog.rs`, `postgres/host.rs`):** Persists the `PgCatalog` (`epoch`, monotonic never-reused `next_group_id` starting at `2`, monotonic `next_db_oid` starting at `16384`, `next_op`, `databases`, and bounded in-flight `drop_reports`) inside reserved internal table `__amphora_pg_databases` in control group `postgres` (`GroupId(1)`, protected from user SQL by `refuse_reserved_amphora_names`). Mutations run atomically via `propose_pg_prepared_sync` (leader OR follower, retrying on MVCC conflict) in replicated mode and serialized Versioned transactions in standalone mode.
3. **Pure sans-IO reconciler & event-driven `GroupHost` (`crates/amphora/src/postgres/host.rs`, `databases.rs`, `daemon.rs`):**
   - Pure `reconcile(want: &PgCatalog, have: &BTreeMap<GroupId, Held>) -> Vec<HostAction>` (`Open`, `Close`, `Remove`, `Report`) drives all group lifecycle transitions with zero I/O or hidden state.
   - Dedicated `amphora.pg-host` thread wakes event-driven on Group 1 apply/snapshot-install/live-voter changes (`ReplicaHandle::set_on_change`), Group `2+` elections/applies/fences, and standalone catalog commits (`ZERO` polling loops, `ZERO` file I/O on Raft owner threads).
   - User database files live strictly under group-named `<data_dir>/pg/<group_id>/db` (never database-name paths), share the node's single `postgres-raft.log` (`SharedPgLog`) and single `MuxPeerHub` (`ZERO` new sender threads or sockets), and account descriptors via `descriptors::process()`.
   - `Creating -> Ready` completes automatically once the new group elects and commits its first entry (crash-recoverable at any step).
   - `Dropping`: refuses new logins (`57P03`), checks live sessions across all reachable voters (reverts to `Ready` with `55006` if any live member reports active sessions without `WITH (FORCE)`), detaches from `MuxPeerHub`, joins the owner thread, removes `<data_dir>/pg/<group_id>/` and the WAL group from `SharedPgLog`, then deletes the catalog row. Stopped followers clean up stale `<data_dir>/pg/<group_id>/` and WAL groups automatically upon rejoin because `GroupId` is never reused.
4. **Per-database failure isolation (`host.rs`, `databases.rs`, `daemon.rs`):** Daemon-wide `DaemonContext::fence` applies ONLY to `state.db` (`GroupId(0)`) and control group `postgres` (`GroupId(1)`). If any user database group (`GroupId(2+)`) ends or fences (or is quarantined damaged on shared WAL open), ONLY that group is marked unavailable (`57P03` for new logins, `57P01` for evicted sessions) while `postgres` and all other databases keep serving reads and writes uninterrupted.
5. **PostgreSQL 19 SQLSTATE contract (`execute.rs`, `catalog.rs`):**
   - Inside transaction block (`BEGIN` or multi-statement implicit block): `25001` (`active_sql_transaction`).
   - Duplicate database name: `42P04` (`duplicate_database`).
   - Missing database: `3D000` (`invalid_catalog_name`), or `NOTICE` (`00000`) + `DROP DATABASE` for `DROP DATABASE IF EXISTS`.
   - Dropping `postgres`, session's current DB, or DB with live sessions without `WITH (FORCE)`: `55006` (`object_in_use`).
   - Login while `Creating`, `Dropping`, or group unavailable: `57P03` (`cannot_connect_now`).
   - Shared WAL group capacity (`41` on 4 KiB blocks, `168` on 16 KiB blocks) reached: `53400` (`configuration_limit_exceeded`).
   - `CREATE DATABASE` / `DROP DATABASE` execute off the `hyper-rt` shard via `DatabaseOpWaiter` (`CommitState::DatabaseOp`) so no shard blocks while consensus completes.

**What would falsify it.** Cross-database row leakage (`w48a_a_session_sees_only_its_database`), any SQLSTATE mismatch (`w48a_3_sqlstate_contract`), failure to recover persisted or mid-`Creating` databases across restarts (`w48a_a_create_cut_at_every_step_ends_ready`), leftover `<data_dir>/pg/<g>/` or WAL groups after `DROP DATABASE` including on a stopped-and-rejoined follower (`w48a_a_dropped_database_leaves_no_file_or_log_group`), Group 2 loss fencing the daemon or blocking `postgres`/Group 3 (`w48a_one_database_lost_leaves_the_rest`), or CRUD/isolation/failover failure in a created database (`w48a_3_replicated_crud_isolation_and_failover_in_created_database`).

## Decision 48A-4: Multi-Database Leader Spreading, Catch-Up Hand-Over, Failure Reassignment, & Per-DB `target_session_attrs=read-write` (W48A-4)

**Decision.** Spread PostgreSQL database Raft leaders evenly across live voters with zero new wire RPCs (`R48 §4.6–4.7`), zero polling loops (`event-driven`), zero picked constants (`no-picked-constants`), and zero single-database Idle RSS impact (`HostThreadState::Parked` preserved when only `postgres` exists):

1. **Named leader placement & rebalancing via `placement::shard_manager::rebalance` (`placement/shard_manager.rs`, `postgres/catalog.rs`, `postgres/host.rs`):**
   - Added pure `Capacity::unit_counts()` (`ppm(k, PPM) == k` exact integer leader counts up to `u32::MAX`, zero rounding or magic constants).
   - Pure sans-IO `choose_initial_lead(catalog, live_voters, control_leader)` picks the least-loaded live voter for `CREATE DATABASE` (accounting for control group `postgres` `GroupId(1)` at its actual current Raft leader), spreading sequentially created databases across all live voters immediately (`[2, 2, 2]` for 6 DBs, `[3, 3, 2]` for 8 DBs).
   - Pure sans-IO `rebalance_database_leaders(catalog, all_voters, live_voters, control_leader)` and `PgCatalog::rebalance_leaders(...)` pin `postgres` (`GroupId(1)`) at `control_leader`, reassign any non-`Dropping` database whose `row.lead` is dead/absent from `live_voters`, and invoke `placement::shard_manager::rebalance` (which enforces *never overshoot*, converging in `<= N` moves with zero oscillation).
   - Group 1's leader runs `maybe_rebalance_leaders_on_leader` event-driven inside `GroupHost` whenever `want.databases.len() > 1` and `live_voters.len() >= quorum` (triggered by catalog changes, failovers, disconnects, and rejoins).
2. **Targeted catch-up hand-over & seamless in-flight PG writes (`database/replicated.rs`, `postgres/host.rs`):**
   - Pure `reconcile(want, have)` models per-group leadership explicitly via `GroupLeadership::{Follower, Leader { node, term, live_voters, transfer_attempted }}` (`no-implicit-states`) and emits `HostAction::TransferLeader { group, target }` when `target != node`, `target` is in `group`'s live voters, and `(term, target)` has not already been dispatched in the current term (settling `Creating` onto `row.lead` before reporting `Ready` so a newly created database's first write never races with an immediate post-`Ready` transfer).
   - Non-blocking `ReplicaHandle::try_transfer_leader(to, until)` enqueues `Input::Transfer { to, until, response: None }` via `Room::place` without blocking `amphora.pg-host`; `hyper-raft` drives any remaining catch-up appends and sends `MsgTimeoutNow` with zero new wire messages, waking `GroupHost` via `on_change` on leadership change or election-timeout settlement (`transfer_completed`).
   - `Actor::puts_pg_writes` holds arriving PostgreSQL writes in `waiting` while `lead_transferee().is_some()` so writes arriving mid-hand-over forward cleanly to the new leader instead of surfacing `Dropped::Transferring`.
   - `Actor::compute_live_voters` combines `progress.recent_active` with per-voter last-heard ticks within Raft's `election_tick + quorum_patience` window (while dropping peers immediately on `PeerDisconnected` or `Verdict::Suspected`), eliminating false `live_voters` drops when `MsgCheckQuorum` resets `recent_active`.
3. **Per-database `pg_is_in_recovery()` & `libpq target_session_attrs=read-write` (`postgres/listener.rs`, `execute.rs`, `session.rs`):**
   - Each session binds its connected database's own `ReplicaHandle` at login (`open_pg_executor`), so startup `ParameterStatus(in_hot_standby)` and both Simple and Extended `pg_is_in_recovery()` / `pg_catalog.pg_is_in_recovery()` report per-database leadership (`f` on that database's leader, `t` on its followers).
   - Stock PostgreSQL 19 `libpq` (`host=n1,n2,n3 port=p1,p2,p3 dbname=<db> target_session_attrs=read-write`) routes each database directly to its own Raft leader node and re-routes after node failure, while direct follower connections still forward writes transparently to the database's leader.

**What would falsify it.** Unbalanced leader placement or oscillation across 1..=8 databases (`w48a_4_rebalance_spreads_1_to_8_databases_evenly_and_never_oscillates`), failed dead-leader reassignment or rejoin rebalance (`w48a_4_rebalance_reassigns_dead_leader_and_rebalances_on_rejoin`), duplicate/premature `TransferLeader` emission (`w48a_4_reconcile_emits_transfer_leader_only_for_live_target_once_per_term`), 6 live databases failing to converge to `[2, 2, 2]` with exact per-DB Simple & Extended `pg_is_in_recovery()` (`w48a_4_databases_spread_leaders_across_all_three_nodes`), PG 19 `psql target_session_attrs=read-write` landing on a non-leader or direct follower writes failing (`w48a_4_libpq_target_session_attrs_routes_each_database_to_its_own_leader`), failure/rejoin losing rows or failing to rebalance back to `[2, 2, 2]` (`w48a_4_leader_moves_after_failure_and_rebalances_on_rejoin`), or clean single-database Idle RSS exceeding `24.5 MiB` at `1M` fds.

## Decision 48A-5: Multi-Database Scaling Proof, Catalog-Only `GroupHost` Wakeups, & Per-DB Idle Memory (W48A-5)

**Decision.** Eliminate the shared multi-database `GroupHost` wakeup/reload storm exposed by Step 1 live profiling (`R48 §4.7`) and prove 1/2/4/8-database Multi-Raft Option A scaling, flat shared-WAL flush rate, mid-load leader-kill balance conservation, and per-DB idle memory on ONE 3-node cluster:

1. **Root cause fixed (`replication.rs`, `database/replicated.rs`, `postgres/host.rs`):**
   - On `61018020d`, `Actor::refresh()` invoked `self.control.notify_change()` on every PG commit across every database, and `HostRunner::reload_control_catalog()` ran `Database::connect()` + two SQL `SELECT` queries against `postgres.db` on every wakeup. With `>= 2` databases, `amphora.pg-host` continuously pinned MVCC snapshots on `postgres.db` across all 3 nodes, keeping `amphora-vckpt` spinning in `collect_if_idle -> VTree::sweep_sealed_undo` (`76–79%` of wall time on Nodes 1 & 3) and starving `postgres`'s `amphora.pg-replica` in `RawRwLock::lock_exclusive_slow` (`63–74%` of apply time), collapsing 2-DB UDS `simple_update` to `24.5k` (`1.06×`).
   - Fix (one unified event-driven path, `0` toggles, `0` picked constants): track `__amphora_pg_databases`'s root tree in `Machine::pg_databases_trees` so `Machine::changes()` stays constant across plain user-table writes and increments on any catalog write, DDL, snapshot install, or seed; publish `Control::catalog_changes` (`ReplicaHandle::catalog_changes()`); ring `on_change` in `Actor::refresh()` only on first apply (`0 -> >=1`, `Creating -> Ready`) or `catalog_changes` transitions (status/leader/live-voter/fence/transfer transitions already ring `on_change` in `publish_status`/`settle_transfer`); and skip `load_persisted_catalog()` in `HostRunner::reload_control_catalog()` when `control_replica.catalog_changes()` is unchanged.
2. **Measured 1/2/4/8-Database Scaling on ONE 3-Node Cluster (Apple M5 Max 18-core Mac, `--durability replicated --fates 1=a,2=b,3=c`, `ulimit -n 8192`, stock PG 19 `pgbench -M prepared -n`, 3 rounds × `-T 8`, `c=32/j=8` per DB for 1/2/4 DBs and `c=16/j=4` per DB for 8 DBs, `bench/w48a_multidb_bench.py`, `0.0s` stalled, `0` shed records, `30/30` exact balance conservation across all 3 nodes):**

   | Workload | 1 DB (`[1,0,0]`) | 2 DBs (`[1,1,0]`) | 4 DBs (`[2,1,1]`) | 8 DBs (`[3,3,2]`) | Notes |
   |---|---:|---:|---:|---:|---|
   | **UDS `simple_update`** | `27,771` TPS (`p50 0.99ms`, `p99 5.64ms`) | **`41,883` TPS (`1.51×`, `p99 5.88ms`)** | **`53,019` TPS (`1.91×`, `p99 7.77ms`)** | **`48,118` TPS (`1.73×`, `p99 13.69ms`)** | Beats Gate 0 (`35.0k` @ 2 DBs by `+19.7%`, `41.6k` @ 4 DBs by `+27.4%`); reaches `R48`'s `~54k` single-Mac CPU ceiling (`max 53,886`) |
   | **TCP `simple_update`** | `21,337` TPS (`p99 6.47ms`) | `27,006` TPS (`1.27×`, `p99 5.83ms`) | `27,956` TPS (`1.31×`, `p99 8.11ms`) | `25,253` TPS (`1.18×`, `p99 9.48ms`) | Beats Gate 0 TCP (`19.9k -> 23.6k -> 22.5k`), capped by macOS `lo0` loopback |
   | **UDS `tpcb_like`** | `19,938` TPS (`p99 5.87ms`) | **`31,500` TPS (`1.58×`, `p99 5.69ms`)** | **`41,092` TPS (`2.06×`, `p99 9.67ms`)** | `35,090` TPS (`1.76×`, `p99 28.23ms`) | `30/30` DB balance conservation & 3-node agreement (`0.008–0.026%` OCC `aid` aborts) |
   | **TCP `tpcb_like`** | `16,620` TPS (`p99 5.99ms`) | `19,808` TPS (`1.19×`, `p99 6.51ms`) | `19,669` TPS (`1.18×`, `p99 13.74ms`) | `18,345` TPS (`1.10×`, `p99 11.41ms`) | `30/30` DB balance conservation & 3-node agreement |
   | **UDS `select_only`** | `372,032` QPS (`p50 0.058ms`) | `644,541` QPS (`1.73×`) | `654,472` QPS (`1.76×`) | **`728,189` QPS (`1.96×`, `p50 0.056ms`)** | `0.000%` aborts, linear read spread across all 3 leaders |
   | **`--pg-shm` `select_only`** | **`4,507,796` QPS (`p50 3us`, `p99 10us`)** | `3,397,362` QPS (`p50 4us`) | `2,441,923` QPS (`p50 2us`) | `2,544,100` QPS (`p50 2us`) | 1 DB already saturates all 18 cores on one Mac (`10.0` server + `8` client cores) |

3. **Measured Per-Database Idle Memory (3-node live cluster, `ulimit -n 8192`, zero client load):**
   - `1 DB`: mean `41.10 MiB` `ps RSS` / `19.33 MiB` macOS `footprint` dirty / `66.3` threads per node.
   - `2 DBs`: mean `43.22 MiB` RSS / `21.00 MiB` dirty / `76.0` threads.
   - `4 DBs`: mean `47.20 MiB` RSS / `25.00 MiB` dirty / `91.3` threads.
   - `8 DBs`: mean `55.75 MiB` RSS / `34.00 MiB` dirty / `121.7` threads.
   - **Marginal cost per idle database (1 -> 8 DBs):** **`2,142 KiB` (`2.09 MiB`) `ps RSS`** and **`2,146 KiB` (`2.10 MiB`) `phys_footprint` dirty** (`~7.9` per-group replica/storage threads per DB per node; `0` added peer sender threads — constant `6` per node).
4. **Remaining 3-Host Scaling Projection (`R48 §4.7`, `§5.8` — modeled, not yet run on 3 separate hosts):**
   - On one 18-core Mac, 4 active databases saturate CPU (`~53k` UDS `simple_update` TPS across 3 co-located nodes + 128 `pgbench` clients), matching `R48 §5.8`'s modeled `~54k` single-host ceiling. Across 3 dedicated hosts (`3 × 18` cores with real NICs eliminating single-host CPU & `lo0` sharing), Option A projects `~140k–155k` aggregate `simple_update` TPS over 6–8 databases (clearing the `R48 §4.7` `100k` 3-host bar) and `~13.5M` aggregate `--pg-shm` `select_only` QPS.

**What would falsify it.** 2-DB UDS `simple_update` dropping below `33.25k` or `< 1.5×` 1 DB, 4-DB UDS `simple_update` dropping below `39.5k`, per-node shared WAL (`postgres-raft.log`) flush rate scaling with database count instead of staying flat with rising commits/flush (`w48a_flushes_do_not_grow_with_databases`), or any lost acknowledged transaction / balance mismatch across 4 databases during mid-load 2-leader node kill and rejoin (`w48a_5_multi_database_leader_kill_conserves_all_balances`).

## Decision 49-1: Cluster-Wide `RangeMap`, Composite PKs, PG-Equality Routing, and Lock-Free `range_epoch` Publication (W49-1)

**Decision.** Option B intra-database multi-Raft splitting starts from one authoritative catalog and one pure sans-IO routing core so unsplit Option A databases pay zero heap allocations while split databases route every statement cleanly across `Ordered`, `Hashed`, and `Local` tables:

1. **Cluster-wide external group allocation in `Directory` (`crates/amphora/src/reshard/directory.rs`):**
   - `Directory` now persists `Allocation::{Sequential, External}` (`#[serde(default)]` defaults to `Sequential`, keeping all existing single-table directories unchanged).
   - `PgCatalog` (`crates/amphora/src/postgres/catalog.rs`) owns the single monotonic cluster-wide `next_group_id` counter. `PgCatalog::allocate_range_group` reserves a cluster-unique `GroupId` inside `reserved_groups` and passes it into `Directory::propose_with_group`, while `Directory::with_external_root` + `Directory::begin` in `Allocation::External` mode validate `op.to.0 >= self.next_group`, refuse duplicate groups, and advance `self.next_group = op.to.0 + 1` so interleaved allocations across multiple tables/databases (e.g., `A -> 4, B -> 5, A -> 6`) validate and survive cold replay without ever colliding.
   - `TableRanges` tracks per-group preferred leaders (`leads: BTreeMap<GroupId, NodeId>`) synced across `Split`/`Merge`/`Move`/`Flip` and bumps `epoch.version` on span flips and `epoch.conf_version` on leader changes. `PgCatalog::deserialize` runs `validate_ranges()` at the decode boundary, refusing `CONTROL_GROUP_ID` reuse, broken directories, duplicate non-home groups across tables/databases, or `next_group_id` regressions.
2. **Physical shared-WAL admission cap (`PgCatalog::distinct_physical_groups()`):**
   - `PgCatalog::distinct_physical_groups()` unions `CONTROL_GROUP_ID`, every cataloged database `home` (including `Creating`, `Ready`, and `Dropping` rows until teardown removes them), every group in every `TableRanges` directory, every `DatabaseRow::local_holders` entry, and every `reserved_groups` entry into one deduplicated `BTreeSet<GroupId>`.
   - Both `begin_create` and `allocate_range_group` (plus `add_local_holder`) enforce `distinct_physical_groups().len() + delta <= max_groups` BEFORE mutating, refusing overflow with typed `CatalogError::TooManyGroups` -> PG SQLSTATE `53400` (`configuration_limit_exceeded`).
3. **Multi-column composite `PRIMARY KEY` end-to-end (`gram.rs`, `utility.rs`, `execute.rs`):**
   - Ported `TableElement: TableConstraint` (rule `497`, hash `0xfd2f_9ec2_19c8_d787`) in `crates/pg-parser/src/gram.rs`, lifted the single-column PK cap in `crates/pg-analysis/src/utility.rs` for both `CREATE TABLE ... PRIMARY KEY (c1, c2, ...)` and `ALTER TABLE ... ADD PRIMARY KEY (c1, c2, ...)` up to `INDEX_MAX_KEYS` (`32`), automatically marking all PK columns `NOT NULL` and rejecting duplicate key columns (`42701`) and second PKs (`42P16`).
   - `Catalog::read_primary_key` in `crates/amphora/src/postgres/execute.rs` reads all PK columns in exact key order via quote- and paren-safe `parse_index_key_columns`.
4. **Pure PG-equality `KeyMap` encoding and sans-IO statement router (`crates/amphora/src/postgres/ranges.rs`):**
   - `KeyMap::derive_for_pk` maps single-column integer/OID PKs (`int2`/`int4`/`int8`/`oid`) to `KeyMap::Ordered`, all other single-column or composite PKs (including `text`/`varchar`/`bpchar`/`uuid`/`numeric`/`float4`/`float8`/`date`/`timestamp`/`timestamptz`/`bytea`/`bool`) to `KeyMap::Hashed { columns: Vec<HashedColumn> }` (storing each PK column's `(attnum, type_oid)`), and keyless tables (e.g., `pgbench_history`) to `KeyMap::Local`.
   - `encode_key_pos` canonicalizes values to PostgreSQL equality before hashing (blake3) so values equal under PG `=` always hash identically: exact integer promotion across `int2`/`int4`/`int8`, canonical `numeric` (stripping leading/trailing fractional zeros and unifying `-0` to `0`, preserving `NaN`/`±Infinity`), IEEE-754 float canonicalization (`-0.0 -> +0.0`, canonical `NaN`, lossless `float4 <-> float8` cross-checks without `as` casts), `bpchar` trailing-space trimming, canonical 16-byte `uuid`, and `text`/`varchar` byte identity. Session-`TimeZone`-dependent `STABLE` cross-type comparisons (such as `timestamptz = timestamp` / `date`, marked `volatile == b's'` in vendored PG 19 `pg_proc.dat`) are rejected by `classify_btree_op` and fall back to `RouteDecision::FullScan`.
   - `StatementKeyExtractor::extract` uses an iterative bounded DNF pass (zero recursion, zero `unsafe`, zero `#[allow]`) over `SELECT`/`INSERT`/`UPDATE`/`DELETE`, classifying omitted/dynamic PK `INSERT`s and PK-modifying `UPDATE`s as `RouteDecision::UnsupportedSplit` so future Option B waves never silently misroute them.
   - `route_statement` short-circuits to `RouteDecision::Home(home)` with exact `0` heap allocations when `ranges.is_empty() && local_holders.is_empty()`. For `KeyMap::Local` tables, `INSERT` pins to `txn_group.unwrap_or(home)` while reads/updates/deletes scan `{home} ∪ active_span_groups ∪ local_holders` even when `ranges` is empty (`local_holders` non-empty).
5. **Lock-free `range_epoch` publication across `PgDatabases`, `Prepared`, `Portal`, and `FusedBatch` (`databases.rs`, `portal.rs`, `execute.rs`):**
   - `PgDatabase` holds an `AtomicU64` `range_epoch` (`0` iff both `ranges` and `local_holders` are empty; strictly monotonic on any `TableRanges` or `local_holders` change) paired with `RwLock<Arc<LiveRanges>>`.
   - `PgDatabases::register_open` takes `self.catalog.read()` under the same `RwLock` as `PgDatabases::set_catalog` (`self.catalog.write()`), initializing newly registered handles from the authoritative catalog row so a split racing `register_open` is never overwritten by a stale `DatabaseSpec.row`.
   - Every `Prepared`, `Portal` (`Run::Rows`, `Run::ChangeTemplate`, materialized `Run::FusedInsert`), and buffered `FusedBatch` stamps `range_epoch`. On `range_epoch == 0`, `Executor::current_range_epoch()` is one `Acquire` atomic load (`0` heap allocations, keeping warm `bind_execute` at exact `0` allocations). As soon as `range_epoch != 0` (including mid-transaction between `Bind` and `Execute`, or between buffered `FusedBatch` append and `Sync` flush), `bind_execute` yields `Ok(None)` immediately, `run_portal` and `flush_fused` detect the epoch mismatch, refresh routing against live `LiveRanges`, and refuse non-home routes cleanly with `0A000` (until Wave 2/3 remote dispatch lands) with zero rows leaked onto `home`.

**Evidence.** Verified by `w49_1_interleaved_cluster_group_allocations_cold_replay_and_collision_refusal`, `w49_1_physical_wal_admission_enforces_cap_across_homes_ranges_and_local_holders`, `w49_1_composite_pk_ddl_and_pg_equality_hashed_routing_work_end_to_end`, `w49_1_pgbench_statements_and_local_history_route_correctly`, `w49_1_split_racing_register_and_between_bind_and_execute_reroutes_immediately`, and `w49_1_unsplit_database_routing_allocates_exact_zero_heap_bytes` (`crates/amphora/src/postgres/ranges.rs`), plus `w49_1_parse_create_table_with_composite_primary_key_constraint` (`crates/pg-parser/src/gram.rs`) and `w49_1_composite_pk_ddl_create_and_alter_accept_multi_column_keys` (`crates/pg-analysis/src/utility.rs`).

**What would falsify it.** Any unsplit routing path or warm `bind_execute` allocating `> 0` heap bytes (`db::allocs::count_exact`), any split racing `register_open` or arriving between `Bind`/`FusedBatch` and `Execute`/`Sync` silently reading or writing a non-home key on `home`, any pair of PG-equal PK values hashing to distinct `u64` positions, any session-`TimeZone`-dependent predicate pruning away a matching range, or any `Directory` external group allocation colliding across interleaved tables or exceeding `max_groups`.

## Decision 49-2: Stateful Single-Group Remote Execution (`MUX_PG_REMOTE`), Multi-Group Read Scatter-Gather, & Zero-2PC Routing (W49-2)

**Decision.** Wire `W49-1`'s live `(RangeMap, local_holders, range_epoch)` routing to real multi-range single-group execution across nodes with **zero xgroup coordinator and zero 2PC holds**, preserving exact `0` heap allocations and `0` idle threads on unsplit Option A databases:

1. **Multi-range hosting on shared infrastructure (`crates/amphora/src/postgres/{host,databases}.rs`):**
   - `GroupHost::reconcile` and `PgDatabases` host `{row.home} ∪ row.ranges.all_groups() ∪ row.local_holders` reusing the single node-wide `SharedPgLog` (`postgres-raft.log`) and `MuxPeerHub`, spreading range leaders via `TableRanges::leader_of` while keeping home-only Option A databases 100% idle/parked.
   - `PgDatabases::ensure_local_holder` / `host::ensure_local_holder_durable` durably record any non-home `group` in `DatabaseRow::local_holders` via Group 1 (`PgCatalog::add_local_holder`) BEFORE acknowledging the first `KeyMap::Local` write targeting that group, so `pgbench_history` rows remain visible across restarts and multi-group scans.
2. **Multiplexed peer RPC over `MUX_PG_REMOTE = b'X'` (`serve.rs`, `daemon.rs`, `postgres/remote.rs`):**
   - Uses stream tag `MUX_PG_REMOTE = b'X'` (avoiding `b'Q'` collision with native SQLite wire `SQL`) with lazy per-peer bounded `PgRemoteOutbound` queues and vectored `write_mux_batch` senders spawned only on first remote hop (`sender_thread_count() == 6` at idle on a 3-node cluster). On peer disconnect or reconnect replacement, `MuxPeerHub::reset_pg_remote_peer` resets stale half-closed sockets and `to_peer_pg_remote` retries once on a fresh dial so peer restarts never drop RPC frames (`CLAUDE.md §3`).
   - `RemotePgHub` runs a lazy bounded worker pool (`0` idle threads), event-driven `RemoteRpcWaiter` (`Waker`, zero polling), bounded FIFO `(txn_id, req_id)` `CompletedCache` for idempotent `Commit` retry across link drops, session deadline reaping, `LocalGroupTxn` unified execution, and bounded `HopMetrics` (`SNAPSHOT_CHUNK_TARGET_BYTES / size_of::<HopSample>()` = `2,048` samples).
3. **Explicit single-group `ActiveGroupTxn` & zero-overhead unsplit fast path (`postgres/execute.rs`):**
   - When `current_range_epoch() == 0 && group_txn.is_none()`, `simple_query`, `extended`, `bind_execute`, and `sync` take the untouched unsplit path (`0` heap allocations verified by `db::allocs::count_exact`).
   - When `current_range_epoch() != 0`, `Executor` evaluates range routing BEFORE home-group `ReadIndex` (avoiding follower-gateway `NotLeader` traps), pins explicit `BEGIN` blocks lazily on first routed statement to `ActiveGroupTxn::{HomeLocal, LocalRange, Remote}`, attaches deduplicated `RouteFence` entries onto every write commit, aborts active/in-flight remote transactions best-effort in `Drop for Executor` (leaking `0` sessions/locks on TCP disconnect), and refuses cross-group writes/transactions cleanly with `0A000` until `W49-3` Parallel Commits.
   - Read-only multi-group `SELECT`s (`MultiGroup`/`SpanScan`/`FullScan` without `DISTINCT`/`GROUP BY`/`HAVING`/`ORDER BY`/`LIMIT`/`OFFSET`/`FOR UPDATE`/set-ops/joins) fan out in parallel via `CommitState::RemoteGather` across `{home} ∪ active_span_groups ∪ local_holders` and merge plain row unions or ungrouped `COUNT`/`SUM`/`MIN`/`MAX` via `decode_wire_select_result` / `encode_wire_select_result`.

```mermaid
sequenceDiagram
    participant C as PG Client
    participant GW as Gateway Node (Executor + RemotePgHub)
    participant C1 as Control Group 1 (PgCatalog)
    participant RL as Range Leader Node (RemotePgHub + Raft)

    C->>GW: BEGIN
    GW-->>C: CommandComplete("BEGIN") (0 hops)
    C->>GW: UPDATE pgbench_accounts ... WHERE aid = 75000
    GW->>RL: MUX_PG_REMOTE BeginAndExec(txn_id, req=1, RouteFence)
    RL-->>GW: Wire(UPDATE 1) [ActiveRemoteSession pinned]
    GW-->>C: UPDATE 1
    C->>GW: SELECT abalance FROM pgbench_accounts WHERE aid = 75000
    GW->>RL: MUX_PG_REMOTE Exec(txn_id, req=2)
    RL-->>GW: Wire(RowDescription + DataRow + SELECT 1)
    GW-->>C: abalance
    C->>GW: INSERT INTO pgbench_history (...)
    opt First KeyMap::Local write on non-home group
        GW->>C1: ensure_local_holder(db, group) [durable before ack]
        C1-->>GW: Committed
    end
    GW->>RL: MUX_PG_REMOTE Exec(txn_id, req=3)
    RL-->>GW: Wire(INSERT 0 1)
    GW-->>C: INSERT 0 1
    C->>GW: END (COMMIT)
    GW->>RL: MUX_PG_REMOTE Commit(txn_id, req=4, RouteFence)
    Note over RL: Single-group Raft apply checks RouteFence (0 holds / 0 2PC), caches reply in CompletedCache
    RL-->>GW: Wire(COMMIT)
    GW-->>C: CommandComplete("COMMIT")
```

**Per-Hop Remote CPU Budget (`relentless-ceiling`, `R48 §5.8` budget `<= 49.26 us/hop` on `--release`):**
- Release (`--release`, `w49_2_stock_simple_update_across_two_and_four_populated_ranges_conserves_balances`, 3-node 4-range, `300` remote txns / `1,200` hops, `1,277` samples, `2026-12-17`):
  - `hops/remote_txn = 4.00` (`BeginAndExec(UPDATE)`, `Exec(SELECT)`, `Exec(INSERT)`, `Commit`)
  - `gateway_work_us/hop = 4.19` (`p50 = 3.62 us`, `p99 = 15.50 us`) — **11.7× under** R48's `49.26 us/hop` transport/routing ceiling.
  - `queue_wait_us/hop = 6.61` (`p50 = 4.75 us`, `p99 = 38.92 us`) — combined gateway + queue overhead `10.80 us/hop` (`8.37 us` p50), **4.5× under** `49.26 us/hop`.
  - `leader_work_us/hop = 334.75` (`p50 = 303.08 us`, `p99 = 62,453.71 us`; `rtt p50 = 1,248.75 us`) — includes full SQL parse/compile/execute on `LocalGroupTxn` plus synchronous Raft commit/fsync wait on the `Commit` hop (1 of 4 hops); `W49-8` (`256 groups/node + local multi-range scaling proof`) targets leader-side prepared-statement caching and pipelined `RemoteStmt::Extended` to pull leader-side SQL CPU toward the ceiling.
- Unoptimized debug reference (same workload, `2026-12-17`): `gateway_work_us/hop = 17.93` (`p50 = 16.42 us`), `queue_wait_us/hop = 18.96` (`p50 = 7.92 us`), `leader_work_us/hop = 2,414.22` (`rtt p50 = 8,589.58 us`).

**Evidence.** Verified by:
- `tests/w49_multirange_exec.rs::w49_2_a_one_group_transaction_sends_no_hold` (exact 1 Raft entry on target group, 0 on untouched group, 0 on Group 1 across Simple + Extended local/remote `simple-update`; `0A000` on cross-group txns/writes).
- `tests/w49_multirange_exec.rs::w49_2_delayed_pg_write_across_first_split_cutover_same_span_epoch_and_colocated_two_table_commit_is_fenced_at_raft_apply` (all 4 Raft-apply fencing cases on real replicated PG tables over a 3-node cluster).
- `tests/w49_multirange_exec.rs::w49_2_stock_simple_update_across_two_and_four_populated_ranges_conserves_balances` (2-range and 4-range splits strictly inside `1..=100_000`, nonzero Raft commits on all range leaders across all 3 nodes, durable `local_holders` surviving node restart, follower-gateway scatter-gather `SUM(abalance)` and `SUM(delta)` exact conservation).
- `tests/w49_multirange_exec.rs::w49_2_remote_txn_disconnect_and_rollback_leak_zero_state` (abrupt TCP disconnect, explicit `ROLLBACK`, duplicate `Commit` `(txn_id, req_id)` idempotency, `0` leaked `active_remote_txns()` / `pending_client_rpcs()`).
- Unit tests: `reshard::holding::tests::w49_2_*`, `replication::batch_tests::w49_2_*`, `postgres::remote::tests::w49_2_*`, `postgres::ranges::tests::w49_1_*` (exact `0` heap allocs on unsplit routing), `db::allocs::*`, and `tests/meta_ranges_sim.rs` (`22/22`).

**What would falsify it.** Any single-group split-table transaction emitting `> 1` Raft commit or touching Group 1 / sibling groups (`w49_2_a_one_group_transaction_sends_no_hold`), any balance or history drift across 2-range/4-range splits or node restart, any leaked `active_remote_txns()` or `pending_client_rpcs()` after disconnect/rollback/duplicate commit, any non-zero heap allocation on unsplit `range_epoch == 0` routing (`w49_1_unsplit_database_routing_allocates_exact_zero_heap_bytes`), or `--release` per-hop CPU exceeding R48's `49.26 us/hop` budget.

## Decision (W49-3): Durable Invisible PG Intents, Cross-Group Parallel Commits, & Dead-Coordinator Anchor Recovery (2026-12-17, AC-T1.14.4, T-T1.14.4)

**Context.** W49-2 (`AC-T1.14.3`) pinned single-group transactions (`simple-update`) directly to their target range leader with zero 2PC holds, refusing cross-group transactions with `0A000`. Real multi-range PostgreSQL transactions (`tpcb_like` spanning `pgbench_accounts`, `pgbench_tellers`, and `pgbench_branches` across 3+ range groups, or explicit multi-key `BEGIN; UPDATE ...; UPDATE ...; COMMIT;` across ranges) require atomic cross-group commit, strict isolation (`READ COMMITTED`, `REPEATABLE READ`, `SERIALIZABLE`), invisibility of uncommitted participant writes before commit, and progress when the coordinator node dies permanently.

**Decision.**
- **Zero-regression single-group fast path preserved:** Every explicit transaction starts in `ActiveGroupTxn::None` -> `HomeLocal` / `LocalRange` / `Remote` (100% unchanged W49-2 zero-2PC fast path). Promotion to `ActiveGroupTxn::MultiGroup(Box<MultiGroupTxn>)` happens lazily only when a statement inside `BEGIN` touches a second distinct range group (`KeyMap::Local` inserts such as `pgbench_history` inherit the anchor group via `ActiveGroupTxn::group()`). Unsplit databases (`range_epoch == 0`) still allocate exact `0` heap bytes.
- **One-round Parallel Commits over `MUX_PG_REMOTE` (`postgres/{remote,execute}.rs`):**
  - `MUX_PG_REMOTE` adds five correlated control operations: `StageIntent`, `QueryAnchor`, `PreventAnchor`, `QueryIntentState`, and `ResolveIntent`.
  - On `COMMIT` of `ActiveGroupTxn::MultiGroup`, `anchor_group = min(participants)` is chosen deterministically. In **one parallel consensus round**, the coordinator dispatches `StageIntent` concurrently to all remote participants and stages local participants (`HomeSelf` / `Local`). The anchor's `StageIntent` carries `staging_participants: Some(participants)` so the anchor's durable `PgAnchorStatus::Staging { participants, commit_ts }` record and its invisible write intent commit in the same Raft round.
  - Once every participant returns `IntentStaged`, the transaction has crossed its atomic commit point in **1 consensus round** (`parallel_commit_rounds_total == parallel_commits_total`). The coordinator enqueues asynchronous post-ack `ResolveIntent(Committed)` jobs onto `RemotePgHub`'s bounded lazy worker pool (0 idle threads at startup, cleanly drained on shutdown) and immediately replies `CommandComplete("COMMIT")` to the client.
  - On any failure (`40001` serialization refusal, `StaleRange`, `NotLeader`, timeout), the coordinator allocates a fresh bounded cleanup deadline derived from the hub/database RPC deadline (never reusing a potentially expired statement deadline) and queries/prevents `anchor_group` first (`MultiGroupAbortOutcome`):
    - **`Committed { commit_ts }`:** the transaction is already durably committed; the coordinator dispatches `Committed` resolution across all participants and completes `COMMIT` cleanly with zero aborts.
    - **`Aborted`:** ONLY after the anchor durably records `Aborted` does the coordinator send `ResolveIntent(Aborted)` to staged non-anchor participants and return the original failure error.
    - **`OutcomeUnknown` (error / timeout / `None` / `Staging`):** the coordinator sends **zero** `PgIntentOp::Abort` messages to staged non-anchor participants (cleaning up only in-memory un-staged speculative sessions) and returns PostgreSQL SQLSTATE `08007` (`transaction_resolution_unknown`) carrying the original cause in detail.
- **Fail-closed linearizable read visibility barrier, dedicated resolve backpressure, & pinned-snapshot ordering:**
  - `PublishedReadPoint` exposes wait-free `has_active_pg_intents()` (1 `AtomicUsize::load`, zero cost when empty).
  - `RemotePgHub::ensure_read_visibility_barrier` fails closed on every anchor query, participant state query, or resolution error across all callers (`remote.rs` and `execute.rs`), never serving stale pre-commit data on unreachable anchors. For pinned `REPEATABLE READ`/`SERIALIZABLE` snapshots (`read_ts == Some(t0)`), any active write intent with `commit_ts <= t0` drives participant queries with `prevent_if_absent = true` (and prevents an absent anchor via `PreventAnchor(Aborted)`) so undecided intents below `t0` deterministically decide `Committed` or `Aborted` (or refuse `40001`), paired with a wait-free post-read `last_data_commit_ts > t0` check closing the open/exec TOCTOU window. For `READ COMMITTED` (`read_ts == None`) or intents strictly above `t0`, uncommitted paused votes remain strictly invisible and untouched across reads and full cluster restarts.
  - `RemotePgHub::resolve_pg_intent_via_anchor` never collapses `None` or `PgAnchorStatus::Staging` into `Aborted` (`decided_anchor_outcome`), preventing anchor read lag from tearing commits.
  - Post-ack `enqueue_async_resolve` runs on its own lazy dedicated bounded resolve pool (`max_queue = max_sessions`, isolated from inbound SQL RPC backpressure) with a bounded synchronous fallback (`async_resolves_sync_fallback`) when even the resolve queue is saturated (`CLAUDE.md §2–3`).
- **Disjoint contiguous persisted `aborted_floors` & `committed_floors` on `__amphora_pg_intent_done` eviction (`replication.rs`, `W49-5c`):**
  - Evictions from `__amphora_pg_intent_done` proceed in ascending `(epoch, seq)` order per coordinator and atomically advance TWO disjoint contiguous per-coordinator tables inside the same `Versioned` apply: `__amphora_pg_intent_done_floors` (ONLY for contiguous `Aborted`/`Prevented` evictions) and `__amphora_pg_intent_committed_floors` (ONLY for contiguous `Committed` evictions). Neither floor ever jumps across an unseen open-transaction gap (`seq=1` still open while `seq=2..` finish), and evicting a `Committed` entry never reports `Done(Aborted)`. Paired with anchor-first ordered `enqueue_async_resolve_ordered` (finalizing `PgAnchorStatus::Committed` before non-anchor participants resolve), surviving machine reopen with `0` overhead on unsplit databases.
- **Dead-coordinator anchor recovery without coordinator restart:**
  - When any writer (autocommit, single-group, or concurrent multi-group `StageIntent`) collides with a live invisible PG intent, Raft apply returns `encode_pg_intent_conflict` (`Refusal::Serialization { what: "pg_intent_conflict", .. }`) naming `(holder_txn, anchor_group, holder_priority, tree, key)`.
  - Any surviving node invokes `RemotePgHub::resolve_pg_intent_via_anchor` directly against the durable `anchor_group` and `participants`: for `Staging`, it runs `QueryIntentState(prevent_if_absent = true)` on every participant (durably writing an `Aborted` prevention tombstone on any missing leg so late `Stage`s are permanently refused), commits or aborts the write-once anchor via `PreventAnchor`, resolves all participants, increments `anchor_recoveries_total`, and retries the blocked write — all without restarting the dead coordinator.
- **Cross-group isolation (`READ COMMITTED`, `REPEATABLE READ`, `SERIALIZABLE`):**
  - Each participant's `Stage` validates against both live `active_pg_intents` (ww / rw / range overlap) and `Machine::recent_committed_writes` since `snapshot_index` (bounded by `COMMAND_BYTES` with fail-closed `recent_committed_floor`). Under `SERIALIZABLE`, read-only participants still stage their captured `LogicalReadSet` (`validate_reads = true`) so cross-group write skew deterministically refuses with SQLSTATE `40001`.

```mermaid
sequenceDiagram
    participant C as PG Client
    participant GW as Coordinator Gateway
    participant A as Anchor Group (min GroupId)
    participant P as Peer Participant Group(s)
    participant R as Independent Reader / Writer

    C->>GW: BEGIN; DML(A); DML(P); COMMIT
    par 1 Parallel Consensus Round (Protocol::Parallel)
        GW->>A: StageIntent(pg_txn, Staging{participants, ts})
        GW->>P: StageIntent(pg_txn, anchor=A, ts)
    end
    Note over A,P: Durable in __amphora_pg_intents (+ __amphora_pg_intent_anchors on A); visible user tables UNTOUCHED
    A-->>GW: IntentStaged
    P-->>GW: IntentStaged
    GW-->>C: CommandComplete("COMMIT") [after 1 consensus round]
    par Async Post-Ack Resolve (bounded lazy worker pool)
        GW-)A: ResolveIntent(Committed, finalize_anchor=true)
        GW-)P: ResolveIntent(Committed, finalize_anchor=false)
    end
    opt Reader arrives before async resolve OR Coordinator died
        R->>P: SELECT / UPDATE
        P->>A: QueryAnchor / PreventAnchor + QueryIntentState(prevent_if_absent)
        A-->>P: Committed or Aborted (write-once)
        P-->>R: Materialized visible row (or cleaned-up abort)
    end
```

**Evidence.** Verified by:
- `tests/w49_xgroup_pg.rs::w49_3_paused_vote_writes_are_invisible_to_independent_readers_and_survive_restart`
- `tests/w49_xgroup_pg.rs::w49_3_sparse_and_above_u32_physical_group_ids_commit_restart_and_resolve`
- `tests/w49_xgroup_pg.rs::w49_3_a_crash_at_every_step_ends_everywhere_the_same`
- `tests/w49_xgroup_pg.rs::w49_3_dead_coordinator_holds_are_resolved_by_anchor_without_restart`
- `tests/w49_xgroup_pg.rs::w49_3_cross_group_repeatable_read_and_serializable_enforce_40001`
- `tests/w49_multirange_exec.rs::w49_2_*` (single-group 1-Raft-entry / 0-hold fast path preserved; unfiltered `FullScan` write still refuses `0A000`).

**What would falsify it.** Any paused staged intent leaking into visible reads before or after restart; any crash step leaving divergent commit/abort outcomes or balance drift across 3 groups; any dead-coordinator hold requiring coordinator restart to clear; any cross-group `REPEATABLE READ` lost update or `SERIALIZABLE` write skew committing instead of returning `40001`; or any Parallel Commit requiring `> 1` consensus round before client ack.

## Decision (W49-4): Distributed Reads (`postgres/gather.rs`) & Consistent Cross-Group Read Snapshots (2026-12-17, AC-T1.14.5, T-T1.14.5)

**Context.** W49-2 (`AC-T1.14.3`) provided a minimal inline scatter-gather limited to plain row unions and ungrouped `COUNT`/`SUM`/`MIN`/`MAX`, refusing `DISTINCT`, `AVG`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, `OFFSET`, joins, and Extended portal resume with `0A000`. Real multi-range PostgreSQL workloads require full distributed read parity with unsplit databases across targeted `IN`/`ANY` pruning, exact aggregates, streaming ordered pagination, secondary-index predicates, `KeyMap::Local` table scans, distributed joins, and consistent cross-group read snapshot timestamps under `REPEATABLE READ` and `SERIALIZABLE`.

**Decision.**
- **Pure sans-IO distributed read planner and merge engine (`crates/amphora/src/postgres/gather.rs`):**
  - Replaces W49-2's inline scatter-gather with a single unified `plan_gather_select` -> `GatherPlan::{ShardFanout, CoordinatorJoin}` architecture. Every intermediate buffer, aggregate hash table, join build table, and suspended portal cursor is charged to the session `Budget` (`Use::Sessions`, failing closed with `53200` on exhaustion) with zero runtime recursion and zero picked constants (`COMMAND_BYTES / 2` batched lookup bound, PG 19 `NUMERIC_MIN_DISPLAY_SCALE = 16`).
  - **Unsplit zero-overhead invariant preserved:** When `range_epoch == 0 && group_txn.is_none()`, `Executor` never enters `gather.rs` (`db::allocs::count_exact == 0` heap bytes on unsplit routing, and unsplit `pg-analysis` semantics remain 100% untouched).
  - **Targeted `IN (...)` & `= ANY(...)` pruning:** Strengthened `ranges.rs` (`ScalarArrayOp` + `Relabel` + `ViaIo` array literals) and `gather.rs` predicate pruning so multi-key `IN` / `= ANY` predicates dispatch strictly to the matching shard subset (`pruned shard count < total ranges`).
  - **Exact partial/final aggregates (`GROUP BY`, `HAVING`, `AVG`, `COUNT(DISTINCT)`, `SELECT DISTINCT`):**
    - `COUNT(*)`, `COUNT(expr)`, `SUM`, `MIN`, `MAX`, and `AVG(expr)` (rewritten per-shard to `(SUM(expr), COUNT(expr))` pairs and merged via exact `PgDecimal` / PG 19 `NUMERIC` division — never average-of-averages) run as partial shard aggregates combined globally at the coordinator, with `HAVING` evaluated on final merged group aggregates.
    - `COUNT(DISTINCT expr)`, `SUM(DISTINCT expr)`, and `SELECT DISTINCT` fetch deduplicated raw shard tuples and perform global deduplication across all shards before final aggregation/projection (never summing local distinct counts).
  - **Streaming `ORDER BY`, `LIMIT`, `OFFSET`, & Extended-protocol portal resume:**
    - `ORDER BY` supports single and multi-column PG type-aware comparisons (`ASC`/`DESC`, `NULLS FIRST`/`NULLS LAST`, positional `ORDER BY 1`, aliases, and non-projected sort expressions), pushing `LIMIT (limit + offset)` per shard and merging at the coordinator.
    - Extended-protocol `Bind` + repeated `Execute(portal, max_rows = k)` caches a budget-charged `GatherPortalCursor` on `RemoteBoundPortal`, emitting `PortalSuspended` (`b's'`) between chunks and `CommandComplete("SELECT N")` at EOF (`portal.rs:6417` parity), releasing its `Charge` on EOF, `Close(Portal)`, or session drop.
  - **Secondary-index scatter-gather & `KeyMap::Local` scans:**
    - Predicates on non-PK / secondary-indexed columns scatter across all active range groups; `KeyMap::Local` tables (`pgbench_history`) scan `{home} ∪ all_active_range_groups ∪ local_holders` (including when `ranges.is_empty()` and only `local_holders` is non-empty).
  - **Distributed `INNER JOIN` & `LEFT JOIN`:**
    - **Colocated join pushdown:** Detects identical `TableRanges` key maps + spans joined on aligned PK equi-join predicates and pushes the entire `JOIN` down to each shard in a single parallel wave (`colocated_joins_total`).
    - **Coordinator join:** Joins across unsplit small tables or differently-split tables execute at the coordinator (`coordinator_joins_total`) using bounded batched PK lookups (`WHERE pk IN (...)` pruned to owning shards, batch byte cap `COMMAND_BYTES / 2`) or budget-charged hash joins, with exact `LEFT JOIN` NULL-padding and post-join `WHERE`/`GROUP BY`/`HAVING`/`ORDER BY`/`LIMIT`/`OFFSET`.
  - **Fail-closed `0A000` boundary:** Multi-group `FOR UPDATE`/`FOR SHARE`, window functions (`OVER (...)`), set operations (`UNION`/`INTERSECT`/`EXCEPT`), `WITH` CTEs, subqueries/`SubLink`, `DISTINCT ON`, `GROUP BY DISTINCT`, and `FILTER`/`WITHIN GROUP` aggregates fail closed immediately with PostgreSQL SQLSTATE `0A000`.
- **Consistent cross-group read snapshot timestamps (`replication.rs`, `postgres/{remote,execute}.rs`):**
  - `replication::advance_hlc_ns` maintains a wait-free monotonic nanosecond HLC shared across Raft apply and `RemotePgHub::next_commit_ts`. `PublishedReadPoint` tracks wait-free `last_data_commit_ts: AtomicU64` updated whenever `Machine::apply_entry_inner` applies user data mutations (ordinary writes and `PgIntentOp::Commit` materialization; zero locks, zero allocs on unsplit DBs).
  - Inside an explicit `REPEATABLE READ` or `SERIALIZABLE` transaction, `Executor::ensure_txn_read_ts()` stamps `txn_read_ts = Some(t0)` once on the first statement/read and propagates `read_ts = Some(t0)` on every newly-touched group (via `RemoteReqKind::ReadQueryAt`, `RemoteReqKind::BeginAndExecAt`, and local `check_local_read_snapshot_ts`).
  - Before reading or opening a newly-touched group, the group executes `ensure_read_visibility_barrier` (preserving W49-3 paused-intent invisibility and committed-intent linearizability) followed by `replica.read_index_pg(until)` and checks `last_data_commit_ts > t0`. Any concurrent commit on an untouched group after `t0` deterministically fails closed with SQLSTATE `40001` instead of returning a torn future snapshot.

```mermaid
flowchart TD
    Q["PG Wire SELECT (Simple / Extended)"] --> R{"range_epoch == 0<br/>&& group_txn.is_none()?"}
    R -- Yes --> U["Unsplit Fast Path (0 heap allocs)"]
    R -- No --> P["gather::plan_gather_select<br/>(validate_gather_supported -> 0A000 on unsupported)"]
    P --> TS["ensure_txn_read_ts() (RR/SER pins t0 once)"]
    TS --> K{"GatherPlan"}
    K -- ShardFanout --> F["Parallel Fan-out: LocalGroupTxn + MUX_PG_REMOTE ReadQueryAt(t0)<br/>(pruned IN/ANY, colocated JOIN, idx scan, KeyMap::Local)"]
    K -- CoordinatorJoin --> J["Bounded Coordinator INNER/LEFT JOIN<br/>(batched PK lookup <= COMMAND_BYTES/2 or hash join)"]
    F --> B["Per-shard: ensure_read_visibility_barrier +<br/>read_index_pg + last_data_commit_ts > t0 -> 40001"]
    J --> B
    B --> M["Budget-charged Merge (Use::Sessions)<br/>Partial/Final Aggs (AVG via SUM+COUNT), Global DISTINCT,<br/>GROUP BY / HAVING, Type-aware ORDER BY + LIMIT/OFFSET"]
    M --> W{"Extended max_rows > 0?"}
    W -- Yes --> CUR["GatherPortalCursor -> PortalSuspended (b's') / CommandComplete"]
    W -- No --> OUT["RowDescription + DataRow + CommandComplete"]
```

**Evidence.** Verified by:
- `tests/w49_gather.rs::w49_4_split_and_unsplit_answer_alike` (differential 1-range unsplit vs 3-range split replicated cluster over PG wire covering targeted `IN`/`= ANY` pruning with `last_shard_count < 3`, skewed `1 / 40 / 5` `AVG` exact PG 19 `NUMERIC` vs naive avg-of-avgs, global `COUNT(DISTINCT)` & `SELECT DISTINCT`, `GROUP BY` + `HAVING`, `ORDER BY` + `LIMIT` + `OFFSET` including `NULLS FIRST`/`LAST` & positional/alias sorts, Extended `Bind` + repeated `Execute(portal, max_rows)` `PortalSuspended` resume, secondary-index scatter-gather, `KeyMap::Local` `pgbench_history` scans, colocated & coordinator `INNER`/`LEFT` joins, and clean `0A000` refusals).
- `tests/w49_gather.rs::w49_4_mid_transaction_newly_touched_group_snapshot_is_consistent` (`REPEATABLE READ` and `SERIALIZABLE` concurrent commit on an untouched group after `t0` deterministically returning `40001` on both single-group and gather reads without leaking torn future writes, positive control succeeding when untouched group is unmodified, and W49-3 staged-intent invisibility preserved during gather reads).
- Unit tests: `postgres::gather::tests::w49_4_*`, `postgres::ranges::tests::w49_1_*` (exact `0` heap allocs on unsplit routing preserved), `postgres::remote::tests::*`, `replication::*`, `db::allocs::*`, plus regression gates `tests/w49_multirange_exec.rs` (`4/4`) and `tests/w49_xgroup_pg.rs` (`5/5`).

**What would falsify it.** Any split-vs-unsplit answer divergence across supported `SELECT` shapes; `IN`/`= ANY` hitting all shards instead of the pruned subset; skewed `AVG` computing an average-of-averages; `COUNT(DISTINCT)` summing local shard counts instead of globally deduplicating; Extended portal resume dropping, duplicating, or mis-framing `PortalSuspended`; any mid-transaction read on a newly-touched group under `REPEATABLE READ`/`SERIALIZABLE` leaking a commit `t1 > t0` instead of returning `40001`; any unsupported multi-group shape returning a wrong answer instead of `0A000`; or any unsplit `range_epoch == 0` routing path allocating `> 0` heap bytes.

## Decision (W49-5a): Online Multi-Range F1 Schema Changes & Backfill (2026-12-17, AC-T1.14.5, T-T1.14.5)

**Problem.** On a multi-range split PostgreSQL database, running `ALTER TABLE ADD/DROP COLUMN`, `CREATE [UNIQUE] INDEX`, or `DROP INDEX` naively on one range at a time breaks atomicity across shards: two concurrent statements or two shards in one scatter-gather read can observe incompatible column sets or partially built indexes, corrupting writes or returning rows mixed from two schemas.

**Choice.** Wire `crates/amphora/src/schema_f1/` (Google F1 online schema protocol, Shute et al. VLDB 2013) directly into `PgCatalog`, `PgDatabases`, `replication.rs`, `postgres/{remote,gather,host,execute}.rs` with strict two-version statement & Raft-apply fencing and bounded resumable multi-range backfill:

- **Authoritative F1 catalog state & zero-alloc unsplit fast path (`postgres/{catalog,databases}.rs`):**
  - `RangeMap` persists `#[serde(default)] schema_version: u64` and `#[serde(default)] schema_f1: SchemaF1State` (per-table `TableSchema`, active jobs, resumable `RangeBackfillProgress` cursors, and lease horizons) inside control group 1's `PgCatalog`, validated on decode (`validate_ranges`).
  - `PgDatabase` maintains lock-free `schema_version: AtomicU64` and lazy `OnceLock<SchemaLeaseCache>`. Unsplit databases where `range_epoch == 0 && schema_version == 0` execute `2` `AtomicU64::load(Acquire)` checks and `0` heap allocations (and `0` extra wire bytes on `WireRangeExtension` / `RemotePgRequest`).
  - `Catalog::columns(oid)` hides non-public (`Absent`/`DeleteOnly`/`WriteOnly`) F1 columns on both coordinator and non-home range shard `LocalGroupTxn` executors when `schema_version != 0`, preventing `SELECT *` and positional `INSERT` from observing half-added or dropping columns.
- **Two-version statement & Raft-apply fencing — "no statement runs on two schemas" (`replication.rs`, `postgres/{remote,gather,execute}.rs`):**
  - Every remote shard RPC (`Autocommit`, `BeginAndExec`, `BeginAndExecAt`, `Exec`, `Commit`, `ReadQuery`, `ReadQueryAt`, `StageIntent`), distributed gather plan (`gather.rs`), and Raft `Prepared` write (`WireRangeExtension::expected_schema_version: Option<u64>`, encoding `0` bytes when `None`) carries the coordinator's uniform `expected_schema_version` + `lease_expiry_hlc`.
  - Each range group durably persists `RangeFenceOp::SetSchemaFence { schema_version, lease_horizon_hlc, prior_lease_horizon_hlc }` in lazy `__amphora_schema_fence` and mirrors it to lock-free atomics on `PublishedReadPoint`.
  - Both the shard RPC boundary (`RemotePgHub::check_shard_schema_fence` / `validate_local_shard_schema_fence`) and Raft apply (`Machine::validate_expected_schema_version`) refuse mismatches, expired F1 leases (`lease_expiry_hlc <= now_latest_hlc`), or out-of-window versions (`|v_a - v_b| > 1`) fail-closed BEFORE executing or mutating any row (`RemotePgReply::StaleSchema` / PG SQLSTATE `40001` with `detail = "stale_schema"`).
  - In `Executor`, when ANY shard in a scatter-gather or remote RPC refuses with `stale_schema`, ALL partial shard replies are discarded immediately (never mixing rows from two schemas). Autocommit statements wait event-driven (`PgDatabases::wait_catalog_until`) for the newer version and re-plan/re-execute uniformly; explicit transactions surface `40001` (`detail = "stale_schema"`) cleanly.
- **Online 4-phase multi-range DDL & bounded resumable backfill (`postgres/{host,remote,execute}.rs`, `schema_f1/`):**
  - `ALTER TABLE ADD/DROP COLUMN`, `CREATE [UNIQUE] INDEX [CONCURRENTLY]`, and `DROP INDEX [CONCURRENTLY]` are syntax-checked by PG 19's full Bison grammar (`gram::parse_tree`), validated against live catalog constraints (`42701`, `42703`, `42P07`, `42704`, `42939`, `2BP01`, `25001` inside `BEGIN`), and dispatched off the `hyper-rt` shard via `PgDatabases::spawn_online_ddl` -> `CommitState::DatabaseOp`.
  - `PgCatalogSchemaStore` drives `SchemaCoordinator` through exact F1 single-step transitions (`Absent -> DeleteOnly -> WriteOnly -> Public`, reverse on drop or abort-revert). Each step:
    1. Grants a bounded lease term derived from `databases.deadline()` and control voter count (`no-picked-constants`) and atomically advances `PgCatalog`.
    2. Propagates `ApplySchemaPhase` (atomic shard DDL + `RangeFenceOp::SetSchemaFence` in one Raft entry, retrying transient foreground write conflicts) across `home` and every range shard.
    3. Broadcasts `AdoptSchemaLease` to all live voters (advancing `HostLeaseClock` past `prior_lease_horizon_hlc` only when every live voter adopts, falling back to passive F1 clock expiry if any peer is partitioned).
  - During `WriteOnly`, `MultiRangeBackfillTarget` runs bounded, paced (`BackfillPacer`), idempotent, resumable `BackfillBatch` chunks (capacity derived from `SNAPSHOT_CHUNK_TARGET_BYTES / size_of::<SnapshotRow>()`) across every range, persisting per-range `BackfillCursor` progress in `PgCatalog` while foreground single-group and cross-group traffic continues uninterrupted. Any failure (e.g. `23505` on `CREATE UNIQUE INDEX`) runs `abort_and_revert_schema_job` back to `Absent` across all shards leaving zero lingering `active_jobs` or half-built indexes.

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> DeleteOnly: "v -> v+1 (SetSchemaFence + Lease)"
    DeleteOnly --> WriteOnly: "v+1 -> v+2 (Atomic Shard DDL + SetSchemaFence)"
    WriteOnly --> Public: "v+2 -> v+3 (Bounded Resumable Backfill Complete)"
    Public --> WriteOnly: "Drop: v -> v+1"
    WriteOnly --> DeleteOnly: "Drop/Revert: v+1 -> v+2"
    DeleteOnly --> Absent: "Drop/Revert: v+2 -> v+3 (DROP COLUMN/INDEX + SetSchemaFence)"
```

```mermaid
sequenceDiagram
    participant C as Coordinator (Executor)
    participant Cat as Control Group 1 (PgCatalog)
    participant S1 as Range Shard 1
    participant S2 as Range Shard 2
    participant S3 as Range Shard 3
    C->>Cat: Read live schema_version = v, lease_horizon
    C->>S1: ReadQueryAt(expected_schema_version = v)
    C->>S2: ReadQueryAt(expected_schema_version = v)
    C->>S3: ReadQueryAt(expected_schema_version = v)
    S1-->>C: Wire rows @ v
    S2-->>C: Wire rows @ v
    S3-->>C: StaleSchema(expected=v, found=v+1)
    Note over C: Discard ALL partial rows from S1 & S2!
    alt Explicit Transaction
        C-->>C: Surface PG 40001 (detail = "stale_schema")
    else Autocommit
        C->>Cat: wait_catalog_until(schema_version >= v+1)
        C->>S1: Re-plan & ReadQueryAt(expected = v+1)
        C->>S2: Re-plan & ReadQueryAt(expected = v+1)
        C->>S3: Re-plan & ReadQueryAt(expected = v+1)
        S1-->>C: Wire rows @ v+1
        S2-->>C: Wire rows @ v+1
        S3-->>C: Wire rows @ v+1
    end
```

**Evidence.** Verified by:
- `tests/w49_schema_f1.rs::w49_5a_no_statement_runs_on_two_schemas` (3-node cluster, 3-range split table: remote RPC `ReadQueryAt`/`Autocommit`/`BeginAndExecAt`/`StageIntent` stale-schema refusals with zero row mutation, expired lease refusal, `|v_a - v_b| > 1` window refusal, direct Raft-apply `Machine::validate_expected_schema_version` refusal, explicit-txn scatter-gather `40001`/`stale_schema` fail-closed refusal, and autocommit zero-mixed-rows event-driven refresh & uniform retry).
- `tests/w49_schema_f1.rs::w49_5a_online_alter_and_index_backfill_across_three_ranges` (3-node cluster, 3-range split table: online `ALTER TABLE ADD COLUMN ... DEFAULT ...` and `CREATE INDEX` under concurrent single-group & cross-group `INSERT`/`UPDATE`/`SELECT` across all 3 ranges with zero lost commits, 100% secondary-index scatter-gather vs full-scan parity, `42701`/`2BP01` error handling, `23505` failed `CREATE UNIQUE INDEX` safe rollback leaving zero `active_jobs`, node stop/restart durability recovery of `schema_version` + `__amphora_schema_fence`, and online `DROP INDEX` + `ALTER TABLE DROP COLUMN`).
- Unit tests: `schema_f1::lease::tests::w49_5a_*`, `replication::tests::w49_5a_*` (`0` extra wire bytes when `expected_schema_version == None` + Raft apply refusal), `postgres::ranges::tests::w49_1_*` (exact `0` heap allocs on unsplit routing preserved), `postgres::gather::*`, `postgres::remote::*`, `db::allocs::*`, plus W49 regression tests (`w49_gather`, `w49_multirange_exec`, `w49_xgroup_pg`).

**What would falsify it.** Any remote RPC or Raft write with a stale `expected_schema_version`, expired lease, or `|v_a - v_b| > 1` mutating state or returning rows instead of failing closed (`40001` / `stale_schema`); any scatter-gather read merging rows from two different schema versions; any lost foreground commit or missing default/index entry during online 4-phase DDL across 3 ranges; any failed/aborted online DDL leaving lingering `active_jobs` or half-built indexes on any shard; any restart losing `schema_version` or `__amphora_schema_fence`; or any unsplit `range_epoch == 0 && schema_version == 0` path allocating `> 0` heap bytes or encoding `> 0` extra wire bytes.

## Decision (W49-4B): Post-Merge Audit (`REV-MAIN-L160-L162`) Hardening & Iterative Schema-Retry Loop (2026-12-17, AC-T1.14.4–5)

**Problem.** Post-merge audit `REV-MAIN-L160-L162` identified four cross-group transaction safety defects and one `CLAUDE.md §11` recursion violation:
1. `abort_failed_multi_group` discarded `prevent_anchor_on_group`'s response, reused potentially expired `ctx.until`, and unconditionally aborted non-anchor participants even when the anchor was already `Committed` or unreachable (`B1`/`B4`); `resolve_pg_intent_via_anchor` collapsed `None`/`Staging` into `Aborted` (`UNPROVEN #1`).
2. `REPEATABLE READ`/`SERIALIZABLE` reads at `t0` skipped undecided cross-group intents with `commit_ts <= t0`, allowing a later commit `<= t0` to fracture reads across ranges (`B2`).
3. `ensure_read_visibility_barrier` swallowed errors and returned `Ok(())`, callers discarded `Result`, and `enqueue_async_resolve` silently dropped resolve jobs when the shared inbound SQL worker queue filled (`B3`, `CLAUDE.md §3`).
4. Bounded `__amphora_pg_intent_done` eviction deleted entries without advancing a persisted per-coordinator floor, allowing delayed `Stage` messages to resurrect evicted transactions (`S1`).
5. `stale_schema` retries in `Executor` recursed directly and mutually through `run_one_routed_simple_stmt_with_retry` / `dispatch_multi_group_select` / `settle_remote_gather` (`CLAUDE.md §11`).

**Choice.**
- **Anchor-first `MultiGroupAbortOutcome` (`postgres/{remote,execute}.rs`):** `RemotePgHub::resolve_failed_multi_group_commit` and the standalone local fallback allocate a fresh bounded cleanup deadline from the configured hub/database deadline, decide the anchor first, resolve all participants `Committed` and finish `COMMIT` if the anchor is `Committed`, abort staged non-anchor participants ONLY after durable `PgAnchorStatus::Aborted`, and send zero participant aborts while returning SQLSTATE `08007` (`transaction_resolution_unknown`) on any unknown/unreachable anchor. `decided_anchor_outcome` refuses `None` and `Staging` explicitly.
- **Pinned-snapshot undecided-intent barrier (`postgres/{remote,execute}.rs`):** `ensure_read_visibility_barrier` accepts `read_ts: Option<u64>` across `ReadQueryAt`, `BeginAndExecAt`, `LocalGroupTxn::open_at`, and every routed snapshot read, forcing `prevent_if_absent = true` (and preventing absent anchors) for intents with `commit_ts <= t0`, paired with wait-free post-read `check_local_read_snapshot_ts_post` and Statement-1 `read_ts` propagation.
- **Fail-closed visibility barrier & isolated async-resolve pool (`postgres/{remote,execute}.rs`):** every caller propagates `ensure_read_visibility_barrier` errors via `?` (or typed `RemotePgReply`), and `RemotePgHub` isolates async resolves onto a lazy dedicated `ResolveWorkerPoolState` bounded by `max_sessions` with a bounded synchronous fallback (`async_resolves_sync_fallback`) when saturated.
- **Persisted disjoint contiguous `aborted_floors` & `committed_floors` (`replication.rs`, updated `W49-5c`):** lazy `__amphora_pg_intent_done_floors` (contiguous `Aborted`/`Prevented`) and `__amphora_pg_intent_committed_floors` (contiguous `Committed`) advance atomically inside the same `Versioned` apply without conflating outcomes or jumping over unseen open-transaction gaps, reload on open/install, and pair with anchor-first ordered async resolution (`enqueue_async_resolve_ordered`).
- **Zero-recursion iterative schema retry (`postgres/execute.rs`):** `run_routed_simple_queue` loops iteratively over `VecDeque<PendingRoutedStmt>`, handling `RoutedStepOutcome::RetrySchema` at the top level with zero direct or mutual recursion across `dispatch_single_group_stmt`, `dispatch_multi_group_select`, `settle_remote_gather_step`, and `finish_gathered_result`.

```mermaid
stateDiagram-v2
    [*] --> PreventAnchor: "Commit failure (fresh cleanup_until)"
    PreventAnchor --> ResolveAllCommitted: "Anchor = Committed(ts)"
    ResolveAllCommitted --> ClientCommitOk: "Zero aborts; finish COMMIT"
    PreventAnchor --> AbortStagedParticipants: "Anchor = Aborted (durable)"
    AbortStagedParticipants --> ClientOriginalErr: "Surface original PgError"
    PreventAnchor --> ZeroParticipantAborts: "Anchor Err / None / Staging"
    ZeroParticipantAborts --> Client08007: "Surface SQLSTATE 08007"
```

**Evidence.** Verified by red-first -> green tests:
- `tests/w49_xgroup_pg.rs::w49_4b_abort_respects_committed_anchor_and_expired_deadline_never_tears`
- `tests/w49_gather.rs::w49_4b_repeatable_read_snapshot_never_fractures_on_undecided_intent_below_t0`
- `tests/w49_xgroup_pg.rs::w49_4b_visibility_barrier_propagates_errors_and_full_queue_never_drops_resolve`
- `postgres::remote::tests::w49_4b_full_inbound_queue_never_drops_async_resolve`
- `replication::batch_tests::w49_4b_done_floor_persists_across_eviction_and_reopen_rejecting_late_stage`

**What would falsify it.** Any failed Parallel Commit aborting a non-anchor participant before durable `PgAnchorStatus::Aborted` or returning an error when the anchor already decided `Committed`; any `REPEATABLE READ`/`SERIALIZABLE` snapshot reading past an unprevented undecided intent with `commit_ts <= t0`; any `ensure_read_visibility_barrier` error swallowed into stale rows or any `enqueue_async_resolve` silently dropped under inbound queue saturation; any evicted `(coord, epoch, seq)` accepted by a delayed `Stage` before or after reopen; or any direct/mutual recursion remaining in routed simple-query retry paths.

## Decision (W49-5b): Global `UNIQUE` Indexes, Restartable Sequence Blocks, Atomic Cross-Range `COPY`, & 3-Range Wire Suite (2026-12-17, AC-T1.14.5)

**Problem.** Horizontal key-range sharding distributes table rows by primary key across independent Raft groups, leaving three PostgreSQL 19 guarantees that cannot be enforced shard-locally:
1. **Non-PK `UNIQUE` constraints / secondary indexes:** Two concurrent or sequential writes on different primary keys targeting different data range groups can carry the same PostgreSQL-equal unique key (`NUMERIC` `1.0 == 1.00`, `BPCHAR` trailing spaces, `-0.0 == 0.0`, composite keys, or `NULLS NOT DISTINCT` `NULL`s). Local shard-only unique indexes cannot detect cross-range collisions or cross-range duplicates during `CREATE UNIQUE INDEX`.
2. **Sequences across forwarding & restarts:** Calling `nextval(...)` / `SERIAL` / `GENERATED ... AS IDENTITY` from non-home range leaders or forwarding gateways must allocate unique, monotonic values without regressing or duplicating across node crashes, leader failovers, or full cluster restarts, must evaluate PK defaults BEFORE range routing, and must make `setval(...)` / `ALTER SEQUENCE ... RESTART` / `DROP SEQUENCE` immediately visible on every node.
3. **Cross-range `COPY`:** `COPY <split_table> FROM STDIN` must decode and validate rows under PostgreSQL 19 rules (exact `CONTEXT: COPY <table>, line <N>` attribution), evaluate sequence defaults, route rows across all touched range groups while maintaining global `UNIQUE` indexes, and commit or abort atomically leaving zero partial rows on any range group; `COPY <split_table> TO STDOUT` must emit all rows across ranges cleanly.

**Choice.**
- **Global `UNIQUE` secondary index registry (`postgres/{ranges,catalog,remote,host,execute}.rs`):**
  - Pure sans-IO `ranges::encode_unique_key` normalizes every indexed column under PostgreSQL 19 btree equality (`append_hashed_component`), returns `Ok(None)` when `nulls_not_distinct == false` and any column is `NULL`, and tags `NULL` (`0x00`) vs non-`NULL` (`0x01`) when `nulls_not_distinct == true`.
  - `ranges::unique_key_owner_group` hashes `(unique_index_id(table, index), normalized_key)` modulo the table's sorted `active_span_groups()` so any two PKs on any data ranges with the same unique key map deterministically to the exact same unique-owning range group across both `Ordered` and `Hashed` tables.
  - A lazy internal table `__amphora_pg_unique_keys(key_slot INTEGER PRIMARY KEY, index_key TEXT, ukey TEXT, owner_pk TEXT, UNIQUE(index_key, ukey))` is created only on range groups touched by a split table with non-PK `UNIQUE` indexes (zero overhead and zero heap allocations on unsplit DBs or non-unique tables). `key_slot` is derived deterministically from `position_of(index_key || 0 || ukey_hex)` (with exact table-size-bounded linear probing on hypothetical 64-bit collisions) so concurrent racing inserts for identical unique keys collide deterministically on `(table_tree, key_slot)` during `StageIntent` while distinct keys remain conflict-free.
  - `INSERT`/`UPDATE`/`DELETE` maintain `__amphora_pg_unique_keys` inside the SAME single-group transaction or `W49-3` `MultiGroupTxn` Parallel Commit (`RemoteStmt::UniqueOps`), updating old/new keys only when `old_key != new_key` (`Release` before `Claim`) and resolving concurrent `40001` races via `UniqueKeyOp::Probe` to exact PostgreSQL SQLSTATE `23505`.
  - Online `W49-5a` `CREATE UNIQUE INDEX` (`host.rs`) scans all ranges via `rowid` pagination during `WriteOnly`, claims global unique keys on each key's owning `G_uniq`, reverts cleanly through F1 phases (`InstallOutcome::Violates` -> `WriteOnly -> DeleteOnly -> Absent` + `UniqueKeyOp::DropIndex` purge) on any cross-range `23505` duplicate, and `DROP INDEX`/`DROP TABLE` clean up `__amphora_pg_unique_keys` and `SchemaF1State::unique_indexes`.
- **Restartable per-node & standalone sequence block allocation (`postgres/{databases,remote,execute}.rs`, hardened `W49-5c`):**
  - Sequences live durably in lazy `__amphora_pg_sequences` (and `SERIAL`/`IDENTITY` column defaults in lazy `__amphora_pg_column_defaults`) on each database's `home` group.
  - Standalone/embedded sessions serialize non-transactional `nextval` / `setval` allocations onto a lazily opened dedicated autocommit connection per `Database` (`StandaloneSequenceStore`) so caller `BEGIN` transactions never lock `__amphora_pg_sequences`, concurrent autocommit writers never spin or duplicate IDs, and `ROLLBACK` never undoes sequence advancement (while transactional `CREATE`/`ALTER`/`DROP SEQUENCE` inside an explicit `BEGIN` still rolls back cleanly).
  - Each node maintains a lazy `OnceLock<SequenceBlockCache>` on `PgDatabase` (and fallback cache on `Database` for embedded CLI sessions; `0` bytes when unused) with per-sequence invalidation floors (`seq_min_epoch`), so `setval`/`ALTER SEQUENCE`/`DROP SEQUENCE` on one sequence never invalidates or disables `CACHE N` for unrelated sequences. Exhausted non-cycling sequences return PostgreSQL 19 SQLSTATE `2200H`; `setval(seq, val, false)` leaves session `currval`/`lastval` unchanged; peer cache invalidation (`broadcast_invalidate_sequence_cache`) fails closed on any peer error.
  - `INSERT`, Extended-protocol `Parse`/`Bind`/`Execute`, and `COPY FROM STDIN` share `nextval(...)`, `SERIAL`/`IDENTITY`, and ordinary `DEFAULT` evaluation plus global `UNIQUE` secondary index enforcement before range routing.
- **Atomic cross-range `COPY`, `RETURNING`, F1 sibling fencing, & claim-then-verify backfill (`postgres/{copy,catalog,host,execute}.rs`, `W49-5c`):**
  - `SplitCopyIn` maps fields by table `col_idx` (preserving reordered/subset column lists), evaluates omitted sequence and ordinary `DEFAULT` expressions before computing global `UNIQUE` claims, and retains session memory charges until the commit settles. `COPY (query) TO STDOUT` on split databases routes through `gather.rs` for global aggregates/sorts/joins.
  - `UPDATE ... RETURNING` captures target rowids (unsplit keyed/keyless) or PKs (split) before mutation so mutating `WHERE`-predicate columns returns every mutated row; `INSERT ... RETURNING` populates omitted `DEFAULT` columns; top-level `RETURNING` detection uses `PgLexer` outside string literals; all `COPY` and `RETURNING` errors route through `record_routed_error` preserving the TCP connection and `25P02` aborted-transaction state.
  - Online F1 DDL (`catalog.rs`, `host.rs`) serializes at most one active job per database (event-driven `wait_catalog_until`), propagates fence-only `SetSchemaFence` to every active sibling group (`ranges ∪ local_holders ∪ {home}`) at each phase, bounds schema refresh waits by `effective_deadline()` (no arbitrary caps), and verifies `CREATE UNIQUE INDEX` backfill claims against `source_group` via linearizable re-read + `UniqueKeyOp::ReleaseIfOwner` so concurrent `DELETE`/`UPDATE` leaves zero phantom keys.

```mermaid
sequenceDiagram
    participant C as PG Client (any node)
    participant GW as Gateway Node (Executor)
    participant Home as Home Group (Sequences)
    participant GD as Data Range Group (G_data)
    participant GU as Unique Key Group (G_uniq)
    C->>GW: INSERT INTO users (email) VALUES ('a@x') RETURNING id
    GW->>Home: AllocateSequenceBlock(users_id_seq, max(CACHE, sessions))
    Note over Home: Persist high-water mark on Raft log BEFORE reply
    Home-->>GW: Block [first..=end], epoch
    Note over GW: Assign id=first, normalize email -> G_uniq, route id -> G_data
    par Parallel Commit (W49-3)
        GW->>GD: BeginAndExecAt(INSERT base row) + StageIntent
        GW->>GU: BeginAndExecAt(UniqueKeyOp::Claim) + StageIntent
    end
    alt Both Staged
        GW-->>C: DataRow(id) + INSERT 0 1 (async resolve)
    else Duplicate on G_uniq (23505 or concurrent 40001 -> Probe hit)
        GW->>GD: Abort (zero orphaned base row)
        GW->>GU: Abort (zero orphaned unique key)
        GW-->>C: ErrorResponse(23505 unique_violation)
    end
```

**Evidence.** Verified on `cc/w49-5b-unique-seq-copy-suite` (all 10 gates green, zero warnings, zero `#[allow]` suppressions, zero arbitrary constants, zero runtime recursion):
- `cargo test -p amphora --test w49_unique_seq_suite --locked -- --test-threads=1` (**4/4 PASS**):
  - `w49_5b_global_unique_index_enforces_23505_across_ranges` (3-node TCP wire cluster, 3-range `Ordered` & `Hashed` tables: sequential + PG19-normalized + concurrent racing `23505`, `NULLS DISTINCT` vs `NULLS NOT DISTINCT`, `UPDATE`/`DELETE`/`ROLLBACK` key reuse, online `CREATE UNIQUE INDEX` cross-range duplicate rejection + clean F1 revert, `DROP INDEX`/`DROP TABLE` cleanup).
  - `w49_5b_sequences_monotone_and_gap_safe_across_restart_and_forwarding` (3-node TCP wire cluster, 3-range split table: `CREATE SEQUENCE`/`SERIAL`/`IDENTITY` across direct + forwarded nodes, `RETURNING`/`currval`/`lastval`, mid-stream node stop + full 3-node cluster restart monotonicity & zero duplicates, immediate cross-node `setval`/`ALTER SEQUENCE RESTART` invalidation).
  - `w49_5b_cross_range_copy_rollback_leaves_zero_partial_rows` (3-node TCP wire cluster, 3-range split table: positive `COPY FROM STDIN` verified across all 3 physical range groups + `COPY TO STDOUT` round-trip, plus bad-type with exact `CONTEXT: COPY items, line 4`, duplicate PK `23505`, global `UNIQUE` `23505`, and client `CopyFail` all leaving zero partial rows on any range group).
  - `w49_5b_replicated_wire_pg_suite_passes_with_three_ranges` (3-node TCP wire cluster comparing an unsplit 1-range oracle DB against a 3-range split DB across `Ordered` int PK, `Hashed` composite/UUID PK, `KeyMap::Local` keyless table, global `UNIQUE`, sequences, `COPY`, DML/transactions/isolation, distributed aggregates/joins/`OFFSET`, Extended portal resume, and online DDL).
- `cargo test -p amphora --test w49_schema_f1 --test w49_gather --test w49_multirange_exec --test w49_xgroup_pg --locked -- --test-threads=1` (**16/16 PASS**: `w49_gather` 3/3, `w49_multirange_exec` 4/4, `w49_schema_f1` 2/2, `w49_xgroup_pg` 7/7).
- `cargo test -p amphora --test pg_olap_joins --locked -- --test-threads=2` (**14/14 PASS**, confirming `0` SQL parse calls across bridged `Simple`/`Extended` statements and preserved `0A000` contracts).
- `cargo test -p amphora --lib --locked -- postgres::ranges:: postgres::gather:: postgres::remote:: replication:: schema_f1:: db::allocs:: --test-threads=4` (**107/107 PASS**, including `unique_key_pg19_normalization_and_owner_distribution` and exact `0` heap allocations on unsplit routing).
- `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings` (0 warnings), `bash scripts/check-production.sh` (PASS), `python3 scripts/vendor.py check` (`0` differences), `cross-check.sh` across `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, and `aarch64-pc-windows-gnullvm` (3/3 PASS), and `astack-check-gates 4661401061630b680e59ca665433cef9a7630384..HEAD` (`GATES CLEAN`).

**What would falsify it.** Any sequential or concurrent cross-range insert/update committing duplicate PostgreSQL-equal unique values (or duplicate `NULL`s under `NULLS NOT DISTINCT`) or leaving an orphaned row or key on `23505`; any `CREATE UNIQUE INDEX` succeeding over pre-existing cross-range duplicates; any `nextval` duplicate or post-restart regression across forwarding or cluster restart, or stale cached block surviving `setval`/`ALTER SEQUENCE RESTART`; any failed `COPY FROM STDIN` (bad type, PK/unique collision, `CopyFail`) leaving even 1 partial row on any range group; any 3-range wire suite answer diverging from the 1-range unsplit oracle; or any unsplit `range_epoch == 0 && schema_version == 0` routing path allocating `> 0` heap bytes.

## Decision (W49-6): Online SQL Range Split, Merge, & Move with Safe Group & Local-Row Retirement

**Decision** (`crates/amphora/src/postgres/{catalog,databases,host,remote,execute,ranges}.rs`, `crates/amphora/src/replication.rs`, `crates/amphora/src/reshard/plan.rs`, `crates/amphora/tests/w49_autosplit.rs`, 2026-12-17; Option B Wave 6, `AC-T1.14.6`). Replicated PostgreSQL tables now support online, crash-safe range `Split`, `Move`, and `Merge` driven off `hyper-rt` from durable Group 1 catalog state, with transparent autocommit `StaleRange` retry and strict four-invariant B8 safe physical-group and `KeyMap::Local` row retirement.

**Choice.**
- **Online 5-phase SQL state machine (`postgres/{catalog,host,remote,execute}.rs`):** `PgCatalog::begin_sql_reshard` allocates or validates the target group (enforcing `SharedPgLog` admission cap and allowing multi-table sharing inside the same DB via `RangeMap::shared_groups`), persists `SqlReshardJob` in `RangeMap::active_reshard_jobs`, and transitions durably through `Preparing -> Copying -> CatchingUp -> Fenced -> Flipped -> Done` (or pre-flip `Aborting -> Done`). Every step runs off `hyper-rt` and is idempotent and crash-resumable on Group 1 leader failover or restart via `HostRunner::maybe_drive_active_reshards_on_leader`.
- **Exact OID cloning, bounded copy, exact catch-up, & sub-span cutover (`execute.rs`, `replication.rs`):** `reshard_prepare_target` clones exact `sqlite_schema` DDL preserving `pg_class.oid`, `pk=pg` layout, secondary indexes, and the database F1 schema fence. `Copying` and `CatchingUp` stream `SNAPSHOT_CHUNK_TARGET_BYTES` chunks with PK upserts and deleted-PK reconciliation. `Fenced` installs `RangeFenceOp::SetSubSpanFence` on `G_src` (fencing ONLY the migrating span while `[lo, cut)` and sibling tables keep serving writes), drains active Parallel Commits intents via `resolve_pg_intent_via_anchor`, runs an exact Final Tail sync, migrates global `__amphora_pg_unique_keys` entries, installs authoritative post-flip `SetRangeFence` on `G_dst` then `G_src`, and flips `PgCatalog` in Group 1.
- **Transparent autocommit `StaleRange` retry (`execute.rs`):** Gateways wait event-driven on `PgDatabases::wait_catalog_until` for `range_epoch` advance (bounded by `self.effective_deadline()`) and retry iteratively (`RoutedStepOutcome::RetryRange`, zero recursion) across home-group, local-shard, remote-shard, and scatter-gather paths.
- **B8 four-invariant physical retirement & `drain_local_holder_to_home` (`catalog.rs`, `host.rs`):** `reconcile()` emits `Close`/`Remove` ONLY when `G != row.home`, zero keyed table spans across ALL tables reference `G`, `has_active_intents == false`, and `!row.local_holders.contains(&G)`. `PgDatabases::drain_local_holder_to_home` exports all `KeyMap::Local` (`pgbench_history`) tables from `G` to `home` using atomic `__amphora_local_drain` rowid watermarks (crash-safe & duplicate-free), removes `G` from `local_holders`, and lets `GroupHost` reclaim `<data_dir>/pg/<G>/` and the `SharedPgLog` slot cleanly.

```mermaid
sequenceDiagram
    participant C as PG Client
    participant GW as Gateway (Executor)
    participant G1 as Group 1 (PgCatalog + Driver)
    participant Src as Source Group (G_src)
    participant Dst as Target Group (G_dst)
    G1->>Dst: PrepareTarget (preserve pg_class.oid + F1 fence) & SetIncoming([cut, hi))
    G1->>Src: Copy + CatchUp bounded chunks -> Import into G_dst
    G1->>Src: SetSubSpanFence([cut, hi))
    C->>GW: UPDATE accounts SET ... WHERE aid >= cut
    GW->>Src: Autocommit write (pre-flip epoch)
    Src-->>GW: StaleRange (sub-span fenced)
    Note over GW: Wait event-driven on wait_catalog_until(range_epoch > obs)
    G1->>Src: Drain intents + Final Tail Sync -> G_dst
    G1->>Dst: InstallRangeFence([cut, hi), post_flip_epoch)
    G1->>Src: InstallRangeFence([lo, cut), post_flip_epoch)
    G1->>G1: Commit Change::Flip (bumps range_epoch, wakes gateways)
    GW->>Dst: Transparent retry at post_flip_epoch
    Dst-->>C: CommandComplete (zero lost writes)
    G1->>Src: Bounded garbage sweep ([cut, hi)) + Change::End -> B8 retire check
```

**Evidence.**
- `cargo test -p amphora --test w49_autosplit --locked -- --test-threads=1` (**3/3 PASS**: `w49_6_a_split_under_writes_loses_none`, `w49_6_move_and_merge_preserve_second_table_and_committed_local_history_rows_across_restart`, `w49_6_split_move_merge_crash_at_every_phase_recovers_cleanly`).
- `cargo test -p amphora --test meta_ranges_sim --test w49_multirange_exec --test w49_xgroup_pg --test w49_gather --test w49_schema_f1 --test w49_unique_seq_suite --locked -- --test-threads=1` (**42/42 PASS**: `meta_ranges_sim` 22/22, `w49_gather` 3/3, `w49_multirange_exec` 4/4, `w49_schema_f1` 2/2, `w49_unique_seq_suite` 4/4, `w49_xgroup_pg` 7/7).
- `cargo test -p amphora --lib --locked -- reshard:: postgres::ranges:: postgres::gather:: postgres::remote:: postgres::host:: postgres::catalog:: replication:: schema_f1:: db::allocs:: --test-threads=4` (**141/141 PASS**, including `host::tests::reconcile_holds_group_with_active_intents_until_resolved` and `db::allocs::` confirming exact `0` heap allocations on unsplit routing).
- `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings` (0 warnings, 0 `#[allow]`), `bash scripts/check-production.sh` (PASS), `python3 scripts/vendor.py check` (`0` differences), `cross-check.sh` across `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, and `aarch64-pc-windows-gnullvm` (3/3 PASS), and `astack-check-gates 3632915b23f7299c5af71d0068c93af037834754..HEAD` (`GATES CLEAN`).

**What would falsify it.** Any acknowledged write lost or duplicated across online `Split`/`Move`/`Merge` or crash/restart at any phase boundary; any stuck fence after crash recovery or pre-flip abort; any sibling table or `KeyMap::Local` (`pgbench_history`) row lost when `row.ranges` empties or across cold restart; any physical group retired while violating any of the 4 B8 invariants; or any unsplit `range_epoch == 0` query allocating extra heap bytes.

### Decision (W49-7): Overflow-Safe, `CHECK`-Safe, Crash-Safe Doppel Local Escrow Adds (`AC-T1.14.7`, `T-T1.14.7`)

**Problem.** On unmodified stock `pgbench -b tpcb-like` with `pgbench_accounts` range-split across groups (`G2, G3, G4`), `pgbench_tellers` and `pgbench_branches` on `home`, and `pgbench_history` on `KeyMap::Local`, every transaction touching a non-home account shard still spanned 2–3 Raft groups (requiring cross-group Parallel Commits) solely because of additive updates (`SET tbalance = tbalance + $1`, `SET bbalance = bbalance + $1`) on hot teller/branch rows.

**Decision.**
- **Catalog-backed grants (`crates/amphora/src/postgres/catalog.rs`, `databases.rs`):** `RangeMap` persists `escrow_grants: BTreeMap<EscrowKey, EscrowGrant>` and `escrow_next_epoch: u64` (`#[serde(default)]`, zero overhead when empty). Each active grant pins `(owner_group, holders, epoch, int_type, type_min..=type_max, eff_min..=eff_max, state)` and keeps `all_participants = holders ∪ {owner_group}` so `owner_group` also updates via its own local allowance row while the base row stays frozen at `B`. `PgDatabase` tracks `escrow_active_count` / `escrow_epoch` via lock-free atomics (1 atomic load, 0 locks, 0 allocs on unsplit or idle databases) and a bounded `EscrowTrafficTracker` (capped by `SNAPSHOT_CHUNK_TARGET_BYTES / size_of::<Entry>()`).
- **Automatic workload-driven activation & revocation (zero picked constants, zero new toggles):** A hot integer column activates automatically once cross-group additive updates exceed `reads + K` (the exact 2-competitive ski-rental break-even cost of installing allowances across `K` participant Raft groups), and revokes automatically when reads outnumber adds or before non-additive `UPDATE`, `UPDATE ... RETURNING`, `DELETE`, `TRUNCATE`, `DROP TABLE`, `ALTER TABLE`, `CREATE INDEX`, or reshard cutover/retirement. An add counts on the transaction's non-owner participant even after an earlier add joined the owner. An explicit transaction whose participants opened before any install cannot see the new parts, so it runs that add on the owner and activates the grant after its `COMMIT` (`Executor::activate_deferred_escrow_grants`); the next transaction opens its participant after the install and stays in one group.
- **Which grants an `UPDATE` folds (`EscrowAddRoute`):** a statement that is not an escrow-eligible additive update folds every grant on its table first (`RevokeTable`). An eligible add that cannot use escrow folds nothing when no grant covers its cell (none yet, activation deferred, or a replenish already folded it: `OnOwner`), and folds only its own cell when the transaction's participant predates that cell's grant (`RevokeCell`). A direct write to the owner's base row while a grant stands would let holders spend headroom the base already used, so no route writes the base under a live grant. Activation errors in the transient SQLSTATE classes (`08`, `40`, `57`, `55P03`, `25006`) are logged as `escrow_activation_refused` and the add runs on the owner; others are returned.
- **Exact `i128` headroom conservation (`crates/amphora/src/postgres/ranges.rs`):** `split_escrow_allowance` splits positive headroom `eff_max - B` and negative headroom `B - eff_min` across all `K` participants using exact `i128` arithmetic (supporting full `INT2`/`INT4`/`INT8` including `i64::MIN..=i64::MAX`, with optional `preferred_requester` reservation on replenish). `parse_check_bounds_for_column` iteratively extracts inclusive `(min, max)` bounds from `>=`, `>`, `<=`, `<`, `BETWEEN`, `IS NOT NULL`, and `AND`, failing closed (`Ineligible`) on any unsupported `CHECK` expression.
- **Single-group local execution & live reads (`crates/amphora/src/postgres/execute.rs`, `gather.rs`, `remote.rs`, `host.rs`):** Additive updates in Simple and Extended protocols execute `RemoteStmt::EscrowAdd` inside the transaction's already-pinned single Raft group against `__amphora_pg_escrow_parts`, guarded by a Raft-applied `RangeFenceOp::CheckEscrowFence`. Operational RPC/storage errors in `exec_escrow_add_on_group` are recorded on the wire via `record_routed_error` (never propagated out of `Session::step` as unwritable disconnects), and `Catalog::rows` reparses the connection schema on `LimboError::SchemaUpdated` after `renew_snapshot()` so concurrent follower DDL cannot cause spurious `3F000` catalog misses. On `AllowanceExhausted`, `replenish_or_check_escrow` revokes & folds onto `owner_group`, returns exact PostgreSQL `22003` (SQL type overflow) or `23514` (`CHECK` violation) when globally invalid, and re-grants with `>= |delta|` reserved for the requester when globally valid. Live `SELECT`s fold committed parts + session uncommitted deltas once via `plan_escrow_gather_select` before `WHERE`, joins, aggregates, `ORDER BY`, and `LIMIT`/`OFFSET`, retrying if the escrow epoch changes mid-read. `gather::select_referenced_table_oids` finds every table the statement reads (its `FROM` list, subqueries, sublinks, CTEs and set-operation arms); a table it missed would be read unfolded, and a complex shape over a missed table would skip its fail-closed revoke.
- **Control, scatter-gather, join, and unpinned routed RPCs wait out transient leader moves (`crates/amphora/src/postgres/remote.rs`, `execute.rs`):** `RemotePgHub::try_control_local` returns `RemotePgReply` directly so `send_control_to_group` surfaces non-`NotLeader` local replies (`PgError`, `StaleSchema`, `StaleRange`) immediately instead of silently dropping them and spinning until `25006`. For `NotLeader` passes, `send_control_to_group`, reroutable scatter-gather `GatherShardSlot` shards (keeping pinned open-txn `Exec` shards strictly non-reroutable and peeling both `EscrowFenced` and `SchemaFenced` wrappers on local fallback), coordinator join shards (`exec_gather_shard_sync`), `send_multi_group_remote_sync`, and unpinned single-group `Autocommit`/`BeginAndExec` RPCs (`settle_remote_rpc`) ask each candidate once per pass; once a pass is refused with `Instant::now() < until`, they check local leadership first, wait event-driven via `RemotePgHub::wait_next_group_leader` (`ReplicaHandle::wait_leader` bounded by one election timeout and `until`, or `PgDatabases::wait_catalog_until` bounded by one control-group election timeout when `group` is known in `PgCatalog` but not yet registered locally after restart), refresh live remote candidates, and retry a fresh pass until a leader answers, `wait_next_group_leader` returns `false` (unknown group, shutdown, or ended/fenced member — preserving fast `08007` on unreachable anchors), or `until` expires, with zero overhead on the happy path. Similarly, gap-safe sequence block allocation (`exec_allocate_sequence_block_autocommit`) retries `Refusal::UnknownOutcome` across leadership changes so the next pass routes to the new leader and allocates a strictly higher disjoint block without duplicates.
- **Integer domains over the wire:** `crates/pg-analysis` implements `int4` and `int8` functions only (`lib.rs`, `func.rs`), so `w49_local_adds` drives `22003` at both bounds of `INTEGER` and `BIGINT`; `SMALLINT`'s bounds and `smallint out of range` are unit-tested in `postgres::ranges` (lead decision `D-W49-7-1`).
- **Crash-safe idempotent revocation (`crates/amphora/src/postgres/host.rs`):** `Revoking` state in `PgCatalog` -> Raft-ordered `SetEscrowFence` per participant -> idempotent fold on `owner_group` keyed by `(table_oid, pk_key, col_name, epoch)` in `__amphora_pg_escrow_folded` -> part cleanup -> grant removal, automatically resumed by `GroupHost::reconcile_once` on control-leader startup.

**What would falsify it.** Any steady-state unmodified `tpcb_like` transaction taking a cross-group Parallel Commit after escrow activates; any `INT2`/`INT4`/`INT8` overflow failing to return `22003` or any `CHECK` violation failing to return `23514`; any false rejection when global headroom exists; any lost/double-applied delta across live `SELECT`, `ROLLBACK`, overwrite, `DELETE`, `ALTER TABLE`, or crash mid-revoke + restart; or any extra heap allocation on unsplit `range_epoch == 0` queries.

### Decision (W49-8): Bounded-Thread 256-Group Pooling & Leader-Side `RemoteExecutorPool` + `RemotePreparedCache` (`AC-T1.14.8`, `T-T1.14.8`)

**Problem.** Opening 256 active replicated PG groups on one node previously failed at `SharedPgLog::open`'s 41-group cap and spawned linear `O(groups)` OS threads (~2,048 threads: per-group `amphora.pg-replica`, `amphora.replica.session`, `amphora.replica.flush`, `amphora-vckpt`, `amphora-vflush`, and 2× `amphora-macos-ioring`). Simultaneously, `--release` remote leader work averaged `303.95–334.75 us/hop` (`p50 = 257.83 us`, `p99 = 52,878.96 us`) because every remote hop opened a fresh `Executor` and re-parsed unnamed Extended statements from scratch.

**Decision.**
- **Leader-side `RemoteExecutorPool` & `RemotePreparedCache` (`crates/amphora/src/postgres/remote.rs`, `execute.rs`):**
  - `RemotePgHub` pools idle `Executor`s keyed by `(group, db_addr, role, superuser, time_zone)` (bounded by `available_parallelism()` and session budget, `0` pre-allocated at idle, evicted immediately on group close/fence/shutdown).
  - Before returning any `Executor` to the pool, `Executor::reset_for_remote_pool` requires clean autocommit state (`conn.get_auto_commit() && !conn.is_in_write_tx()`), zero open blocks/portals/fences/GUCs, and a live `with_read_only_snap(|_| Ok(()))` check on versioned storage so no dangling transaction or failed storage state ever re-enters the pool.
  - Each pooled `Executor` carries a bounded LRU `RemotePreparedCache` keyed by `(schema_version, sql, param_oids)` (capacity derived from `PAGE_BYTES / size_of::<PreparedCacheKey>()`, invalidated automatically on `catalog_epoch` change with `Close('S', victim)` cleanup). Repeated `RemoteStmt::Extended` hops bind and execute directly against the cached prepared statement without re-running PG parse/analyze/VDBE compile.
  - Deleted the duplicate private `is_stale_range_pg_error` in `execute.rs` so gather/live-split retries share `remote::is_stale_range_pg_error` (matching both `err.message` and `err.detail`).
  - Unsplit databases (`range_epoch == 0`) remain at exact `0` heap allocations (`w49_1_unsplit_database_routing_allocates_exact_zero_heap_bytes`).
- **Multi-range Extended + Doppel Escrow Correctness Fixes (`W49-8-r3/r4`, `execute.rs`, `gather.rs`, `databases.rs`):**
  1. *Extended explicit `home` escrow routing:* Unified Extended explicit escrow adds on `home` onto `ActiveGroupTxn::LocalRange { group: home, txn }` (with fail-closed `FEATURE_NOT_SUPPORTED` guard if `HomeLocal` is already active), eliminating the silent `HomeLocal`/`LocalRange` overwrite that dropped `-delta` on `COMMIT`.
  2. *Speculative Raft capture for `EscrowAdd`:* `exec_escrow_add_in_open_txn` opens/renews `ActiveTx::Speculative` via `read_index_pg` + `ensure_replicated_speculative`/`renew_capture` and stages commutative `Op::EscrowAdd` (`EscrowSpec`) against `__amphora_pg_escrow_parts` (`epoch INTEGER PRIMARY KEY`, `delta_sum INTEGER`, immutable `min_delta`/`max_delta`, `delta_wide` fallback for `i128`) so explicit adds are Raft-atomic and rollback-safe.
  3. *Schema cookie & `ActiveTx::Txn` leak prevention:* Added `reparse_schema_safely` (wrapping versioned `maybe_reparse_schema` in `with_read_only_snap`, delegating safely when already inside a transaction) across `sync_replicated_catalog`, `open_capture`, `Catalog::rows`, `internal_table_exists_on_conn`, `DbOpener::table_exists`, `escrow_inspect_row_local_inner`, `table_column_default_exprs`, and `alter_table_check`, and aligned `conn.schema_version()` with `storage.schema_cookie()` before `rep.published.load()` in `open_capture`.
  4. *Pre-activation read accounting:* Added lock-free-guarded `PgDatabase::has_tracked_escrow_traffic` / `record_escrow_read_if_tracked` and point-PK read filtering (`gather::select_point_pk_filter`) in `try_exec_escrow_select` so read-modify-write workloads (`simple_update`) never falsely activate escrow and point reads on unescrowed keys never charge reads against unrelated escrowed keys.
  5. *`escrow_epoch`-fenced local/distributed reads & split-table escrow fold fences:* Added wait-free `check_local_owner_escrow_fence` across local gather and single-shard split-DB reads (`0` allocs on `range_epoch == 0`), attached durably applied `__amphora_range_fences` onto `escrow_install_part_inner` and `escrow_fold_on_owner_inner` (eliminating the 20s `stale_range` fold spin during revocation), added post-base-fetch owner-group revoke verification in `try_exec_escrow_select`, and failed closed (`40001`) instead of silently falling through to unfolded base reads on retry exhaustion.
- **Admin/inspection SQL functions (`execute.rs`):** Added superuser-gated `amphora_split_range(table, key)` (`42501` for non-superusers) plus `amphora_table_ranges(table)` and `amphora_remote_stats()`.

```mermaid
flowchart LR
    GW["Gateway Session (PG Wire)"] -->|"MUX_PG_REMOTE"| Hub["RemotePgHub"]
    Hub --> Pool["RemoteExecutorPool<br/>(keyed by group, db, role, tz; O(cores))"]
    Pool --> Exec["Pooled Executor<br/>(reset_for_remote_pool fail-closed)"]
    Exec --> Prep["RemotePreparedCache<br/>(LRU by schema_ver, sql, oids)"]
    Exec --> Raft["PgActorPool / SessionPool / FlushPool<br/>(O(cores) shared shards)"]
    Raft --> Store["Versioned DurableFlushPool + BgCkptPool + MacOsIoPool<br/>(0 idle threads, <= available_parallelism())"]
```

**Measured `--release` Evidence (Apple M5 Max, 18 logical cores, 2026-12-22):**
- **256 active PG groups on 1 node (`tests/w49_scale_proof.rs::w49_8_256_groups_per_node_bounded_threads_and_rss`):** `wal_cap = 512`, `threads_before = 2`, **`threads_256 = 55`** (`< 128` bar; down from `831` before engine flusher/io-ring pooling and `~2,048` pre-W49-8), `rss_before = 7.86 MiB`, `rss_256 = 462.23 MiB` (`delta = 454.38 MiB`, `1,817 KiB/group`), cold restart + persisted row verification PASS.
- **Remote `leader_work_us/hop` before vs after (`--release`):**
  - Pre-W49-8 baseline (`eb078d96`, `w49_multirange_exec` 4-range): `leader_work_us/hop = 303.95 us` (`p50 = 257.83 us`, `p99 = 52,878.96 us`, `rtt p50 = 1,067.25 us`).
  - Post-W49-8 Simple protocol (`w49_multirange_exec` 4-range, `1,200` hops): `leader_work_us/hop = 130.52 us` (`p50 = 134.08 us`, `rtt p50 = 275.71 us`; `2.33×` mean / `3.87×` p50 RTT reduction).
  - Post-W49-8 Extended protocol (`w49_scale_proof` 3-range, `480` hops): **`leader_work_us/hop = 50.46 us` (`p50 = 38.25 us`, `p99 = 367.75 us`)**, `prepared_hits = 354`, `prepared_misses = 6` (`98.3%` hit rate) — **`6.02×` mean / `6.74×` p50 / `143.8×` p99 reduction**.
  - Live over-the-wire 2/4/8-range `pgbench -M prepared`: **`ld_us/hop = 3.74–24.09 us/hop`** with **`99.9–100.0%` prepared-cache hit rate**.
- **Full `1/2/4/8`-range over-the-wire `bench/w49_multirange_bench.py` (`--durability replicated`, 3-node local cluster, `c = 24`, `--warmup 2 --seconds 4`, raw JSON at `~/.astack/amphora/logging/metrics/w49-8-multirange-scale.json`; ALL 24/24 cells `bal = OK`):**

| Ranges (Leaders) | Cell | TPS | p50 / p99 (ms) | `fail` | `xgrp` | `escrow` | `ld_us/hop` | `prep` hit | Threads/node | RSS MiB/node | `bal` |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|---|
| `1` `[1,0,0]` | `uds/simple_update` | `12,153.58` | `0.85 / 36.88` | `17` | `0` | `0` | `0.00` | `0/0` | `[61,61,61]` | `[190.4,168.8,167.9]` | `OK` |
| `1` `[1,0,0]` | `uds/tpcb_like` | `11,439.47` | `1.24 / 19.88` | `9` | `0` | `0` | `0.00` | `0/0` | `[61,61,61]` | `[202.1,172.8,171.9]` | `OK` |
| `1` `[1,0,0]` | `uds/select_only` | `537,180.43` | `0.036 / 0.107` | `0` | `0` | `0` | `0.00` | `0/0` | `[61,61,61]` | `[209.0,172.8,171.9]` | `OK` |
| `1` `[1,0,0]` | `tcp/simple_update` | `11,650.43` | `1.02 / 37.60` | `9` | `0` | `0` | `0.00` | `0/0` | `[61,61,61]` | `[215.8,152.0,155.6]` | `OK` |
| `1` `[1,0,0]` | `tcp/tpcb_like` | `11,355.63` | `1.45 / 11.56` | `7` | `0` | `0` | `0.00` | `0/0` | `[61,61,61]` | `[217.8,140.6,139.4]` | `OK` |
| `1` `[1,0,0]` | `tcp/select_only` | `209,335.82` | `0.104 / 0.197` | `0` | `0` | `0` | `0.00` | `0/0` | `[61,61,61]` | `[221.8,140.6,139.4]` | `OK` |
| `2` `[1,1,0]` | `uds/simple_update` | `6,802.65` | `3.08 / 12.88` | `4` | `0` | `0` | `23.57` | `40869/40872` | `[73,71,64]` | `[265.6,201.9,174.9]` | `OK` |
| `2` `[1,1,0]` | `uds/tpcb_like` | `817.42` | `3.13 / 13.62` | `17,364` | `30` | `6,520` | `35.48` | `30118/30491` | `[77,72,66]` | `[275.2,210.3,179.2]` | `OK` |
| `2` `[1,1,0]` | `uds/select_only` | `8,463.88` | `2.93 / 7.84` | `0` | `0` | `0` | `16.52` | `17028/17028` | `[77,72,66]` | `[277.0,209.8,179.2]` | `OK` |
| `2` `[1,1,0]` | `tcp/simple_update` | `6,335.86` | `3.35 / 12.31` | `1` | `0` | `0` | `24.09` | `38167/38169` | `[77,72,67]` | `[289.8,224.5,190.4]` | `OK` |
| `2` `[1,1,0]` | `tcp/tpcb_like` | `791.17` | `3.41 / 11.49` | `16,677` | `0` | `6,342` | `34.57` | `29721/29721` | `[77,72,67]` | `[295.5,230.6,192.2]` | `OK` |
| `2` `[1,1,0]` | `tcp/select_only` | `11,820.48` | `2.14 / 6.79` | `0` | `0` | `0` | `14.03` | `23613/23613` | `[77,72,67]` | `[296.5,231.3,192.2]` | `OK` |
| `4` `[2,2,0]` | `uds/simple_update` | `3,581.24` | `2.63 / 11.62` | `14,058` | `0` | `0` | `20.01` | `42726/42726` | `[82,77,69]` | `[342.7,268.1,213.9]` | `OK` |
| `4` `[2,2,0]` | `uds/tpcb_like` | `756.87` | `2.73 / 8.19` | `19,365` | `0` | `6,088` | `22.56` | `33591/33627` | `[83,79,71]` | `[349.5,271.6,217.6]` | `OK` |
| `4` `[2,2,0]` | `uds/select_only` | `5,585.95` | `3.12 / 7.03` | `7,572` | `0` | `0` | `5.95` | `7362/7362` | `[83,79,71]` | `[349.5,272.1,217.6]` | `OK` |
| `4` `[2,2,0]` | `tcp/simple_update` | `3,367.98` | `2.80 / 11.73` | `13,406` | `0` | `0` | `19.72` | `39843/39846` | `[83,79,71]` | `[359.5,290.2,224.3]` | `OK` |
| `4` `[2,2,0]` | `tcp/tpcb_like` | `748.44` | `2.91 / 6.73` | `19,915` | `0` | `6,020` | `19.62` | `34112/34113` | `[84,79,71]` | `[363.2,292.0,227.9]` | `OK` |
| `4` `[2,2,0]` | `tcp/select_only` | `5,563.33` | `3.09 / 6.41` | `7,485` | `0` | `0` | `5.98` | `7213/7213` | `[84,79,71]` | `[363.3,292.7,227.9]` | `OK` |
| `8` `[3,3,2]` | `uds/simple_update` | `1,870.08` | `2.92 / 15.51` | `22,036` | `0` | `0` | `19.83` | `59034/59034` | `[95,91,91]` | `[401.4,334.0,290.7]` | `OK` |
| `8` `[3,3,2]` | `uds/tpcb_like` | `576.04` | `3.28 / 6.99` | `21,449` | `0` | `4,630` | `18.54` | `47469/47520` | `[95,91,92]` | `[411.2,345.6,306.2]` | `OK` |
| `8` `[3,3,2]` | `uds/select_only` | `10,163.58` | `1.54 / 4.58` | `46,396` | `0` | `0` | `3.74` | `13357/13357` | `[95,91,92]` | `[411.2,345.7,308.1]` | `OK` |
| `8` `[3,3,2]` | `tcp/simple_update` | `1,654.71` | `3.20 / 15.09` | `19,773` | `0` | `0` | `21.07` | `52890/52914` | `[96,93,92]` | `[416.4,352.8,316.4]` | `OK` |
| `8` `[3,3,2]` | `tcp/tpcb_like` | `524.45` | `3.67 / 9.96` | `20,456` | `0` | `4,206` | `20.30` | `45056/45066` | `[97,93,92]` | `[418.4,355.0,321.6]` | `OK` |
| `8` `[3,3,2]` | `tcp/select_only` | `7,695.07` | `3.23 / 9.11` | `23,558` | `0` | `0` | `5.32` | `11673/11673` | `[97,93,92]` | `[418.4,355.0,321.7]` | `OK` |

- **Explicitly `modeled` 3-host scaling projection** (extrapolated from measured local server CPU/txn on Apple M5 Max to 3 dedicated 18-core hosts at 70% utilization = `37.8` usable cores; **NOT measured on 3 remote hosts** — inter-host NIC RTT & NUMA contention remain unmeasured locally):
  - `simple_update` (`modeled`): `175,211.8 TPS` (basis: `ranges=1 uds/simple_update`, `215.74 us` server CPU/txn).
  - `tpcb_like` (`modeled`): `125,555.2 TPS` (basis: `ranges=1 uds/tpcb_like`, `301.06 us` server CPU/txn).
  - `select_only` (`modeled`): `9,929,300.9 TPS` (basis: `ranges=1 uds/select_only`, `3.81 us` server CPU/txn).
- **Remaining multi-range throughput wall (tracked for follow-up):** While `bal = OK` holds across all 24/24 cells and steady-state `xgroup_commits_delta == 0` on `tpcb_like`, Extended (`-M prepared`) `r=2/4/8 tpcb_like` (`fail = 16.7k–21.4k`) and post-split `r=4/8` `simple_update`/`select_only` (`fail = 7.5k–46.4k`) still incur client-visible `40001` retries (`!is_extended` skips transparent `RetryRange` / post-split stale escrow epoch on non-home gateways). Eliminating Extended-mode `40001` retries is the dominant next lever to unlock linear multi-range local scaling above `r=1`.

**What would falsify it.** Any 256-group run exceeding `128` OS threads, any non-zero idle threads spawned at standalone startup, any `Executor` returning to `RemoteExecutorPool` with active tx/snapshot state, any balance divergence under concurrent multi-range load, or any non-zero heap allocation on unsplit `range_epoch == 0` routing.

### Decision (W50): Single-Node PostgreSQL Wire Optimizations (`W50-1`..`W50-4`, `W50-2C`, `W50-FINAL-FIX`) and Empirical Rejection of `W50-5`

**Decision** (`crates/amphora/src/postgres/{execute.rs,portal.rs}`, `crates/engine/storage/versioned/{version.rs,undo_slab.rs,redo.rs,durable.rs,switch.rs}`, 2026-12-31). Eliminated single-node PostgreSQL wire bottlenecks in Amdahl impact order without weakening PG 19 semantics, isolation, EPQ, error SQLSTATEs, or `F_FULLFSYNC` durability (`never-trade-functionality`, `no-picked-constants`):

- **Lock-free escrow reads & AMAC batch overlay (`W50-1`, `W50-2C`, `W50-FINAL-FIX`):** Replaced shared `RwLock` escrow read lookups with `ArcSwap<EscrowReadSnapshot>`, zero-alloc `read_point_under_escrow`, and AMAC batch overlays (`in_burst`, `batch_fast`). Serialized all structural escrow registry mutators under `quiesce_mu -> keys` and stamped post-Phase-3 `quiesce_upper` onto `ActiveEscrowEntry` / `QuiescedEscrowCol` so concurrent lock-free readers across quiesce never drop committed escrow deltas and post-quiesce general `UPDATE`s are never masked (`engine.md §16.6`).
- **Unsynced `READ COMMITTED` `single_fast` & Mode A/B paired DML batching (`W50-2b`, `W50-2C`, `execute.rs`, `portal.rs`):** Fused unsynced `READ COMMITTED` point DML execution on `single_fast` and extended `try_bind_paired_dml_batch` (Mode A/B) while preserving exact PG EPQ, `RETURNING`, `22003`/`23514`/`40001` error paths, and `in_hot_standby` parameter reporting. Paired with `W50-2a`'s 8B-aligned `AtomicU64` `UndoSlabBank` + sound O(segments) GC + `SyncMode::Async` GC wakeups (`syncoff_pipe64_upd_c32` `1.603×`, RSS `-57%`).
- **Parity-partitioned `vectored_epoch_fast` redo flush (`W50-3`):** Preserved zero-copy `write_vectored_sync` across parallel epochs via `FLAG_EPOCH_MEMBER` when `in_open_epoch == true` and per-partition `straddles_boundary` checks (`write_sync` fallbacks `-88.2%` on `pipe128`, `-90.5%` on `simple_upd_c128`).
- **Adaptive two-wave `Regroup` merger & generation-tagged `regrouped_us` (`W50-4`, `W50-FINAL-FIX`, `durable.rs`):** Added `MergeProbeState` with integer Little's Law verification and CLRS §17.4 exponential cooldown to coalesce two-wave `c=128` splits (`simple_upd_c128` `10,178 -> 11,541 TPS`, `1.1385×`; `c1`/`c8`/`c32` flat, `pg_select` `251.3k QPS`, Idle RSS `23.42 MiB`), and packed `(window_gen: u16 << 48) | us: u48` into `DurableFlusher::regrouped_us` (storing `regroup_at` before publishing `next_gen`) so stale `request()` calls cannot poison a newly armed window or drop early `work_cv` wakeups (`store.md`, "Wave 50").
- **`W50-5` rejected empirically (`c44859763`, NOT merged):** Drained-host A/B (`w50_5_uds_sync_ab_c44859763.json`) and 6-round Clamber gate (`VERDICT=REJECT`) falsified `PgTransport::Unix::try_write_vectored` (`writev` regressed `uds_select_c1` `-8.9%` `0/3` wins vs `write(2)` and `uds_select_c8` `-4.6%`), while direct inline macOS `sync_file_macos` stayed flat (`0.9986×` `c1` inside 4.55 ms NVMe `F_FULLFSYNC`). Left unmerged per `decide-by-data`.

**What would falsify it.** Any PG wire isolation, EPQ, or SQLSTATE divergence on `single_fast` / paired DML; any concurrent lock-free reader dropping an escrow delta across quiesce or masking a post-quiesce general `UPDATE`; any stale `request()` poisoning `DurableFlusher::regrouped_us` or stalling `hold_for_returning`; or any drained-host Clamber regression.

## Choices for Ada

Ada answered all four on 2026-11-23. Her answers bind.

1. **The regression suite's C functions.** Decided: `regress.so`'s four C functions that
   `test_setup.sql` loads are written natively in Amphora, present only in a database made for the
   test suite.
2. **Scope.** Decided: nothing is out of scope. PL/pgSQL, C-language functions and extensions, ICU
   and libc locales, XML, full-text search, geometric and range types, large objects and logical
   replication (`CREATE PUBLICATION`, `WAIT FOR LSN`) are all built, ordered by what the suite and
   the benchmarks hit first.
3. **SERIALIZABLE's aborts.** Decided: SERIALIZABLE aborts exactly the transactions PostgreSQL
   would. PostgreSQL's predicate-lock granularity is ported, so the isolation suite's serializable
   specs pass byte for byte.
4. **Logins.** Decided: SCRAM-SHA-256, with channel binding (SCRAM-SHA-256-PLUS), and OAuth
   (OAUTHBEARER, section 11's OAuth unit). MD5 is refused.

Open:

5. **A rolled-back CREATE TABLE's OID after a reopen** (section 7, lane PG14). Today a rolled-back
   CREATE TABLE's OID comes back after a reopen when no CREATE TABLE committed after it; PostgreSQL
   doesn't give it again. Matching PostgreSQL means writing the counter outside the caller's
   transaction: at the rollback (one more sync, only for a rolled-back CREATE TABLE), or at a clean
   close (as PostgreSQL's shutdown checkpoint stores `nextOid`, but a crash would still bring it
   back). Leaving it as it is costs nothing and keeps OIDs unique among live objects.
