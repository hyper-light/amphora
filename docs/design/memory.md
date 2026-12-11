# The memory budget's readings and leases

How often `memory::Budget` (store.md, MB.1) reads the system, and how a run of small charges avoids
reading it at each one. Requirements: MB.1, `AC-MB.1.1`, `AC-MB.1.2`.

The budget learns its limit and the process's resident bytes from the system (`memory::System`).
Each reading on macOS is three kinds of system call (`sysctlbyname("hw.memsize")`, `getrlimit` for
three limits, `task_info`), and `Executor::charge` takes one reading per charge: it charges through
`Budget::take` (`postgres/execute.rs`) until it moves to a `Lease`, so a 1M-row PostgreSQL `COPY`
takes a million of them.

## Decision 1: macOS's `hw.memsize` is read once

On macOS, `memory::limit`'s platform part (`hw.memsize`) is kept from the first read that succeeds,
in a `OnceLock`; a failed read is not kept, so the next ask reads again. The other parts of a
reading are taken at every ask as before: the process's soft `RLIMIT_AS`, `RLIMIT_DATA` and
`RLIMIT_RSS` (code in this process may lower them with `setrlimit` at any time; on Linux another
process may with `prlimit`), the resident bytes, Windows' `GlobalMemoryStatusEx`, and Linux's
control groups and `sysinfo`.

- **Source.** sysctl(3) on macOS 26.4 (`man 3 sysctl`, the `CTL_HW` table): `hw.memsize int64_t no`,
  where the third column "shows whether a process with appropriate privilege may change the
  value". A value no process may change reads the same at every ask, so `AC-MB.1.1`'s "read again at
  every ask" observes the same limit.
- **Why only macOS.** Windows can add memory to a running machine (hot-add, and Hyper-V's dynamic
  memory adds it that way), and Linux has memory hotplug (`admin-guide/mm/memory-hotplug`), so
  their machine's memory is read at every ask. Both sources are cited from their documentation,
  not re-read for this decision.
- **What would falsify it.** A macOS where `hw.memsize` changes while a process runs: a sysctl(3)
  row saying it is changeable, or two reads in one process that differ.

## Decision 2: a run of charges takes them from a lease

`Budget::lease(use)` gives a `Lease`: bytes held against the budget for one use, handed out by its
holder's `Lease::hold` and given back by `Lease::give`, or as `LeaseCharge`s (`Lease::take`) that
give their bytes back when they drop. A lease owns an `Arc` of its budget, taken once when it is
made, so it may live in a `'static` holder (a session's executor, a `COPY`'s state behind a
`Box<dyn ...>`); its count of live charges is the holder's alone (`Send`, not `Sync`).

The bytes a lease holds past its live charges are its spare, in a `Spare { bytes: AtomicU64,
leaving: Mutex<()> }` the budget also holds (`Budget::leases`, one entry per live lease, removed
when it drops).

- **A charge within the spare.** One compare-and-swap on the lease's own counter: no reading of
  the system and no touch of the budget's shared counters.
- **A charge past it.** The lease gives its spare back to the budget first, then takes, with one
  reading, between the charge's bytes and as many as make it hold twice what it held, as many as
  the room leaves. Giving the spare back first means the room is read with none of the lease's
  unused bytes counted as its own, and a charge past the whole limit is judged by its own bytes:
  refused from one reading, with no reclaim.
- **Idle credit.** A holder short of room (`Budget::take`, `Budget::take_until`,
  `StorageMemory::take` / `Budget::storage_reserve`) takes every shard's idle credit (including
  `Use::Caches` storage credit) and every lease's spare back (`Budget::reclaim`), with the engine's
  version budgets' idle credit, before it is refused or waits. While a holder waits for room
  (`Budget::take_until` counts it in `pressure_waiters` before it reclaims), a lease keeps no spare:
  a charge given back goes straight to the budget, and a lease short of bytes takes only the
  charge's. The lease adds to its spare before it looks for a waiter, and the waiter is counted
  before it reclaims, all four sequentially consistent, so either the lease sees the waiter or
  the reclaim takes the bytes. A spare taken back by a reclaim, `Lease::release`, or a lease's
  charge past its spare leaves the lease and its use's count together under that lease's own
  `Spare::leaving` lock (`Budget::take_back`), and the waiters are woken past the lock: a lease's
  owner meets only a reclaim here, never another lease. `Budget::reclaim` walks `Budget::leases`
  under the budget's leases lock and calls `Budget::take_back` per lease; `Lease::drop` removes its
  entry and gives back its live charges and spare together under `Budget::leases` so no reclaim
  races its drop. A holder whose reclaim finds a spare gone finds its bytes gone from the count
  too, so its next look sees their room. A lease reads its own spare to give it back only under
  `Spare::leaving`, even where it looks empty: a reclaim empties the spare before it takes the
  bytes from the count, so a release that returned on a spare read empty past the lock could leave
  them counted.
  `Budget::hold` and `Budget::try_take` never reclaim, since the sweep takes `Budget::leases` and
  each `Spare::leaving`: an async task's thread may call them, and past the room they are refused
  with leases' spares not taken back.
- **Nothing held.** A lease that holds nothing reads the system even for a charge of no bytes, so
  it is refused as `Budget::take` of none is (`Unavailable` with no limit read, `TooLarge` past the
  room).
- **Dropped.** Dropping a lease gives back all it holds, its live charges' bytes too (what a holder
  held with `Lease::hold` and never gave back).
- **No picked size.** The size of each take comes from the lease's own use (it doubles what it
  holds) and from the room as read, so nothing is tuned per machine or workload. Doubling is the
  dynamic table's rule (Cormen, Leiserson, Rivest and Stein, *Introduction to Algorithms*, 3rd ed.,
  §17.4): `n` equal charges held at once read the system at most `1 + ceil(log2 n)` times while the
  room covers them, and the lease holds at most twice the most its live charges held since its
  spare last went back (`Lease::release`, or a reclaim by `Budget::reclaim`). `COPY`'s input reservation already grows the same way
  (`postgres/copy.rs`, `reserve_input`: `grant = deficit.max(input_charged)`).
- **Refusals stay exact (`AC-MB.1.2`).** A refused charge gets the refusal `Budget::take` gives the
  same bytes with the lease's spare given back (`TooLarge` naming the use, the size the use would
  hold, and the room), after the same reclaim of idle credit and the same notice to the queues.
- **Freshness.** What a lease holds is charged to its use like any charge. A limit lowered under a
  lease is read when it next takes more: its room is late by at most its spare bytes (bounded by
  its peak held since its last `release` or `reclaim`), and none while a holder waits.
- **Evidence.** The unit tests count readings through a counting `Readings`:
  `mb1_a_lease_reads_the_system_as_its_bytes_run_out_not_at_each_charge` and
  `mb1_a_lease_lives_in_a_static_holder_that_counts_its_own_charges` (1,000,000 charges of 100 B:
  1,000,000 readings taken straight, 21 under one lease holding them all, 1 under a lease whose
  charges come and go), `mb1_a_lease_is_refused_where_a_take_is_and_holds_nothing_past_its_charges`,
  `mb1_a_lease_with_no_limit_read_is_refused_typed_and_holds_nothing`,
  `mb1_a_leases_spare_bytes_are_taken_back_by_a_holder_short_of_room`,
  `mb1_a_lease_gives_its_bytes_straight_back_while_a_holder_waits`,
  `mb1_a_lease_short_of_bytes_gives_its_spare_back_before_it_takes_more`,
  `mb1_a_lease_holding_nothing_reads_the_system_even_for_no_bytes`,
  `mb1_leases_and_takes_on_many_threads_never_pass_the_limit_and_give_all_back` and
  `mb1_a_spare_taken_back_leaves_its_uses_count_before_another_holder_looks` (256 rounds of 64
  leases' idle spares reclaimed, released and dropped at one barrier with 60,000 B asked of a
  100,000 B limit: none refused),
  `mb1_a_released_spare_is_gone_from_its_uses_count_when_the_release_returns` and
  `mb1_a_lease_charge_past_the_limit_is_refused_by_its_own_bytes_beside_a_reclaim` (200 rounds
  each of a lease's release, or its charge past the whole limit, raced against a reclaim: the use
  holds none of the spare when the release returns, and the refusal names the charge's own
  bytes; with the spare read empty past the lock, each broke in 17 of 200 rounds).
- **What would falsify it.** Charges under a lease that read the system more than
  `1 + ceil(log2 n)` times while the room covers them; a lease refused where a straight take of the
  same bytes, its spare given back, succeeds; a holder refused or left waiting while a lease holds
  spare bytes; or a use whose charged bytes pass its room.

## Decision 3: one reading per ask, its limit reused on refusal

`Budget::hold`, `take`, `take_until` and `StorageMemory::take` take one reading per attempt and
judge a refusal by the limit that same reading gave. Before, a refused `take` read the system four
times (the attempt, the limit to judge it, the retry, the limit again) and now reads it twice; each
wake of `take_until` read it twice and now reads it once. A `take_until` whose first reading puts
its bytes past the whole limit is refused `TooLarge` from that reading, never waited on, and one
whose limit can't be read is refused `Unavailable` from it
(`mb1_a_wait_past_the_limit_is_refused_from_one_reading_and_the_ask_again_takes_back_spare`). A
take that succeeds reads it once, as before. What the rest of the process holds beside a use is read once
for both its room and a grant to it (`Budget::others`).

## Decision 4: inline wake peek, single-read socket readiness, and shard-pooled receive buffer

On `crates/amphora/src/postgres/listener.rs`, a parked PostgreSQL session's `Inbox` holds a fixed
`inline: [u8; WAKE_PEEK_BYTES]` (`128 B`, one Apple Silicon L1/L2 cache line / two 64-byte x86/ARM
lines) alongside its heap `buf: Vec<u8>`. Parked sessions hold zero heap bytes (`Inbox::release`
returns `PQ_RECV_BUFFER_SIZE` buffers to a single-slot per-shard `thread_local!` pool, at most one
8 KiB buffer per shard thread regardless of idle connection count, avoiding per-batch
`malloc`/`memset(8192)`/`free`):

- **Plaintext TCP and Unix domain sockets (`PgTransport::Plain`, `PgTransport::Unix`):** one path,
  `read_when_ready`, awaits `readable()` with zero buffer held while parked, then completes one
  `PQ_RECV_BUFFER_SIZE` (`8192 B`) `try_read` into the shard-pooled buffer. Short wakes (`< 128 B` with empty `Inbox`) copy into `inline` and return the pooled buffer
  with zero heap allocation and zero budget charge; larger frames or pipelined batches (`>= 128 B`)
  charge `Use::Sessions` through per-shard credit (Decision 5) and adopt the buffer directly with
  zero copy and one `read()` syscall.
- **Shared-memory rings (`PgTransport::Shm`):** wake by reading into `inline`, with no system call;
  `< 128 B` stays inline with zero heap allocation or budget charge, while
  `>= 128 B` charges through per-shard credit (Decision 5), adopts the shard-pooled 8 KiB buffer
  without `memset(8192)`, and drains the rest via `try_read`.
- **Refusal (`AC-MB.1.2`):** a refusal (`TooLarge` / `Unavailable`) still fires before `Inbox`
  adopts or grows `buf`.

- **What would falsify it.** A `< 128 B` single-query wake allocating `Inbox::buf` or taking a
  `Budget` reading; a `>= 128 B` frame growing or adopting `Inbox::buf` without a prior `Budget`
  charge; or a parked session retaining its `Inbox::buf` across idle waits.

## Decision 5: lockless per-shard memory credit (`PG-BIG-10C`)

Pipelined PostgreSQL batches (`>= 4` queries, frame `> 128 B`) previously invoked two OS memory
readings per batch — one in `listener::charge_inbox` (`Budget::take`) and one in `Lease::hold` after
`portal.rs` / `park()` called `Lease::release()`. On macOS each `task_info` call scales from
`387 ns` alone to `13,046 ns` (`34×`) under 18-thread contention plus three `getrlimit` calls; on
Linux each reading acquires `System::opened`'s `RwLock` and reads `/proc/self/statm`, cgroup files,
and `getrlimit`; on Windows each reading invokes `GlobalMemoryStatusEx` and `GetProcessMemoryInfo`.

`Budget` now keeps a `Box<[ShardSlot]>` array of `#[repr(align(128))]` cache-line-aligned per-shard
credit banks sized strictly to `std::thread::available_parallelism().clamp(1, MAX_SHARDS)` (zero
picked constants):

- **Conservation and zero global writes on the hot path.** Each `ShardSlot` stores per-`Use`
  `(live: AtomicU64, credit: AtomicU64)` contiguously on the shard's own 128 B cache line.
  `Budget::reserved[u]` tracks `direct_held[u] + sum_s (shards[s].live[u] + shards[s].credit[u])`,
  while `Budget::held(u)` reports `direct_held[u] + sum_s shards[s].live[u]`. Moving bytes between
  `credit` and `live` on the same shard leaves `live + credit` and `Budget::reserved[u]` unchanged:
  zero global atomic writes, zero locks, zero `Arc` refcount traffic (`ShardCharge<'_>`), and zero
  OS calls on steady-state batches.
- **Refill rule (zero picked constants).** When a shard's `credit` cannot cover a charge, it
  returns its own insufficient `credit` for that `Use` back to `Budget::reserved`, then calls
  `Budget::take_between` using the existing CLRS §17.4 doubling rule (`max(bytes, 2 * held - live)`,
  clamped to live OS room).
- **Shard-backed `Lease`.** When `Budget::lease(used)` is called on a `hyper-rt` shard thread
  (`hyper_rt::registry::current_shard().is_some()`), the `Lease` delegates directly to that shard's
  `ShardSlot` without locking `Budget::leases` or allocating `Arc<Spare>`. Its live balance follows its
  session to another shard at the lease's first charge or give-back there, the whole of it before either
  changes it, so none stays counted on the shard it left. Off-shard `Lease`s retain their existing
  `Arc<Spare>` path unchanged.
- **Storage credit slots (`Budget::storage_take` / `Budget::storage_give`, `StorageSlot`).**
  `StorageMemory` (`Use::Caches`) charges through its thread's `ShardSlot` (`storage: StorageSlot {
  taken, given, grant }` paired with `slot.of(Use::Caches).credit`). Because versioned storage may
  allocate on one thread and drop on another, each `StorageSlot` accumulates wrapping `taken` and
  `given` totals separately, and `Budget::held(Use::Caches)` subtracts `sum(given)` from `sum(taken)`.
  A charge within the slot's `Use::Caches` credit succeeds with one CAS and zero OS readings; on a
  miss, `storage_take` reserves up to `2 * slot.storage.grant` (bounded so total idle `Use::Caches`
  credit never exceeds `held(Use::Caches)`, and zero ahead while any `take_until` waiter is active)
  via `storage_reserve`, reclaiming all shard/lease/engine idle credit before refusing. `storage_give`
  retains freed bytes up to the slot's last `grant` as local credit (or returns all bytes immediately
  while `waited_on()`). Every `StorageSlot` credit is swept by `Budget::reclaim()` before any lease's
  spare.
- **What an ask is, and what it holds (`AC-MB.1.1`, `AC-MB.1.2`).** An ask is a charge for bytes not granted
  yet: it reads the limit and the resident bytes, every time. Credit is bytes granted already, and a charge
  within it asks nothing. So that this passes no limit, every grant holds to

  `max(resident - own live, other uses' live) + other uses' credit + own reserved + granted <= limit`

  - The credit counts beside the resident bytes, not under them: it is no part of them until it is spent
    (`Budget::others`). Whoever is granted room after it was left idle was granted none of its bytes, so
    spending it later finds its room still there.
  - What spending it can miss is what changed since with no grant made: a limit lowered, or memory the
    process took outside the budget. The next ask on any shard reads both, finds no room, takes every
    shard's credit back and decides on what is left, so the budget is late by no more than its credit.
  - A room asked for (`Budget::room`, `image_room`, `stream_room`) does not take the credit off: nothing
    holds it, and a take of that room gets it back first.
  - On refusal with `least <= limit`, `Budget::reclaim()` drains every shard's `credit` atomically
    (serialized under cold-path `shard_reclaim: Mutex<()>` so no concurrent reclaimer observes
    `credit == 0` before its bytes leave `reserved`), drains off-shard `leases`, drains engine
    `reclaim_idle_credits()`, and re-reads the OS live before deciding.
  - Non-blocking `Budget::hold` and `Budget::try_take` also sweep idle shard credit via
    `try_lock()` on tight room so async callers are never starved by idle shard credit.
  - While any waiter is active (`waited_on()`), `shard_take` takes only `bytes` (zero excess) and
    `shard_give` drains shard credit back to `Budget::reserved` and wakes waiters immediately
    (`Ordering::SeqCst` paired with `PressureWaitGuard::enter`).

- **Evidence.** Unit tests `mb1_shard_credit_steady_state_cycles_read_os_o_log_n`,
  `mb1_shard_credit_reclaims_on_refusal_and_keeps_zero_while_waited_on`,
  `mb1_shard_credit_concurrent_reclaim_never_exceeds_limit_or_leaks`,
  `mb1_a_grant_counts_the_credit_idle_shards_keep_beside_the_resident_bytes`,
  `mb1_credit_that_nothing_holds_is_an_images_room` and
  `mb1_a_lease_moved_to_another_shard_leaves_nothing_behind` (`crates/amphora/src/memory.rs`),
  end-to-end multi-shard UDS test
  `t_pg_10c_pipelined_uds_batches_take_zero_steady_os_memory_readings_and_enforce_refusal`
  (`crates/amphora/tests/pg_uds_and_select_fast.rs`), and live `proc_pidinfo` telemetry confirming
  `0.000` mach calls/batch across `p=4`, `p=8`, `p=16`, and `p=64`.
- **What would falsify it.** Any steady-state pipelined batch taking an OS memory reading after
  warmup; a holder refused or starved while idle shard credit could cover it; shard credit retained
  while a `take_until` waiter blocks; a grant after which the resident bytes and the credit together pass the
  limit read for it; or bytes counted for a session that ended, on whichever shards it ran.

## Decision 6: what a replica's database log leaves unflushed is an append's bytes (`W12B-1-FIX1`)

A replica applies entries to its database before that database's own log is flushed, and since 2026-12-11 a flush waits
until the raft log has been still (replication.md, "Decision (`W12B-1-FIX1`)"). What is applied and not yet flushed
waits in the database's redo buffers, so the wait needs a bound.

- **The bound.** A flush is asked at once, still or not, when the applied bytes no flush covers reach the core's
  `max_size_per_msg` (`Actor::flush`). Past that stands only what one drive applies before the owner looks again
  (`max_committed_size_per_ready`) and what it applies while the flush asked for is out, as before this decision.
- **Why that number.** It is what one append carries, so applying one command may leave as much unflushed whatever the
  rule. It is derived and not picked (`wire_page`): the smaller of a message that carries one command whole and the
  wire record's bound, less the record's own bytes. The wire's bound comes from the memory budget's room (QB.1) and is
  set again as that room moves (`Actor::rebound`), so a member short of memory flushes sooner.
- **On overflow** nothing is refused or dropped. The flush is asked for, and the owner goes on applying while it runs.
- **What would falsify it.** A member whose applied bytes not covered by a flush pass `max_size_per_msg` at the end of
  a step with no flush out.
