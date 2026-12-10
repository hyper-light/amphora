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
  `StorageMemory::take`) takes every lease's spare back (`Budget::reclaim`), with the engine's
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
take that succeeds reads it once, as before. A use's room reads each use's charged bytes once (`Budget::room_in`): its own, and the sum
of the others'.

## Decision 4: inline Unix wake peek avoids heap allocation and budget readings for short queries

On Unix domain sockets (`crates/amphora/src/postgres/listener.rs`), a parked PostgreSQL session's
`Inbox` holds a fixed `inline: [u8; UNIX_WAKE_PEEK_BYTES]` (`128 B`, one Apple Silicon L1/L2 cache
line / two 64-byte x86/ARM lines) alongside its heap `buf: Vec<u8>`. When a parked session wakes
readable (`PgTransport::wait_readable`), it reads directly into `inline`:

- **Short wake (`< 128 B` with empty `Inbox`):** single-query `Bind + Execute + Sync` frames stay
  in `inline` (`Inbox::filled_inline`) with zero heap allocation and zero `Budget` readings or
  charges (`AC-MB.1.2`), while keeping idle heap allocation at zero (`Inbox::release` frees `buf`).
- **Larger frame or burst (`>= 128 B`, or unread bytes already buffered):** `Inbox` charges `Budget`
  for the full `PQ_RECV_BUFFER_SIZE`-rounded heap length before growing `buf` (`Inbox::make_room`),
  copies the peeked bytes (`Inbox::append_peek`), and drains any remaining socket bytes via
  `try_read`. A refusal (`TooLarge` / `Unavailable`) still fires before heap allocation.

- **What would falsify it.** A `< 128 B` single-query wake on a Unix domain socket allocating
  `Inbox::buf` or taking a `Budget` reading; or a `>= 128 B` frame growing `Inbox::buf` without a
  prior `Budget` charge.
