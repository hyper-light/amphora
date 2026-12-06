# The memory budget's readings and leases

How often `memory::Budget` (store.md, MB.1) reads the system, and how a run of small charges avoids
reading it at each one. Requirements: MB.1, `AC-MB.1.1`, `AC-MB.1.2`.

The budget learns its limit and the process's resident bytes from the system (`memory::System`). A
profile of a 1M-row PostgreSQL `COPY` on macOS (`scale_10_init`) put 43% of its wall time in those
readings, one per `Executor::charge`: `sysctlbyname("hw.memsize")` 20.7%, `task_info` 13.2%,
`getrlimit` 9.2% (research note `scale10_profile_and_pg19_structural_gaps.md`, kept outside the
repository under `~/.astack/amphora/research/`).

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
- **Evidence.** The probe below measured each reading's cost on the machine the profile ran on.
- **What would falsify it.** A macOS where `hw.memsize` changes while a process runs: a sysctl(3)
  row saying it is changeable, or two reads in one process that differ.

## Decision 2: a run of charges takes them from a lease

`Budget::lease(use)` gives a `Lease`: bytes held against the budget for one use, handed out as
`LeaseCharge`s by plain arithmetic, with no reading of the system and no touch of the budget's
shared counters. When a charge would pass what the lease holds, the lease takes more with one
reading: as much again as it holds, or the bytes it is short where more, or what the room leaves
where less. A charge dropped gives its bytes back to the lease; `Lease::release` gives back what
the lease holds past its live charges, and dropping the lease gives back all it holds.

- **No picked size.** The size of each take comes from the lease's own use (it doubles what it
  holds) and from the room as read, so nothing is tuned per machine or workload. Doubling is the
  dynamic table's rule (Cormen, Leiserson, Rivest and Stein, *Introduction to Algorithms*, 3rd ed.,
  §17.4): `n` equal charges held at once read the system at most `1 + ceil(log2 n)` times while the
  room covers them, and the lease holds at most twice the most its live charges held since it last
  gave bytes back. `COPY`'s input reservation already grows the same way
  (`postgres/copy.rs`, `reserve_input`: `grant = deficit.max(input_charged)`).
- **Refusals stay exact (`AC-MB.1.2`).** The lease takes between the bytes it is short and its
  doubled size, as many as the room leaves, from one reading, so it is refused only when the room
  can't cover the bytes it is short: the refusal `Budget::take` gives those bytes (`TooLarge`
  naming the use, the size the use would hold, and the room), after the same reclaim of idle credit
  and the same notice to the queues. Once refused, the lease gives back what it holds past its live
  charges.
- **Freshness.** What a lease holds is charged to its use like any charge. A limit lowered under a
  lease is read when it next takes more: its room is late by at most its spare bytes, which are at
  most its live charges.
- **One thread's.** Its counts are `Cell`s: a lease is `Send` but not `Sync`, and a
  `LeaseCharge` borrows its lease, so neither is shared or locked.
- **Evidence.** The unit tests count readings through a counting `Readings`:
  `mb1_a_lease_reads_the_system_as_its_bytes_run_out_not_at_each_charge` (1,000,000 charges of
  100 B: 1,000,000 readings taken straight, 21 under one lease holding them all, 1 under a lease
  whose charges come and go), `mb1_a_lease_is_refused_where_a_take_is_and_holds_nothing_past_its_charges`,
  `mb1_a_lease_with_no_limit_read_is_refused_typed_and_holds_nothing` and
  `mb1_leases_and_takes_on_many_threads_never_pass_the_limit_and_give_all_back`.
- **What would falsify it.** Charges under a lease that read the system more than
  `1 + ceil(log2 n)` times while the room covers them; a lease refused where a straight take of the
  same bytes, its spare given back, succeeds; or a use whose charged bytes pass its room.

## Decision 3: one reading per ask, its limit reused on refusal

`Budget::hold`, `take`, `take_until` and `StorageMemory::take` take one reading per attempt and
judge a refusal by the limit that same reading gave. Before, a refused `take` read the system four
times (the attempt, the limit to judge it, the retry, the limit again) and now reads it twice; each
wake of `take_until` read it twice and now reads it once. A take that succeeds reads it once, as
before.

## The probe

The cost of each reading, measured on the profile's machine (aarch64, 18 cores, 128 GiB, macOS
26.4) on 2026-12-06 with a C program calling each one in a loop: best of three runs of 1,000,000
calls, taken while other builds ran (load average 18 to 21), so these are upper bounds:

| Reading | ns per call |
|---|---|
| `sysctlbyname("hw.memsize")` | 591 |
| `getrlimit` x3 (`RLIMIT_AS`, `RLIMIT_DATA`, `RLIMIT_RSS`) | 338 |
| `task_info(MACH_TASK_BASIC_INFO)` | 478 |

A reading on macOS cost all three, about 1.41 µs; after decision 1 it costs the last two, about
0.82 µs (42% less, near the profile's 0.207 of 0.430). Under a lease, 1,000,000 charges held at
once take 21 readings, about 17 µs, where taken straight they took 1,000,000, about 1.41 s. Who
takes charges from a lease is each caller's change: `Executor::charge` (`postgres/execute.rs`)
still takes one charge per call, so on its path decision 1 alone applies until it moves to a lease.
