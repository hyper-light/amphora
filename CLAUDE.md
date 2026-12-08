# Amphora: rules for every change

Amphora is the database kiln keeps every record in: KilnDB made a product (github.com/hyper-light/amphora; track T1 of kiln's critical path, kiln plan
`01a157fdefba746a94a5fcd920a80d5a`). It keeps records, never bytes: kiln's sessions, conversations, goals, plans, deploys, CI, runners, places,
repos, sync, settings, users, grants and audit, and the records of Hex, Veil, Reliquary and Quiver's
catalog. One binary runs from a laptop to a fleet to global multi-region: its engine (`crates/engine`,
Turso's as of 3e09a82 and Amphora's own since), made multi-writer, is each group's state machine, on
a write-ahead log that is never optional. Bytes go to Mantle.

These rules are absolute. They are kiln's critical-path bar (its master plan §3, kiln plan
`01a157fddb8276a2996246ea931c4808`), the bar Mantle, Focal, Slates and Shards hold. Production code is everything compiled
outside `#[cfg(test)]`, `tests/`, `benches/` and `examples/`.

## 1. Production code never panics

No `unwrap`, `expect`, `panic!`, `todo!`, `unimplemented!`, `unreachable!`, `assert!`, slice indexing
or unchecked arithmetic. Every failure is a typed error returned to a caller that handles it:
`checked_*` arithmetic (`saturating_*` only where saturation is the stated meaning), `try_from` for
narrowing, `.get(..)` for indexing; a poisoned lock, a closed channel or an ended task is an error to
return. The workspace lints (`Cargo.toml`, `clippy.toml`) encode this, and `scripts/check-production.sh`
is its gate: it forbids them, so an `#[allow]` or `#[expect]` for one in production code fails it. Test code opts out at its crate root
with `#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing, clippy::arithmetic_side_effects, clippy::disallowed_macros))]`.
Vendored code Amphora changes follows the same rule.

The engine (`crates/engine*`, its `ORIGIN.md`) came from Turso with code that predates these rules.
Every line Amphora writes or changes there follows them; its crates keep the lints they came with,
and `scripts/check-production.sh` counts what is left of the inherited code that breaks the rule,
lint by lint, against `scripts/engine-ratchet.toml`, with the engine features the shipped `amphora`
binary builds it with. A count may only fall, and the file is lowered with each fall.

## 2. Every resource has a bound

Every queue, cache, map, buffer, retry loop and wait has a stated bound and a stated overflow
behavior: a typed refusal, or an eviction by a stated rule. A loop over user-scaled data ends on a
counted budget or a deadline. Memory and disk are charged to budgets.

## 3. Typed refusals, never silent drops

What can't be done is refused with a typed error that says what and why. Nothing is dropped
silently: not an update, a message, a byte or a request.

## 4. Root causes

A bug fix starts with a failing test. A failing test is fixed at its cause, never by a longer
timeout, a retry or a raised limit. A test waits on the fact it needs, never on a wall-clock guess.

## 5. Decisions cite evidence

Each design decision is in `docs/design/` with its sources (peer-reviewed work and primary sources:
specifications, RFCs, kernel and vendor documentation), its evidence, and what would falsify it;
source notes go in `docs/research/`. A tuning constant is measured on the running hardware or cited,
and its comment says which.

## 6. Tests exercise behavior

Each test reads "do X, expect Y" and cites the requirement it serves (`AC-T1.n.k`, `T-T1.n.k`,
docs/requirements.toml). The kinds that apply: model-based and oracle tests, non-vacuity counters,
deterministic simulation with a nemesis, crash injection at every write, loom, Miri, shuttle and TSan,
hostile input to every parser, Elle-style isolation checks, and doc-truth tests.

## 7. Benchmarks are recorded

A performance claim names the run that measured it: a release binary with its hardware, commit, date
and load (load average under 2, nothing else building), best of N, recorded in `bench/`. Comparisons
are class for class, against named competitors on the same hardware.

## 8. One code path

A laptop, a fleet and global multi-region run the same code, and the same differential suite passes on
one node, three nodes and three regions. Each step up in scale adds only the choice it can't avoid.

## 9. Seams

Other products are reached only through their `-api` crates, and Amphora only through its own: each
trait with a simulator implementation and a conformance suite both pass. New subsystems are pure cores
(sans-IO) driven by shells.

## 10. Observability is part of done

Metrics are `amphora_*` in base units (`_total`, `_seconds`, `_bytes`) with no high-cardinality labels;
events and spans go on dotted targets with an `event` field. New names are agreed with kiln's Observe
owner (the Kiln Metrics agent). Every component ships its dashboard rows.

## 11. No runtime recursion

No function calls itself, directly or through others, and no algorithm walks a user-scaled structure
depth-first on the call stack. Work is flat: loops with counted budgets and bounded queues.

## 12. Portable

Linux, macOS and Windows, on x86_64 and aarch64. Platform code sits behind `cfg` with a portable path
beside it, or a typed refusal naming the platform. `unsafe` is denied; where an OS interface needs it,
its file is named here with the reason, and every block carries a `// SAFETY:` comment stating its
invariant. Named: `crates/engine/storage/versioned/uring.rs` (io_uring's push of a write
whose bytes the kernel reads later; the engine's `io_uring` feature, Linux only);
`crates/engine/storage/versioned/io_ring.rs` (platform async I/O ring FFI and `mod coarse_clock`
behind `#[cfg]` submodules: macOS `kqueue`/`kevent`/`fcntl`/`pread`/`pwrite` plus
`clock_gettime_nsec_np`/`sysctl(CTL_KERN, KERN_CLOCKRATE)`, Linux `io_uring` SQE/fixed-buffer
submission over pinned slab banks plus `clock_gettime`/`clock_getres`, and Windows dynamically
loaded `CreateIoRing`/`BuildIoRing*` including `FILE_FLUSH_MIN_METADATA` with
`FILE_FLUSH_DEFAULT` fallback, IOCP `ReadFile`/`WriteFile`/`FlushFileBuffers`/`MoveFileExW`
fallback, plus `GetSystemTimeAsFileTime`/`GetSystemTimeAdjustment`);
`crates/engine/storage/versioned/memory.rs` (the machine's memory and virtual-memory page size,
for default budgets and VM alignment: `sysconf` on Unix, `GlobalMemoryStatusEx`/`GetSystemInfo`
on Windows); `crates/engine/storage/buffer_pool.rs` (`mod arena`: page-aligned virtual-memory
slab allocation via `mmap`/`VirtualAlloc`, OS page reclamation via
`madvise`/`DiscardVirtualMemory`/`MEM_RESET`, unmapping via `munmap`/`VirtualFree`, and pooled
slot slice access); `crates/engine/storage/machine_profile.rs` (the machine's cache topology,
which macOS and Windows give only through their C interfaces: `sysctlbyname` on macOS,
`GetLogicalProcessorInformation`/`GetLargePageMinimum` on Windows; Linux reads files);
`crates/engine/storage/versioned/shm_clock.rs` (`mod os_map`: a read-only mapping of the shared
clock cell's file, `mmap`/`munmap` on Unix and `CreateFileMappingW`/`MapViewOfFile`/
`UnmapViewOfFile` on Windows, with a safe fallback when the file is missing or unsupported);
`crates/engine/storage/versioned/prefetch.rs` (the read-prefetch hint, reachable only through
`asm!` for `PRFM` on 64-bit aarch64 and the `_mm_prefetch` intrinsic on x86_64 with SSE; other
targets and Miri compile it to nothing); `crates/engine/vdbe/jit_mem.rs` (the W^X code arena of
Tier-1 copy-and-patch kernels: executable mappings via `mmap`/`mprotect`/`munmap` and
`VirtualAlloc`/`VirtualProtect`/`VirtualFree`, `pthread_jit_write_protect_np` on macOS,
instruction-cache invalidation via `sys_icache_invalidate`/`FlushInstructionCache`, and calls
into the code it holds); `crates/amphora-ffi/src/arrow_c.rs` (the Apache Arrow C Data and
Stream Interfaces: `extern "C"` release and stream callbacks over raw pointers the consumer
holds, `Box::into_raw`/`Box::from_raw` for exported private data, `CStr::from_ptr` and
`slice::from_raw_parts` on what the interface hands back).

## 13. Lean code

Code states what the system does now: no speculative abstraction, no dead or commented-out code.
Comments explain why.

## Requirement IDs

`docs/requirements.toml` is the registry: the track's goals (`CP-T1.n`), their criteria
(`AC-T1.n.k`) and tests (`T-T1.n.k`), from kiln's plan, with Amphora's own IDs beside them as
its design names them. Code comments, commits, tests and benchmarks cite them.

## Vendoring

`vendor/MANIFEST.toml` names what Amphora vendors, each at one revision. `scripts/vendor.py` (kiln's
copy, unchanged) takes a project at a revision with its recorded changes re-applied
(`vendor/patches/<project>/`, each a row of the project's `UPSTREAM.md`), and `check` proves each
vendored tree is its upstream plus those changes. Another hyper-light product is a dependency by name
and version (`amphora-api = "0.1"`), patched to its vendored copy in `Cargo.toml`'s
`[patch.crates-io]`; kiln patches the same names to its own copies, so everything builds against one
revision of each (kiln's docs/vendoring.md). No package takes the name of a crate kiln already links:
`hex` is crates.io's hex encoding.

## Gates

Every push to main passes these on its final tree. Work lands in batches: finished branches merge
into one integration branch, and the gates run once on the batch's merged tree before main moves; a
failure is traced to the branch that caused it, which is fixed at its cause or left out of the batch.
An agent's change ends with its unit tests and light integration tests passing and a handoff for
merge (a new test's red run recorded once in its commit); the full gates, the heavier integration and
end-to-end runs, and the benchmarks belong to the batch, run by whoever merges it, who fixes as it goes. `bash scripts/gates.sh` runs them in
order and stops at the first failure; kiln CI runs it on every push and pull request (`.kiln/ci.yaml`).

```
python3 scripts/test_requirements.py
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo clippy --workspace --all-targets --locked --target aarch64-apple-darwin -- -D warnings
cargo clippy --workspace --all-targets --locked --target x86_64-pc-windows-msvc -- -D warnings
bash scripts/check-production.sh
cargo test --workspace --locked
cargo run --locked -p amphora-corpus -- run bench/corpus/subset --budget-s 120 --times <file>
python3 scripts/vendor.py check
```

## Working here

The person's standing rules (kiln's master plan §8):
- Merging to main, pushing anywhere, deploying, and creating repositories take the person's word.
- Never print a secret or a token; a secret typed into a sign-in is never logged or kept.
- Stop only the processes you started, by the PIDs you recorded; never pick them by command line.
- Guard every `rm` (`"${T:?}"`). Labs and big files go under `~/.cache`, never `/tmp`.
- Build with `nice -n 10` and your own `CARGO_TARGET_DIR`. Heavy builds and benchmarks go to fedora or
  jupiter: adacachy runs production. A benchmark takes its slot on kiln's bench calendar.
- No bare `git stash`; rebase and squash only onto a fixed SHA; gate every push on every check's exit
  code; wire formats change append-only.
- Built, merged and live are three different things: say which.

## Where things are

- `crates/engine*`: Amphora's engine (Turso's four crates as of 3e09a82, Amphora's own since; its
  `ORIGIN.md` says what changed).
- `docs/design/`: the design and its decision records.
- `docs/research/`: the source notes decisions cite.
- `docs/requirements.toml`: the requirement registry.
- `STATUS.md`: what works today, and what closes each open piece.
- `bench/`: benchmarks and their records.
- `vendor/`: what Amphora vendors (`vendor/MANIFEST.toml`).
