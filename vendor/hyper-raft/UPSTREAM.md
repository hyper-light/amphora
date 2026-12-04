# hyper-raft's shared crates, vendored

The crates Focal's bus is built on (`vendor/focal-bus`), at hyper-raft's `main`.

- **Upstream:** https://github.com/hyper-light/hyper-raft, commit
  `2fd413d088ad5d2cf80d289e932c024563a6fadd` (2026-12-01), MIT (`LICENSE`): hyper-raft's `main`
  hardening release (non-electable witness voters, `forbid_even_quorum_shrink`,
  `StateMachine::install_configuration`, `QuorumGuard` / `EvictionLimiter`, `FlappingDetector`,
  `CircuitBreaker`, `decorrelated_jitter`, D1 WAL recovery, and transport shedding/zero-alloc
  improvements). The pin before was `7d1c7be3ca3f9e63eb03d54881e21fb2e60989f4` (2026-11-23,
  upstream's `d5d5f8f` plus AUDIT §7.6, which was Amphora's patch 0008 until upstream took it on its
  branch `amphora/audit-7.6-image-on-ask`, merged into upstream's `main` in lane U1); before that
  `d5d5f8f` (2026-11-06, with the leader's commit count by quorum, R-8, `Raft::commit_stats`;
  Amphora's replicated class's metrics, kiln goal 8f0f29ac, which was Amphora's patch 0006 until
  upstream took it); before that `4d72e19` (2026-10-28), hyper-raft's `main` since its `main` and
  `fate-commit` lines met (the merge `7d5e536`). Focal's exact `f8052a5` base originally used
  `25cf889`; its recorded compatibility patch adapts the bus to this shared pin.
- **What is here:** upstream's root manifest and the fifteen crates, whole, at upstream's paths:
  `hyper-block`, `hyper-datagram`, `hyper-durable`, `hyper-liveness`, `hyper-log`, `hyper-measure`,
  `hyper-quic`, `hyper-raft`, `hyper-rt`, `hyper-rt-transport`, `hyper-seal`, `hyper-sim`,
  `hyper-timing`, `hyper-tls`, `hyper-transport`.
- **How it's built:** Quiver's root `Cargo.toml` points the names Focal's bus takes them by at these
  folders (`[patch.crates-io]`); kiln, vendoring Quiver, holds the same revision with the same
  changes, its own crates built on it too.

## Changes from upstream

Each change is recorded in `vendor/patches/hyper-raft/`, applied in this order on upstream's tree.

| File | Change | Why | Recorded as |
|---|---|---|---|
| `crates/hyper-durable/src/lib.rs`, `crates/hyper-durable/Cargo.toml` | `RamStore` compiled only for the crate's own tests or under the `test-store` feature, which a dev-dependency asks for (the crate's own tests ask through one on itself) | the write-ahead log is mandatory in Quiver and kiln: `GroupStore` on a real device, `RamStore` test-only, and a build that names it outside a test fails (kiln's CP-T2.1, T-T2.1.2; Quiver's `crates/quiver/tests/ram_store.rs`) | `0001-ramstore-for-tests-alone-the-write-ahead-log-mandatory.patch` |

| `crates/hyper-rt/src/kqueue.rs` | macOS FIFO readiness shares the existing reactor wait through Rustix unlimited select over its kqueue descriptor and bounded FIFO registrations; critical timers, kicks, one-shot ownership and typed invalid-FD refusals remain intact | CP-M1: native Darwin probes show quiet writer-close EOF is readable but neither kqueue nor poll signals it; native r57 validates backend fixtures, original two-second coalition/recovery, terminal and process lifecycle tests without threads or timeout polling | `0003-cp-m1-darwin-named-fifo-eof-in-the-existing-reactor.patch` |

| `crates/hyper-transport/src/{lib,endpoint}.rs`, `tests/exchange.rs` | Frames retain their actual connection epoch; an exporter lookup accepts exactly that peer/epoch, sharing the existing live-connection lookup | Authenticate delayed control capabilities and readiness against their true TLS origin without selecting a replacement connection, changing transport wire bytes, or adding another connection owner | `0004-cp-t2-2-frame-connection-provenance-and-exact-tls-exporter.patch` |

| `crates/hyper-durable/src/replica.rs` | `Replica::suspect_held` and `Replica::trust_held`: the owner's node-level detector's verdicts for the held count alone (core step R-8, `RawNode::suspect_held`, `trust_held`), additive | Amphora elects on ticks, where `Replica::suspect`, `trust` and `restarted` are refused once they've taken the held part; its replicated class needs a suspected member left out of held quorums without its elections taking a detector's word (Amphora's docs/design/replication.md, "The suspicion feed") | `0005-cp-t1-8-the-held-count-fed-on-ticks.patch` |

| `crates/hyper-raft/src/{raft,progress,fast,read,lib}.rs`, `crates/hyper-durable/src/replica.rs` | `Raft::grow_members` raises the most members a configuration may name (the tracker's, the fast votes' and the pending reads' bound with it), never lowers it; `Config::stated_members` (`StatedMembers`, `None` by default) is the owner's reader of a bound its entries state, which the core folds in as it takes entries, at open as after, before the configurations they change take effect; `Replica::grow_members` passes the raise through, additive | hyper-raft stops a member handed a configuration past the members it was opened for, so a group that grows needs its bound to grow at every member: Amphora states the bound once in its log and raises it ahead of a change that passes it (Amphora's docs/design/replication.md, "The member bound stated once per group"; QB.1, lane constants-21) | `0006-qb-1-the-member-bound-stated-in-the-owners-log.patch` |

| `crates/hyper-durable/src/replica.rs` | `Replica::quiet`: the owner's quiet period in force, read back, additive | Amphora sets its quiet period from its learned election timeout as its pace moves (`Replica::set_quiet`; Amphora's docs/design/replication.md, QB.1, lane constants-21), and its test reads it back | `0007-qb-1-the-owners-quiet-period-read-back.patch` |
| `crates/hyper-raft/src/{node,raft,tests}.rs`, `crates/hyper-durable/src/replica.rs`, `crates/hyper-raft/tests/support/{lagged,mod}.rs` | `RawNode::light_now` asks the round for the reads waiting (`Raft::ask_reads`) and gives the reads confirmed since the last `Ready` (`LightReady::read_states`), which `Replica::take_light` takes; under `Config::answer_beats_now` (off by default, as raft-rs's rule), a member whose term and vote are durable (the term and vote durable now kept by `Raft`, `durable_vote`) answers a heartbeat at once, beside the held answers, its position the durable end of its log (none where that end's term reads 0, a snapshot restored and not yet durable), its commit the durable one and its incarnation as every answer states it (`Raft::answer_beat_now`); the core's tests take the held answers a `Ready` gives, keep the default rule and hold the new one under the option; the tests' `Settings::answer_beats_now` sets it, the lagged harness turns it on, and its oracle holds a heartbeat answer's position of its own term to the disk | A write's ReadIndex barrier waited on two log flushes: the leader's read round and its confirmation left only with a `Ready`, which its write out held back at Amphora's depth 1, and a follower's heartbeat answer only with no write out. Neither change promises more: the reads' rule is ReadIndex's, and a heartbeat answer states nothing its disk doesn't hold, so its leader never counts a position past that member's durable log. The early answer is an owner's option, off by default, so the core in raft-rs's settings agrees with raft-rs (`tests/differential.rs`); Amphora's replicated owner turns it on (Amphora's lanes V3 to V5, AC-T1.8.3; bench/records/2026-11-23-adacachy2-perf-commits.md) | `0009-v3-reads-confirmed-and-heartbeats-answered-without-a-write.patch` |
| `crates/hyper-durable/src/replica.rs` | `Replica::hold_apply` and `Replica::apply_held`: the owner's hold on what is committed, one more reason for the commit fence's range to wait (`apply_range` opens the fence while held, `release_fence` waits while held, and once lifted the next drive walks the range as one past a drive's page, the commit fence's rule kept), additive | Amphora runs a caller's session on a connection of its own, lent the database's one write lock, while its owner goes on ticking, voting and appending, so a session longer than an election timeout no longer costs the group its leader (Amphora's docs/design/replication.md, "Decision (lane P6)", CP-T1.13) | `0010-cp-t1-13-the-owner-s-apply-hold-beside-the-commit-fence.patch` |
| `crates/hyper-raft/src/{node,tests}.rs`, `crates/hyper-durable/src/replica.rs`, `crates/hyper-durable/tests/shell.rs` | `RawNode::propose_batch` and `Replica::propose_batch`: an entry for each `(context, data)`, in their order, proposed as one `MsgPropose`, their bytes reserved together; `Raft::propose` already appends a message's entries whole at consecutive indexes or refuses it whole (`Dropped::Uncommitted`, `Dropped::Empty`), additive, the one-entry `propose` unchanged | A leader's batch of writes (Amphora's docs/design/replication.md, "Decision (C4)", CP-T1.13) went out as one proposal per write, so each follower took one append and one log write per entry; as one message, each follower whose window holds them takes one append carrying them all, each append held to the core's `max_size_per_msg` and `entries_per_message`, and writes what it takes in one flush (Amphora's `c4_a_leaders_batch_goes_to_each_follower_as_one_append_made_durable_at_once`: eight appends of one entry each before, one of eight after) | `0011-c4-batch-propose-as-one-message.patch` |
| `crates/hyper-raft/src/{raft,node}.rs`, `crates/hyper-durable/src/replica.rs` | `Raft::set_max_size_per_msg`, `RawNode::set_max_size_per_msg` and `Replica::set_max_size_per_msg`: the bytes of entries one message carries from the next append on, with each member's window's whole append (`Tracker::set_page`); appends already built keep their size; refused typed, nothing changed, past `max_uncommitted_size` (`Config::validate`'s rule), additive | Amphora's owner lowers its wire record's bound as its memory room moves (Amphora's docs/design/replication.md, QB.1); the page was fixed at open, so a lagging follower's catch-up append was built past the lowered bound and the owner refused its own record, fencing its leader (rev-c4-r3 P2); the owner now says the page at each rebound (Amphora's `c4_a_wire_lowered_under_built_appends_and_a_lagging_follower_never_fences_its_leader`) | `0012-c4-the-page-follows-the-owner-s-wire-bound.patch` |
| `crates/hyper-sim/src/storage.rs`, `crates/hyper-block/src/{block,file,sim}.rs`, `crates/hyper-block/src/node/{mod,macos,windows}.rs`, `crates/hyper-block/src/sim/shared.rs`, `crates/hyper-log/src/{device,stats}.rs`, `crates/hyper-log/src/owner/read.rs`, `crates/hyper-log/tests/{barrier,buffered}.rs` | `BlockFile::barrier_data() -> Result<Barrier, DiskError>` (`fcntl(F_BARRIERFSYNC)` via `node/macos.rs` on macOS regular files with `ENOTSUP`/`EOPNOTSUPP`/`EINVAL` fallback latch; `Unsupported` on Linux/Windows; zero `unsafe` in `file.rs`), Linux `pwritev2(..., RWF_DSYNC)` on direct and buffered handles with `dsync_supported` latch (`EOPNOTSUPP`/`EINVAL`/`ENOSYS`) and `O_DIRECT` fallback on `EINVAL`/`EOPNOTSUPP`, Windows paired `FILE_FLAG_WRITE_THROUGH` handle reopened from the primary handle via `ReOpenFile` (`node/windows.rs`) with matching `FILE_FLAG_NO_BUFFERING` and `FILE_SHARE_READ \| FILE_SHARE_WRITE \| FILE_SHARE_DELETE` plus `ERROR_INVALID_PARAMETER`/`ERROR_NOT_SUPPORTED` direct fallback, deferred-publication barriered solo confirm in `hyper-log::Device::frame()` (`LogStats::barrier_confirmations`) retaining pipelined `self.follows()` observations across flushes, and barrier-ordered `write_durable()` + `states_since_flush()` crash model in `hyper-sim`/`hyper-block::sim` | Cuts solo Raft log frame flushes from 2 full device flushes to 1 full flush on macOS (`F_BARRIERFSYNC` + `F_FULLFSYNC`), unlocks Linux `RWF_DSYNC` FUA across direct and buffered mounts, and enables Win32 `FILE_FLAG_WRITE_THROUGH` raced dynamically by `Costs::flushing_is_cheaper()`, preserving 100% AGL+18 §3.3.3 two-record confirm safety (`FORMAT = 3/4`) and zero picked constants (W3D-3b) | `0013-hyper-log-order-solo-confirm-behind-frame-barrier.patch` |

Change `0009` is general, not Amphora's alone, but stays in this series for now (lane U1, 2026-11-23). It
goes upstream only on two conditions: both halves opt-in and off by default there (the early heartbeat answer
already is, `Config::answer_beats_now`; the reads confirmed without a `Ready` are not yet, and another user of
hyper-raft that doesn't call `RawNode::light_now` through `Replica::take_light` would lose them), so that
upstream's default answers, its read hand-back and its differential test against raft-rs are unchanged; and a
replication ladder A/B that shows its gain. Lane V6's ladder showed none at 1 writer and a probable loss at 32
replicated writers (16.0 to 13.2 commits/s, p 0.016; bench/records/2026-11-23-adacachy2-perf-commits.md), so it
waits for lane V7 to explain that loss.

The first change is Quiver's and kiln's policy, not hyper-raft's, so it isn't offered upstream: hyper-durable
calls `RamStore` slates' case (each write complete as it's submitted), and gating it in hyper-raft
would reach slates. Focal's agent agrees (2026-10-22), and notes that Focal names `RamStore` only in a
test module (`focal-consensus`'s `shell_tests.rs`): sharing this copy, it would ask for `test-store`
as a dev-dependency, as kiln's sync tests do.

The former IOCP patch `0002` is superseded by upstream at `53a28a0`, with its regressions, and is dropped.
The Darwin FIFO patch `0003` remains: upstream kqueue code is unchanged at this pin.

## The two QB.1 changes reach kiln's and Quiver's copies too

Changes `0006` (the member bound) and `0007` (the quiet period read back) are new in Amphora's
series and in no other product's yet. Ada wants one hyper-raft, so both must reach kiln's copy
(`vendor/hyper-raft` in hyper-light/kiln) and, through it, Quiver's: kiln vendors Quiver without its
`vendor/hyper-raft` (kiln's MANIFEST `exclude`), and Quiver's pin moves with kiln's (kiln's
`vendor/patches/quiver/0002`). Which series they live in, and whether they go upstream instead, is
Ada's call. The series differ (lane constants-22, read from kiln's refs on 2026-11-22):

| Amphora (pin `d5d5f8f6`) | kiln `main` (pin `e0613f52`) | kiln `land/unify`, `route/landed` (pin `fb74b595`, 2026-11-13) |
|---|---|---|
| `0001` RamStore for tests alone | `0001`, the same | `0001`, the same |
| (dropped: upstream `53a28a0` has it) | `0002` hyper-rt from kiln's own runtime (`kiln-rt`) | `0002`, the same |
| - | `0003` driver polls a turn's received events before its sends | `0003`, the same |
| - | `0004` hyper-tls: a connection's largest record set as it goes | `0004`, the same |
| - | `0005` hyper-transport says which suite and group a connection used | `0005`, the same |
| `0003` CP-M1 Darwin FIFO EOF | not on `main` | `0006` |
| `0005` CP-T1.8 the held count fed on ticks | not on `main` | `0007` |
| `0004` CP-T2.2 frame provenance and exact TLS exporter | not on `main` | `0008` |
| `0006` QB.1 the member bound | none: would be `0009` | none: would be `0009` |
| `0007` QB.1 the quiet period read back | none: would be `0010` | none: would be `0010` |

Both QB.1 changes touch `crates/hyper-durable/src/replica.rs` beside CP-T1.8's `suspect_held` and
`trust_held`, so in kiln they go after CP-T1.8 (its `0007` on the landing branches; on `main`, after
CP-T1.8 lands there). `0006` also changes `crates/hyper-raft/src/{raft,progress,fast,read,lib}.rs`,
which none of kiln's `0002`-`0005` touch. Both are additive (new methods; `Config::stated_members`
is `None` by default), so kiln's and Quiver's behaviour is unchanged until they use them. The pins
differ (`d5d5f8f6`, `e0613f52`, `fb74b595`): `scripts/vendor.py hyper-raft <commit>` re-applies each
series by three-way merge, and kiln's `scripts/vendor.py check` then holds the copy to its record.

## Taking a newer upstream

`python3 scripts/vendor.py hyper-raft <commit>` takes these crates at that commit and re-applies the
changes above by three-way merge; coordinate the consumer compatibility patch and the identical pin/patch set in every product.
