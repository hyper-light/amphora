# hyper-raft's shared crates, vendored

The shared crates Amphora's replicated store is built on (`vendor/hyper-raft`), at hyper-raft's `main`.

- **Upstream:** https://github.com/hyper-light/hyper-raft, commit
  `474788560875a005958829398803543aeefcc436` (2026-12-03), MIT (`LICENSE`): hyper-raft's `main`
  release (opt-in sans-io `LeaseRead`, `StateMachine::apply_batch`, `propose_batch`,
  `set_max_size_per_msg`, `suspect_held`/`trust_held`, `stated_members`/`grow_members`, `quiet`,
  `hold_apply`/`apply_held`, barriered solo confirm + intra-group frame coalescing + Linux AIO,
  `crc-fast`, and steady-state buffer recycling across `hyper-raft`, `hyper-durable`, `hyper-log`,
  `hyper-block`, and `hyper-transport`). The pin before was
  `2fd413d088ad5d2cf80d289e932c024563a6fadd` (2026-12-01, non-electable witness voters,
  `forbid_even_quorum_shrink`, `StateMachine::install_configuration`, `QuorumGuard` /
  `EvictionLimiter`, `FlappingDetector`, `CircuitBreaker`, `decorrelated_jitter`, D1 WAL recovery,
  and transport shedding/zero-alloc improvements); before that
  `7d1c7be3ca3f9e63eb03d54881e21fb2e60989f4` (2026-11-23,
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
- **How it's built:** Amphora's root `Cargo.toml` points the names it consumes at these folders
  (`[patch.crates-io]`); kiln and the other hyper-light products align pins and patches when
  advancing.

## Changes from upstream

Each change is recorded in `vendor/patches/hyper-raft/`, applied in this order on upstream's tree.

| File | Change | Why | Recorded as |
|---|---|---|---|
| `crates/hyper-durable/src/lib.rs`, `crates/hyper-durable/Cargo.toml` | `RamStore` compiled only for the crate's own tests or under the `test-store` feature, which a dev-dependency asks for (the crate's own tests ask through one on itself) | the write-ahead log is mandatory in Quiver and kiln: `GroupStore` on a real device, `RamStore` test-only, and a build that names it outside a test fails (kiln's CP-T2.1, T-T2.1.2; Quiver's `crates/quiver/tests/ram_store.rs`) | `0001-ramstore-for-tests-alone-the-write-ahead-log-mandatory.patch` |
| `crates/hyper-rt/src/kqueue.rs` | macOS FIFO readiness shares the existing reactor wait through Rustix unlimited select over its kqueue descriptor and bounded FIFO registrations; critical timers, kicks, one-shot ownership and typed invalid-FD refusals remain intact | CP-M1: native Darwin probes show quiet writer-close EOF is readable but neither kqueue nor poll signals it; native r57 validates backend fixtures, original two-second coalition/recovery, terminal and process lifecycle tests without threads or timeout polling | `0003-cp-m1-darwin-named-fifo-eof-in-the-existing-reactor.patch` |
| `crates/hyper-transport/src/{lib,endpoint}.rs`, `crates/hyper-transport/tests/exchange.rs` | Frames retain their actual connection epoch; an exporter lookup accepts exactly that peer/epoch, sharing the existing live-connection lookup | Authenticate delayed control capabilities and readiness against their true TLS origin without selecting a replacement connection, changing transport wire bytes, or adding another connection owner | `0004-cp-t2-2-frame-connection-provenance-and-exact-tls-exporter.patch` |
| `crates/hyper-raft/src/{node,raft,tests}.rs`, `crates/hyper-durable/src/replica.rs`, `crates/hyper-raft/tests/support/{lagged,mod}.rs` | `RawNode::light_now` asks the round for the reads waiting (`Raft::ask_reads`) and gives the reads confirmed since the last `Ready` (`LightReady::read_states`), which `Replica::take_light` takes; under `Config::answer_beats_now` (off by default, as raft-rs's rule), a member whose term and vote are durable (the term and vote durable now kept by `Raft`, `durable_vote`) answers a heartbeat at once, beside the held answers, its position the durable end of its log (none where that end's term reads 0, a snapshot restored and not yet durable), its commit the durable one and its incarnation as every answer states it (`Raft::answer_beat_now`); the core's tests take the held answers a `Ready` gives, keep the default rule and hold the new one under the option; the tests' `Settings::answer_beats_now` sets it, the lagged harness turns it on, and its oracle holds a heartbeat answer's position of its own term to the disk | A write's ReadIndex barrier waited on two log flushes: the leader's read round and its confirmation left only with a `Ready`, which its write out held back at Amphora's depth 1, and a follower's heartbeat answer only with no write out. Neither change promises more: the reads' rule is ReadIndex's, and a heartbeat answer states nothing its disk doesn't hold, so its leader never counts a position past that member's durable log. The early answer is an owner's option, off by default, so the core in raft-rs's settings agrees with raft-rs (`tests/differential.rs`); Amphora's replicated owner turns it on (Amphora's lanes V3 to V5, AC-T1.8.3; bench/records/2026-11-23-adacachy2-perf-commits.md) | `0009-v3-reads-confirmed-and-heartbeats-answered-without-a-write.patch` |
| `crates/hyper-rt/src/{kqueue,interests,readiness,shard,shard_loop,driver,local,tcp/mod,udp/mod,sync/mod}.rs`, `crates/hyper-rt/tests/readiness_arms.rs`, `crates/hyper-rt/benches/socket_pingpong.rs`, `crates/hyper-rt/Cargo.toml` | On macOS a readiness arm's `EV_ADD \| EV_ONESHOT` changes ride in the next wait's own `kevent` call (bounded one short of the event buffer; when full, an arm makes the other descriptors' early, never its own descriptor's stale ones, which it takes back, in a call asking each change's receipt, `EV_RECEIPT`, into a buffer with room for no more, so it drains no kick or readiness the next wait is owed and holds only refusals, one a descriptor whatever its tag, bounded by `reserve_handles`); a wait reports each handle once, its directions merged, so the loop never arms again a direction that fired in the same wait; an arm, a FIFO's included, checks everything it can fail on first, so a refused arm leaves the waits before it as they were, then takes back what an earlier arm left queued or held under its number, and an empty one disarms; a completion or refusal under a tag that names no handle comes back as it is; a socket the crate opened carries `interests::SOCKET_TAG` in its handle tag, so the driver never `fstat`s it and only descriptors of unknown kind keep the FIFO check; a registration the OS refuses inside the wait returns as `interests::HandleNews` (the directions fired and those refused: both for `EBADF`, else the refused filter's), which refuses those directions' waits alone (`DriverRefused`); a wait whose `kevent` call fails keeps its readiness changes for the next; a socket's wait registers through the crate's own `ShardContext::register_socket_interest`, the public `register_interest` unchanged; `AtomicU64::fetch_update` becomes `try_update` | Each `WouldBlock` cost `fstat` plus a standalone `kevent` before the wait's own: 3 driver system calls a wait, now 1 (`kqueue::tests`, red-first 128 `kevent`/64 `fstat` to 64/0 over 64 rounds). One-shot changes name their descriptor afresh, so a closed and reused descriptor is never taken for the one registered before it, which a persistent `EV_CLEAR` registration keyed by descriptor would need a per-socket identity for. REV-1000X-HYPER-RT's seven blockers (a kick lost to the early call, stale changes and refusals reaching a reused number, one filter's refusal refusing both directions, changes dropped with a failed call, an unbounded hold, the Windows bench build, a vacuous reuse test) each fixed red first (`kqueue::tests`, `tests/readiness_arms.rs`); REV-1000X-HYPER-RT-R2's (completions and refusals dropped under a tag naming no handle, a refused arm stranding the waits before it) and REV-1000X-HYPER-RT-R3's (an arm at a full change room making its own descriptor's stale change early, past its take-back) likewise, and the local-stream test asks for short writes only where the OS makes them (not Windows, CI run 39015895080). Amphora lane `1000X-W2`, whose alternating A/B (`benches/socket_pingpong.rs`) ran on a host at load 11 to 22, so it is not a recorded benchmark (CLAUDE.md §7): local-stream round trips +16 to +25%, TCP unchanged | `0010-hyper-rt-readiness-arms-ride-in-the-next-wait-s-kevent-call.patch` |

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
The former local patches `0005` (`suspect_held`/`trust_held`), `0006` (`stated_members`/`grow_members`), `0007` (`quiet`), `0010` (`hold_apply`/`apply_held`), `0011` (`propose_batch`), `0012` (`set_max_size_per_msg`), and `0013` (`barrier_data` / barriered solo confirm) were upstreamed into `hyper-raft` and dropped when pinning `474788560875a005958829398803543aeefcc436` (historical kiln/Quiver cross-product notes for the former `d5d5f8f6` QB.1 patches no longer apply once kiln/Quiver move past `47478856`).
The Darwin FIFO patch `0003` remains: upstream kqueue code is unchanged at this pin. Change `0010` builds on it
(its socket tag skips `0003`'s FIFO check for sockets the crate opened) and is general, not Amphora's alone: it
goes upstream once a quiet-host A/B on every target's driver confirms it, beside the persistent edge-triggered
registration it leaves for later.

## Taking a newer upstream

`python3 scripts/vendor.py hyper-raft <commit>` takes these crates at that commit and re-applies the
changes above by three-way merge; coordinate the consumer compatibility patch and the identical pin/patch set in every product.
