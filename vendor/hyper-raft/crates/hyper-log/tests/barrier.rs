//! Barrier-ordered solo frame confirmation (`Device::frame` Option A, AGL+18 §3.3.3):
//! a solo frame on a barrier-capable file writes `frame` + `record`, issues `barrier_data()`,
//! writes `confirm`, and issues ONE `sync_data()`, publishing `Completion::Frame` and answering
//! `before` and `these` ONLY after that single `sync_data()` succeeds.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::cognitive_complexity,
    clippy::cast_possible_truncation
)]

use hyper_block::DiskError;
use hyper_block::block::{Barrier, BlockFile};
use hyper_block::buf::Alignment;
use hyper_block::sim::{Crash, Fault, SimFile, SimStats};
use hyper_log::{Config, Entries, Entry, HardState, Log, LogError, Start, Update, Waits};

const ID: u128 = 0x6261_7272_6965_7201;
const BLOCK: usize = 4096;
const SEGMENT: u64 = 16 * BLOCK as u64;

fn config(waits: Waits) -> Config {
    Config {
        segment_bytes: SEGMENT,
        max_segments: 8,
        max_groups: 8,
        group_entries: 1 << 10,
        group_bytes: 1 << 20,
        group_cache: 1 << 16,
        queue_submissions: 64,
        waits,
    }
}

fn entry(index: u64, term: u64, byte: u8) -> Update {
    Update {
        entries: Some(Entries {
            first: index,
            entries: vec![Entry {
                term,
                bytes: vec![byte; 128],
            }],
        }),
        ..Update::default()
    }
}

/// A simulated file modeling macOS APFS: supports `barrier_data()` when enabled, and has no
/// single-write FUA (`write_durable_at` uses the trait's default write + `sync_data` fallback).
struct BarrierSim {
    file: SimFile,
    after_barrier: std::cell::RefCell<Option<Fault>>,
}

impl BarrierSim {
    fn new(seed: u64, barriers: bool) -> Self {
        let file = SimFile::new(
            Alignment::new(BLOCK).unwrap(),
            Alignment::new(512).unwrap(),
            seed,
        )
        .unwrap()
        .with_barriers(barriers)
        .unwrap();
        Self {
            file,
            after_barrier: std::cell::RefCell::new(None),
        }
    }

    fn set_barriers(&self, enabled: bool) {
        self.file.set_barriers(enabled).unwrap();
    }

    fn arm_after_barrier(&self, fault: Fault) {
        *self.after_barrier.borrow_mut() = Some(fault);
    }

    fn stats(&self) -> SimStats {
        self.file.stats().unwrap()
    }

    fn inject(&self, fault: Fault) {
        self.file.inject(fault).unwrap();
    }

    fn clear_faults(&self) {
        self.file.clear_faults().unwrap();
    }

    fn crash(&self, crash: Crash) {
        self.file.crash(crash).unwrap();
    }

    fn durable_image(&self) -> Vec<u8> {
        self.file.durable_image().unwrap()
    }
}

impl BlockFile for BarrierSim {
    fn alignment(&self) -> Alignment {
        self.file.alignment()
    }

    fn len(&self) -> Result<u64, DiskError> {
        BlockFile::len(&self.file)
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<(), DiskError> {
        self.file.read_exact_at(buf, offset)
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> Result<(), DiskError> {
        self.file.write_all_at(buf, offset)
    }

    fn sync_data(&self) -> Result<(), DiskError> {
        self.file.sync_data()
    }

    fn barrier_data(&self) -> Result<Barrier, DiskError> {
        let outcome = self.file.barrier_data()?;
        if outcome == Barrier::Ordered
            && let Some(fault) = self.after_barrier.borrow_mut().take()
        {
            self.file.inject(fault)?;
        }
        Ok(outcome)
    }
}

/// Do: write 8 sequential solo frames to a barrier-supporting log (both without FUA and with
/// FUA). Expect: every solo frame performs EXACTLY 1 `sync_data()` (not 2), issues 1
/// `barrier_data()`, writes all 3 blocks (`frame`, `record`, `confirm`), counts 1 flush and 1
/// `barrier_confirmation` in `LogStats`, and survives `Crash::LoseAll`.
#[test]
fn solo_frame_with_barrier_performs_one_sync_and_writes_confirm() {
    let n = 8u64;
    let log = Log::create(BarrierSim::new(11, true), config(Waits::Never), ID).unwrap();
    let before_dev = log.with_file(BarrierSim::stats).unwrap();
    let before = log.stats(None).unwrap();
    for i in 1..=n {
        log.write(1, entry(i, 1, i as u8)).unwrap();
    }
    let after_dev = log.with_file(BarrierSim::stats).unwrap();
    let after = log.stats(None).unwrap();

    assert_eq!(
        after_dev.syncs - before_dev.syncs,
        n,
        "solo frames must issue 1 sync_data each, not 2"
    );
    assert_eq!(after_dev.barriers - before_dev.barriers, n);
    assert_eq!(
        after_dev.writes - before_dev.writes,
        3 * n,
        "each solo frame still writes frame, record, and confirm"
    );
    assert_eq!(after.frames - before.frames, n);
    assert_eq!(after.flushes - before.flushes, n);
    assert_eq!(after.flush.count() - before.flush.count(), n);
    assert_eq!(
        after.barrier_confirmations - before.barrier_confirmations,
        n
    );
    assert_eq!(after.durable_writes, 0);
    assert_eq!(after.durable_fallbacks, 0);
    assert_eq!(after.flushed_confirmations, 0);
    assert_eq!(
        after.bytes - before.bytes,
        (after_dev.writes - before_dev.writes) * BLOCK as u64
    );

    let file = log.close().unwrap();
    file.crash(Crash::LoseAll);
    let (reopened, recovery) = Log::open(file, config(Waits::Never), ID).unwrap();
    assert!(recovery.damaged.is_empty());
    assert!(recovery.restored.is_empty());
    assert_eq!(reopened.view(1).unwrap().unwrap().last, n);
    let read = reopened.entries(1, 1, n + 1, u64::MAX).unwrap();
    assert_eq!(read.len() as u64, n);
    for (idx, e) in read.iter().enumerate() {
        assert_eq!(e.bytes, vec![(idx + 1) as u8; 128]);
    }
    drop(reopened.close().unwrap());
}

/// Do: sweep `Fault::PowerCut { ops }` across every operation of a barriered solo frame
/// (before frame write, between frame & record, at barrier, between barrier & confirm, after
/// confirm before `sync_data`, and after `sync_data`), crashing with `LoseAll`, `Partial(0)`,
/// `Partial(1)` (modeling torn confirm over `record S`), `Random`, and `KeepAll`.
/// Expect: every cut point recovers cleanly with exact durable prefix, zero lost acknowledged
/// frames, zero false `Uncertain`, and non-vacuous torn-confirm coverage.
#[test]
fn barrier_crash_sweep_across_every_cut_point_recovers_exact_durable_prefix() {
    let mut saw_torn_confirm = false;
    let voted = HardState {
        term: 2,
        vote: 1,
        commit: 3,
        held: None,
    };

    for cut_ops in 0..=5u64 {
        for seed in 0..16u64 {
            let crashes = [
                Crash::LoseAll,
                Crash::Partial { complete_epochs: 0 },
                Crash::Partial { complete_epochs: 1 },
                Crash::Random,
                Crash::KeepAll,
            ];
            for crash in crashes {
                let log = Log::create(BarrierSim::new(100 + seed, true), config(Waits::Told), ID)
                    .unwrap();
                for i in 1..=3u64 {
                    log.submit(1, entry(i, 1, i as u8)).unwrap();
                    log.cut().unwrap().wait().unwrap();
                }
                let before_stats = log.with_file(BarrierSim::stats).unwrap();
                assert_eq!(before_stats.barriers, 3);

                log.with_file(move |f| f.inject(Fault::PowerCut { ops: cut_ops }))
                    .unwrap();
                // Put 8 groups in frame 4 so its persist record exceeds one 512-byte sector:
                // a Partial(1) crash can genuinely tear `confirm 4` across sector boundaries
                // over `record 4`.
                let pending = log
                    .submit(
                        1,
                        Update {
                            entries: Some(Entries {
                                first: 4,
                                entries: vec![Entry {
                                    term: 2,
                                    bytes: vec![44; 128],
                                }],
                            }),
                            hard_state: Some(voted),
                            ..Update::default()
                        },
                    )
                    .unwrap();
                let mut others = Vec::new();
                for g in 2..=8u128 {
                    others.push(log.submit(g, entry(1, 2, g as u8)).unwrap());
                }
                let cut_result = log.cut().unwrap().wait();
                let acked = cut_result.is_ok();
                if cut_ops < 5 {
                    assert!(
                        matches!(cut_result, Err(LogError::Fenced)),
                        "cut_ops={cut_ops}: expected Fenced, got {cut_result:?}"
                    );
                    assert!(matches!(pending.poll(), Some(Err(LogError::Fenced))));
                    for p in &others {
                        assert!(matches!(p.poll(), Some(Err(LogError::Fenced))));
                    }
                } else {
                    assert!(acked, "cut_ops=5 should complete frame 4");
                    assert!(matches!(pending.poll(), Some(Ok(()))));
                    for p in &others {
                        assert!(matches!(p.poll(), Some(Ok(()))));
                    }
                }

                let file = log.close().unwrap();
                file.crash(crash);
                file.clear_faults();

                // Non-vacuity check: on cut_ops == 4 (after barrier + write(confirm), before
                // sync_data) with Partial(1), confirm 4 overwrites slot 0 (seq 4 % 2 == 0) over
                // record 4; a torn confirm fails Persist::decode while frame 4 itself is intact.
                if cut_ops == 4 && matches!(crash, Crash::Partial { complete_epochs: 1 }) {
                    let img = file.durable_image();
                    if let Some(slot0) = img.get(..BLOCK)
                        && hyper_log::format::Persist::decode(slot0).is_none()
                    {
                        saw_torn_confirm = true;
                    }
                }

                let (reopened, recovery) = Log::open(file, config(Waits::Told), ID).unwrap();
                assert!(
                    recovery.damaged.is_empty(),
                    "cut_ops={cut_ops} seed={seed} crash={crash:?}: damaged {:?}",
                    recovery.damaged
                );
                let view = reopened.view(1).unwrap().unwrap();
                assert_eq!(
                    view.uncertain, None,
                    "cut_ops={cut_ops} seed={seed} crash={crash:?}: false Uncertain"
                );
                if acked {
                    assert_eq!(view.last, 4);
                    assert_eq!(view.hard_state, Some(voted));
                } else {
                    assert!(
                        view.last == 3 || view.last == 4,
                        "cut_ops={cut_ops} seed={seed} crash={crash:?}: unexpected last {}",
                        view.last
                    );
                }
                let read = reopened.entries(1, 1, 4, u64::MAX).unwrap();
                assert_eq!(read.len(), 3);
                for (i, e) in read.iter().enumerate() {
                    assert_eq!(e.bytes, vec![(i + 1) as u8; 128]);
                }
                drop(reopened.close().unwrap());
            }
        }
    }
    assert!(
        saw_torn_confirm,
        "non-vacuity: expected at least one Partial(1) seed to tear confirm 4 over record 4"
    );
}

/// Do: write 4 solo frames through the barriered path (1 sync per frame), crash `LoseAll`, flip a
/// bit in the acknowledged 4th frame at rest, and reopen. Expect: AGL+18 §3.3.3 triggers
/// `Record::Uncertain` for `(index: 4, term: 2)` while restoring the voted `HardState`.
#[test]
fn post_ack_bit_flip_on_barrier_confirmed_frame_triggers_uncertain() {
    let cfg = config(Waits::Never);
    let log = Log::create(BarrierSim::new(55, true), cfg, ID).unwrap();
    for i in 1..=3u64 {
        log.write(1, entry(i, 1, i as u8)).unwrap();
    }
    let voted = HardState {
        term: 2,
        vote: 3,
        commit: 3,
        held: None,
    };
    log.write(
        1,
        Update {
            entries: Some(Entries {
                first: 4,
                entries: vec![Entry {
                    term: 2,
                    bytes: vec![0x99; 128],
                }],
            }),
            hard_state: Some(voted),
            ..Update::default()
        },
    )
    .unwrap();

    let dev = log.with_file(BarrierSim::stats).unwrap();
    let stats = log.stats(None).unwrap();
    assert_eq!(stats.frames, 4);
    assert_eq!(stats.flushes, 4, "1 full flush per solo frame");
    assert_eq!(stats.barrier_confirmations, 4);
    assert_eq!(dev.barriers, 4);

    log.with_file(|f| f.crash(Crash::LoseAll)).unwrap();
    let file = log.close().unwrap();
    file.clear_faults();

    // Segment 0 starts at SEGMENT; block 0 is segment header, block 1 is empty frame 0,
    // blocks 2..=4 are frames 1..=3, block 5 is frame 4.
    let frame4_offset = SEGMENT + 5 * BLOCK as u64 + 8;
    file.inject(Fault::BitFlip {
        offset: frame4_offset,
        bit: 2,
        stored: true,
    });

    let (reopened, recovery) = Log::open(file, cfg, ID).unwrap();
    let view = reopened.view(1).unwrap().unwrap();
    assert_eq!(view.hard_state, Some(voted));
    assert_eq!(view.last, 3);
    assert_eq!(view.uncertain, Some(Start { index: 4, term: 2 }));
    assert_eq!(recovery.restored, vec![1]);
    assert!(recovery.damaged.is_empty());
    drop(reopened.close().unwrap());
}

/// Do: run solo frames with `Barrier::Unsupported` statically and after a dynamic runtime fallback
/// (`Ordered -> Unsupported`, modeling macOS `ENOTSUP`). Expect: fallback preserves the existing
/// two-step confirm path and every acknowledged frame survives `Crash::LoseAll`.
#[test]
fn barrier_unsupported_fallback_preserves_existing_confirm_path() {
    let cfg = config(Waits::Never);
    // Static unsupported (no FUA): 2 syncs per solo frame, 0 barriers, 4 durable_fallbacks.
    let log = Log::create(BarrierSim::new(71, false), cfg, ID).unwrap();
    let before = log.with_file(BarrierSim::stats).unwrap();
    for i in 1..=4u64 {
        log.write(1, entry(i, 1, i as u8)).unwrap();
    }
    let after = log.with_file(BarrierSim::stats).unwrap();
    let stats = log.stats(None).unwrap();
    assert_eq!(after.barriers - before.barriers, 0);
    assert_eq!(after.syncs - before.syncs, 8);
    assert_eq!(stats.barrier_confirmations, 0);
    assert_eq!(stats.durable_fallbacks, 4);
    drop(log.close().unwrap());

    // Dynamic mid-run fallback: 2 barriered frames (1 sync each) -> disable barriers -> 2 fallback
    // frames (2 syncs each on NoFua).
    let log = Log::create(BarrierSim::new(72, true), cfg, ID).unwrap();
    let before = log.with_file(BarrierSim::stats).unwrap();
    log.write(1, entry(1, 1, 1)).unwrap();
    log.write(1, entry(2, 1, 2)).unwrap();
    let mid = log.with_file(BarrierSim::stats).unwrap();
    assert_eq!(mid.barriers - before.barriers, 2);
    assert_eq!(mid.syncs - before.syncs, 2);

    log.with_file(|f| f.set_barriers(false)).unwrap();
    log.write(1, entry(3, 1, 3)).unwrap();
    log.write(1, entry(4, 1, 4)).unwrap();
    let end = log.with_file(BarrierSim::stats).unwrap();
    let stats = log.stats(None).unwrap();
    assert_eq!(end.barriers - mid.barriers, 0);
    assert_eq!(end.syncs - mid.syncs, 4);
    assert_eq!(stats.barrier_confirmations, 2);
    assert_eq!(stats.durable_fallbacks, 2);

    let file = log.close().unwrap();
    file.crash(Crash::LoseAll);
    let (reopened, _) = Log::open(file, cfg, ID).unwrap();
    assert_eq!(reopened.view(1).unwrap().unwrap().last, 4);
    drop(reopened.close().unwrap());
}

/// Do: under `Waits::Told`, submit two updates for the same group sized so frame 1 takes only
/// the first (`f.more == true`, passing frame 1's caller as frame 2's `f.before`) followed
/// immediately by solo frame 2 on the barriered path, then inject a fault on:
/// (1) frame 2's final `sync_data()` after `barrier_data()` succeeded,
/// (2) frame 2's `write(confirm)` after `barrier_data()` succeeded, and
/// (3) frame 2's `barrier_data()` itself.
/// Expect: in EVERY case, NEITHER `f.before` (frame 1) NOR `f.these` (frame 2) is answered
/// durable (both get `LogError::Fenced`), and frame 2 is NEVER published to `log.view(1)`.
#[test]
fn failed_final_sync_after_barrier_never_answers_before_or_publishes_frame() {
    #[derive(Clone, Copy, Debug)]
    enum Inject {
        FinalSync,
        ConfirmWrite,
        Barrier,
    }

    for mode in [Inject::FinalSync, Inject::ConfirmWrite, Inject::Barrier] {
        let log = Log::create(BarrierSim::new(88, true), config(Waits::Told), ID).unwrap();
        let before_barriers = log.with_file(BarrierSim::stats).unwrap().barriers;

        match mode {
            Inject::FinalSync => {
                log.with_file(|d| d.arm_after_barrier(Fault::SyncError))
                    .unwrap();
            }
            Inject::ConfirmWrite => {
                log.with_file(|d| d.arm_after_barrier(Fault::WriteError))
                    .unwrap();
            }
            Inject::Barrier => {
                log.with_file(|d| d.inject(Fault::BarrierError)).unwrap();
            }
        }

        // Two large updates for group 1 before a single cut: p1 + p2 exceeds one frame's room,
        // so frame 1 takes p1 and leaves p2 in `held` (`f.more == true`, no barrier, no
        // self-confirm), handing p1 to solo frame 2 as `f.before`.
        let big = |index: u64, byte: u8| Update {
            entries: Some(Entries {
                first: index,
                entries: vec![Entry {
                    term: 1,
                    bytes: vec![byte; 32 * 1024],
                }],
            }),
            ..Update::default()
        };
        let p1 = log.submit(1, big(1, 11)).unwrap();
        let p2 = log.submit(1, big(2, 22)).unwrap();
        let cut = log.cut().unwrap().wait();
        assert!(
            matches!(cut, Err(LogError::Fenced)),
            "{mode:?}: cut must fail with Fenced; got {cut:?}"
        );

        let r1 = p1.wait();
        let r2 = p2.wait();
        assert!(
            matches!(r1, Err(LogError::Fenced)),
            "{mode:?}: f.before MUST NOT be answered durable when frame 2 fails; got {r1:?}"
        );
        assert!(
            matches!(r2, Err(LogError::Fenced)),
            "{mode:?}: f.these MUST NOT be answered durable when frame 2 fails; got {r2:?}"
        );

        // Frame 1 was published when frame 1's own flush succeeded; frame 2 MUST NOT be published.
        let view = log.view(1).unwrap().unwrap();
        assert_eq!(
            view.last, 1,
            "{mode:?}: Completion::Frame for frame 2 must NOT have been published"
        );
        let after_barriers = log.with_file(BarrierSim::stats).unwrap().barriers;
        assert_eq!(
            after_barriers - before_barriers,
            1,
            "{mode:?}: non-vacuity: frame 1 must skip barrier and frame 2 must invoke barrier_data once"
        );
        drop(log.close().unwrap());
    }
}

/// Do: hold the first frame's `write_all_at`, submit frame 2 while frame 1 is writing so the owner
/// sends frame 1's sequence on `self.more`, then release frame 1 and wait for both. Run both on
/// `Barrier::Unsupported` (fallback device) and `Barrier::Ordered` (barrier device).
/// Expect: frame 1 retains the positive `self.follows(f.sequence)` observation across its flush
/// and NEVER issues a redundant standalone confirmation:
/// - `Barrier::Unsupported`: 3 full flushes and 1 standalone confirmation (not 4 and 2);
/// - `Barrier::Ordered`: 2 full flushes, 1 barrier confirmation (frame 2 only), 0 standalone.
#[test]
fn pipelined_successor_admitted_during_first_write_skips_redundant_confirm() {
    use std::cell::Cell;
    use std::path::PathBuf;
    use std::sync::mpsc::{Receiver, Sender, channel};
    use std::time::Duration;

    struct HoldFirstWrite {
        inner: BarrierSim,
        armed: Cell<bool>,
        entered: Sender<()>,
        release: Receiver<()>,
    }

    impl BlockFile for HoldFirstWrite {
        fn alignment(&self) -> Alignment {
            self.inner.alignment()
        }

        fn len(&self) -> Result<u64, DiskError> {
            BlockFile::len(&self.inner)
        }

        fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<(), DiskError> {
            self.inner.read_exact_at(buf, offset)
        }

        fn write_all_at(&self, buf: &[u8], offset: u64) -> Result<(), DiskError> {
            if self.armed.replace(false) {
                let closed = || DiskError::Io {
                    op: "hold",
                    path: PathBuf::from("hold-first-write"),
                    source: std::io::Error::other("test channel closed"),
                };
                self.entered.send(()).map_err(|_| closed())?;
                self.release.recv().map_err(|_| closed())?;
            }
            self.inner.write_all_at(buf, offset)
        }

        fn sync_data(&self) -> Result<(), DiskError> {
            self.inner.sync_data()
        }

        fn barrier_data(&self) -> Result<Barrier, DiskError> {
            self.inner.barrier_data()
        }
    }

    for barriers in [false, true] {
        let (entered, paused) = channel();
        let (release, resume) = channel();
        let disk = HoldFirstWrite {
            inner: BarrierSim::new(91 + u64::from(barriers), barriers),
            armed: Cell::new(false),
            entered,
            release: resume,
        };
        let log = Log::create(disk, config(Waits::Never), ID).unwrap();
        let before = log.stats(None).unwrap();
        log.with_file(|d| d.armed.set(true)).unwrap();
        let one = log.submit(1, entry(1, 1, 1)).unwrap();
        paused.recv_timeout(Duration::from_secs(10)).unwrap();
        let two = log.submit(1, entry(2, 1, 2)).unwrap();
        release.send(()).unwrap();
        one.wait().unwrap();
        two.wait().unwrap();

        let stats = log.stats(None).unwrap();
        let frames = stats.frames - before.frames;
        let flushes = stats.flushes - before.flushes;
        let standalone = (stats.durable_fallbacks + stats.flushed_confirmations)
            - (before.durable_fallbacks + before.flushed_confirmations);
        let barrier_confirms = stats.barrier_confirmations - before.barrier_confirmations;
        assert_eq!(frames, 2, "barriers={barriers}: {stats:?}");
        if barriers {
            assert_eq!(
                flushes, 2,
                "barriers=true: pipelined frame 1 flushes once and solo frame 2 barrier-confirms in 1 flush: {stats:?}"
            );
            assert_eq!(
                barrier_confirms, 1,
                "barriers=true: only solo frame 2 uses a barrier confirm: {stats:?}"
            );
            assert_eq!(standalone, 0, "barriers=true: {stats:?}");
        } else {
            assert_eq!(
                flushes, 3,
                "barriers=false: 2 frame flushes + 1 standalone confirmation (not 4): {stats:?}"
            );
            assert_eq!(
                standalone, 1,
                "barriers=false: only the last frame needs a standalone confirmation (not 2): {stats:?}"
            );
            assert_eq!(barrier_confirms, 0, "barriers=false: {stats:?}");
        }
        drop(log.close().unwrap());
    }
}
