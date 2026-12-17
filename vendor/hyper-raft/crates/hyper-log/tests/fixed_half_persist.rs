//! Fixed-half persist slots, lazy checked multi-block sealed reads, and 2-hop disjoint
//! crash-safe in-place upgrade tests (AC-T1.14.1 / T-T1.14.1, W49-0).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::cast_possible_truncation,
    clippy::cognitive_complexity
)]

use hyper_block::block::BlockFile;
use hyper_block::buf::{AlignedBuf, Alignment};
use hyper_block::sim::{Crash, Fault, SimFile};
use hyper_log::format::{
    FRAME_HEADER_LEN, FrameHeader, MAC_LEN, PERSIST_HEADER_LEN, Persist, Persisted, Written,
    persist_len,
};
use hyper_log::{Config, Entries, Entry, HardState, Log, LogError, Sealing, Start, Update, Waits};
use hyper_seal::Secret32;
use hyper_seal::keys::{KeyId, WrappingKey};
use hyper_seal::log::FrameMac;

const ID: u128 = 0x7734_3930_2d68_616c_662d_7065_7273_6973;
const BLOCK_4K: usize = 4096;

fn cfg(segment_bytes: u64, max_segments: u32, max_groups: usize, waits: Waits) -> Config {
    Config {
        segment_bytes,
        max_segments,
        max_groups,
        group_entries: 1 << 16,
        group_bytes: 1 << 24,
        group_cache: 1 << 10,
        queue_submissions: 16usize.max(max_groups * 3),
        waits,
    }
}

fn sim_with(block: usize, sector: usize, seed: u64) -> SimFile {
    SimFile::new(
        Alignment::new(block).unwrap(),
        Alignment::new(sector).unwrap(),
        seed,
    )
    .unwrap()
}

fn keys(parent: u8, auth: u8) -> Sealing {
    let _ = hyper_seal::lock_keys(256);
    Sealing {
        parent: WrappingKey::new(
            KeyId([parent; 16]),
            0,
            Secret32::from_bytes(&[parent; 32]).unwrap(),
        ),
        auth: Secret32::from_bytes(&[auth; 32]).unwrap(),
    }
}

fn frame_mac(auth: u8, log_id: u128) -> FrameMac {
    let _ = hyper_seal::lock_keys(256);
    let secret = Secret32::from_bytes(&[auth; 32]).unwrap();
    FrameMac::new(&secret, log_id).unwrap()
}

fn entry(term: u64, index: u64) -> Entry {
    Entry {
        term,
        bytes: format!("w49-0-e{index}-t{term}").into_bytes(),
    }
}

fn entries(first: u64, terms: &[u64]) -> Entries {
    Entries {
        first,
        entries: (first..).zip(terms).map(|(i, &t)| entry(t, i)).collect(),
    }
}

fn encode_persist_padded(record: &Persist, block: usize, mac: Option<&FrameMac>) -> Vec<u8> {
    let mut raw = record.encode().unwrap();
    if let Some(mac) = mac {
        let tag = mac.mac(&raw).unwrap();
        raw.extend_from_slice(&tag);
    }
    let padded = raw.len().next_multiple_of(block);
    raw.resize(padded, 0);
    raw
}

fn write_aligned(file: &SimFile, offset: u64, bytes: &[u8]) {
    let align = file.layout_block();
    let padded = bytes.len().next_multiple_of(align.get());
    let mut buf = AlignedBuf::zeroed(padded, align).unwrap();
    buf.set_len(padded).unwrap();
    buf.as_mut_slice()[..bytes.len()].copy_from_slice(bytes);
    file.write_all_at(buf.as_slice(), offset).unwrap();
}

fn read_aligned(file: &SimFile, offset: u64, len: usize) -> Vec<u8> {
    let align = file.layout_block();
    let mut buf = AlignedBuf::zeroed(len, align).unwrap();
    buf.set_len(len).unwrap();
    file.read_exact_at(buf.as_mut_slice(), offset).unwrap();
    buf.as_slice().to_vec()
}

fn zero_range(file: &SimFile, offset: u64, len: usize) {
    let zeros = vec![0u8; len];
    write_aligned(file, offset, &zeros);
}

fn clone_sim_from_image(image: &[u8], block: usize, sector: usize, seed: u64) -> SimFile {
    let file = sim_with(block, sector, seed);
    let align = file.layout_block();
    let padded = image.len().next_multiple_of(align.get());
    let mut buf = AlignedBuf::zeroed(padded, align).unwrap();
    buf.set_len(padded).unwrap();
    buf.as_mut_slice()[..image.len()].copy_from_slice(image);
    file.write_all_at(buf.as_slice(), 0).unwrap();
    file.sync_data().unwrap();
    file
}

fn valid_frames_in(image: &[u8], segment_bytes: u64, block: usize) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    let area = segment_bytes as usize;
    let align = Alignment::new(block).unwrap();
    let mut at = area + block;
    while at + block <= image.len() {
        let Some(h) = FrameHeader::decode(&image[at..]) else {
            at += block;
            continue;
        };
        if h.log != ID {
            at += block;
            continue;
        }
        let Some(frame_len) = h.frame_len() else {
            at += block;
            continue;
        };
        let Some(padded) = align.up(frame_len) else {
            at += block;
            continue;
        };
        if at + padded <= image.len() && h.verifies(&image[at..at + padded]) {
            out.push((at as u64, h.sequence));
            at += padded;
        } else {
            at += block;
        }
    }
    out
}

fn damage_byte(file: &SimFile, offset: u64) {
    let block = file.layout_block().get() as u64;
    let base = (offset / block) * block;
    let within = (offset - base) as usize;
    let mut data = read_aligned(file, base, block as usize);
    data[within] ^= 0xff;
    write_aligned(file, base, &data);
    file.sync_data().unwrap();
}

fn persist_row_hard(group: u128, term: u64, vote: u64, commit: u64) -> Persisted {
    Persisted {
        group,
        hard_state: Some(HardState {
            term,
            vote,
            commit,
            held: None,
        }),
        ..Persisted::default()
    }
}

fn open_or_return(
    res: Result<(Log<SimFile>, hyper_log::Recovery), hyper_log::Refused<SimFile>>,
) -> SimFile {
    match res {
        Ok((log, _)) => log.close().unwrap(),
        Err(refused) => refused.file.unwrap(),
    }
}

fn make_two_frame_base(
    segment_bytes: u64,
    max_groups: usize,
    sealed: Option<Sealing>,
    seed: u64,
) -> SimFile {
    let c = cfg(segment_bytes, 8, max_groups, Waits::Never);
    let file = sim_with(BLOCK_4K, 512, seed);
    let log = match sealed {
        Some(s) => Log::create_sealed(file, c, ID, s).unwrap(),
        None => Log::create(file, c, ID).unwrap(),
    };
    // Frame 1 (odd): group 1 entries 1..=2, term 1, vote 1, commit 1.
    log.write(
        1,
        Update {
            entries: Some(entries(1, &[1, 1])),
            hard_state: Some(HardState {
                term: 1,
                vote: 1,
                commit: 1,
                held: None,
            }),
            ..Update::default()
        },
    )
    .unwrap();
    // Frame 2 (even): group 1 entries 3..=7, term 2, vote 2, commit 2.
    log.write(
        1,
        Update {
            entries: Some(entries(3, &[2, 2, 2, 2, 2])),
            hard_state: Some(HardState {
                term: 2,
                vote: 2,
                commit: 2,
                held: None,
            }),
            ..Update::default()
        },
    )
    .unwrap();
    log.close().unwrap()
}

/// Pre-patch single-block odd record at `block` (4096) -> reopen at `max_groups = 256` ->
/// wide 64-group even frame writes `[0, 8192)` overwriting `4096` and loses power mid-write ->
/// confirmed predecessor from migrated `persist_half` recovers cleanly.
#[test]
fn w49_0_upgrade_copies_legacy_odd_record_before_wide_even_write_power_cut() {
    let segment_bytes = 64 * 1024u64;
    let half = segment_bytes / 2;
    let old_slot = BLOCK_4K as u64;

    // Create a 3-frame log so frame 3 (odd) is the confirmed predecessor.
    let c41 = cfg(segment_bytes, 8, 41, Waits::Never);
    let file = sim_with(BLOCK_4K, 512, 101);
    let log = Log::create(file, c41, ID).unwrap();
    for seq in 1..=3u64 {
        log.write(
            1,
            Update {
                entries: Some(entries(seq, &[seq])),
                hard_state: Some(HardState {
                    term: seq,
                    vote: seq,
                    commit: seq,
                    held: None,
                }),
                ..Update::default()
            },
        )
        .unwrap();
    }
    let file = log.close().unwrap();

    // Synthesize exact pre-patch Option-A persist layout:
    // offset 0 = seq 2, offset 4096 = seq 3 (confirmed), persist_half (32768) = zeros.
    let rec2 = Persist {
        log: ID,
        sequence: 2,
        confirms: 2,
        groups: vec![Persisted {
            group: 1,
            hard_state: Some(HardState {
                term: 2,
                vote: 2,
                commit: 2,
                held: None,
            }),
            entries: Some(Written {
                first: 2,
                count: 1,
                term: 2,
            }),
            ..Persisted::default()
        }],
        sealed: false,
    };
    let rec3 = Persist {
        log: ID,
        sequence: 3,
        confirms: 3,
        groups: vec![Persisted {
            group: 1,
            hard_state: Some(HardState {
                term: 3,
                vote: 3,
                commit: 3,
                held: None,
            }),
            entries: Some(Written {
                first: 3,
                count: 1,
                term: 3,
            }),
            ..Persisted::default()
        }],
        sealed: false,
    };
    zero_range(&file, 0, segment_bytes as usize);
    write_aligned(&file, 0, &encode_persist_padded(&rec2, BLOCK_4K, None));
    write_aligned(
        &file,
        old_slot,
        &encode_persist_padded(&rec3, BLOCK_4K, None),
    );
    file.sync_data().unwrap();

    // Reopen at max_groups = 256 with Waits::Told so we control the wide even frame (seq 4).
    let c256 = cfg(segment_bytes, 8, 256, Waits::Told);
    let (log, _) = Log::open(file, c256, ID).unwrap();
    let file = log.close().unwrap();

    // Migration must have installed seq 3 at persist_half and zeroed legacy offset 4096.
    let img_after_open = file.durable_image().unwrap();
    let at_half = Persist::decode(&img_after_open[half as usize..]).expect("seq 3 at persist_half");
    assert_eq!((at_half.sequence, at_half.confirms), (3, 3));
    assert!(
        img_after_open[old_slot as usize..old_slot as usize + BLOCK_4K]
            .iter()
            .all(|&b| b == 0),
        "legacy odd slot header block at 4096 must be zeroed after migration"
    );

    // Now reopen at 256 groups, submit a 64-group even frame (seq 4, persist_len(64) = 6256 B ->
    // writes [0, 8192), overlapping old_slot 4096), cut power mid-write, and damage frame 3 so
    // recovery depends on the migrated odd persist record surviving the wide even write.
    let frames = valid_frames_in(&img_after_open, segment_bytes, BLOCK_4K);
    let frame3_at = frames.iter().find(|&&(_, s)| s == 3).unwrap().0;

    for ops in 0..4u64 {
        let f = clone_sim_from_image(&img_after_open, BLOCK_4K, 512, 200 + ops);
        let (log, _) = Log::open(f, c256, ID).unwrap();
        let mut pending = Vec::new();
        for g in 10..74u128 {
            pending.push(
                log.submit(
                    g,
                    Update {
                        hard_state: Some(HardState {
                            term: 1,
                            vote: 1,
                            commit: 0,
                            held: None,
                        }),
                        ..Update::default()
                    },
                )
                .unwrap(),
            );
        }
        log.with_file(move |dev| {
            dev.inject(Fault::PowerCut { ops }).unwrap();
        })
        .unwrap();
        let _ = log.cut();
        for p in pending {
            let _ = p.wait();
        }
        let f = log.close().unwrap();
        f.crash(Crash::Random).unwrap();
        f.clear_faults().unwrap();

        // If frame 4 never became durable, damage frame 3 at rest and verify migrated seq 3 at
        // persist_half still restores group 1's confirmed term/vote/uncertain mark cleanly.
        let post_crash = f.durable_image().unwrap();
        let post_frames = valid_frames_in(&post_crash, segment_bytes, BLOCK_4K);
        if post_frames.iter().any(|&(_, s)| s == 4) {
            continue;
        }
        damage_byte(&f, frame3_at + FRAME_HEADER_LEN as u64);
        let (reopened, recovery) = Log::open(f, c256, ID).unwrap();
        assert_eq!(recovery.damaged, Vec::<u128>::new());
        assert!(recovery.restored.contains(&1), "ops={ops}: {recovery:?}");
        let view = reopened.view(1).unwrap().unwrap();
        assert_eq!(
            view.hard_state,
            Some(HardState {
                term: 3,
                vote: 3,
                commit: 2,
                held: None,
            })
        );
        assert_eq!(view.uncertain, Some(Start { index: 3, term: 3 }));
        reopened.close().unwrap();
    }
}

/// Exact B1 overlapping 100-group 32 KiB geometry (`old_slot = 12288`, `persist_half = 16384`):
/// 512 B and 4 KiB power cuts during Hop 1 AND Hop 2 + Case III dual-fault bitrot pre-check.
#[test]
fn w49_0_overlapping_100_group_migration_survives_power_cut_during_hop1_and_hop2() {
    let segment_bytes = 32 * 1024u64;
    let old_slot = 12_288u64;
    let half = 16_384u64;
    let c100 = cfg(segment_bytes, 8, 100, Waits::Never);

    // Verify geometry math: persist_len(100) = 9748 -> padded 12288; [12288, 24576) overlaps [16384, 28672).
    assert_eq!(persist_len(100).unwrap().next_multiple_of(BLOCK_4K), 12_288);

    // Part A: last = 2, legacy 100-group (seq=3, confirms=2) at 12288 overlapping persist_half 16384.
    let base = make_two_frame_base(segment_bytes, 100, None, 301);
    let rec2 = Persist {
        log: ID,
        sequence: 2,
        confirms: 2,
        groups: vec![persist_row_hard(1, 2, 2, 2)],
        sealed: false,
    };
    let rec3 = Persist {
        log: ID,
        sequence: 3,
        confirms: 2,
        groups: (1..=100u128)
            .map(|g| persist_row_hard(g, 5, 5, 0))
            .collect(),
        sealed: false,
    };
    zero_range(&base, 0, segment_bytes as usize);
    write_aligned(&base, 0, &encode_persist_padded(&rec2, BLOCK_4K, None));
    write_aligned(
        &base,
        old_slot,
        &encode_persist_padded(&rec3, BLOCK_4K, None),
    );
    base.sync_data().unwrap();
    let image_a = base.durable_image().unwrap();

    // Clean (uninterrupted) migration must zero the superseded legacy slot header block at 12,288.
    {
        let f_clean = clone_sim_from_image(&image_a, BLOCK_4K, 512, 399);
        let (reopened, recovery) = Log::open(f_clean, c100, ID).unwrap();
        assert!(recovery.damaged.is_empty());
        for g in 1..=100u128 {
            assert_eq!(
                reopened
                    .view(g)
                    .unwrap()
                    .unwrap()
                    .hard_state
                    .map(|h| (h.term, h.vote)),
                Some((5, 5))
            );
        }
        let clean = reopened.close().unwrap();
        let img = clean.durable_image().unwrap();
        assert_eq!(Persist::decode(&img[half as usize..]).unwrap().sequence, 3);
        assert!(
            img[old_slot as usize..old_slot as usize + BLOCK_4K]
                .iter()
                .all(|&b| b == 0),
            "clean migration must zero legacy header block at 12288"
        );
    }

    for sector in [512usize, BLOCK_4K] {
        for ops in 0..10u64 {
            for seed in 0..4u64 {
                let f = clone_sim_from_image(&image_a, BLOCK_4K, sector, 400 + ops * 10 + seed);
                f.inject(Fault::PowerCut { ops }).unwrap();
                let f = open_or_return(Log::try_open(f, c100, ID));
                f.crash(Crash::Random).unwrap();
                f.clear_faults().unwrap();

                let (reopened, recovery) = Log::open(f, c100, ID).unwrap();
                assert!(
                    recovery.damaged.is_empty(),
                    "sector={sector} ops={ops} seed={seed}: {recovery:?}"
                );
                for g in 1..=100u128 {
                    let view = reopened
                        .view(g)
                        .unwrap()
                        .unwrap_or_else(|| panic!("missing group {g} (sector={sector} ops={ops})"));
                    assert_eq!(
                        view.hard_state.map(|h| (h.term, h.vote)),
                        Some((5, 5)),
                        "sector={sector} ops={ops} seed={seed} group={g}"
                    );
                }
                let clean = reopened.close().unwrap();
                let img = clean.durable_image().unwrap();
                let p_half = Persist::decode(&img[half as usize..]).expect("installed at half");
                assert_eq!(p_half.sequence, 3);
                assert!(
                    Persist::decode(&img[old_slot as usize..]).is_none(),
                    "no valid legacy record may remain at 12288 after migration (sector={sector} ops={ops})"
                );
            }
        }
    }

    // Part B (Dual-fault Case III): frame 2 is bitrotted in the segment ring (last = 1),
    // offset 0 holds (seq=2, confirms=1) with confirmed commit/entries for group 1, and
    // old_slot=12288 holds 100-group (seq=3, confirms=2) confirming frame 2 and raising
    // group 2's term/vote to (4, 4).
    let base_b = make_two_frame_base(segment_bytes, 100, None, 501);
    let img_b_raw = base_b.durable_image().unwrap();
    let frames_b = valid_frames_in(&img_b_raw, segment_bytes, BLOCK_4K);
    let frame2_at = frames_b.iter().find(|&&(_, s)| s == 2).unwrap().0;
    damage_byte(&base_b, frame2_at + FRAME_HEADER_LEN as u64);

    let rec2_unconf = Persist {
        log: ID,
        sequence: 2,
        confirms: 1,
        groups: vec![Persisted {
            group: 1,
            hard_state: Some(HardState {
                term: 2,
                vote: 2,
                commit: 2,
                held: None,
            }),
            entries: Some(Written {
                first: 3,
                count: 5,
                term: 2,
            }),
            ..Persisted::default()
        }],
        sealed: false,
    };
    let rec3_confirms_2 = Persist {
        log: ID,
        sequence: 3,
        confirms: 2,
        groups: (1..=100u128)
            .map(|g| {
                if g == 2 {
                    persist_row_hard(g, 4, 4, 0)
                } else {
                    persist_row_hard(g, 2, 2, 0)
                }
            })
            .collect(),
        sealed: false,
    };
    zero_range(&base_b, 0, segment_bytes as usize);
    write_aligned(
        &base_b,
        0,
        &encode_persist_padded(&rec2_unconf, BLOCK_4K, None),
    );
    write_aligned(
        &base_b,
        old_slot,
        &encode_persist_padded(&rec3_confirms_2, BLOCK_4K, None),
    );
    base_b.sync_data().unwrap();
    let image_b = base_b.durable_image().unwrap();

    for sector in [512usize, BLOCK_4K] {
        for ops in 0..12u64 {
            for seed in 0..3u64 {
                let f = clone_sim_from_image(&image_b, BLOCK_4K, sector, 600 + ops * 10 + seed);
                f.inject(Fault::PowerCut { ops }).unwrap();
                let f = open_or_return(Log::try_open(f, c100, ID));
                f.crash(Crash::Random).unwrap();
                f.clear_faults().unwrap();

                let (reopened, recovery) = Log::open(f, c100, ID).unwrap();
                assert!(
                    recovery.damaged.is_empty(),
                    "Case III sector={sector} ops={ops} seed={seed}: {recovery:?}"
                );
                // Frame 2's confirmed state for group 1 MUST survive (commit=2, uncertain through 7@term 2).
                let g1 = reopened.view(1).unwrap().unwrap();
                assert_eq!(
                    g1.hard_state,
                    Some(HardState {
                        term: 2,
                        vote: 2,
                        commit: 2,
                        held: None,
                    }),
                    "Case III lost group 1 confirmed frame 2 state (sector={sector} ops={ops})"
                );
                assert_eq!(
                    g1.uncertain,
                    Some(Start { index: 7, term: 2 }),
                    "Case III lost group 1 uncertainty mark from frame 2 (sector={sector} ops={ops})"
                );
                // Frame 3's torn-tail term/vote for group 2 MUST also survive.
                let g2 = reopened.view(2).unwrap().unwrap();
                assert_eq!(
                    g2.hard_state.map(|h| (h.term, h.vote)),
                    Some((4, 4)),
                    "Case III lost group 2 frame 3 term/vote (sector={sector} ops={ops})"
                );
                reopened.close().unwrap();
            }
        }
    }
}

/// Capacity change `100 -> 150` on a `32 KiB` segment (`last = 2`) discovers intact `seq = 3`
/// at legacy offset `12,288`, migrates it to `16,384`, and zeroes `12,288`.
#[test]
fn w49_0_capacity_change_100_to_150_discovers_legacy_12288_odd_record() {
    let segment_bytes = 32 * 1024u64;
    let old_slot = 12_288u64;
    let half = 16_384u64;

    let base = make_two_frame_base(segment_bytes, 100, None, 701);
    let rec2 = Persist {
        log: ID,
        sequence: 2,
        confirms: 2,
        groups: vec![persist_row_hard(1, 2, 2, 2)],
        sealed: false,
    };
    let rec3 = Persist {
        log: ID,
        sequence: 3,
        confirms: 2,
        groups: (1..=100u128)
            .map(|g| persist_row_hard(g, 6, 6, 0))
            .collect(),
        sealed: false,
    };
    zero_range(&base, 0, segment_bytes as usize);
    write_aligned(&base, 0, &encode_persist_padded(&rec2, BLOCK_4K, None));
    write_aligned(
        &base,
        old_slot,
        &encode_persist_padded(&rec3, BLOCK_4K, None),
    );
    base.sync_data().unwrap();

    // Reopen at max_groups = 150 (note legacy persist_slot(150) == 16384 != 12288).
    let c150 = cfg(segment_bytes, 8, 150, Waits::Never);
    let (reopened, recovery) = Log::open(base, c150, ID).unwrap();
    assert!(recovery.damaged.is_empty());
    for g in 1..=100u128 {
        let view = reopened.view(g).unwrap().unwrap();
        assert_eq!(
            view.hard_state.map(|h| (h.term, h.vote)),
            Some((6, 6)),
            "group {g}"
        );
    }
    let file = reopened.close().unwrap();
    let img = file.durable_image().unwrap();
    let p_half = Persist::decode(&img[half as usize..]).expect("migrated to 16384");
    assert_eq!(p_half.sequence, 3);
    assert!(
        img[old_slot as usize..old_slot as usize + BLOCK_4K]
            .iter()
            .all(|&b| b == 0),
        "superseded legacy slot 12288 must be zeroed"
    );
}

/// Confirmation-preserving tie resolution across interrupted legacy restore:
/// `(3, 3)` at `0` + `(3, 2)` at `12,288` with `last = 2` recovers confirmed commit `7`
/// (NEVER downgrading to torn-tail commit `2`), surviving power cuts at every step.
#[test]
fn w49_0_confirmation_tie_preserves_confirmed_commit_across_interrupted_legacy_open() {
    let segment_bytes = 32 * 1024u64;
    let old_slot = 12_288u64;
    let c100 = cfg(segment_bytes, 8, 100, Waits::Never);

    let base = make_two_frame_base(segment_bytes, 100, None, 801);
    let groups_100: Vec<Persisted> = (1..=100u128)
        .map(|g| {
            if g == 1 {
                persist_row_hard(1, 2, 2, 7)
            } else {
                persist_row_hard(g, 2, 2, 0)
            }
        })
        .collect();
    // Offset 0 holds the confirmed copy (3, 3) left by an interrupted legacy restore;
    // old_slot 12288 still holds the unconfirmed original (3, 2).
    let rec3_confirmed = Persist {
        log: ID,
        sequence: 3,
        confirms: 3,
        groups: groups_100.clone(),
        sealed: false,
    };
    let rec3_unconfirmed = Persist {
        log: ID,
        sequence: 3,
        confirms: 2,
        groups: groups_100,
        sealed: false,
    };
    zero_range(&base, 0, segment_bytes as usize);
    write_aligned(
        &base,
        0,
        &encode_persist_padded(&rec3_confirmed, BLOCK_4K, None),
    );
    write_aligned(
        &base,
        old_slot,
        &encode_persist_padded(&rec3_unconfirmed, BLOCK_4K, None),
    );
    base.sync_data().unwrap();
    let image = base.durable_image().unwrap();

    // Clean migration must preserve commit=7 and zero the legacy header block at 12,288.
    {
        let f_clean = clone_sim_from_image(&image, BLOCK_4K, 512, 849);
        let (reopened, recovery) = Log::open(f_clean, c100, ID).unwrap();
        assert!(recovery.damaged.is_empty());
        assert_eq!(
            reopened.view(1).unwrap().unwrap().hard_state,
            Some(HardState {
                term: 2,
                vote: 2,
                commit: 7,
                held: None,
            })
        );
        let clean = reopened.close().unwrap();
        let img = clean.durable_image().unwrap();
        assert!(
            img[old_slot as usize..old_slot as usize + BLOCK_4K]
                .iter()
                .all(|&b| b == 0)
        );
    }

    for sector in [512usize, BLOCK_4K] {
        for ops in 0..8u64 {
            let f = clone_sim_from_image(&image, BLOCK_4K, sector, 850 + ops);
            f.inject(Fault::PowerCut { ops }).unwrap();
            let f = open_or_return(Log::try_open(f, c100, ID));
            f.crash(Crash::Random).unwrap();
            f.clear_faults().unwrap();

            let (reopened, recovery) = Log::open(f, c100, ID).unwrap();
            assert!(recovery.damaged.is_empty());
            let g1 = reopened.view(1).unwrap().unwrap();
            assert_eq!(
                g1.hard_state,
                Some(HardState {
                    term: 2,
                    vote: 2,
                    commit: 7,
                    held: None,
                }),
                "must preserve confirmed commit=7 (sector={sector} ops={ops}), not downgrade to 2"
            );
            let clean = reopened.close().unwrap();
            let img = clean.durable_image().unwrap();
            assert!(
                Persist::decode(&img[old_slot as usize..]).is_none(),
                "no valid legacy record may remain at 12288 (sector={sector} ops={ops})"
            );
        }
    }
}

/// 89-group sealed record torn after 17 sectors (8,704 B -> CRC valid at 8,681 B, 9 MAC bytes
/// missing) recovers cleanly from its authenticated twin in Hop 1 and Hop 2, and fails closed
/// (`LogError::Tampered`) when the body was modified or lacks an authenticated twin.
#[test]
fn w49_0_torn_sealed_mac_stage_recovers_from_authenticated_duplicate_and_fails_closed_otherwise() {
    let segment_bytes = 32 * 1024u64;
    let old_slot = 12_288u64;
    let half = 16_384u64;
    let c100 = cfg(segment_bytes, 8, 100, Waits::Never);
    let mac = frame_mac(2, ID);

    // Verify exact 89-group sealed sector split: body=8681, +MAC=8713, 17*512=8704 splits the MAC.
    let body_89 = persist_len(89).unwrap();
    assert_eq!(body_89, 8_681);
    assert!(body_89 < 17 * 512 && 17 * 512 < body_89 + MAC_LEN);

    let rec89 = Persist {
        log: ID,
        sequence: 3,
        confirms: 2,
        groups: (1..=89u128).map(|g| persist_row_hard(g, 5, 5, 0)).collect(),
        sealed: true,
    };
    let good_padded = encode_persist_padded(&rec89, BLOCK_4K, Some(&mac));
    assert_eq!(good_padded.len(), 12_288);
    let mut torn_17_sectors = vec![0u8; 12_288];
    torn_17_sectors[..17 * 512].copy_from_slice(&good_padded[..17 * 512]);
    // Confirm the torn 17-sector copy still passes CRC while failing MAC.
    assert_eq!(Persist::decode(&torn_17_sectors), Some(rec89.clone()));

    let base = make_two_frame_base(segment_bytes, 100, Some(keys(1, 2)), 901);
    let base_img = base.durable_image().unwrap();

    // Subcase A: Hop 1 torn 17-sector stage at 0 + intact authenticated record at 12,288.
    let f_a = clone_sim_from_image(&base_img, BLOCK_4K, 512, 902);
    zero_range(&f_a, 0, segment_bytes as usize);
    write_aligned(&f_a, 0, &torn_17_sectors);
    write_aligned(&f_a, old_slot, &good_padded);
    f_a.sync_data().unwrap();
    let (log_a, rec_a) = Log::open_sealed(f_a, c100, ID, keys(1, 2)).unwrap();
    assert!(rec_a.damaged.is_empty());
    for g in 1..=89u128 {
        assert_eq!(
            log_a
                .view(g)
                .unwrap()
                .unwrap()
                .hard_state
                .map(|h| (h.term, h.vote)),
            Some((5, 5))
        );
    }
    log_a.close().unwrap();

    // Subcase B: Hop 2 torn 17-sector install at 16,384 + intact authenticated stage at 0
    // (while 12,288 was overlapped/corrupted).
    let f_b = clone_sim_from_image(&base_img, BLOCK_4K, 512, 903);
    zero_range(&f_b, 0, segment_bytes as usize);
    write_aligned(&f_b, 0, &good_padded);
    write_aligned(&f_b, half, &torn_17_sectors);
    f_b.sync_data().unwrap();
    let (log_b, rec_b) = Log::open_sealed(f_b, c100, ID, keys(1, 2)).unwrap();
    assert!(rec_b.damaged.is_empty());
    for g in 1..=89u128 {
        assert_eq!(
            log_b
                .view(g)
                .unwrap()
                .unwrap()
                .hard_state
                .map(|h| (h.term, h.vote)),
            Some((5, 5))
        );
    }
    log_b.close().unwrap();

    // Subcase C: Torn/bad MAC with NO authenticated duplicate MUST fail closed.
    let f_c = clone_sim_from_image(&base_img, BLOCK_4K, 512, 904);
    zero_range(&f_c, 0, segment_bytes as usize);
    write_aligned(&f_c, 0, &torn_17_sectors);
    f_c.sync_data().unwrap();
    let err_c = Log::try_open_sealed(f_c, c100, ID, keys(1, 2))
        .err()
        .expect("unmatched bad MAC must fail closed");
    assert!(
        matches!(err_c.error, LogError::Tampered(_)),
        "expected Tampered, got {:?}",
        err_c.error
    );

    // Subcase D: Modified body (recomputed CRC, invalid MAC) at 0 beside DIFFERENT authenticated
    // record at 12,288 MUST STILL fail closed.
    let mut tampered_rec = rec89.clone();
    tampered_rec.groups[0].hard_state = Some(HardState {
        term: 5,
        vote: 99,
        commit: 0,
        held: None,
    });
    let mut tampered_padded = encode_persist_padded(&tampered_rec, BLOCK_4K, Some(&mac));
    // Corrupt the MAC byte so CRC holds for tampered body while MAC fails.
    tampered_padded[8_681] ^= 0xff;
    assert!(Persist::decode(&tampered_padded).is_some());

    let f_d = clone_sim_from_image(&base_img, BLOCK_4K, 512, 905);
    zero_range(&f_d, 0, segment_bytes as usize);
    write_aligned(&f_d, 0, &tampered_padded);
    write_aligned(&f_d, old_slot, &good_padded);
    f_d.sync_data().unwrap();
    let err_d = Log::try_open_sealed(f_d, c100, ID, keys(1, 2))
        .err()
        .expect("modified body with bad MAC must fail closed even when 12288 is intact");
    assert!(
        matches!(err_d.error, LogError::Tampered(_)),
        "expected Tampered, got {:?}",
        err_d.error
    );
}

/// Sealed 10-group persist record on 1024 B alignment (`body = 1018 <= 1024 < 1050 = body + MAC`)
/// decodes and verifies across the block boundary on reopen and restore.
#[test]
fn w49_0_sealed_persist_record_crossing_block_boundary_at_mac_decodes_cleanly() {
    let block = 1024usize;
    let segment_bytes = 8 * block as u64; // 8192 B, persist_half = 4096 B
    let body_10 = persist_len(10).unwrap();
    assert_eq!(body_10, 1018);
    assert!((body_10..body_10 + MAC_LEN).contains(&block));
    assert_eq!(PERSIST_HEADER_LEN, 44);

    let c10 = cfg(segment_bytes, 8, 10, Waits::Told);
    let file = sim_with(block, 512, 1001);
    let log = Log::create_sealed(file, c10, ID, keys(3, 4)).unwrap();

    // Frame 1 (odd -> persist_half = 4096): coalesced 10-group update so persist crosses 1024 B at MAC.
    let pending: Vec<_> = (1..=10u128)
        .map(|g| {
            log.submit(
                g,
                Update {
                    entries: Some(entries(1, &[2])),
                    hard_state: Some(HardState {
                        term: 2,
                        vote: g as u64,
                        commit: 1,
                        held: None,
                    }),
                    ..Update::default()
                },
            )
            .unwrap()
        })
        .collect();
    log.cut().unwrap();
    for p in pending {
        p.wait().unwrap();
    }
    let file = log.close().unwrap();

    // Damage frame 1 so reopen MUST lazy-read and MAC-verify the 10-group persist record across 2 blocks.
    let img = file.durable_image().unwrap();
    let frames = valid_frames_in(&img, segment_bytes, block);
    let f1 = frames.iter().find(|&&(_, s)| s == 1).unwrap().0;
    damage_byte(&file, f1 + FRAME_HEADER_LEN as u64);

    // Reopen at upgraded capacity max_groups = 30 (where legacy persist_slot(30) = 3072 != 2048).
    let c30 = cfg(segment_bytes, 8, 30, Waits::Never);
    let (reopened, recovery) = Log::open_sealed(file, c30, ID, keys(3, 4)).unwrap();
    assert!(recovery.damaged.is_empty(), "{recovery:?}");
    assert_eq!(recovery.restored.len(), 10);
    for g in 1..=10u128 {
        let view = reopened.view(g).unwrap().unwrap();
        assert_eq!(
            view.hard_state.map(|h| (h.term, h.vote)),
            Some((2, g as u64)),
            "group {g}"
        );
        assert_eq!(view.uncertain, Some(Start { index: 1, term: 2 }));
    }
    let closed = reopened.close().unwrap();
    let post = closed.durable_image().unwrap();
    assert!(
        Persist::decode(&post[(segment_bytes / 2) as usize..]).is_some(),
        "sealed 10-group odd persist record must sit at fixed persist_half = 4096"
    );
}

/// Multi-block persist record past 41 groups (64 groups -> 8,192 B padded) survives bitflip and
/// restore on BOTH odd and even sequences, both unsealed and sealed.
#[test]
fn w49_0_multi_block_persist_record_past_41_groups_survives_bitflip_and_restore() {
    let segment_bytes = 64 * 1024u64;
    assert!(persist_len(64).unwrap() > BLOCK_4K);

    for (sealed, seed_base) in [(false, 1100u64), (true, 1200u64)] {
        for target_seq in [1u64, 2u64] {
            let c256 = cfg(segment_bytes, 8, 256, Waits::Told);
            let file = sim_with(BLOCK_4K, 512, seed_base + target_seq);
            let log = if sealed {
                Log::create_sealed(file, c256, ID, keys(5, 6)).unwrap()
            } else {
                Log::create(file, c256, ID).unwrap()
            };

            if target_seq == 2 {
                // Write a 1-group frame 1 first so the 64-group frame lands on even sequence 2 (slot 0).
                let p = log
                    .submit(
                        1,
                        Update {
                            hard_state: Some(HardState {
                                term: 1,
                                vote: 1,
                                commit: 0,
                                held: None,
                            }),
                            ..Update::default()
                        },
                    )
                    .unwrap();
                log.cut().unwrap();
                p.wait().unwrap();
            }

            let pending: Vec<_> = (1..=64u128)
                .map(|g| {
                    log.submit(
                        g,
                        Update {
                            entries: Some(entries(1, &[3])),
                            hard_state: Some(HardState {
                                term: 3,
                                vote: g as u64,
                                commit: 1,
                                held: None,
                            }),
                            ..Update::default()
                        },
                    )
                    .unwrap()
                })
                .collect();
            log.cut().unwrap();
            for p in pending {
                p.wait().unwrap();
            }
            let file = log.close().unwrap();

            let img = file.durable_image().unwrap();
            if target_seq == 1 {
                let p_half = Persist::decode(&img[(segment_bytes / 2) as usize..])
                    .expect("odd 64-group persist record must live at fixed persist_half");
                assert_eq!((p_half.sequence, p_half.groups.len()), (1, 64));
            }
            let frames = valid_frames_in(&img, segment_bytes, BLOCK_4K);
            let target_at = frames.iter().find(|&&(_, s)| s == target_seq).unwrap().0;
            damage_byte(&file, target_at + FRAME_HEADER_LEN as u64);

            let c_open = cfg(segment_bytes, 8, 256, Waits::Never);
            let (reopened, recovery) = if sealed {
                Log::open_sealed(file, c_open, ID, keys(5, 6)).unwrap()
            } else {
                Log::open(file, c_open, ID).unwrap()
            };
            assert!(
                recovery.damaged.is_empty(),
                "sealed={sealed} seq={target_seq}: {recovery:?}"
            );
            assert_eq!(recovery.restored.len(), 64);
            for g in 1..=64u128 {
                let view = reopened.view(g).unwrap().unwrap();
                assert_eq!(
                    view.hard_state.map(|h| (h.term, h.vote)),
                    Some((3, g as u64)),
                    "sealed={sealed} seq={target_seq} group={g}"
                );
                assert_eq!(view.uncertain, Some(Start { index: 1, term: 3 }));
            }
            // Confirm subsequent writes work cleanly after multi-block restore.
            reopened
                .write(
                    65,
                    Update {
                        hard_state: Some(HardState {
                            term: 4,
                            vote: 65,
                            commit: 0,
                            held: None,
                        }),
                        ..Update::default()
                    },
                )
                .unwrap();
            assert_eq!(
                reopened
                    .view(65)
                    .unwrap()
                    .unwrap()
                    .hard_state
                    .map(|h| h.term),
                Some(4)
            );
            reopened.close().unwrap();
        }
    }
}
