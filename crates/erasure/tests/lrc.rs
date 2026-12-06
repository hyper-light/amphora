//! LRC(12,2,2) and LRC(4,2,1): every loss pattern of up to the parity count, against an oracle
//! that knows only the stripe layout (Huang et al. 2012, §2.2: a pattern is recoverable exactly
//! when, in every group, the lost data shards are at most the group's surviving local parity plus
//! the surviving global parities).
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

mod common;
#[path = "common/subsets.rs"]
mod subsets;

use amphora_erasure::{ErasureError, Lrc, LrcProfile, ShardMask};
use common::{stripe, views};
use subsets::combinations;

const LEN: usize = 1027;

/// Hall's condition on the layout alone (data shards per group, local parities, globals).
fn recoverable(profile: LrcProfile, lost: &[usize]) -> bool {
    let k = profile.data_shards();
    let groups = profile.local_groups();
    let size = profile.group_size();
    let globals_alive = (0..profile.global_parities())
        .filter(|g| !lost.contains(&(k + groups + g)))
        .count();
    let parities_alive = profile.parity_shards() - lost.iter().filter(|&&s| s >= k).count();
    let data_lost = lost.iter().filter(|&&s| s < k).count();
    if data_lost > parities_alive {
        return false;
    }
    (0..groups).all(|group| {
        let lost_in_group = lost.iter().filter(|&&s| s < k && s / size == group).count();
        let local_alive = usize::from(!lost.contains(&(k + group)));
        lost_in_group <= local_alive + globals_alive
    })
}

fn encoded(profile: LrcProfile, seed: u64) -> Vec<Vec<u8>> {
    let lrc = Lrc::new(profile);
    let mut shards = stripe(seed, profile.data_shards(), profile.total_shards(), LEN);
    lrc.encode(&mut views(&mut shards)).unwrap();
    shards
}

/// Destroys `lost` (overwrites with garbage), reconstructs, and compares with the original.
fn round_trip(lrc: &Lrc, original: &[Vec<u8>], lost: &[usize]) -> Result<ShardMask, ErasureError> {
    let mut shards = original.to_vec();
    for &shard in lost {
        shards[shard].iter_mut().for_each(|b| *b = 0xA5);
    }
    let mask = ShardMask::from_indices(lost.iter().copied()).unwrap();
    let plan = lrc.reconstruct(&mut views(&mut shards), mask)?;
    assert_eq!(
        shards, original,
        "lost {lost:?} not rebuilt bit-identically"
    );
    Ok(plan.reads())
}

// S14.4.1 (DISTRIBUTED.md item 14.4): every 1-, 2- and 3-shard loss of LRC(12,2,2) (16 + 120 + 560) is rebuilt
// bit-identically.
#[test]
fn lrc_12_2_2_rebuilds_every_loss_of_up_to_three_shards() {
    let profile = LrcProfile::Lrc12_2_2;
    let lrc = Lrc::new(profile);
    let original = encoded(profile, 1);
    let mut rebuilt = [0usize; 4];
    for (size, count) in rebuilt.iter_mut().enumerate().skip(1) {
        for lost in combinations(16, size) {
            round_trip(&lrc, &original, &lost).unwrap();
            *count += 1;
        }
    }
    assert_eq!(rebuilt, [0, 16, 120, 560]);
}

// S14.4.1: of the 1,820 4-shard losses, exactly the 1,568 (86%) the layout allows are rebuilt and
// the other 252 are refused with UnrecoverablePattern; 5 lost exceed the 4 parities.
#[test]
fn lrc_12_2_2_rebuilds_exactly_the_recoverable_four_shard_losses() {
    let profile = LrcProfile::Lrc12_2_2;
    let lrc = Lrc::new(profile);
    let original = encoded(profile, 2);
    let (mut rebuilt, mut refused) = (0, 0);
    for lost in combinations(16, 4) {
        let result = round_trip(&lrc, &original, &lost);
        if recoverable(profile, &lost) {
            result.unwrap_or_else(|e| panic!("{lost:?} recoverable but refused: {e}"));
            rebuilt += 1;
        } else {
            let mask = ShardMask::from_indices(lost.iter().copied()).unwrap();
            assert_eq!(
                result,
                Err(ErasureError::UnrecoverablePattern { lost: mask }),
                "{lost:?}"
            );
            refused += 1;
        }
    }
    assert_eq!((rebuilt, refused), (1568, 252));
    let five = ShardMask::from_indices([0, 1, 2, 3, 4]).unwrap();
    let mut shards = original.clone();
    assert_eq!(
        lrc.reconstruct(&mut views(&mut shards), five).unwrap_err(),
        ErasureError::InsufficientShards {
            lost: 5,
            tolerable: 4
        }
    );
}

// Item 14.4 acceptance (single repair reads exactly 6 peers): a single lost data shard or local parity is rebuilt from exactly the 6 other shards
// of its group, and a global parity from the 12 data shards; the rebuild never looks at a shard
// outside its plan (those are garbage here).
#[test]
fn lrc_12_2_2_single_repair_reads_six_group_peers_and_nothing_else() {
    let profile = LrcProfile::Lrc12_2_2;
    let lrc = Lrc::new(profile);
    let original = encoded(profile, 3);
    for lost in 0..16 {
        let mask = ShardMask::from_indices([lost]).unwrap();
        let reads = lrc.plan(mask).unwrap().reads();
        let expected: Vec<usize> = match lost {
            0..=5 => (0..=5).chain([12]).filter(|&s| s != lost).collect(),
            6..=11 => (6..=11).chain([13]).filter(|&s| s != lost).collect(),
            12 => (0..=5).collect(),
            13 => (6..=11).collect(),
            _ => (0..12).collect(),
        };
        assert_eq!(reads.iter().collect::<Vec<_>>(), expected, "shard {lost}");
        let mut shards = original.clone();
        for shard in (0..16).filter(|&s| s == lost || !reads.contains(s)) {
            shards[shard].iter_mut().for_each(|b| *b = 0x5A);
        }
        lrc.reconstruct(&mut views(&mut shards), mask).unwrap();
        assert_eq!(shards[lost], original[lost], "shard {lost}");
    }
}

// The parity equations are the documented ones, checked on unit vectors with hand-worked products:
// d0 = 1 gives l0 = 1, g0 = c0 = 1, g1 = c0² = 1; d6 = 1 gives l1 = 1, g0 = c6 = 0x10 and
// g1 = 0x10·0x10 = x^8 = x^4 + x^3 + x^2 + 1 = 0x1D.
#[test]
fn lrc_12_2_2_parities_follow_the_documented_equations() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    for (data, parities) in [(0, [1, 0, 1, 1]), (6, [0, 1, 0x10, 0x1D])] {
        let mut shards = vec![vec![0u8; 1]; 16];
        shards[data][0] = 1;
        lrc.encode(&mut views(&mut shards)).unwrap();
        let got: Vec<u8> = shards[12..].iter().map(|s| s[0]).collect();
        assert_eq!(got, parities, "data shard {data}");
    }
}

// S14.4.4: every loss pattern of LRC(4,2,1) the layout allows is rebuilt (all 7 + 21 single and
// double losses, 27 of 35 triple losses), the rest refused; a single loss reads its 2 group peers.
#[test]
fn lrc_4_2_1_rebuilds_exactly_the_recoverable_losses() {
    let profile = LrcProfile::Lrc4_2_1;
    let lrc = Lrc::new(profile);
    let original = encoded(profile, 4);
    let mut rebuilt = [0usize; 4];
    for (size, count) in rebuilt.iter_mut().enumerate().skip(1) {
        for lost in combinations(7, size) {
            let result = round_trip(&lrc, &original, &lost);
            if recoverable(profile, &lost) {
                result.unwrap_or_else(|e| panic!("{lost:?} recoverable but refused: {e}"));
                *count += 1;
            } else {
                assert!(
                    matches!(result, Err(ErasureError::UnrecoverablePattern { .. })),
                    "{lost:?}: {result:?}"
                );
            }
        }
    }
    assert_eq!(rebuilt, [0, 7, 21, 27]);
    for lost in 0..4 {
        let reads = lrc
            .plan(ShardMask::from_indices([lost]).unwrap())
            .unwrap()
            .reads();
        assert_eq!(reads.count(), 2, "shard {lost}");
    }
}

// S14.4.4: the stripe follows the host count: 16+ fault-disjoint hosts take LRC(12,2,2), 7..=15
// take LRC(4,2,1), fewer are refused (such a cluster replicates).
#[test]
fn profile_follows_host_count() {
    for hosts in 16..64 {
        assert_eq!(LrcProfile::for_host_count(hosts), Ok(LrcProfile::Lrc12_2_2));
    }
    for hosts in 7..16 {
        assert_eq!(LrcProfile::for_host_count(hosts), Ok(LrcProfile::Lrc4_2_1));
    }
    for hosts in 0..7 {
        assert_eq!(
            LrcProfile::for_host_count(hosts),
            Err(ErasureError::InsufficientHosts { hosts, needed: 7 })
        );
    }
}

#[test]
fn malformed_stripes_are_refused() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let mut short = vec![vec![0u8; 8]; 15];
    assert_eq!(
        lrc.encode(&mut views(&mut short)),
        Err(ErasureError::WrongShardCount {
            expected: 16,
            actual: 15
        })
    );
    let mut ragged = vec![vec![0u8; 8]; 16];
    ragged[3].push(0);
    assert_eq!(
        lrc.encode(&mut views(&mut ragged)),
        Err(ErasureError::InvalidShardLength {
            expected: 8,
            actual: 9
        })
    );
    let mut shards = vec![vec![0u8; 8]; 16];
    assert_eq!(
        lrc.reconstruct(
            &mut views(&mut shards),
            ShardMask::from_indices([16]).unwrap()
        )
        .unwrap_err(),
        ErasureError::ShardIndexOutOfRange {
            index: 16,
            shards: 16
        }
    );
}
