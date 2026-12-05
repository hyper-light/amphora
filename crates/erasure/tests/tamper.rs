//! S14.4.2: a silently flipped bit in a stored shard is found by its CRC-32C digest and the shard is
//! rebuilt from the 6 other shards of its local group, the reader getting the original bytes.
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

use amphora_erasure::{ErasureError, Lrc, LrcProfile, ShardDigests, ShardMask};

fn stripe(len: usize) -> Vec<Vec<u8>> {
    (0..16)
        .map(|shard| {
            if shard < 12 {
                (0..len)
                    .map(|i| u8::try_from((i * 31 + shard * 101 + 7) % 256).unwrap())
                    .collect()
            } else {
                vec![0; len]
            }
        })
        .collect()
}

fn views(shards: &mut [Vec<u8>]) -> Vec<&mut [u8]> {
    shards.iter_mut().map(Vec::as_mut_slice).collect()
}

const LEN: usize = 96;

fn sealed(lrc: &Lrc) -> (Vec<Vec<u8>>, ShardDigests) {
    let mut shards = stripe(LEN);
    lrc.encode(&mut views(&mut shards)).unwrap();
    let digests = ShardDigests::of(&shards.iter().map(Vec::as_slice).collect::<Vec<_>>());
    (shards, digests)
}

// Every one of the 768 single-bit flips of shard 4 is detected and healed from group A's six
// other shards (d0..d3, d5, l0).
#[test]
fn every_single_bit_flip_is_detected_and_healed_from_six_peers() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let (original, digests) = sealed(&lrc);
    let group_a = ShardMask::from_indices([0, 1, 2, 3, 5, 12]).unwrap();
    for bit in 0..LEN * 8 {
        let mut shards = original.clone();
        shards[4][bit / 8] ^= 1 << (bit % 8);
        let healing = lrc
            .heal_shard(&mut views(&mut shards), 4, &digests)
            .unwrap();
        assert_eq!(
            healing.rebuilt,
            ShardMask::from_indices([4]).unwrap(),
            "bit {bit}"
        );
        assert_eq!(healing.reads, group_a, "bit {bit}");
        assert_eq!(shards, original, "bit {bit}");
    }
}

#[test]
fn a_sound_shard_reads_no_peers() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let (original, digests) = sealed(&lrc);
    let mut shards = original.clone();
    let healing = lrc
        .heal_shard(&mut views(&mut shards), 4, &digests)
        .unwrap();
    assert!(healing.rebuilt.is_empty());
    assert!(healing.reads.is_empty());
}

// A damaged peer is found when the repair checks it, and the rebuild widens to it.
#[test]
fn a_damaged_peer_widens_the_rebuild() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let (original, digests) = sealed(&lrc);
    let mut shards = original.clone();
    shards[4][0] ^= 1;
    shards[2][50] ^= 0x80;
    let healing = lrc
        .heal_shard(&mut views(&mut shards), 4, &digests)
        .unwrap();
    assert_eq!(healing.rebuilt, ShardMask::from_indices([2, 4]).unwrap());
    assert_eq!(shards, original);
}

// Damage beyond what the code rebuilds is refused, never returned as data.
#[test]
fn damage_beyond_the_code_is_refused() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let (original, digests) = sealed(&lrc);
    let mut shards = original.clone();
    for shard in [0, 1, 2, 3, 4] {
        shards[shard][7] ^= 4;
    }
    let result = lrc.heal_shard(&mut views(&mut shards), 4, &digests);
    assert!(
        matches!(
            result,
            Err(ErasureError::UnrecoverablePattern { .. } | ErasureError::InsufficientShards { .. })
        ),
        "{result:?}"
    );
}
