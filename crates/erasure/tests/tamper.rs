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

mod common;

use amphora_erasure::{ErasureError, Lrc, LrcProfile, ShardDigests, ShardMask, crc32c};
use common::{stripe, views};

const LEN: usize = 96;

fn sealed(lrc: &Lrc) -> (Vec<Vec<u8>>, ShardDigests) {
    let mut shards = stripe(21, 12, 16, LEN);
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

// REV-P14-4A-ERASURE P2: digests written out as little-endian words when the stripe was sealed
// (another host, or before a restart) and read back heal a damaged shard.
#[test]
fn digests_read_back_from_storage_heal_a_damaged_shard() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let (original, digests) = sealed(&lrc);
    let stored: Vec<u8> = digests
        .as_slice()
        .iter()
        .flat_map(|digest| digest.to_le_bytes())
        .collect();
    let (words, rest) = stored.as_chunks::<4>();
    assert!(rest.is_empty());
    let words: Vec<u32> = words.iter().map(|&word| u32::from_le_bytes(word)).collect();
    let restored = ShardDigests::from_digests(words.clone());
    assert_eq!(restored.len(), 16);
    assert!(!restored.is_empty());
    for (shard, &digest) in original.iter().zip(restored.as_slice()) {
        assert_eq!(digest, crc32c(shard));
    }
    assert_eq!(ShardDigests::from(words), restored);
    assert!(ShardDigests::from_digests(Vec::new()).is_empty());

    let mut shards = original.clone();
    shards[9][40] ^= 0x08;
    let healing = lrc
        .heal_shard(&mut views(&mut shards), 9, &restored)
        .unwrap();
    assert_eq!(healing.rebuilt, ShardMask::from_indices([9]).unwrap());
    assert_eq!(shards, original);
}

// REV-P14-4A-ERASURE P2: digests of a stripe with 7 or 20 shards are refused for a 16-shard
// LRC(12,2,2) stripe before any shard is judged by them, whether the shard read is sound or
// damaged, and nothing is written.
#[test]
fn digests_of_another_shard_count_are_refused() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let (original, _) = sealed(&lrc);
    let mut longer = original.clone();
    longer.extend(stripe(22, 4, 4, LEN));
    for wrong in [&original[..7], &longer[..]] {
        let digests = ShardDigests::of(&wrong.iter().map(Vec::as_slice).collect::<Vec<_>>());
        for damaged in [false, true] {
            let mut shards = original.clone();
            if damaged {
                shards[4][0] ^= 1;
            }
            let before = shards.clone();
            assert_eq!(
                lrc.heal_shard(&mut views(&mut shards), 4, &digests)
                    .unwrap_err(),
                ErasureError::WrongShardCount {
                    expected: 16,
                    actual: wrong.len()
                },
                "{} digests, damaged {damaged}",
                wrong.len()
            );
            assert_eq!(shards, before, "{} digests, damaged {damaged}", wrong.len());
        }
    }
}
