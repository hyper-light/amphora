//! Clay(14,10): MDS over every 4-shard loss and minimum-storage-regenerating single repair.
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

use amphora_erasure::{Clay, ErasureError, ShardMask};
use common::{stripe, views};
use subsets::combinations;

/// Bytes per sub-chunk: odd, so the vector kernel's tail runs in every product.
const SUB: usize = 33;

fn encoded(clay: &Clay, seed: u64) -> Vec<Vec<u8>> {
    let len = clay.sub_packetization() * SUB;
    let mut shards = stripe(seed, clay.data_shards(), clay.total_shards(), len);
    let data: Vec<Vec<u8>> = shards[..clay.data_shards()].to_vec();
    clay.encode(&mut views(&mut shards)).unwrap();
    assert_eq!(
        &shards[..clay.data_shards()],
        &data[..],
        "encode is systematic"
    );
    shards
}

#[test]
fn clay_14_10_geometry() {
    let clay = Clay::new(10, 4).unwrap();
    assert_eq!(clay.total_shards(), 14);
    assert_eq!(clay.sub_packetization(), 256);
}

// S17.4.1 (DISTRIBUTED.md item 17.4): all 1,001 4-shard losses of Clay(14,10) are rebuilt bit-identically, and
// with them every smaller loss (14 + 91 + 364).
#[test]
fn clay_14_10_rebuilds_every_loss_of_up_to_four_shards() {
    let clay = Clay::new(10, 4).unwrap();
    let original = encoded(&clay, 11);
    let mut rebuilt = [0usize; 5];
    for (size, count) in rebuilt.iter_mut().enumerate().skip(1) {
        for lost in combinations(14, size) {
            let mut shards = original.clone();
            for &shard in &lost {
                shards[shard].iter_mut().for_each(|b| *b = 0xC3);
            }
            let mask = ShardMask::from_indices(lost.iter().copied()).unwrap();
            clay.reconstruct(&mut views(&mut shards), mask).unwrap();
            assert_eq!(shards, original, "lost {lost:?}");
            *count += 1;
        }
    }
    assert_eq!(rebuilt, [0, 14, 91, 364, 1001]);
}

// S17.4.2 (DISTRIBUTED.md item 17.4): one lost shard is rebuilt bit-identically from 64 of each helper's 256
// sub-chunks: 13 helpers × 1/4 shard = 3.25 shards transferred, at most 3.5 (RS(14,10) reads 10).
#[test]
fn clay_14_10_single_repair_moves_three_and_a_quarter_shards() {
    let clay = Clay::new(10, 4).unwrap();
    let original = encoded(&clay, 12);
    let shard_bytes = original[0].len();
    for lost in 0..14 {
        let layers = clay.repair_layers(lost).unwrap();
        assert_eq!(layers.len(), 64, "shard {lost}");
        let helpers: Vec<Vec<u8>> = (0..14)
            .filter(|&s| s != lost)
            .map(|s| {
                layers
                    .iter()
                    .flat_map(|&z| original[s][z * SUB..(z + 1) * SUB].iter().copied())
                    .collect()
            })
            .collect();
        let transferred: usize = helpers.iter().map(Vec::len).sum();
        assert_eq!(transferred * 4, shard_bytes * 13, "shard {lost}");
        assert!(
            transferred * 2 <= shard_bytes * 7,
            "shard {lost}: {transferred} bytes"
        );
        let helper_views: Vec<&[u8]> = helpers.iter().map(Vec::as_slice).collect();
        let mut out = vec![0x3Cu8; shard_bytes];
        clay.repair(lost, &helper_views, &mut out).unwrap();
        assert_eq!(out, original[lost], "shard {lost}");
    }
}

#[test]
fn clay_refuses_what_it_cannot_rebuild() {
    let clay = Clay::new(10, 4).unwrap();
    let mut shards = encoded(&clay, 13);
    let five = ShardMask::from_indices([0, 3, 6, 9, 12]).unwrap();
    assert_eq!(
        clay.reconstruct(&mut views(&mut shards), five),
        Err(ErasureError::InsufficientShards {
            lost: 5,
            tolerable: 4
        })
    );
    let mut uneven = vec![vec![0u8; 256 * 2 + 1]; 14];
    assert_eq!(
        clay.encode(&mut views(&mut uneven)),
        Err(ErasureError::InvalidShardLength {
            expected: 768,
            actual: 513
        })
    );
    // REV-P14-4A-ERASURE P3: a stripe no shard of which is lost is still refused when its shards
    // are not whole sub-chunks.
    assert_eq!(
        clay.reconstruct(&mut views(&mut uneven), ShardMask::EMPTY),
        Err(ErasureError::InvalidShardLength {
            expected: 768,
            actual: 513
        })
    );
    assert_eq!(
        Clay::new(0, 4).unwrap_err(),
        ErasureError::InvalidGeometry {
            data_shards: 0,
            parity_shards: 4
        }
    );
    let helpers: Vec<&[u8]> = vec![&[]; 12];
    assert_eq!(
        clay.repair(0, &helpers, &mut []),
        Err(ErasureError::WrongShardCount {
            expected: 13,
            actual: 12
        })
    );
}
