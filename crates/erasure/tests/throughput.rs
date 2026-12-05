//! Single-core throughput of the codecs, best of several runs on one thread, printed in GiB/s
//! (run with `--release -- --nocapture`). It asserts that the work done is right, never how fast:
//! speed is reported, not tested (CLAUDE.md §4, §7). Stripes are the 64 MiB segment of
//! DISTRIBUTED.md item 14.4 split into the code's data shards.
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

use std::hint::black_box;
use std::time::Instant;

use amphora_erasure::gf256::{MulTable, mul_add_slice};
use amphora_erasure::{Clay, Lrc, LrcProfile, ShardMask};
use common::{bytes, stripe, views};

/// The 64 MiB segment of item 14.4 in an optimized build; an unoptimized build (the debug test run)
/// times nothing worth reporting, so it checks the same work on a 1 MiB segment.
const SEGMENT: usize = if cfg!(debug_assertions) {
    1 << 20
} else {
    64 << 20
};
const RUNS: usize = 5;
const GIB: f64 = (1u64 << 30) as f64;

/// Fastest of `RUNS` timings of `work`, in seconds.
fn best(mut work: impl FnMut()) -> f64 {
    (0..RUNS)
        .map(|_| {
            let start = Instant::now();
            work();
            start.elapsed().as_secs_f64()
        })
        .fold(f64::INFINITY, f64::min)
}

fn report(what: &str, bytes: usize, seconds: f64) {
    println!(
        "{what:<44} {:>8.3} GiB/s  ({bytes} B in {:.3} ms, best of {RUNS})",
        bytes as f64 / GIB / seconds,
        seconds * 1e3
    );
}

#[test]
fn single_core_throughput() {
    let shard = SEGMENT / 12;
    let src = bytes(1, shard);
    let mut dst = bytes(2, shard);
    let table = MulTable::new(0x53);
    let seconds = best(|| mul_add_slice(black_box(&mut dst), black_box(&src), &table).unwrap());
    report("gf256 mul_add_slice", shard, seconds);

    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let mut shards = stripe(3, 12, 16, shard);
    let seconds = best(|| lrc.encode(&mut views(black_box(&mut shards))).unwrap());
    report("LRC(12,2,2) encode (data bytes)", 12 * shard, seconds);
    let original = shards.clone();
    let lost = ShardMask::from_indices([4]).unwrap();
    shards[4].fill(0xA5);
    let seconds = best(|| {
        lrc.reconstruct(&mut views(black_box(&mut shards)), lost)
            .unwrap();
    });
    assert_eq!(shards, original);
    report("LRC(12,2,2) single repair (bytes read)", 6 * shard, seconds);

    let clay = Clay::new(10, 4).unwrap();
    let clay_shard = (SEGMENT / 10).div_ceil(clay.sub_packetization()) * clay.sub_packetization();
    let mut shards = stripe(4, 10, 14, clay_shard);
    let seconds = best(|| clay.encode(&mut views(black_box(&mut shards))).unwrap());
    report("Clay(14,10) encode (data bytes)", 10 * clay_shard, seconds);
    let layers = clay.repair_layers(0).unwrap();
    let sub = clay_shard / clay.sub_packetization();
    let helpers: Vec<Vec<u8>> = (1..14)
        .map(|s| {
            layers
                .iter()
                .flat_map(|&z| shards[s][z * sub..(z + 1) * sub].iter().copied())
                .collect()
        })
        .collect();
    let helper_views: Vec<&[u8]> = helpers.iter().map(Vec::as_slice).collect();
    let mut out = vec![0u8; clay_shard];
    let seconds = best(|| clay.repair(0, black_box(&helper_views), &mut out).unwrap());
    assert_eq!(out, shards[0]);
    report(
        "Clay(14,10) single repair (bytes read)",
        13 * clay_shard / 4,
        seconds,
    );
}
