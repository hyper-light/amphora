//! Deterministic stripes for the codec tests.

/// `len` bytes of xorshift64 output from `seed`: the same bytes on every run.
pub fn bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[4]
        })
        .collect()
}

/// `count` shards of `len` bytes: data shards random, the rest zero until encoded.
pub fn stripe(seed: u64, data: usize, count: usize, len: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|shard| {
            if shard < data {
                bytes(seed.wrapping_add(shard as u64), len)
            } else {
                vec![0; len]
            }
        })
        .collect()
}

pub fn views(shards: &mut [Vec<u8>]) -> Vec<&mut [u8]> {
    shards.iter_mut().map(Vec::as_mut_slice).collect()
}
