//! Requirements `AC-CS.3.1` / `T-CS.3.1` (Item 9.2 / `S9.2.1`): exhaustive deterministic and
//! randomized tests for zero-bounds-check auto-SIMD FastLanes unpack (`u64` 16×64, `u32` 32×32),
//! fused compressed filters, decode-speed-weighted BtrBlocks/FastLanes cascading, and FSST string
//! compression across integer, double, and string/blob columns.
#![cfg_attr(
    test,
    allow(
        unsafe_code,
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_possible_wrap
    )
)]

use std::alloc::{GlobalAlloc, Layout as AllocLayout, System};
use std::cell::Cell;

use amphora_columnar::cascade::Node;
use amphora_columnar::fsst::{ESCAPE_CODE, MAX_SYMBOL_LEN, MAX_SYMBOLS, SymbolTable};
use amphora_columnar::pack::{
    self, FilterOp, LANES_U32, Layout, Packed, RangeMatch, VECTOR, fastlanes_pack_u32,
    fastlanes_u32_words, fastlanes_unpack_add_u32, filter_interleaved, filter_interleaved_bitmask,
    filter_interleaved_vector_mask, packed_range_match, unpack_into_u64, unpack_vector_into_u64,
    width_of_u32,
};
use amphora_columnar::{Codec, CodecError, Column, Strings, Values, encode};

/// Thread-local-gated allocation counter so zero-alloc assertions stay exact under `--test-threads=4`.
struct CountingAlloc;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
}

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

// SAFETY: every call forwards unchanged to `System`; the counter only touches thread-local
// `Cell`s via `try_with` so it neither allocates nor panics during teardown.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: AllocLayout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = ALLOCS.try_with(|n| n.set(n.get().saturating_add(1)));
            }
        });
        // SAFETY: caller upholds `GlobalAlloc::alloc`'s layout preconditions.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: AllocLayout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = ALLOCS.try_with(|n| n.set(n.get().saturating_add(1)));
            }
        });
        // SAFETY: caller upholds `GlobalAlloc::alloc_zeroed`'s layout preconditions.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: AllocLayout) {
        // SAFETY: `ptr` was allocated by `System` with `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: AllocLayout, new_size: usize) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = ALLOCS.try_with(|n| n.set(n.get().saturating_add(1)));
            }
        });
        // SAFETY: caller upholds `GlobalAlloc::realloc`'s preconditions.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

fn measure_allocs<R>(f: impl FnOnce() -> R) -> (R, usize) {
    ALLOCS.with(|n| n.set(0));
    COUNTING.with(|on| on.set(true));
    let r = f();
    COUNTING.with(|on| on.set(false));
    let count = ALLOCS.with(Cell::get);
    (r, count)
}

/// SplitMix64 deterministic PRNG so every failure replays cleanly.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

const EDGE_LENGTHS: [usize; 9] = [0, 1, 63, 64, 65, 1023, 1024, 1025, 4096];
const CODECS: [Codec; 2] = [Codec::BtrBlocks, Codec::FastLanes];

fn make_strings<'a>(iter: impl IntoIterator<Item = &'a [u8]>) -> Strings {
    let mut s = Strings::new();
    for item in iter {
        s.push(item);
    }
    s
}

fn ref_matches(op: FilterOp, v: u64) -> bool {
    match op {
        FilterOp::Eq(t) => v == t,
        FilterOp::Ne(t) => v != t,
        FilterOp::Lt(t) => v < t,
        FilterOp::Le(t) => v <= t,
        FilterOp::Gt(t) => v > t,
        FilterOp::Ge(t) => v >= t,
        FilterOp::Between(lo, hi) => v >= lo && v <= hi,
    }
}

fn ref_filter(values: &[u64], op: FilterOp) -> (Vec<u32>, Vec<u64>) {
    let mut indices = Vec::new();
    let mut mask = vec![0u64; values.len().div_ceil(64)];
    for (i, &v) in values.iter().enumerate() {
        if ref_matches(op, v) {
            indices.push(i as u32);
            mask[i / 64] |= 1u64 << (i % 64);
        }
    }
    (indices, mask)
}

fn assert_round_trip(col: &Column, label: &str) {
    for codec in CODECS {
        let enc = encode(codec, col).unwrap_or_else(|e| panic!("{label} {codec:?} encode: {e}"));
        let dec = enc
            .decode()
            .unwrap_or_else(|e| panic!("{label} {codec:?} decode: {e}"));
        assert_eq!(dec.len(), col.len(), "{label} {codec:?} len mismatch");
        assert!(
            col.equal_rows(&dec),
            "{label} {codec:?} decoded rows differ from input"
        );
    }
}

#[test]
fn s9_2_1_unpack_into_u64_every_bit_width_and_length() {
    let mut rng = Rng(0x5EED_0001);
    let mut buf = [0u64; VECTOR];
    for width in 0..=64u32 {
        let mask = if width == 0 {
            0
        } else {
            u64::MAX >> (64 - width)
        };
        for &len in &EDGE_LENGTHS {
            let bases = [
                0u64,
                1,
                42,
                u64::MAX - 17,
                u64::MAX,
                i64::MIN as u64,
                rng.next(),
            ];
            let base = bases[(width as usize + len) % bases.len()];
            let dists: Vec<u64> = (0..len)
                .map(|i| if i == 0 { mask } else { rng.next() & mask })
                .collect();
            let packed = pack::pack(Layout::Interleaved, base, &dists).unwrap();
            let want: Vec<u64> = dists.iter().map(|&d| base.wrapping_add(d)).collect();

            if len <= VECTOR {
                let got_n = unpack_into_u64(&packed, &mut buf).unwrap();
                assert_eq!(got_n, len, "width={width} len={len}");
                assert_eq!(&buf[..got_n], want.as_slice(), "width={width} len={len}");
            } else {
                assert!(
                    matches!(
                        unpack_into_u64(&packed, &mut buf),
                        Err(CodecError::Invalid(_))
                    ),
                    "unpack_into_u64 must refuse multi-vector packed len={len}"
                );
            }

            let num_vectors = len.div_ceil(VECTOR);
            let mut reconstructed = Vec::with_capacity(len);
            for v_idx in 0..num_vectors {
                let got_n = unpack_vector_into_u64(&packed, v_idx, &mut buf).unwrap();
                reconstructed.extend_from_slice(&buf[..got_n]);
            }
            assert_eq!(reconstructed, want, "multi-vector width={width} len={len}");
        }
    }

    // Horizontal layout is rejected cleanly by unpack_into_u64.
    let horiz = pack::pack(Layout::Horizontal, 10, &[1, 2, 3]).unwrap();
    assert!(matches!(
        unpack_into_u64(&horiz, &mut buf),
        Err(CodecError::Invalid(_))
    ));
}

#[test]
fn s9_2_1_fastlanes_u32_every_bit_width_and_extremes() {
    let mut rng = Rng(0x5EED_0002);
    let mut packed_buf = vec![0u32; 32 * LANES_U32];
    let mut out = [0u32; VECTOR];

    for width in 0..=32u8 {
        let mask = if width == 0 {
            0u32
        } else if width == 32 {
            u32::MAX
        } else {
            (1u32 << width) - 1
        };
        for base in [0u32, 1, 1024, u32::MAX - 9, u32::MAX, rng.next() as u32] {
            let mut input = [0u32; VECTOR];
            for (i, slot) in input.iter_mut().enumerate() {
                let d = if i == 0 {
                    mask
                } else if i == VECTOR - 1 {
                    0
                } else {
                    (rng.next() as u32) & mask
                };
                *slot = base.wrapping_add(d);
            }
            let min_w = width_of_u32(
                input
                    .iter()
                    .fold(0u32, |acc, &v| acc | v.wrapping_sub(base)),
            );
            assert!(min_w <= width);

            let words_needed = fastlanes_u32_words(width);
            let written =
                fastlanes_pack_u32(&input, width, base, &mut packed_buf[..words_needed]).unwrap();
            assert_eq!(written, words_needed);

            fastlanes_unpack_add_u32(&packed_buf[..words_needed], width, base, &mut out).unwrap();
            assert_eq!(out, input, "u32 fastlanes width={width} base={base}");
        }
    }

    // Hostile/invalid inputs refused with typed errors.
    assert!(matches!(
        fastlanes_unpack_add_u32(&[], 33, 0, &mut out),
        Err(CodecError::Corrupt(_))
    ));
    assert!(matches!(
        fastlanes_unpack_add_u32(&[0u32; 31], 1, 0, &mut out),
        Err(CodecError::Corrupt(_))
    ));
    let overflow_vals = [100u32; VECTOR];
    assert!(matches!(
        fastlanes_pack_u32(&overflow_vals, 3, 0, &mut packed_buf),
        Err(CodecError::Invalid(_))
    ));

    // P5 Nit 3: an error on a late row must leave caller's `out` slice completely unmodified.
    let mut late_overflow = [7u32; VECTOR];
    late_overflow[VECTOR - 1] = 32; // exceeds bit_width=5 (max 31) on the final row
    let mut sentinel = vec![0xDEAD_BEEFu32; fastlanes_u32_words(5)];
    assert!(matches!(
        fastlanes_pack_u32(&late_overflow, 5, 0, &mut sentinel),
        Err(CodecError::Invalid(_))
    ));
    assert!(
        sentinel.iter().all(|&w| w == 0xDEAD_BEEF),
        "fastlanes_pack_u32 mutated caller output buffer before validating all rows"
    );
}

#[test]
fn s9_2_1_fused_filter_parity_all_widths_ops_and_wraparound() {
    let mut rng = Rng(0x5EED_0003);
    let mut got_indices = Vec::with_capacity(4096);
    let mut got_mask = Vec::with_capacity(64);
    let mut vec_mask = [0u64; 16];

    for width in 0..=64u32 {
        let mask = if width == 0 {
            0
        } else {
            u64::MAX >> (64 - width)
        };
        let test_lens = if width % 8 == 0 || width == 1 || width == 31 || width == 32 || width == 63
        {
            &EDGE_LENGTHS[..]
        } else {
            &[0usize, 1, 65, 1024, 1025][..]
        };
        for &len in test_lens {
            // Test both non-wrapping and wrapping bases on every width.
            let candidate_bases = [
                1000u64,
                u64::MAX.wrapping_sub(7),
                0u64,
                (i64::MIN as u64).wrapping_sub(3),
            ];
            let base = candidate_bases[(width as usize + len) % candidate_bases.len()];
            let dists: Vec<u64> = (0..len)
                .map(|i| {
                    if i == 0 {
                        0
                    } else if i == 1 {
                        mask
                    } else {
                        rng.next() & mask
                    }
                })
                .collect();
            let packed = pack::pack(Layout::Interleaved, base, &dists).unwrap();
            let values: Vec<u64> = dists.iter().map(|&d| base.wrapping_add(d)).collect();

            let sample_a = values.first().copied().unwrap_or(base);
            let sample_b = values
                .get(len / 2)
                .copied()
                .unwrap_or(base.wrapping_add(mask));
            let hi_bound = base.wrapping_add(mask);

            let ops = [
                FilterOp::Eq(sample_a),
                FilterOp::Eq(sample_b),
                FilterOp::Eq(base.wrapping_sub(1)),
                FilterOp::Eq(hi_bound.wrapping_add(1)),
                FilterOp::Ne(sample_a),
                FilterOp::Ne(base.wrapping_sub(1)),
                FilterOp::Lt(0),
                FilterOp::Lt(base),
                FilterOp::Lt(sample_b),
                FilterOp::Lt(hi_bound.wrapping_add(1)),
                FilterOp::Le(0),
                FilterOp::Le(base.wrapping_sub(1)),
                FilterOp::Le(sample_b),
                FilterOp::Le(u64::MAX),
                FilterOp::Gt(u64::MAX),
                FilterOp::Gt(hi_bound),
                FilterOp::Gt(sample_b),
                FilterOp::Gt(base.wrapping_sub(1)),
                FilterOp::Ge(0),
                FilterOp::Ge(base),
                FilterOp::Ge(sample_b),
                FilterOp::Ge(hi_bound.wrapping_add(1)),
                FilterOp::Between(sample_a.min(sample_b), sample_a.max(sample_b)),
                FilterOp::Between(
                    sample_a.max(sample_b).saturating_add(1),
                    sample_a.min(sample_b),
                ),
                FilterOp::Between(0, u64::MAX),
                FilterOp::Between(base.wrapping_sub(10), base.wrapping_sub(1)),
                FilterOp::Between(hi_bound.wrapping_add(1), hi_bound.saturating_add(10)),
            ];

            for op in ops {
                let (want_idx, want_mask) = ref_filter(&values, op);
                let count_idx = filter_interleaved(&packed, op, &mut got_indices).unwrap();
                assert_eq!(
                    count_idx,
                    want_idx.len(),
                    "idx count w={width} len={len} op={op:?}"
                );
                assert_eq!(
                    got_indices, want_idx,
                    "indices w={width} len={len} op={op:?}"
                );

                let count_mask = filter_interleaved_bitmask(&packed, op, &mut got_mask).unwrap();
                assert_eq!(
                    count_mask,
                    want_idx.len(),
                    "mask count w={width} len={len} op={op:?}"
                );
                assert_eq!(got_mask, want_mask, "bitmask w={width} len={len} op={op:?}");

                if len > 0 {
                    for v_idx in 0..len.div_ceil(VECTOR) {
                        let v_count =
                            filter_interleaved_vector_mask(&packed, v_idx, op, &mut vec_mask)
                                .unwrap();
                        let v_start = v_idx * VECTOR;
                        let v_end = (v_start + VECTOR).min(len);
                        let (_, want_v_mask) = ref_filter(&values[v_start..v_end], op);
                        let mut padded_want = [0u64; 16];
                        padded_want[..want_v_mask.len()].copy_from_slice(&want_v_mask);
                        assert_eq!(
                            vec_mask, padded_want,
                            "vector_mask v={v_idx} w={width} len={len} op={op:?}"
                        );
                        assert_eq!(
                            v_count,
                            padded_want
                                .iter()
                                .map(|w| w.count_ones() as usize)
                                .sum::<usize>()
                        );
                    }
                }
            }
        }
    }

    // Explicit O(1) whole-vector skip and all-match checks for non-wrapping vectors.
    let packed = pack::pack(Layout::Interleaved, 10_000, &[0, 5, 10, 15]).unwrap();
    assert_eq!(packed.width, 4); // max_span = 15 -> range [10_000, 10_015]
    assert_eq!(
        packed_range_match(&packed, FilterOp::Eq(9_999)).unwrap(),
        RangeMatch::None
    );
    assert_eq!(
        packed_range_match(&packed, FilterOp::Eq(10_016)).unwrap(),
        RangeMatch::None
    );
    assert_eq!(
        packed_range_match(&packed, FilterOp::Lt(10_000)).unwrap(),
        RangeMatch::None
    );
    assert_eq!(
        packed_range_match(&packed, FilterOp::Gt(10_015)).unwrap(),
        RangeMatch::None
    );
    assert_eq!(
        packed_range_match(&packed, FilterOp::Between(10_016, 20_000)).unwrap(),
        RangeMatch::None
    );
    assert_eq!(
        packed_range_match(&packed, FilterOp::Between(10_010, 10_005)).unwrap(),
        RangeMatch::None
    );
    assert_eq!(
        packed_range_match(&packed, FilterOp::Ge(10_000)).unwrap(),
        RangeMatch::All
    );
    assert_eq!(
        packed_range_match(&packed, FilterOp::Le(10_015)).unwrap(),
        RangeMatch::All
    );
    assert_eq!(
        packed_range_match(&packed, FilterOp::Ne(9_999)).unwrap(),
        RangeMatch::All
    );
    assert_eq!(
        packed_range_match(&packed, FilterOp::Between(9_000, 11_000)).unwrap(),
        RangeMatch::All
    );
    assert_eq!(
        packed_range_match(&packed, FilterOp::Eq(10_005)).unwrap(),
        RangeMatch::Partial
    );

    // Zero-width constant vectors resolve every predicate in O(1) across all edge lengths and ops.
    for &len in &EDGE_LENGTHS {
        let const_packed = Packed {
            layout: Layout::Interleaved,
            width: 0,
            base: 500,
            len,
            words: Vec::new(),
        };
        let const_vals = vec![500u64; len];
        for op in [
            FilterOp::Eq(500),
            FilterOp::Eq(501),
            FilterOp::Ne(500),
            FilterOp::Ne(501),
            FilterOp::Lt(500),
            FilterOp::Lt(501),
            FilterOp::Le(499),
            FilterOp::Le(500),
            FilterOp::Gt(499),
            FilterOp::Gt(500),
            FilterOp::Ge(500),
            FilterOp::Ge(501),
            FilterOp::Between(400, 600),
            FilterOp::Between(501, 600),
            FilterOp::Between(600, 400),
        ] {
            let (want_idx, want_mask) = ref_filter(&const_vals, op);
            let want_range = if want_idx.is_empty() {
                RangeMatch::None
            } else {
                RangeMatch::All
            };
            if len > 0 {
                assert_eq!(packed_range_match(&const_packed, op).unwrap(), want_range);
            }
            let n_idx = filter_interleaved(&const_packed, op, &mut got_indices).unwrap();
            assert_eq!(n_idx, want_idx.len());
            assert_eq!(got_indices, want_idx);
            let n_mask = filter_interleaved_bitmask(&const_packed, op, &mut got_mask).unwrap();
            assert_eq!(n_mask, want_idx.len());
            assert_eq!(got_mask, want_mask);
            for v_idx in 0..len.div_ceil(VECTOR) {
                let v_count =
                    filter_interleaved_vector_mask(&const_packed, v_idx, op, &mut vec_mask)
                        .unwrap();
                let v_start = v_idx * VECTOR;
                let v_end = (v_start + VECTOR).min(len);
                let (_, want_v_mask) = ref_filter(&const_vals[v_start..v_end], op);
                let mut padded_want = [0u64; 16];
                padded_want[..want_v_mask.len()].copy_from_slice(&want_v_mask);
                assert_eq!(vec_mask, padded_want);
                assert_eq!(
                    v_count,
                    padded_want
                        .iter()
                        .map(|w| w.count_ones() as usize)
                        .sum::<usize>()
                );
            }
        }
    }
}

#[test]
fn s9_2_1_null_bitmaps_extremes_and_cascade_fuzz() {
    let mut rng = Rng(0x5EED_0004);
    let mut idx_buf = Vec::with_capacity(4096);

    for &len in &EDGE_LENGTHS {
        let null_patterns: [Option<Vec<bool>>; 6] = [
            None,
            Some(vec![true; len]),
            Some(vec![false; len]),
            Some((0..len).map(|i| i % 2 == 0).collect()),
            Some((0..len).map(|i| i % 97 != 0).collect()),
            Some((0..len).map(|i| i == 0 || i + 1 == len).collect()),
        ];

        // Extreme i64 values across every NULL pattern.
        let extreme_ints: Vec<i64> = (0..len)
            .map(|i| [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX][i % 7])
            .collect();
        for (p_idx, valid) in null_patterns.iter().enumerate() {
            assert_round_trip(
                &Column {
                    values: Values::Int(extreme_ints.clone()),
                    valid: valid.clone(),
                },
                &format!("extreme_ints len={len} null_pat={p_idx}"),
            );
        }

        // Extreme f64 values (NaN, signaling-like NaN payload, -0.0, +0.0, +/-INFINITY, subnormals).
        let extreme_f64: Vec<f64> = (0..len)
            .map(|i| {
                [
                    f64::NAN,
                    f64::from_bits(0x7ff8_0000_0000_0042),
                    -0.0,
                    0.0,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                    f64::MIN_POSITIVE,
                    f64::from_bits(1),
                    f64::MAX,
                    f64::MIN,
                    123.45,
                ][i % 11]
            })
            .collect();
        for (p_idx, valid) in null_patterns.iter().enumerate() {
            assert_round_trip(
                &Column {
                    values: Values::Double(extreme_f64.clone()),
                    valid: valid.clone(),
                },
                &format!("extreme_f64 len={len} null_pat={p_idx}"),
            );
        }

        // Hostile string edge cases: NUL bytes, 0xFF bytes, UTF-8, empty strings, all 256 byte values.
        let edge_blobs: Vec<Vec<u8>> = (0..len)
            .map(|i| match i % 8 {
                0 => Vec::new(),
                1 => vec![0x00],
                2 => vec![0xFF],
                3 => vec![0xFF; (i % 19) + 1],
                4 => vec![0x00, 0xFF, 0x00, 0xFF, b'a', 0xFF, 0x00],
                5 => format!("https://amphora.dev/utf8/café/日本語/🚀/row-{i}\0tail\u{007f}")
                    .into_bytes(),
                6 => (0u8..=255).cycle().skip(i % 256).take(32).collect(),
                _ => {
                    let slen = (rng.below(48)) as usize;
                    (0..slen).map(|_| rng.next() as u8).collect()
                }
            })
            .collect();
        for (p_idx, valid) in null_patterns.iter().enumerate() {
            assert_round_trip(
                &Column {
                    values: Values::Str(make_strings(edge_blobs.iter().map(Vec::as_slice))),
                    valid: valid.clone(),
                },
                &format!("edge_strings len={len} null_pat={p_idx}"),
            );
        }
    }

    // Randomized multi-type BtrBlocks/FastLanes cascade fuzz across integers, doubles, and
    // strings/blobs (default 2,048 blocks; set `AMPHORA_S9_2_1_BLOCKS=100000` for full 100k sweep).
    let fuzz_blocks: usize = std::env::var("AMPHORA_S9_2_1_BLOCKS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2_048);
    let compact_lens: [usize; 12] = [0, 1, 7, 17, 63, 64, 65, 128, 257, 513, 1024, 1025];
    let mut u32_packed_buf = vec![0u32; 32 * LANES_U32];
    let mut u32_out_buf = [0u32; VECTOR];
    let mut seen_int_one = false;
    let mut seen_int_rle = false;
    let mut seen_int_dict = false;
    let mut seen_int_delta = false;
    let mut seen_int_packed = false;
    let mut seen_dbl_decimal = false;
    let mut seen_str_one = false;
    let mut seen_str_dict = false;
    let mut seen_str_fsst = false;
    let mut seen_str_raw = false;

    for trial in 0..fuzz_blocks {
        // Mix compact sizes with full 1024/1025-row FastLanes vector blocks.
        let len = if trial % 16 == 0 {
            compact_lens[10 + (trial / 16) % 2]
        } else {
            compact_lens[trial % 10]
        };
        let valid = match trial % 6 {
            0 => Some((0..len).map(|_| rng.below(5) != 0).collect()),
            3 => Some((0..len).map(|i| i % 2 == 0).collect()),
            _ => None,
        };

        let col = match trial % 13 {
            // Integer: arbitrary bit-width 0..=64 (FOR / FastLanes u64).
            0 | 1 => {
                let width = (trial as u32) % 65;
                let mask = if width == 0 {
                    0
                } else {
                    u64::MAX >> (64 - width)
                };
                let base = rng.next();
                let vals: Vec<i64> = (0..len)
                    .map(|_| base.wrapping_add(rng.next() & mask).cast_signed())
                    .collect();
                // Also fuzz FastLanes u32 1024-value pack/unpack on every 1024-row width<=32 trial.
                if len >= VECTOR && width <= 32 {
                    let w8 = width as u8;
                    let mask32 = if w8 == 0 {
                        0u32
                    } else if w8 == 32 {
                        u32::MAX
                    } else {
                        (1u32 << w8) - 1
                    };
                    let base32 = base as u32;
                    let mut u32_in = [0u32; VECTOR];
                    for slot in &mut u32_in {
                        *slot = base32.wrapping_add((rng.next() as u32) & mask32);
                    }
                    let words = fastlanes_u32_words(w8);
                    fastlanes_pack_u32(&u32_in, w8, base32, &mut u32_packed_buf[..words]).unwrap();
                    fastlanes_unpack_add_u32(
                        &u32_packed_buf[..words],
                        w8,
                        base32,
                        &mut u32_out_buf,
                    )
                    .unwrap();
                    assert_eq!(u32_out_buf, u32_in, "fuzz u32 trial={trial} w={w8}");
                }
                Column {
                    values: Values::Int(vals),
                    valid,
                }
            }
            // Integer: constant (IntOne).
            2 => {
                let c = rng.next().cast_signed();
                Column {
                    values: Values::Int(vec![c; len]),
                    valid,
                }
            }
            // Integer: long runs (IntRle).
            3 => {
                let mut vals = Vec::with_capacity(len);
                let mut cur = rng.next().cast_signed();
                for i in 0..len {
                    if i % 37 == 0 {
                        cur = rng.next().cast_signed();
                    }
                    vals.push(cur);
                }
                Column {
                    values: Values::Int(vals),
                    valid,
                }
            }
            // Integer: low-cardinality wide values (IntDict).
            4 => {
                let dict: [i64; 8] = std::array::from_fn(|_| rng.next().cast_signed());
                let vals = (0..len).map(|_| dict[(rng.next() as usize) % 8]).collect();
                Column {
                    values: Values::Int(vals),
                    valid,
                }
            }
            // Integer: monotonic timestamps (IntDelta).
            5 => {
                let mut cur = 1_700_000_000_000i64 + (rng.below(10_000) as i64);
                let mut vals = Vec::with_capacity(len);
                for _ in 0..len {
                    vals.push(cur);
                    cur = cur.wrapping_add(1 + (rng.below(16) as i64));
                }
                Column {
                    values: Values::Int(vals),
                    valid,
                }
            }
            // Double: 2-decimal prices with occasional non-decimal patches (DblDecimal).
            6 => {
                let vals = (0..len)
                    .map(|i| {
                        if i % 61 == 59 {
                            f64::from_bits(0x7ff8_0000_0000_0001)
                        } else {
                            ((rng.below(100_000) as f64) - 50_000.0) / 100.0
                        }
                    })
                    .collect();
                Column {
                    values: Values::Double(vals),
                    valid,
                }
            }
            // Double: specials + NaNs + runs.
            7 => {
                let pool = [
                    0.0,
                    -0.0,
                    1.0,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                    f64::NAN,
                    f64::from_bits(1),
                    f64::MAX,
                ];
                let vals = (0..len)
                    .map(|i| pool[(i / 5 + trial) % pool.len()])
                    .collect();
                Column {
                    values: Values::Double(vals),
                    valid,
                }
            }
            // String: constant (StrOne).
            8 => {
                let s = format!("const-row-{}", trial % 17);
                let mut strs = Strings::new();
                for _ in 0..len {
                    strs.push(s.as_bytes());
                }
                Column {
                    values: Values::Str(strs),
                    valid,
                }
            }
            // String: repeated runs (StrRle).
            9 => {
                let mut strs = Strings::new();
                let mut cur = format!("run-{:04}-payload", trial % 97);
                for i in 0..len {
                    if i % 29 == 0 {
                        cur = format!("run-{:04}-payload-{}", trial % 97, i / 29);
                    }
                    strs.push(cur.as_bytes());
                }
                Column {
                    values: Values::Str(strs),
                    valid,
                }
            }
            // String: low-cardinality long templates (StrDict -> StrFsst).
            10 => {
                let templates: [String; 8] = std::array::from_fn(|k| {
                    format!(
                        "https://api.amphora.dev/v2/clusters/us-east-1/shards/shard-{k:02}/trial-{}",
                        trial % 7
                    )
                });
                let mut strs = Strings::new();
                for _ in 0..len {
                    strs.push(templates[(rng.next() as usize) % templates.len()].as_bytes());
                }
                Column {
                    values: Values::Str(strs),
                    valid,
                }
            }
            // String: distinct structured URLs/JSON (StrFsst).
            11 => {
                let mut strs = Strings::new();
                for i in 0..len {
                    let s = format!(
                        "https://cdn.amphora.dev/v1/organizations/engineering/objects/item-{i:06}?format=json&seed={:08x}",
                        rng.next() as u32
                    );
                    strs.push(s.as_bytes());
                }
                Column {
                    values: Values::Str(strs),
                    valid,
                }
            }
            // String/blob: hostile NUL/0xFF + incompressible random bytes (StrRaw).
            _ => {
                let mut strs = Strings::new();
                for i in 0..len {
                    if i % 9 == 0 {
                        strs.push(&[0x00, 0xFF, 0x00, (rng.next() as u8), 0xFF]);
                    } else {
                        let slen = (rng.below(40) as usize) + 8;
                        let mut buf = [0u8; 48];
                        for b in &mut buf[..slen] {
                            *b = rng.next() as u8;
                        }
                        strs.push(&buf[..slen]);
                    }
                }
                Column {
                    values: Values::Str(strs),
                    valid,
                }
            }
        };

        for codec in CODECS {
            let enc = encode(codec, &col)
                .unwrap_or_else(|e| panic!("fuzz trial={trial} {codec:?} encode: {e}"));
            for node in &enc.tree.nodes {
                match node {
                    Node::IntOne { .. } => seen_int_one = true,
                    Node::IntRle { .. } => seen_int_rle = true,
                    Node::IntDict { .. } => seen_int_dict = true,
                    Node::IntDelta { .. } => seen_int_delta = true,
                    Node::IntPacked(_) => seen_int_packed = true,
                    Node::DblDecimal { .. } => seen_dbl_decimal = true,
                    Node::StrOne { .. } => seen_str_one = true,
                    Node::StrDict { .. } => seen_str_dict = true,
                    Node::StrFsst { .. } => seen_str_fsst = true,
                    Node::StrRaw { .. } => seen_str_raw = true,
                    _ => {}
                }
            }
            let dec = enc
                .decode()
                .unwrap_or_else(|e| panic!("fuzz trial={trial} {codec:?} decode: {e}"));
            assert!(
                col.equal_rows(&dec),
                "fuzz trial={trial} len={len} {codec:?} decoded rows differ"
            );

            // Verify FastLanes IntPacked nodes match uncompressed scan on all 7 FilterOps.
            if codec == Codec::FastLanes && trial % 4 == 0 {
                for node in &enc.tree.nodes {
                    if let Node::IntPacked(packed) = node {
                        let mut unpacked = Vec::new();
                        pack::unpack(packed, &mut unpacked).unwrap();
                        let target = unpacked.get(unpacked.len() / 2).copied().unwrap_or(0);
                        for op in [
                            FilterOp::Eq(target),
                            FilterOp::Ne(target),
                            FilterOp::Lt(target),
                            FilterOp::Le(target),
                            FilterOp::Gt(target),
                            FilterOp::Ge(target),
                            FilterOp::Between(target.saturating_sub(10), target.saturating_add(10)),
                        ] {
                            let (want_idx, _) = ref_filter(&unpacked, op);
                            filter_interleaved(packed, op, &mut idx_buf).unwrap();
                            assert_eq!(
                                idx_buf, want_idx,
                                "cascade IntPacked filter mismatch trial={trial}"
                            );
                        }
                    }
                }
            }
        }
    }

    assert!(seen_int_one, "fuzz sweep did not exercise IntOne");
    assert!(seen_int_rle, "fuzz sweep did not exercise IntRle");
    assert!(seen_int_dict, "fuzz sweep did not exercise IntDict");
    assert!(seen_int_delta, "fuzz sweep did not exercise IntDelta");
    assert!(seen_int_packed, "fuzz sweep did not exercise IntPacked");
    assert!(seen_dbl_decimal, "fuzz sweep did not exercise DblDecimal");
    assert!(seen_str_one, "fuzz sweep did not exercise StrOne");
    assert!(seen_str_dict, "fuzz sweep did not exercise StrDict");
    assert!(seen_str_fsst, "fuzz sweep did not exercise StrFsst");
    assert!(seen_str_raw, "fuzz sweep did not exercise StrRaw");
}

#[test]
fn s9_2_1_fsst_compression_ratio_and_incompressible_rejection() {
    let mut rng = Rng(0x5EED_0005);
    let n = 2048usize;

    // 1. Realistic URL column (all distinct so dictionary encoding cannot collapse them).
    let hosts = [
        "api.amphora.dev",
        "cdn.amphora.dev",
        "docs.amphora.dev",
        "metrics.amphora.dev",
    ];
    let paths = [
        "v1/clusters/us-east-1/databases",
        "v1/clusters/eu-west-1/snapshots",
        "v2/organizations/engineering/branches",
        "v2/organizations/analytics/queries",
    ];
    let urls: Vec<Vec<u8>> = (0..n)
        .map(|i| {
            format!(
                "https://{}/{}/item-{:06}?format=json&compression=fsst&page={}&token={:08x}",
                hosts[i % hosts.len()],
                paths[(i / 3) % paths.len()],
                i,
                i % 100,
                rng.next() as u32
            )
            .into_bytes()
        })
        .collect();

    // 2. Realistic JSON log column (all distinct).
    let services = [
        "storage-engine",
        "query-planner",
        "raft-consensus",
        "columnar-scan",
    ];
    let levels = ["info", "debug", "warn", "error"];
    let jsons: Vec<Vec<u8>> = (0..n)
        .map(|i| {
            format!(
                r#"{{"timestamp":"2026-12-04T12:{:02}:{:02}.{:03}Z","level":"{}","service":"{}","event":"vector_batch_decoded","rows":1024,"latency_ns":{},"request_id":"req-{:08x}"}}"#,
                (i / 60) % 60,
                i % 60,
                i % 1000,
                levels[i % levels.len()],
                services[(i / 5) % services.len()],
                100 + (rng.below(9000)),
                rng.next() as u32
            )
            .into_bytes()
        })
        .collect();

    // 3. Realistic English text column (all distinct).
    let subjects = [
        "The adaptive columnar engine",
        "The transactional storage layer",
        "The distributed consensus protocol",
        "The vectorized query executor",
    ];
    let verbs = [
        "automatically selects the optimal encoding scheme",
        "compresses structured string attributes without losing random access",
        "evaluates predicates directly over bit-packed registers",
        "preserves snapshot isolation across concurrent analytical scans",
    ];
    let english: Vec<Vec<u8>> = (0..n)
        .map(|i| {
            format!(
                "{} {} while maintaining deterministic verification across partition {} and checkpoint #{:05}.",
                subjects[i % subjects.len()],
                verbs[(i / 7) % verbs.len()],
                i % 64,
                i
            )
            .into_bytes()
        })
        .collect();

    for (name, dataset) in [("urls", &urls), ("json", &jsons), ("english", &english)] {
        let strs = make_strings(dataset.iter().map(Vec::as_slice));
        let raw_bytes = strs.bytes.len();

        // Direct FSST compression oracle: >= 2x ratio and byte-identical round-trip.
        let refs: Vec<&[u8]> = dataset.iter().map(Vec::as_slice).collect();
        let table = SymbolTable::train(&refs);
        let (comp_bytes, comp_lens) = table.compress_all(&strs).unwrap();
        let total_fsst_bytes = comp_bytes.len() + table.encoded_bytes();
        let ratio = (raw_bytes as f64) / (total_fsst_bytes as f64);
        assert!(
            ratio >= 2.0,
            "{name}: direct FSST compression ratio {ratio:.2}x < 2.0x (raw={raw_bytes}, fsst={total_fsst_bytes})"
        );
        let decompressed = table.decompress_strings(&comp_bytes, &comp_lens).unwrap();
        assert_eq!(
            decompressed, strs,
            "{name}: direct FSST round-trip mismatch"
        );

        // Full BtrBlocks and FastLanes cascade oracle: picks StrFsst, >= 2x compression, exact round-trip.
        let col = Column {
            values: Values::Str(strs),
            valid: None,
        };
        for codec in CODECS {
            let encoded = encode(codec, &col).unwrap();
            assert!(
                matches!(encoded.tree.nodes.first(), Some(Node::StrFsst { .. })),
                "{name} {codec:?}: expected StrFsst root node, got {:?}",
                encoded.tree.nodes.first()
            );
            let cascade_ratio = (raw_bytes as f64) / (encoded.bytes() as f64);
            assert!(
                cascade_ratio >= 2.0,
                "{name} {codec:?}: cascade compression ratio {cascade_ratio:.2}x < 2.0x (raw={raw_bytes}, encoded={})",
                encoded.bytes()
            );
            let decoded = encoded.decode().unwrap();
            assert!(
                col.equal_rows(&decoded),
                "{name} {codec:?}: round-trip mismatch"
            );
        }
    }

    // 4. Low-to-medium cardinality repeated long structured records cascade StrDict -> StrFsst.
    let templates: Vec<Vec<u8>> = (0..16)
        .map(|i| {
            format!(
                r#"{{"cluster":"us-east-1-prod-{:02}","endpoint":"https://api.amphora.dev/v2/organizations/engineering/deployments/{:02}","policy":"serializable-snapshot-isolation","compression":"fastlanes-btrblocks-fsst"}}"#,
                i, i
            )
            .into_bytes()
        })
        .collect();
    let dict_records: Vec<Vec<u8>> = (0..4096)
        .map(|i| templates[i % templates.len()].clone())
        .collect();
    let dict_col = Column {
        values: Values::Str(make_strings(dict_records.iter().map(Vec::as_slice))),
        valid: None,
    };
    for codec in CODECS {
        let encoded = encode(codec, &dict_col).unwrap();
        assert!(
            matches!(encoded.tree.nodes.first(), Some(Node::StrDict { .. })),
            "repeated templates {codec:?}: expected StrDict root, got {:?}",
            encoded.tree.nodes.first()
        );
        assert!(
            encoded
                .tree
                .nodes
                .iter()
                .any(|node| matches!(node, Node::StrFsst { .. })),
            "repeated templates {codec:?}: expected dictionary strings to cascade to StrFsst, got {:?}",
            encoded.tree.nodes
        );
        let decoded = encoded.decode().unwrap();
        assert!(dict_col.equal_rows(&decoded));
    }

    // 5. All-0x00 and all-0xFF binary runs compress cleanly and round-trip losslessly.
    for byte_val in [0x00u8, 0xFFu8] {
        let blobs: Vec<Vec<u8>> = (0..512).map(|i| vec![byte_val; 24 + (i % 17)]).collect();
        let col = Column {
            values: Values::Str(make_strings(blobs.iter().map(Vec::as_slice))),
            valid: None,
        };
        assert_round_trip(&col, &format!("repeated byte 0x{byte_val:02x}"));
        let refs: Vec<&[u8]> = blobs.iter().map(Vec::as_slice).collect();
        let table = SymbolTable::train(&refs);
        let strs = make_strings(refs.iter().copied());
        let (comp_bytes, comp_lens) = table.compress_all(&strs).unwrap();
        assert!(
            comp_bytes.len() * 2 <= strs.bytes.len(),
            "byte 0x{byte_val:02x} runs should compress >= 2x"
        );
        assert_eq!(
            table.decompress_strings(&comp_bytes, &comp_lens).unwrap(),
            strs
        );
    }

    // 6. Incompressible high-entropy random bytes across sizes: cascade MUST cleanly reject FSST.
    for &rand_n in &[64usize, 512, 2048, 4096] {
        let random_blobs: Vec<Vec<u8>> = (0..rand_n)
            .map(|_| (0..48).map(|_| rng.next() as u8).collect())
            .collect();
        let random_col = Column {
            values: Values::Str(make_strings(random_blobs.iter().map(Vec::as_slice))),
            valid: None,
        };
        for codec in CODECS {
            let encoded = encode(codec, &random_col).unwrap();
            assert!(
                !encoded
                    .tree
                    .nodes
                    .iter()
                    .any(|node| matches!(node, Node::StrFsst { .. })),
                "incompressible random bytes n={rand_n} {codec:?}: cascade must reject StrFsst, got {:?}",
                encoded.tree.nodes.first()
            );
            let decoded = encoded.decode().unwrap();
            assert!(random_col.equal_rows(&decoded));
        }
    }

    // 6b. Marginally compressible strings (3-byte fixed prefix + 45 random bytes, ~1.03x raw):
    // decode-speed-weighted scheme ranking MUST reject StrFsst and choose StrRaw.
    let marginal_blobs: Vec<Vec<u8>> = (0..2048)
        .map(|_| {
            let mut b = Vec::with_capacity(48);
            b.extend_from_slice(b"id:");
            for _ in 0..45 {
                b.push(rng.next() as u8);
            }
            b
        })
        .collect();
    let marginal_col = Column {
        values: Values::Str(make_strings(marginal_blobs.iter().map(Vec::as_slice))),
        valid: None,
    };
    for codec in CODECS {
        let encoded = encode(codec, &marginal_col).unwrap();
        assert!(
            matches!(encoded.tree.nodes.first(), Some(Node::StrRaw { .. })),
            "marginal strings {codec:?}: decode-speed weighting must pick StrRaw, got {:?}",
            encoded.tree.nodes.first()
        );
        let decoded = encoded.decode().unwrap();
        assert!(marginal_col.equal_rows(&decoded));
    }

    // 7. Corrupt & hostile FSST inputs must return typed errors, never panic.
    let small_table = SymbolTable::from_symbols(&[b"ab".as_slice(), b"cde".as_slice()]).unwrap();
    let mut out = Vec::new();
    assert!(matches!(
        small_table.decompress_into(&[ESCAPE_CODE], &mut out),
        Err(CodecError::Corrupt(_))
    ));
    assert!(matches!(
        small_table.decompress_into(&[2], &mut out),
        Err(CodecError::Corrupt(_))
    ));
    assert!(matches!(
        small_table.decompress_strings(&[0, 1], &[1, 5]),
        Err(CodecError::Corrupt(_))
    ));
    assert!(matches!(
        SymbolTable::from_symbols(&[b""]),
        Err(CodecError::Invalid(_))
    ));
    assert!(matches!(
        SymbolTable::from_symbols(&[&[b'x'; MAX_SYMBOL_LEN + 1]]),
        Err(CodecError::Invalid(_))
    ));
    let too_many: Vec<&[u8]> = vec![b"a"; MAX_SYMBOLS + 1];
    assert!(matches!(
        SymbolTable::from_symbols(&too_many),
        Err(CodecError::Invalid(_))
    ));
}

#[test]
fn s9_2_1_zero_alloc_steady_state_reuse() {
    let mut rng = Rng(0x5EED_0006);

    // Prepare u64 interleaved packed single-vector and multi-vector inputs.
    let dists_1k: Vec<u64> = (0..VECTOR).map(|_| rng.next() & 0x3FFF).collect();
    let packed_1k = pack::pack(Layout::Interleaved, 50_000, &dists_1k).unwrap();
    let dists_4k: Vec<u64> = (0..4096).map(|_| rng.next() & 0x7FFF).collect();
    let packed_4k = pack::pack(Layout::Interleaved, 100_000, &dists_4k).unwrap();

    // Prepare u32 FastLanes packed vector.
    let mut u32_vals = [0u32; VECTOR];
    for slot in &mut u32_vals {
        *slot = 10_000u32.wrapping_add((rng.next() as u32) & 0x1FFF);
    }
    let mut u32_packed = vec![0u32; fastlanes_u32_words(13)];
    fastlanes_pack_u32(&u32_vals, 13, 10_000, &mut u32_packed).unwrap();

    // Reusable caller buffers (pre-allocated once outside the steady-state region).
    let mut u64_out = [0u64; VECTOR];
    let mut u32_out = [0u32; VECTOR];
    let mut idx_out = Vec::with_capacity(4096);
    let mut bitmask_out = Vec::with_capacity(64);
    let mut vec_mask_out = [0u64; 16];

    // Warm up once, then measure steady-state allocations.
    unpack_into_u64(&packed_1k, &mut u64_out).unwrap();
    fastlanes_unpack_add_u32(&u32_packed, 13, 10_000, &mut u32_out).unwrap();
    filter_interleaved(
        &packed_4k,
        FilterOp::Between(101_000, 120_000),
        &mut idx_out,
    )
    .unwrap();
    filter_interleaved_bitmask(&packed_4k, FilterOp::Gt(110_000), &mut bitmask_out).unwrap();

    let (got_n, allocs_u64) = measure_allocs(|| {
        let mut total = 0usize;
        for _ in 0..8 {
            total += unpack_into_u64(&packed_1k, &mut u64_out).unwrap();
            for v_idx in 0..4 {
                total += unpack_vector_into_u64(&packed_4k, v_idx, &mut u64_out).unwrap();
            }
        }
        total
    });
    assert_eq!(got_n, 8 * (VECTOR + 4096));
    assert_eq!(
        allocs_u64, 0,
        "unpack_into_u64 / unpack_vector_into_u64 must perform 0 heap allocs"
    );

    let (_, allocs_u32) = measure_allocs(|| {
        for _ in 0..16 {
            fastlanes_unpack_add_u32(&u32_packed, 13, 10_000, &mut u32_out).unwrap();
        }
    });
    assert_eq!(u32_out, u32_vals);
    assert_eq!(
        allocs_u32, 0,
        "fastlanes_unpack_add_u32 must perform 0 heap allocs"
    );

    let (_, allocs_filter) = measure_allocs(|| {
        let ops = [
            FilterOp::Eq(105_000),
            FilterOp::Eq(1), // O(1) early skip
            FilterOp::Ne(105_000),
            FilterOp::Lt(115_000),
            FilterOp::Le(115_000),
            FilterOp::Gt(115_000),
            FilterOp::Ge(115_000),
            FilterOp::Between(105_000, 125_000),
        ];
        for op in ops {
            filter_interleaved(&packed_4k, op, &mut idx_out).unwrap();
            filter_interleaved_bitmask(&packed_4k, op, &mut bitmask_out).unwrap();
            filter_interleaved_vector_mask(&packed_4k, 0, op, &mut vec_mask_out).unwrap();
        }
    });
    assert_eq!(
        allocs_filter, 0,
        "fused filter_interleaved / bitmask / vector_mask must perform 0 heap allocs in steady state"
    );

    // Steady-state FSST compress_into / decompress_into reuse performs 0 heap allocations.
    let samples = [
        b"https://api.amphora.dev/v1/clusters/us-east-1/items/1001".as_slice(),
        b"https://api.amphora.dev/v1/clusters/us-east-1/items/1002".as_slice(),
        b"https://api.amphora.dev/v1/clusters/eu-west-1/items/1003".as_slice(),
    ];
    let table = SymbolTable::train(&samples);
    let compressor = table.compressor();
    let mut comp_buf = Vec::with_capacity(256);
    let mut decomp_buf = Vec::with_capacity(256);
    let (_, allocs_fsst) = measure_allocs(|| {
        for _ in 0..32 {
            for &s in &samples {
                comp_buf.clear();
                compressor.compress_into(s, &mut comp_buf);
                decomp_buf.clear();
                table.decompress_into(&comp_buf, &mut decomp_buf).unwrap();
                assert_eq!(decomp_buf.as_slice(), s);
            }
        }
    });
    assert_eq!(
        allocs_fsst, 0,
        "steady-state FSST compress_into / decompress_into must perform 0 heap allocs"
    );
}
