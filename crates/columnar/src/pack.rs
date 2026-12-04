//! Frame of reference and bit-packing, in the two layouts compared (CS.3).
//!
//! Each value is stored as its distance from the column's least value (the frame of reference),
//! in as many bits as the largest distance needs. The layouts differ in where a value's bits go:
//!
//! - [`Layout::Horizontal`]: value `i` at bit `i * width` of one stream of words, as the scalar
//!   bit-packing BtrBlocks' cascade ends in. A group of 64 values fills exactly `width` words.
//! - [`Layout::Interleaved`]: FastLanes' layout [c89]: vectors of 1,024 values, each spread over
//!   16 lanes of 64 bits (or 32 lanes of 32 bits for [`fastlanes_unpack_add_u32`]), forming one
//!   1,024-bit virtual SIMD register. Value `i` of a vector sits in lane `i % LANES` at row
//!   `i / LANES`. Every lane performs the same shift, mask, and add/compare at each row over
//!   compile-time fixed-size array chunks (`&[u64; 16]`, `&mut [u32; 32]`), eliminating inner-loop
//!   bounds checks so LLVM auto-vectorizes across AVX2, AVX-512, and ARM NEON in 100% safe Rust
//!   [c90].
//!
//! Decoders and fused compressed filters are monomorphized per width (0 to 64 / 0 to 32), so every
//! shift and word offset is a constant after unrolling. The 64, 32, 16 and 1,024 are format values:
//! the word widths, the lanes of a 1,024-bit register, and FastLanes' vector size [c89].

use crate::CodecError;

/// Bits in a `u64` word: a format value.
const WORD_BITS: u32 = 64;
/// Bits in a `u32` word: a format value.
const WORD_BITS_U32: u32 = 32;
/// Values in a horizontal group: `width` words hold exactly 64 values of `width` bits.
pub const GROUP: usize = 64;
/// Lanes of FastLanes' 1,024-bit register over 64-bit words [c89].
pub const LANES: usize = 16;
/// Rows per 1,024-value 64-bit FastLanes vector (`64 * 16 = 1,024`).
const ROWS_U64: usize = VECTOR / LANES;
/// Lanes of FastLanes' 1,024-bit register over 32-bit words [c89].
pub const LANES_U32: usize = 32;
/// Rows per 1,024-value 32-bit FastLanes vector (`32 * 32 = 1,024`).
const ROWS_U32: usize = VECTOR / LANES_U32;
/// Values in a FastLanes vector [c89].
pub const VECTOR: usize = 1024;
const VECTOR_U32: u32 = 1024;
/// `u64` bitmask words covering one 1,024-value FastLanes vector (`1024 / 64 = 16`).
const VECTOR_MASK_WORDS: usize = VECTOR / GROUP;

/// Where a packed value's bits go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    Horizontal,
    Interleaved,
}

/// Values packed by frame of reference: `base` plus `width` bits each, padded to whole groups or
/// vectors with zeros.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Packed {
    pub layout: Layout,
    pub width: u32,
    pub base: u64,
    pub len: usize,
    pub words: Vec<u64>,
}

/// Predicate evaluated directly over bit-packed FastLanes `u64` vectors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterOp {
    Eq(u64),
    Ne(u64),
    Lt(u64),
    Le(u64),
    Gt(u64),
    Ge(u64),
    Between(u64, u64),
}

impl FilterOp {
    /// Evaluates this predicate on a single unpacked `u64` value.
    #[inline]
    pub const fn matches(self, value: u64) -> bool {
        match self {
            FilterOp::Eq(t) => value == t,
            FilterOp::Ne(t) => value != t,
            FilterOp::Lt(t) => value < t,
            FilterOp::Le(t) => value <= t,
            FilterOp::Gt(t) => value > t,
            FilterOp::Ge(t) => value >= t,
            FilterOp::Between(lo, hi) => value >= lo && value <= hi,
        }
    }
}

/// Result of O(1) range pruning against a packed vector's `[base, base + max_span]` bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RangeMatch {
    /// No value in the packed range can satisfy the predicate (O(1) whole-vector skip).
    None,
    /// Every value in the packed range satisfies the predicate (O(1) whole-vector match).
    All,
    /// Values must be checked individually via the fused unpack-and-filter kernel.
    Partial,
}

/// The bits a distance of `span` needs (`0..=64`).
pub fn width_of(span: u64) -> u32 {
    WORD_BITS.saturating_sub(span.leading_zeros())
}

/// The bits a 32-bit distance of `span` needs (`0..=32`).
pub fn width_of_u32(span: u32) -> u8 {
    let bits = WORD_BITS_U32.saturating_sub(span.leading_zeros());
    u8::try_from(bits).unwrap_or(32)
}

/// Number of packed `u32` words in one 1,024-value 32-lane FastLanes vector of `bit_width` bits.
pub const fn fastlanes_u32_words(bit_width: u8) -> usize {
    (bit_width as usize).wrapping_mul(LANES_U32)
}

/// The mask of a `u64` value `w` bits wide (`0..=64`).
const fn mask(w: u32) -> u64 {
    if w == 0 {
        0
    } else {
        u64::MAX.wrapping_shr(WORD_BITS.wrapping_sub(w))
    }
}

/// The mask of a `u32` value `w` bits wide (`0..=32`).
const fn mask_u32(w: u32) -> u32 {
    if w == 0 {
        0
    } else {
        u32::MAX.wrapping_shr(WORD_BITS_U32.wrapping_sub(w))
    }
}

/// Bits a whole number of `unit`-value blocks takes for `len` values `width` bits wide.
pub fn padded_words(layout: Layout, width: u32, len: usize) -> Result<usize, CodecError> {
    let unit = match layout {
        Layout::Horizontal => GROUP,
        Layout::Interleaved => VECTOR,
    };
    let blocks = len.div_ceil(unit);
    let w = usize::try_from(width).map_err(|_| CodecError::Overflow)?;
    // A block of `unit` values of `w` bits is `unit * w / 64` words: `w` for a group, `16 * w` for a vector.
    let per_block = match layout {
        Layout::Horizontal => Some(w),
        Layout::Interleaved => w.checked_mul(LANES),
    };
    per_block
        .and_then(|p| p.checked_mul(blocks))
        .ok_or(CodecError::Overflow)
}

/// Packs `distances` (each already a distance from `base`) in `layout`.
pub fn pack(layout: Layout, base: u64, distances: &[u64]) -> Result<Packed, CodecError> {
    let span = distances.iter().fold(0u64, |a, &v| a | v);
    let width = width_of(span);
    let mut words = vec![0u64; padded_words(layout, width, distances.len())?];
    if width > 0 {
        let w = usize::try_from(width).map_err(|_| CodecError::Overflow)?;
        for (i, &v) in distances.iter().enumerate() {
            // Where value i's bits start: its lane's word stream, and the bit within it.
            let (first_word, stride, bit) = match layout {
                Layout::Horizontal => (0usize, 1usize, i.checked_mul(w)),
                Layout::Interleaved => {
                    let vector = i.wrapping_div(VECTOR);
                    let within = i.wrapping_rem(VECTOR);
                    let lane = within.wrapping_rem(LANES);
                    let row = within.wrapping_div(LANES);
                    let start = vector
                        .checked_mul(w.checked_mul(LANES).ok_or(CodecError::Overflow)?)
                        .and_then(|s| s.checked_add(lane));
                    (
                        start.ok_or(CodecError::Overflow)?,
                        LANES,
                        row.checked_mul(w),
                    )
                }
            };
            let bit = bit.ok_or(CodecError::Overflow)?;
            put(&mut words, first_word, stride, bit, width, v)?;
        }
    }
    Ok(Packed {
        layout,
        width,
        base,
        len: distances.len(),
        words,
    })
}

/// Writes `v`'s low `width` bits at bit `bit` of the word stream `first, first + stride, ...`.
fn put(
    words: &mut [u64],
    first: usize,
    stride: usize,
    bit: usize,
    width: u32,
    v: u64,
) -> Result<(), CodecError> {
    let word_at = |k: usize| {
        k.checked_mul(stride)
            .and_then(|o| o.checked_add(first))
            .ok_or(CodecError::Overflow)
    };
    let k = bit.wrapping_div(GROUP);
    let shift = u32::try_from(bit.wrapping_rem(GROUP)).map_err(|_| CodecError::Overflow)?;
    let lo = words.get_mut(word_at(k)?).ok_or(CodecError::Overflow)?;
    *lo |= v.wrapping_shl(shift);
    if shift.checked_add(width).ok_or(CodecError::Overflow)? > WORD_BITS {
        let next = k.checked_add(1).ok_or(CodecError::Overflow)?;
        let hi = words.get_mut(word_at(next)?).ok_or(CodecError::Overflow)?;
        *hi |= v.wrapping_shr(WORD_BITS.wrapping_sub(shift));
    }
    Ok(())
}

/// Dispatches a monomorphized kernel over a list of compile-time width literals.
macro_rules! dispatch_widths {
    ($width:expr, $on_zero:expr, $err:expr, $kernel:ident $args:tt; $($w:literal)*) => {
        match $width {
            0 => $on_zero,
            $($w => $kernel::<$w, $w> $args,)*
            _ => return Err(CodecError::Corrupt($err)),
        }
    };
}

macro_rules! dispatch_width_u64 {
    ($width:expr, $on_zero:expr, $kernel:ident $(, $arg:expr)*) => {
        dispatch_widths!(
            $width, $on_zero, "bit width above 64", $kernel ($($arg),*);
            1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16
            17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32
            33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48
            49 50 51 52 53 54 55 56 57 58 59 60 61 62 63 64
        )
    };
}

macro_rules! dispatch_width_u32 {
    ($width:expr, $on_zero:expr, $kernel:ident $(, $arg:expr)*) => {
        dispatch_widths!(
            $width, $on_zero, "fastlanes: invalid bit width", $kernel ($($arg),*);
            1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16
            17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32
        )
    };
}

/// Validates a packed block's width and word count once at the boundary.
fn validate_packed(packed: &Packed) -> Result<(), CodecError> {
    if packed.width > WORD_BITS {
        return Err(CodecError::Corrupt("bit width above 64"));
    }
    let need = padded_words(packed.layout, packed.width, packed.len)?;
    if packed.words.len() != need {
        return Err(CodecError::Corrupt(
            "packed words do not match their width and length",
        ));
    }
    Ok(())
}

/// Validates that `packed` uses [`Layout::Interleaved`] and has consistent width/words.
fn validate_interleaved(packed: &Packed) -> Result<(), CodecError> {
    if packed.layout != Layout::Interleaved {
        return Err(CodecError::Invalid(
            "interleaved fastlanes operation requires Layout::Interleaved",
        ));
    }
    validate_packed(packed)
}

/// Decodes `packed` into `out` (replacing what it held), `len` values, each `base` plus its distance.
pub fn unpack(packed: &Packed, out: &mut Vec<u64>) -> Result<(), CodecError> {
    validate_packed(packed)?;
    out.clear();
    out.resize(need_values(packed)?, packed.base);
    match packed.layout {
        Layout::Horizontal => {
            dispatch_width_u64!(
                packed.width,
                {},
                unpack_horizontal,
                &packed.words,
                packed.base,
                out
            );
        }
        Layout::Interleaved => {
            dispatch_width_u64!(
                packed.width,
                {},
                unpack_interleaved,
                &packed.words,
                packed.base,
                out
            );
        }
    }
    out.truncate(packed.len);
    Ok(())
}

/// Unpacks a single-vector (`len <= 1024`) [`Layout::Interleaved`] [`Packed`] block into the
/// caller-owned fixed `[u64; 1024]` array with zero heap allocations, returning the number of
/// valid values (`packed.len`) written to `out[..n]`.
pub fn unpack_into_u64(packed: &Packed, out: &mut [u64; VECTOR]) -> Result<usize, CodecError> {
    validate_interleaved(packed)?;
    if packed.len > VECTOR {
        return Err(CodecError::Invalid(
            "packed column exceeds one 1024-value vector; use unpack_vector_into_u64",
        ));
    }
    if packed.len == 0 {
        return Ok(0);
    }
    unpack_vector_into_u64(packed, 0, out)
}

/// Unpacks the `vector_idx`-th 1,024-value vector of a [`Layout::Interleaved`] [`Packed`] column
/// into `out` with zero heap allocations, returning the valid element count (`1..=1024`) in that
/// vector.
pub fn unpack_vector_into_u64(
    packed: &Packed,
    vector_idx: usize,
    out: &mut [u64; VECTOR],
) -> Result<usize, CodecError> {
    validate_interleaved(packed)?;
    let num_vectors = packed.len.div_ceil(VECTOR);
    if vector_idx >= num_vectors {
        return Err(CodecError::Invalid("fastlanes vector index out of bounds"));
    }
    let valid_in_vector = packed
        .len
        .saturating_sub(vector_idx.saturating_mul(VECTOR))
        .min(VECTOR);
    if packed.width == 0 {
        out.fill(packed.base);
        return Ok(valid_in_vector);
    }
    let per_vector = usize::try_from(packed.width)
        .ok()
        .and_then(|w| w.checked_mul(LANES))
        .ok_or(CodecError::Overflow)?;
    let start = vector_idx
        .checked_mul(per_vector)
        .ok_or(CodecError::Overflow)?;
    let end = start.checked_add(per_vector).ok_or(CodecError::Overflow)?;
    let vector = packed
        .words
        .get(start..end)
        .ok_or(CodecError::Corrupt("fastlanes vector slice out of bounds"))?;
    dispatch_width_u64!(
        packed.width,
        {
            out.fill(packed.base);
        },
        unpack_interleaved_vector,
        vector,
        packed.base,
        out
    );
    Ok(valid_in_vector)
}

/// Packs 1,024 `u32` values (each encoded as `v.wrapping_sub(base)` in `bit_width` bits) into
/// FastLanes' 32-lane transposed layout inside `out` with zero heap allocations. Returns the
/// number of `u32` words written (`bit_width * 32`).
pub fn fastlanes_pack_u32(
    values: &[u32; VECTOR],
    bit_width: u8,
    base: u32,
    out: &mut [u32],
) -> Result<usize, CodecError> {
    if bit_width > 32 {
        return Err(CodecError::Invalid("fastlanes: invalid u32 bit width"));
    }
    let width_u32 = u32::from(bit_width);
    let m = mask_u32(width_u32);
    let need = fastlanes_u32_words(bit_width);
    let dst = out
        .get_mut(..need)
        .ok_or(CodecError::Invalid("fastlanes: output slice too small"))?;
    dst.fill(0);
    if bit_width == 0 {
        if values.iter().any(|&v| v != base) {
            return Err(CodecError::Invalid(
                "fastlanes: value distance exceeds bit width",
            ));
        }
        return Ok(0);
    }
    let (dst_rows, _) = dst.as_chunks_mut::<LANES_U32>();
    let (src_rows, _) = values.as_chunks::<LANES_U32>();
    for (r, src_row) in (0u32..32).zip(src_rows.iter()) {
        let bit = r.wrapping_mul(width_u32);
        let k = bit.wrapping_shr(5) as usize;
        let shift = bit & 31;
        let crosses = shift.wrapping_add(width_u32) > WORD_BITS_U32;
        let back = WORD_BITS_U32.wrapping_sub(shift);
        // Validate every distance in this row before mutating output rows.
        if src_row.iter().any(|&v| v.wrapping_sub(base) > m) {
            return Err(CodecError::Invalid(
                "fastlanes: value distance exceeds bit width",
            ));
        }
        if let Some(lo_row) = dst_rows.get_mut(k) {
            for (lo, &v) in lo_row.iter_mut().zip(src_row.iter()) {
                let d = v.wrapping_sub(base);
                *lo |= d.wrapping_shl(shift);
            }
        }
        if crosses && let Some(hi_row) = dst_rows.get_mut(k.wrapping_add(1)) {
            for (hi, &v) in hi_row.iter_mut().zip(src_row.iter()) {
                let d = v.wrapping_sub(base);
                *hi |= d.wrapping_shr(back);
            }
        }
    }
    Ok(need)
}

/// 1,024-value 32-lane `u32` FastLanes unpack with fused Frame-of-Reference `base` addition into a
/// caller-owned `[u32; 1024]` array (100% safe Rust, zero heap allocations, zero inner-loop bounds
/// checks; auto-vectorizes across AVX2, AVX-512, and ARM NEON).
pub fn fastlanes_unpack_add_u32(
    packed: &[u32],
    bit_width: u8,
    base: u32,
    out: &mut [u32; VECTOR],
) -> Result<(), CodecError> {
    if bit_width > 32 {
        return Err(CodecError::Corrupt("fastlanes: invalid bit width"));
    }
    let need = fastlanes_u32_words(bit_width);
    if packed.len() != need {
        return Err(CodecError::Corrupt(
            "fastlanes: packed words do not match bit width",
        ));
    }
    dispatch_width_u32!(
        bit_width,
        {
            out.fill(base);
        },
        unpack_interleaved_u32_vector,
        packed,
        base,
        out
    );
    Ok(())
}

/// O(1) range pruning for `op` against `packed`'s `[base, base + max_span]` bounds.
pub fn packed_range_match(packed: &Packed, op: FilterOp) -> Result<RangeMatch, CodecError> {
    validate_interleaved(packed)?;
    Ok(match compile_filter(packed.base, packed.width, op) {
        CompiledFilter::None => RangeMatch::None,
        CompiledFilter::All => RangeMatch::All,
        CompiledFilter::Scan { .. } => RangeMatch::Partial,
    })
}

/// Fused predicate evaluation over bit-packed FastLanes `u64` vectors, writing matching row
/// indices (`0..packed.len`) into the caller-reused `out_indices` buffer and returning the number
/// of matching rows. Performs O(1) whole-vector skip/match when bounds resolve the predicate, and
/// zero heap allocations when `out_indices` has capacity `>= matches`.
pub fn filter_interleaved(
    packed: &Packed,
    op: FilterOp,
    out_indices: &mut Vec<u32>,
) -> Result<usize, CodecError> {
    validate_interleaved(packed)?;
    let len_u32 = u32::try_from(packed.len).map_err(|_| CodecError::Overflow)?;
    out_indices.clear();
    if packed.len == 0 {
        return Ok(0);
    }
    match compile_filter(packed.base, packed.width, op) {
        CompiledFilter::None => Ok(0),
        CompiledFilter::All => {
            out_indices.extend(0u32..len_u32);
            Ok(packed.len)
        }
        CompiledFilter::Scan {
            offset,
            span,
            invert,
        } => {
            let per_vector = usize::try_from(packed.width)
                .ok()
                .and_then(|w| w.checked_mul(LANES))
                .ok_or(CodecError::Overflow)?;
            let mut vec_mask = [0u64; VECTOR_MASK_WORDS];
            let mut base_row = 0u32;
            let mut remaining = packed.len;
            for vector in packed.words.chunks_exact(per_vector) {
                let valid = remaining.min(VECTOR);
                dispatch_width_u64!(
                    packed.width,
                    {},
                    filter_interleaved_vector_kernel,
                    vector,
                    offset,
                    span,
                    invert,
                    &mut vec_mask
                );
                mask_tail_vector(&mut vec_mask, valid);
                for (w_idx, &word) in (0u32..16).zip(vec_mask.iter()) {
                    let mut bits = word;
                    let word_base = base_row.wrapping_add(w_idx.wrapping_mul(64));
                    while bits != 0 {
                        let tz = bits.trailing_zeros();
                        out_indices.push(word_base.wrapping_add(tz));
                        bits &= bits.wrapping_sub(1);
                    }
                }
                base_row = base_row.wrapping_add(VECTOR_U32);
                remaining = remaining.saturating_sub(valid);
            }
            Ok(out_indices.len())
        }
    }
}

/// Fused predicate evaluation over bit-packed FastLanes `u64` vectors, writing one bit per row
/// (bit `i % 64` of word `i / 64`, trailing bits past `packed.len` guaranteed zero) into the
/// caller-reused `out_mask` buffer. Returns the total count of matching rows. Performs zero heap
/// allocations when `out_mask` has capacity `>= packed.len.div_ceil(64)`.
pub fn filter_interleaved_bitmask(
    packed: &Packed,
    op: FilterOp,
    out_mask: &mut Vec<u64>,
) -> Result<usize, CodecError> {
    validate_interleaved(packed)?;
    let total_words = packed.len.div_ceil(GROUP);
    out_mask.clear();
    out_mask.resize(total_words, 0);
    if packed.len == 0 {
        return Ok(0);
    }
    match compile_filter(packed.base, packed.width, op) {
        CompiledFilter::None => Ok(0),
        CompiledFilter::All => {
            out_mask.fill(u64::MAX);
            let tail_bits = packed.len.wrapping_rem(GROUP);
            if tail_bits != 0
                && let Some(last) = out_mask.last_mut()
            {
                let keep = u32::try_from(tail_bits).unwrap_or(WORD_BITS);
                *last = mask(keep);
            }
            Ok(packed.len)
        }
        CompiledFilter::Scan {
            offset,
            span,
            invert,
        } => {
            let per_vector = usize::try_from(packed.width)
                .ok()
                .and_then(|w| w.checked_mul(LANES))
                .ok_or(CodecError::Overflow)?;
            let mut vec_mask = [0u64; VECTOR_MASK_WORDS];
            let mut matched = 0usize;
            let mut remaining = packed.len;
            for (vector, dst_words) in packed
                .words
                .chunks_exact(per_vector)
                .zip(out_mask.chunks_mut(VECTOR_MASK_WORDS))
            {
                let valid = remaining.min(VECTOR);
                dispatch_width_u64!(
                    packed.width,
                    {},
                    filter_interleaved_vector_kernel,
                    vector,
                    offset,
                    span,
                    invert,
                    &mut vec_mask
                );
                mask_tail_vector(&mut vec_mask, valid);
                for (dst, &src) in dst_words.iter_mut().zip(vec_mask.iter()) {
                    *dst = src;
                    matched = matched.saturating_add(src.count_ones() as usize);
                }
                remaining = remaining.saturating_sub(valid);
            }
            Ok(matched)
        }
    }
}

/// Fused predicate evaluation over a single 1,024-value FastLanes vector (`vector_idx`), writing
/// its 1,024-bit selection mask into the caller-owned stack array `out_mask` with zero heap
/// allocations. Trailing bits past the vector's valid rows are zeroed. Returns the count of
/// matching rows in this vector.
pub fn filter_interleaved_vector_mask(
    packed: &Packed,
    vector_idx: usize,
    op: FilterOp,
    out_mask: &mut [u64; VECTOR_MASK_WORDS],
) -> Result<usize, CodecError> {
    validate_interleaved(packed)?;
    let num_vectors = packed.len.div_ceil(VECTOR);
    if vector_idx >= num_vectors {
        return Err(CodecError::Invalid("fastlanes vector index out of bounds"));
    }
    let valid = packed
        .len
        .saturating_sub(vector_idx.saturating_mul(VECTOR))
        .min(VECTOR);
    match compile_filter(packed.base, packed.width, op) {
        CompiledFilter::None => {
            out_mask.fill(0);
            Ok(0)
        }
        CompiledFilter::All => {
            out_mask.fill(u64::MAX);
            mask_tail_vector(out_mask, valid);
            Ok(valid)
        }
        CompiledFilter::Scan {
            offset,
            span,
            invert,
        } => {
            let per_vector = usize::try_from(packed.width)
                .ok()
                .and_then(|w| w.checked_mul(LANES))
                .ok_or(CodecError::Overflow)?;
            let start = vector_idx
                .checked_mul(per_vector)
                .ok_or(CodecError::Overflow)?;
            let end = start.checked_add(per_vector).ok_or(CodecError::Overflow)?;
            let vector = packed
                .words
                .get(start..end)
                .ok_or(CodecError::Corrupt("fastlanes vector slice out of bounds"))?;
            dispatch_width_u64!(
                packed.width,
                {
                    out_mask.fill(0);
                },
                filter_interleaved_vector_kernel,
                vector,
                offset,
                span,
                invert,
                out_mask
            );
            mask_tail_vector(out_mask, valid);
            let count = out_mask.iter().fold(0usize, |acc, &w| {
                acc.saturating_add(w.count_ones() as usize)
            });
            Ok(count)
        }
    }
}

fn need_values(packed: &Packed) -> Result<usize, CodecError> {
    let unit = match packed.layout {
        Layout::Horizontal => GROUP,
        Layout::Interleaved => VECTOR,
    };
    packed
        .len
        .div_ceil(unit)
        .checked_mul(unit)
        .ok_or(CodecError::Overflow)
}

/// Horizontal groups of 64 values in `W` words each, written over `out` (whole groups long).
/// Value `j`'s word and shift depend on `j` and `W` alone, so the loop unrolls to constants.
fn unpack_horizontal<const W: usize, const W32: u32>(words: &[u64], base: u64, out: &mut [u64]) {
    let m = mask(W32);
    for (group_arr, dst) in words
        .as_chunks::<W>()
        .0
        .iter()
        .zip(out.as_chunks_mut::<GROUP>().0.iter_mut())
    {
        for (j, o) in (0u32..64).zip(dst.iter_mut()) {
            let bit = j.wrapping_mul(W32);
            let k = bit.wrapping_shr(6) as usize;
            let shift = bit & 63;
            let lo = group_arr.get(k).copied().unwrap_or(0).wrapping_shr(shift);
            let v = if shift.wrapping_add(W32) > WORD_BITS {
                lo | group_arr
                    .get(k.wrapping_add(1))
                    .copied()
                    .unwrap_or(0)
                    .wrapping_shl(WORD_BITS.wrapping_sub(shift))
            } else {
                lo
            };
            *o = (v & m).wrapping_add(base);
        }
    }
}

/// Single-lane bit positions within a 16-lane row mask.
const LANE_BITS: [u64; LANES] = [
    1 << 0,
    1 << 1,
    1 << 2,
    1 << 3,
    1 << 4,
    1 << 5,
    1 << 6,
    1 << 7,
    1 << 8,
    1 << 9,
    1 << 10,
    1 << 11,
    1 << 12,
    1 << 13,
    1 << 14,
    1 << 15,
];

/// FastLanes 64-bit multi-vector unpack delegating every vector to the single shared
/// [`unpack_interleaved_vector`] kernel.
fn unpack_interleaved<const W: usize, const W32: u32>(words: &[u64], base: u64, out: &mut [u64]) {
    let per_vector = W.wrapping_mul(LANES);
    for (vector, dst) in words
        .chunks_exact(per_vector)
        .zip(out.as_chunks_mut::<VECTOR>().0.iter_mut())
    {
        unpack_interleaved_vector::<W, W32>(vector, base, dst);
    }
}

/// Single 1,024-value 16-lane `u64` FastLanes unpack kernel over compile-time fixed-size array
/// chunks (`&[[u64; 16]; W]` -> `&mut [[u64; 16]; 64]`), preserving clean `noalias` fixed-array
/// slices so LLVM auto-vectorizes across AVX2, AVX-512, and ARM NEON in 100% safe Rust.
#[inline]
fn unpack_interleaved_vector<const W: usize, const W32: u32>(
    vector: &[u64],
    base: u64,
    dst: &mut [u64; VECTOR],
) {
    let m = mask(W32);
    let (rows_slice, _) = vector.as_chunks::<LANES>();
    let Ok(rows) = <&[[u64; LANES]; W]>::try_from(rows_slice) else {
        return;
    };
    let (dst_rows_slice, _) = dst.as_chunks_mut::<LANES>();
    let Ok(dst_rows) = <&mut [[u64; LANES]; ROWS_U64]>::try_from(dst_rows_slice) else {
        return;
    };
    for (r, row) in (0u32..64).zip(dst_rows.iter_mut()) {
        let bit = r.wrapping_mul(W32);
        let k = bit.wrapping_shr(6) as usize;
        let shift = bit & 63;
        let Some(lo) = rows.get(k) else {
            return;
        };
        if shift.wrapping_add(W32) <= WORD_BITS {
            for (o, &c) in row.iter_mut().zip(lo.iter()) {
                *o = (c.wrapping_shr(shift) & m).wrapping_add(base);
            }
        } else {
            let Some(hi) = rows.get(k.wrapping_add(1)) else {
                return;
            };
            let back = WORD_BITS.wrapping_sub(shift);
            for ((o, &c), &n) in row.iter_mut().zip(lo.iter()).zip(hi.iter()) {
                *o = ((c.wrapping_shr(shift) | n.wrapping_shl(back)) & m).wrapping_add(base);
            }
        }
    }
}

/// Single 1,024-value 32-lane `u32` FastLanes unpack+add kernel over compile-time fixed-size array
/// chunks (`&[[u32; 32]; W]` -> `&mut [[u32; 32]; 32]`), preserving clean `noalias` fixed-array
/// slices so LLVM auto-vectorizes across AVX2, AVX-512, and ARM NEON in 100% safe Rust.
#[inline]
fn unpack_interleaved_u32_vector<const W: usize, const W32: u32>(
    vector: &[u32],
    base: u32,
    dst: &mut [u32; VECTOR],
) {
    let m = mask_u32(W32);
    let (rows_slice, _) = vector.as_chunks::<LANES_U32>();
    let Ok(rows) = <&[[u32; LANES_U32]; W]>::try_from(rows_slice) else {
        return;
    };
    let (dst_rows_slice, _) = dst.as_chunks_mut::<LANES_U32>();
    let Ok(dst_rows) = <&mut [[u32; LANES_U32]; ROWS_U32]>::try_from(dst_rows_slice) else {
        return;
    };
    for (r, row) in (0u32..32).zip(dst_rows.iter_mut()) {
        let bit = r.wrapping_mul(W32);
        let k = bit.wrapping_shr(5) as usize;
        let shift = bit & 31;
        let Some(lo) = rows.get(k) else {
            return;
        };
        if shift.wrapping_add(W32) <= WORD_BITS_U32 {
            for (o, &c) in row.iter_mut().zip(lo.iter()) {
                *o = (c.wrapping_shr(shift) & m).wrapping_add(base);
            }
        } else {
            let Some(hi) = rows.get(k.wrapping_add(1)) else {
                return;
            };
            let back = WORD_BITS_U32.wrapping_sub(shift);
            for ((o, &c), &n) in row.iter_mut().zip(lo.iter()).zip(hi.iter()) {
                *o = ((c.wrapping_shr(shift) | n.wrapping_shl(back)) & m).wrapping_add(base);
            }
        }
    }
}

/// Exact modular range plan for evaluating a [`FilterOp`] over `base.wrapping_add(d)` where
/// `0 <= d <= mask(width)`.
///
/// For any non-empty closed interval `[lo, hi]` (with `lo <= hi`) and any `u64` value
/// `v = base.wrapping_add(d)`:
///   `lo <= v && v <= hi`  <=>  `v.wrapping_sub(lo) <= hi.wrapping_sub(lo)`
///                         <=>  `d.wrapping_sub(lo.wrapping_sub(base)) <= hi.wrapping_sub(lo)`.
/// This identity holds identically whether or not `base + mask(width)` wraps around `u64::MAX`.
#[derive(Clone, Copy)]
enum CompiledFilter {
    None,
    All,
    Scan {
        offset: u64,
        span: u64,
        invert: bool,
    },
}

fn compile_filter(base: u64, width: u32, op: FilterOp) -> CompiledFilter {
    let (lo, hi, invert) = match op {
        FilterOp::Eq(t) => (t, t, false),
        FilterOp::Ne(t) => (t, t, true),
        FilterOp::Lt(0) => return CompiledFilter::None,
        FilterOp::Lt(t) => (0, t.wrapping_sub(1), false),
        FilterOp::Le(t) => (0, t, false),
        FilterOp::Gt(u64::MAX) => return CompiledFilter::None,
        FilterOp::Gt(t) => (t.wrapping_add(1), u64::MAX, false),
        FilterOp::Ge(t) => (t, u64::MAX, false),
        FilterOp::Between(lo, hi) => {
            if lo > hi {
                return CompiledFilter::None;
            }
            (lo, hi, false)
        }
    };

    let max_span = mask(width);
    if let Some(hi_bound) = base.checked_add(max_span) {
        // Non-wrapping reachable set S = [base, hi_bound].
        if hi < base || lo > hi_bound {
            return if invert {
                CompiledFilter::All
            } else {
                CompiledFilter::None
            };
        }
        if lo <= base && hi_bound <= hi {
            return if invert {
                CompiledFilter::None
            } else {
                CompiledFilter::All
            };
        }
    } else {
        // Wrapping reachable set S = [0, wrap_hi] U [base, u64::MAX], gap G = (wrap_hi, base).
        let wrap_hi = base.wrapping_add(max_span);
        if lo > wrap_hi && hi < base {
            return if invert {
                CompiledFilter::All
            } else {
                CompiledFilter::None
            };
        }
        if lo == 0 && hi == u64::MAX {
            return if invert {
                CompiledFilter::None
            } else {
                CompiledFilter::All
            };
        }
    }

    CompiledFilter::Scan {
        offset: lo.wrapping_sub(base),
        span: hi.wrapping_sub(lo),
        invert,
    }
}

/// Evaluates `d.wrapping_sub(offset) <= span` (optionally inverted for `Ne`) inline inside the
/// monomorphized FastLanes unpack loop, producing a 1,024-bit selection mask (`[u64; 16]`) with
/// zero intermediate buffer and full SIMD auto-vectorization.
#[inline]
fn filter_interleaved_vector_kernel<const W: usize, const W32: u32>(
    vector: &[u64],
    offset: u64,
    span: u64,
    invert: bool,
    out_mask: &mut [u64; VECTOR_MASK_WORDS],
) {
    let m = mask(W32);
    let (rows_slice, _) = vector.as_chunks::<LANES>();
    let Ok(rows) = <&[[u64; LANES]; W]>::try_from(rows_slice) else {
        out_mask.fill(0);
        return;
    };
    for (w_idx, mask_word) in (0u32..16).zip(out_mask.iter_mut()) {
        let mut word = 0u64;
        for sub in 0u32..4 {
            let r = w_idx.wrapping_mul(4).wrapping_add(sub);
            let bit = r.wrapping_mul(W32);
            let k = bit.wrapping_shr(6) as usize;
            let shift = bit & 63;
            let Some(lo) = rows.get(k) else {
                out_mask.fill(0);
                return;
            };
            let mut m16 = 0u64;
            if shift.wrapping_add(W32) <= WORD_BITS {
                for (&c, &lane_bit) in lo.iter().zip(LANE_BITS.iter()) {
                    let d = c.wrapping_shr(shift) & m;
                    let hit = u64::from(d.wrapping_sub(offset) <= span);
                    m16 |= hit.wrapping_neg() & lane_bit;
                }
            } else {
                let Some(hi) = rows.get(k.wrapping_add(1)) else {
                    out_mask.fill(0);
                    return;
                };
                let back = WORD_BITS.wrapping_sub(shift);
                for ((&c, &n), &lane_bit) in lo.iter().zip(hi.iter()).zip(LANE_BITS.iter()) {
                    let d = (c.wrapping_shr(shift) | n.wrapping_shl(back)) & m;
                    let hit = u64::from(d.wrapping_sub(offset) <= span);
                    m16 |= hit.wrapping_neg() & lane_bit;
                }
            }
            word |= m16.wrapping_shl(sub.wrapping_mul(16));
        }
        *mask_word = if invert { !word } else { word };
    }
}

/// Clears selection bits at or past `valid_in_vector` within a 1,024-bit vector mask.
#[inline]
fn mask_tail_vector(out_mask: &mut [u64; VECTOR_MASK_WORDS], valid_in_vector: usize) {
    if valid_in_vector >= VECTOR {
        return;
    }
    for (w_idx, word) in out_mask.iter_mut().enumerate() {
        let start_bit = w_idx.wrapping_mul(GROUP);
        if start_bit >= valid_in_vector {
            *word = 0;
        } else {
            let rem = valid_in_vector.saturating_sub(start_bit);
            if rem < GROUP {
                let keep = u32::try_from(rem).unwrap_or(WORD_BITS);
                *word &= mask(keep);
            }
        }
    }
}

/// FastLanes' DELTA on its layout: within a vector, lane `l` of row `r` holds the value at
/// `16 r + l` less the one 16 before it, so each lane runs its own prefix sum and all 16 run in
/// step. Row 0's values are the vector's bases, kept apart (its deltas are zero). FastLanes'
/// transposed order, which puts neighbouring values in one lane, is not built: deltas here span 16
/// values, at most 4 bits more a value on sorted data. Returns the bases and the deltas.
pub fn delta_encode(values: &[u64]) -> (Vec<u64>, Vec<u64>) {
    let mut bases = Vec::with_capacity(values.len().div_ceil(VECTOR).saturating_mul(LANES));
    let mut deltas = Vec::with_capacity(values.len());
    for vector in values.chunks(VECTOR) {
        for (i, &v) in vector.iter().enumerate() {
            match i.checked_sub(LANES).and_then(|p| vector.get(p)) {
                Some(&prev) => deltas.push(v.wrapping_sub(prev)),
                None => {
                    bases.push(v);
                    deltas.push(0);
                }
            }
        }
    }
    (bases, deltas)
}

/// The bases [`delta_encode`] keeps for `len` values: up to 16 a vector.
pub fn delta_bases(len: usize) -> usize {
    let whole = len.wrapping_div(VECTOR).saturating_mul(LANES);
    whole.saturating_add(len.wrapping_rem(VECTOR).min(LANES))
}

/// Undoes [`delta_encode`] in place: a prefix sum down each lane of each vector, from its base.
pub fn delta_decode(values: &mut [u64], bases: &[u64]) -> Result<(), CodecError> {
    if bases.len() != delta_bases(values.len()) {
        return Err(CodecError::Corrupt("delta bases do not match the values"));
    }
    for (vector, base) in values.chunks_mut(VECTOR).zip(bases.chunks(LANES)) {
        let (rows, tail) = vector.as_chunks_mut::<LANES>();
        let mut acc = [0u64; LANES];
        for (a, &b) in acc.iter_mut().zip(base) {
            *a = b;
        }
        for row in rows.iter_mut() {
            for (a, x) in acc.iter_mut().zip(row.iter_mut()) {
                *a = a.wrapping_add(*x);
                *x = *a;
            }
        }
        for (a, x) in acc.iter_mut().zip(tail.iter_mut()) {
            *a = a.wrapping_add(*x);
            *x = *a;
        }
    }
    Ok(())
}
