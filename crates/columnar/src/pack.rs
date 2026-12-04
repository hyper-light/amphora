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

use std::num::NonZeroU32;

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

/// Validates a packed block's width, allocation bounds, and word count once at the boundary.
fn validate_packed(packed: &Packed) -> Result<(), CodecError> {
    if packed.width > WORD_BITS {
        return Err(CodecError::Corrupt("bit width above 64"));
    }
    let padded_len = need_values(packed)?;
    let max_alloc = usize::try_from(isize::MAX).unwrap_or(usize::MAX);
    if padded_len
        .checked_mul(std::mem::size_of::<u64>())
        .is_none_or(|bytes| bytes > max_alloc)
    {
        return Err(CodecError::Overflow);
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
    if packed.width == 0 {
        out.clear();
        out.try_reserve(packed.len)
            .map_err(|_| CodecError::Overflow)?;
        out.resize(packed.len, packed.base);
        return Ok(());
    }
    let need = need_values(packed)?;
    // Reuse existing length without a redundant full-buffer memset when the caller reuses `out`;
    // the unpack kernels below overwrite every element of `out[..need]`.
    out.try_reserve(need.saturating_sub(out.len()))
        .map_err(|_| CodecError::Overflow)?;
    out.resize(need, 0);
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
                Ok(()),
                unpack_interleaved,
                &packed.words,
                packed.base,
                out
            )?;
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
            Ok(())
        },
        unpack_interleaved_vector_slice,
        vector,
        packed.base,
        out
    )?;
    Ok(valid_in_vector)
}

/// Packs 1,024 `u32` values (each encoded as `v.wrapping_sub(base)` in `bit_width` bits) into
/// FastLanes' 32-lane transposed layout inside `out` with zero heap allocations. Returns the
/// number of `u32` words written (`bit_width * 32`). On error, `out` is left unmodified.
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
    if out.len() < need {
        return Err(CodecError::Invalid("fastlanes: output slice too small"));
    }
    // Validate every value before mutating `out` so any error leaves caller memory untouched.
    if values.iter().any(|&v| v.wrapping_sub(base) > m) {
        return Err(CodecError::Invalid(
            "fastlanes: value distance exceeds bit width",
        ));
    }
    if bit_width == 0 {
        return Ok(0);
    }
    let dst = out
        .get_mut(..need)
        .ok_or(CodecError::Invalid("fastlanes: output slice too small"))?;
    dst.fill(0);
    let (dst_rows, _) = dst.as_chunks_mut::<LANES_U32>();
    let (src_rows, _) = values.as_chunks::<LANES_U32>();
    for (r, src_row) in (0u32..32).zip(src_rows.iter()) {
        let bit = r.wrapping_mul(width_u32);
        let k = bit.wrapping_shr(5) as usize;
        let shift = bit & 31;
        let crosses = shift.wrapping_add(width_u32) > WORD_BITS_U32;
        let back = WORD_BITS_U32.wrapping_sub(shift);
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
/// caller-owned `[u32; 1024]` array (100% safe Rust, zero heap allocations, compile-time row
/// specialization for LLVM SIMD auto-vectorization across AVX2, AVX-512, and ARM NEON).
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
            Ok(())
        },
        unpack_interleaved_u32_vector_slice,
        packed,
        base,
        out
    )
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
    if packed.width == 0 {
        if op.matches(packed.base) {
            out_indices
                .try_reserve(packed.len)
                .map_err(|_| CodecError::Overflow)?;
            out_indices.extend(0u32..len_u32);
            return Ok(packed.len);
        }
        return Ok(0);
    }
    match compile_filter(packed.base, packed.width, op) {
        CompiledFilter::None => Ok(0),
        CompiledFilter::All => {
            out_indices
                .try_reserve(packed.len)
                .map_err(|_| CodecError::Overflow)?;
            out_indices.extend(0u32..len_u32);
            Ok(packed.len)
        }
        CompiledFilter::Scan {
            width,
            offset,
            span,
            invert,
        } => {
            dispatch_width_u64!(
                width.get(),
                Ok(()),
                filter_interleaved_scan,
                &packed.words,
                packed.len,
                offset,
                span,
                invert,
                out_indices
            )?;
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
    out_mask
        .try_reserve(total_words)
        .map_err(|_| CodecError::Overflow)?;
    out_mask.resize(total_words, 0);
    if packed.len == 0 {
        return Ok(0);
    }
    if packed.width == 0 {
        if op.matches(packed.base) {
            fill_all_mask(out_mask, packed.len);
            return Ok(packed.len);
        }
        return Ok(0);
    }
    match compile_filter(packed.base, packed.width, op) {
        CompiledFilter::None => Ok(0),
        CompiledFilter::All => {
            fill_all_mask(out_mask, packed.len);
            Ok(packed.len)
        }
        CompiledFilter::Scan {
            width,
            offset,
            span,
            invert,
        } => dispatch_width_u64!(
            width.get(),
            Ok(0),
            filter_interleaved_bitmask_scan,
            &packed.words,
            packed.len,
            offset,
            span,
            invert,
            out_mask
        ),
    }
}

fn fill_all_mask(out_mask: &mut [u64], len: usize) {
    out_mask.fill(u64::MAX);
    let tail_bits = len.wrapping_rem(GROUP);
    if tail_bits != 0
        && let Some(last) = out_mask.last_mut()
    {
        let keep = u32::try_from(tail_bits).unwrap_or(WORD_BITS);
        *last = mask(keep);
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
    if packed.width == 0 {
        if op.matches(packed.base) {
            out_mask.fill(u64::MAX);
            mask_tail_vector(out_mask, valid);
            return Ok(valid);
        }
        out_mask.fill(0);
        return Ok(0);
    }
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
            width,
            offset,
            span,
            invert,
        } => {
            let per_vector = usize::try_from(width.get())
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
                width.get(),
                {
                    out_mask.fill(0);
                    Ok(())
                },
                filter_interleaved_vector_slice,
                vector,
                offset,
                span,
                invert,
                out_mask
            )?;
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

/// Compile-time bit geometry for row `BASE_R + OFF_R` (`0..64`) of a 16-lane `u64` FastLanes
/// vector of bit width `W32` (`1..=64`).
struct RowU64<const W32: u32, const BASE_R: u32, const OFF_R: u32>;

impl<const W32: u32, const BASE_R: u32, const OFF_R: u32> RowU64<W32, BASE_R, OFF_R> {
    const R32: u32 = BASE_R.wrapping_add(OFF_R);
    const BIT: u32 = Self::R32.wrapping_mul(W32);
    const WORD: usize = Self::BIT.wrapping_shr(6) as usize;
    const NEXT_WORD: usize = Self::WORD.wrapping_add(1);
    const SHIFT: u32 = Self::BIT & 63;
    const CROSSES: bool = Self::SHIFT.wrapping_add(W32) > WORD_BITS;
    const BACK: u32 = WORD_BITS.wrapping_sub(Self::SHIFT);
    const MASK: u64 = mask(W32);
}

/// Compile-time bit geometry for row `R32` (`0..32`) of a 32-lane `u32` FastLanes vector of
/// bit width `W32` (`1..=32`).
struct RowU32<const W32: u32, const R32: u32>;

impl<const W32: u32, const R32: u32> RowU32<W32, R32> {
    const BIT: u32 = R32.wrapping_mul(W32);
    const WORD: usize = Self::BIT.wrapping_shr(5) as usize;
    const NEXT_WORD: usize = Self::WORD.wrapping_add(1);
    const SHIFT: u32 = Self::BIT & 31;
    const CROSSES: bool = Self::SHIFT.wrapping_add(W32) > WORD_BITS_U32;
    const BACK: u32 = WORD_BITS_U32.wrapping_sub(Self::SHIFT);
    const MASK: u32 = mask_u32(W32);
}

#[inline(always)]
fn unpack_row_u64<const S: usize, const W32: u32, const BASE_R: u32, const OFF_R: u32>(
    rows: &[[u64; LANES]; S],
    base: u64,
    dst: &mut [u64; LANES],
) {
    let shift = RowU64::<W32, BASE_R, OFF_R>::SHIFT;
    let m = RowU64::<W32, BASE_R, OFF_R>::MASK;
    if let Some(lo) = rows.get(RowU64::<W32, BASE_R, OFF_R>::WORD) {
        if RowU64::<W32, BASE_R, OFF_R>::CROSSES {
            if let Some(hi) = rows.get(RowU64::<W32, BASE_R, OFF_R>::NEXT_WORD) {
                let back = RowU64::<W32, BASE_R, OFF_R>::BACK;
                for ((o, &c), &n) in dst.iter_mut().zip(lo.iter()).zip(hi.iter()) {
                    *o = ((c.wrapping_shr(shift) | n.wrapping_shl(back)) & m).wrapping_add(base);
                }
            }
        } else {
            for (o, &c) in dst.iter_mut().zip(lo.iter()) {
                *o = (c.wrapping_shr(shift) & m).wrapping_add(base);
            }
        }
    }
}

#[inline(always)]
fn unpack_row_u32<const S: usize, const W32: u32, const R32: u32>(
    rows: &[[u32; LANES_U32]; S],
    base: u32,
    dst: &mut [u32; LANES_U32],
) {
    let shift = RowU32::<W32, R32>::SHIFT;
    let m = RowU32::<W32, R32>::MASK;
    if let Some(lo) = rows.get(RowU32::<W32, R32>::WORD) {
        if RowU32::<W32, R32>::CROSSES {
            if let Some(hi) = rows.get(RowU32::<W32, R32>::NEXT_WORD) {
                let back = RowU32::<W32, R32>::BACK;
                for ((o, &c), &n) in dst.iter_mut().zip(lo.iter()).zip(hi.iter()) {
                    *o = ((c.wrapping_shr(shift) | n.wrapping_shl(back)) & m).wrapping_add(base);
                }
            }
        } else {
            for (o, &c) in dst.iter_mut().zip(lo.iter()) {
                *o = (c.wrapping_shr(shift) & m).wrapping_add(base);
            }
        }
    }
}

macro_rules! unpack_rows_u64 {
    ($s:ident, $w32:ident, $base_r:tt, $rows:expr, $base:expr, $dst:expr; $(($r:literal, $d:ident)),+ $(,)?) => {{
        let [$($d),+] = $dst;
        $(unpack_row_u64::<$s, $w32, $base_r, $r>($rows, $base, $d);)+
    }};
}

macro_rules! unpack_rows_u32 {
    ($s:ident, $w32:ident, $rows:expr, $base:expr, $dst:expr; $(($r:literal, $d:ident)),+ $(,)?) => {{
        let [$($d),+] = $dst;
        $(unpack_row_u32::<$s, $w32, $r>($rows, $base, $d);)+
    }};
}

/// 16-row `u64` unpack chunk isolated with `#[inline(never)]` so each monomorphized basic block
/// stays bounded for LLVM's SLP vectorizer; exact vectorization still depends on target ISA and
/// optimizer configuration (the workspace release profile enables `lto = "thin"`).
#[inline(never)]
fn unpack_chunk16_u64<const S: usize, const W32: u32, const BASE_R: u32>(
    rows: &[[u64; LANES]; S],
    base: u64,
    dst_grp: &mut [[u64; LANES]; 16],
) {
    unpack_rows_u64!(
        S, W32, BASE_R, rows, base, dst_grp;
        (0, d0), (1, d1), (2, d2), (3, d3), (4, d4), (5, d5), (6, d6), (7, d7),
        (8, d8), (9, d9), (10, d10), (11, d11), (12, d12), (13, d13), (14, d14), (15, d15),
    );
}

/// Shifting-word auto-SIMD unpack for narrow divisor widths `W in {1, 2, 4}` (`u64`):
/// processes 8 rows per shift step so the loop body stays tiny for LLVM SLP/LoopVectorizer.
#[inline(always)]
fn unpack_shift8_u64<const W: usize, const W32: u32, const ROWS_PER_WORD: usize>(
    rows: &[[u64; LANES]; W],
    base: u64,
    dst_rows: &mut [[u64; LANES]; ROWS_U64],
) {
    let m = mask(W32);
    let s1 = W32;
    let s2 = W32.wrapping_mul(2);
    let s3 = W32.wrapping_mul(3);
    let s4 = W32.wrapping_mul(4);
    let s5 = W32.wrapping_mul(5);
    let s6 = W32.wrapping_mul(6);
    let s7 = W32.wrapping_mul(7);
    let step = W32.wrapping_mul(8);
    for (src, word_dst) in rows
        .iter()
        .zip(dst_rows.as_chunks_mut::<ROWS_PER_WORD>().0.iter_mut())
    {
        let mut cur = *src;
        for [d0, d1, d2, d3, d4, d5, d6, d7] in word_dst.as_chunks_mut::<8>().0.iter_mut() {
            for (o, &c) in d0.iter_mut().zip(cur.iter()) {
                *o = (c & m).wrapping_add(base);
            }
            for (o, &c) in d1.iter_mut().zip(cur.iter()) {
                *o = (c.wrapping_shr(s1) & m).wrapping_add(base);
            }
            for (o, &c) in d2.iter_mut().zip(cur.iter()) {
                *o = (c.wrapping_shr(s2) & m).wrapping_add(base);
            }
            for (o, &c) in d3.iter_mut().zip(cur.iter()) {
                *o = (c.wrapping_shr(s3) & m).wrapping_add(base);
            }
            for (o, &c) in d4.iter_mut().zip(cur.iter()) {
                *o = (c.wrapping_shr(s4) & m).wrapping_add(base);
            }
            for (o, &c) in d5.iter_mut().zip(cur.iter()) {
                *o = (c.wrapping_shr(s5) & m).wrapping_add(base);
            }
            for (o, &c) in d6.iter_mut().zip(cur.iter()) {
                *o = (c.wrapping_shr(s6) & m).wrapping_add(base);
            }
            for (o, &c) in d7.iter_mut().zip(cur.iter()) {
                *o = (c.wrapping_shr(s7) & m).wrapping_add(base);
            }
            for c in cur.iter_mut() {
                *c = c.wrapping_shr(step);
            }
        }
    }
}

/// Periodic `P = 4` rows per `S` input words (`W in {16, 48}`) for `u64`.
#[inline(always)]
fn unpack_period4_u64<const W: usize, const W32: u32, const S: usize>(
    rows: &[[u64; LANES]; W],
    base: u64,
    dst_rows: &mut [[u64; LANES]; ROWS_U64],
) {
    for (src_grp, dst_grp) in rows
        .as_chunks::<S>()
        .0
        .iter()
        .zip(dst_rows.as_chunks_mut::<4>().0.iter_mut())
    {
        unpack_rows_u64!(
            S, W32, 0, src_grp, base, dst_grp;
            (0, d0), (1, d1), (2, d2), (3, d3),
        );
    }
}

/// Periodic `P = 8` rows per `S` input words (`W in {8, 24, 40, 56}`) for `u64`.
#[inline(always)]
fn unpack_period8_u64<const W: usize, const W32: u32, const S: usize>(
    rows: &[[u64; LANES]; W],
    base: u64,
    dst_rows: &mut [[u64; LANES]; ROWS_U64],
) {
    for (src_grp, dst_grp) in rows
        .as_chunks::<S>()
        .0
        .iter()
        .zip(dst_rows.as_chunks_mut::<8>().0.iter_mut())
    {
        unpack_rows_u64!(
            S, W32, 0, src_grp, base, dst_grp;
            (0, d0), (1, d1), (2, d2), (3, d3), (4, d4), (5, d5), (6, d6), (7, d7),
        );
    }
}

/// Periodic `P = 16` rows per `S` input words (`W in {12, 20, 28, 36, 44, 52, 60}`) for `u64`.
#[inline(always)]
fn unpack_period16_u64<const W: usize, const W32: u32, const S: usize>(
    rows: &[[u64; LANES]; W],
    base: u64,
    dst_rows: &mut [[u64; LANES]; ROWS_U64],
) {
    for (src_grp, dst_grp) in rows
        .as_chunks::<S>()
        .0
        .iter()
        .zip(dst_rows.as_chunks_mut::<16>().0.iter_mut())
    {
        unpack_rows_u64!(
            S, W32, 0, src_grp, base, dst_grp;
            (0, d0), (1, d1), (2, d2), (3, d3), (4, d4), (5, d5), (6, d6), (7, d7),
            (8, d8), (9, d9), (10, d10), (11, d11), (12, d12), (13, d13), (14, d14), (15, d15),
        );
    }
}

/// Periodic `P = 32` rows per `S` input words (`W = 2k`, odd `k`, `W >= 6`) for `u64`.
#[inline(always)]
fn unpack_period32_u64<const W: usize, const W32: u32, const S: usize>(
    rows: &[[u64; LANES]; W],
    base: u64,
    dst_rows: &mut [[u64; LANES]; ROWS_U64],
) {
    for (src_grp, dst_grp) in rows
        .as_chunks::<S>()
        .0
        .iter()
        .zip(dst_rows.as_chunks_mut::<32>().0.iter_mut())
    {
        let (halves, _) = dst_grp.as_chunks_mut::<16>();
        if let [h0, h1] = halves {
            unpack_chunk16_u64::<S, W32, 0>(src_grp, base, h0);
            unpack_chunk16_u64::<S, W32, 16>(src_grp, base, h1);
        }
    }
}

/// Periodic `P = 4` rows per `S` input words (`W in {8, 24}`) for `u32`.
#[inline(always)]
fn unpack_period4_u32<const W: usize, const W32: u32, const S: usize>(
    rows: &[[u32; LANES_U32]; W],
    base: u32,
    dst_rows: &mut [[u32; LANES_U32]; ROWS_U32],
) {
    for (src_grp, dst_grp) in rows
        .as_chunks::<S>()
        .0
        .iter()
        .zip(dst_rows.as_chunks_mut::<4>().0.iter_mut())
    {
        unpack_rows_u32!(
            S, W32, src_grp, base, dst_grp;
            (0, d0), (1, d1), (2, d2), (3, d3),
        );
    }
}

/// Periodic `P = 8` rows per `S` input words (`W in {4, 12, 20, 28}`) for `u32`.
#[inline(always)]
fn unpack_period8_u32<const W: usize, const W32: u32, const S: usize>(
    rows: &[[u32; LANES_U32]; W],
    base: u32,
    dst_rows: &mut [[u32; LANES_U32]; ROWS_U32],
) {
    for (src_grp, dst_grp) in rows
        .as_chunks::<S>()
        .0
        .iter()
        .zip(dst_rows.as_chunks_mut::<8>().0.iter_mut())
    {
        unpack_rows_u32!(
            S, W32, src_grp, base, dst_grp;
            (0, d0), (1, d1), (2, d2), (3, d3), (4, d4), (5, d5), (6, d6), (7, d7),
        );
    }
}

/// Periodic `P = 16` rows per `S` input words (`W = 2k`, odd `k`, `W >= 2`) for `u32`.
#[inline(always)]
fn unpack_period16_u32<const W: usize, const W32: u32, const S: usize>(
    rows: &[[u32; LANES_U32]; W],
    base: u32,
    dst_rows: &mut [[u32; LANES_U32]; ROWS_U32],
) {
    for (src_grp, dst_grp) in rows
        .as_chunks::<S>()
        .0
        .iter()
        .zip(dst_rows.as_chunks_mut::<16>().0.iter_mut())
    {
        unpack_rows_u32!(
            S, W32, src_grp, base, dst_grp;
            (0, d0), (1, d1), (2, d2), (3, d3), (4, d4), (5, d5), (6, d6), (7, d7),
            (8, d8), (9, d9), (10, d10), (11, d11), (12, d12), (13, d13), (14, d14), (15, d15),
        );
    }
}

/// FastLanes 64-bit multi-vector unpack delegating every vector to the shared
/// [`unpack_interleaved_vector`] auto-SIMD kernel with zero fallible inner-loop slicing.
fn unpack_interleaved<const W: usize, const W32: u32>(
    words: &[u64],
    base: u64,
    out: &mut [u64],
) -> Result<(), CodecError> {
    let (lane_rows, lane_rem) = words.as_chunks::<LANES>();
    let (vectors, vec_rem) = lane_rows.as_chunks::<W>();
    let (out_lane_rows, out_lane_rem) = out.as_chunks_mut::<LANES>();
    let (out_vectors, out_vec_rem) = out_lane_rows.as_chunks_mut::<ROWS_U64>();
    if !lane_rem.is_empty()
        || !vec_rem.is_empty()
        || !out_lane_rem.is_empty()
        || !out_vec_rem.is_empty()
        || vectors.len() != out_vectors.len()
    {
        return Err(CodecError::Corrupt(
            "fastlanes: interleaved buffers are not whole vectors",
        ));
    }
    for (vector, dst) in vectors.iter().zip(out_vectors.iter_mut()) {
        unpack_interleaved_vector::<W, W32>(vector, base, dst);
    }
    Ok(())
}

/// Boundary adapter converting a validated single-vector slice into exact fixed-size arrays
/// before entering [`unpack_interleaved_vector`].
#[inline(always)]
fn unpack_interleaved_vector_slice<const W: usize, const W32: u32>(
    vector: &[u64],
    base: u64,
    dst: &mut [u64; VECTOR],
) -> Result<(), CodecError> {
    let (rows_slice, rows_rem) = vector.as_chunks::<LANES>();
    if !rows_rem.is_empty() {
        return Err(CodecError::Corrupt(
            "fastlanes: vector words not aligned to 16 lanes",
        ));
    }
    let rows = <&[[u64; LANES]; W]>::try_from(rows_slice)
        .map_err(|_| CodecError::Corrupt("fastlanes: vector word count mismatch"))?;
    let (dst_rows_slice, dst_rem) = dst.as_chunks_mut::<LANES>();
    if !dst_rem.is_empty() {
        return Err(CodecError::Corrupt(
            "fastlanes: output array not aligned to 16 lanes",
        ));
    }
    let dst_rows = <&mut [[u64; LANES]; ROWS_U64]>::try_from(dst_rows_slice)
        .map_err(|_| CodecError::Corrupt("fastlanes: output row count mismatch"))?;
    unpack_interleaved_vector::<W, W32>(rows, base, dst_rows);
    Ok(())
}

/// Single 1,024-value 16-lane `u64` FastLanes unpack kernel over compile-time fixed-size arrays
/// (`&[[u64; 16]; W]` -> `&mut [[u64; 16]; 64]`). Every row's word offset, shift, and crossing
/// predicate is a compile-time constant outside the 16-lane loop, and periodic widths loop over
/// their minimal period `64 / gcd(W, 64)` so LLVM emits compact vector ALU instructions
/// (ARM64 NEON / x86_64 SSE2+AVX2) in 100% safe Rust.
#[inline(never)]
fn unpack_interleaved_vector<const W: usize, const W32: u32>(
    rows: &[[u64; LANES]; W],
    base: u64,
    dst_rows: &mut [[u64; LANES]; ROWS_U64],
) {
    match W {
        64 => {
            for (dst, src) in dst_rows.iter_mut().zip(rows.iter()) {
                for (o, &c) in dst.iter_mut().zip(src.iter()) {
                    *o = c.wrapping_add(base);
                }
            }
        }
        32 => {
            for (src, [d0, d1]) in rows.iter().zip(dst_rows.as_chunks_mut::<2>().0.iter_mut()) {
                for (o, &c) in d0.iter_mut().zip(src.iter()) {
                    *o = (c & 0xffff_ffff).wrapping_add(base);
                }
                for (o, &c) in d1.iter_mut().zip(src.iter()) {
                    *o = c.wrapping_shr(32).wrapping_add(base);
                }
            }
        }
        1 => unpack_shift8_u64::<W, W32, 64>(rows, base, dst_rows),
        2 => unpack_shift8_u64::<W, W32, 32>(rows, base, dst_rows),
        4 => unpack_shift8_u64::<W, W32, 16>(rows, base, dst_rows),
        16 => unpack_period4_u64::<W, W32, 1>(rows, base, dst_rows),
        48 => unpack_period4_u64::<W, W32, 3>(rows, base, dst_rows),
        8 => unpack_period8_u64::<W, W32, 1>(rows, base, dst_rows),
        24 => unpack_period8_u64::<W, W32, 3>(rows, base, dst_rows),
        40 => unpack_period8_u64::<W, W32, 5>(rows, base, dst_rows),
        56 => unpack_period8_u64::<W, W32, 7>(rows, base, dst_rows),
        12 => unpack_period16_u64::<W, W32, 3>(rows, base, dst_rows),
        20 => unpack_period16_u64::<W, W32, 5>(rows, base, dst_rows),
        28 => unpack_period16_u64::<W, W32, 7>(rows, base, dst_rows),
        36 => unpack_period16_u64::<W, W32, 9>(rows, base, dst_rows),
        44 => unpack_period16_u64::<W, W32, 11>(rows, base, dst_rows),
        52 => unpack_period16_u64::<W, W32, 13>(rows, base, dst_rows),
        60 => unpack_period16_u64::<W, W32, 15>(rows, base, dst_rows),
        6 => unpack_period32_u64::<W, W32, 3>(rows, base, dst_rows),
        10 => unpack_period32_u64::<W, W32, 5>(rows, base, dst_rows),
        14 => unpack_period32_u64::<W, W32, 7>(rows, base, dst_rows),
        18 => unpack_period32_u64::<W, W32, 9>(rows, base, dst_rows),
        22 => unpack_period32_u64::<W, W32, 11>(rows, base, dst_rows),
        26 => unpack_period32_u64::<W, W32, 13>(rows, base, dst_rows),
        30 => unpack_period32_u64::<W, W32, 15>(rows, base, dst_rows),
        34 => unpack_period32_u64::<W, W32, 17>(rows, base, dst_rows),
        38 => unpack_period32_u64::<W, W32, 19>(rows, base, dst_rows),
        42 => unpack_period32_u64::<W, W32, 21>(rows, base, dst_rows),
        46 => unpack_period32_u64::<W, W32, 23>(rows, base, dst_rows),
        50 => unpack_period32_u64::<W, W32, 25>(rows, base, dst_rows),
        54 => unpack_period32_u64::<W, W32, 27>(rows, base, dst_rows),
        58 => unpack_period32_u64::<W, W32, 29>(rows, base, dst_rows),
        62 => unpack_period32_u64::<W, W32, 31>(rows, base, dst_rows),
        _ => {
            let (quarters, _) = dst_rows.as_chunks_mut::<16>();
            if let [q0, q1, q2, q3] = quarters {
                unpack_chunk16_u64::<W, W32, 0>(rows, base, q0);
                unpack_chunk16_u64::<W, W32, 16>(rows, base, q1);
                unpack_chunk16_u64::<W, W32, 32>(rows, base, q2);
                unpack_chunk16_u64::<W, W32, 48>(rows, base, q3);
            }
        }
    }
}

/// Boundary adapter converting a validated single-vector `u32` slice into exact fixed-size arrays
/// before entering [`unpack_interleaved_u32_vector`].
#[inline(always)]
fn unpack_interleaved_u32_vector_slice<const W: usize, const W32: u32>(
    vector: &[u32],
    base: u32,
    dst: &mut [u32; VECTOR],
) -> Result<(), CodecError> {
    let (rows_slice, rows_rem) = vector.as_chunks::<LANES_U32>();
    if !rows_rem.is_empty() {
        return Err(CodecError::Corrupt(
            "fastlanes: u32 vector words not aligned to 32 lanes",
        ));
    }
    let rows = <&[[u32; LANES_U32]; W]>::try_from(rows_slice)
        .map_err(|_| CodecError::Corrupt("fastlanes: u32 vector word count mismatch"))?;
    let (dst_rows_slice, dst_rem) = dst.as_chunks_mut::<LANES_U32>();
    if !dst_rem.is_empty() {
        return Err(CodecError::Corrupt(
            "fastlanes: u32 output array not aligned to 32 lanes",
        ));
    }
    let dst_rows = <&mut [[u32; LANES_U32]; ROWS_U32]>::try_from(dst_rows_slice)
        .map_err(|_| CodecError::Corrupt("fastlanes: u32 output row count mismatch"))?;
    unpack_interleaved_u32_vector::<W, W32>(rows, base, dst_rows);
    Ok(())
}

/// Single 1,024-value 32-lane `u32` FastLanes unpack+add kernel over compile-time fixed-size
/// arrays (`&[[u32; 32]; W]` -> `&mut [[u32; 32]; 32]`). Every row's word offset, shift, and
/// crossing predicate is a compile-time constant outside the 32-lane loop, and periodic widths
/// loop over their minimal period `32 / gcd(W, 32)` so LLVM emits pure vector ALU instructions
/// (ARM64 NEON / x86_64 SSE2+AVX2) in 100% safe Rust.
#[inline(never)]
fn unpack_interleaved_u32_vector<const W: usize, const W32: u32>(
    rows: &[[u32; LANES_U32]; W],
    base: u32,
    dst_rows: &mut [[u32; LANES_U32]; ROWS_U32],
) {
    match W {
        32 => {
            for (dst, src) in dst_rows.iter_mut().zip(rows.iter()) {
                for (o, &c) in dst.iter_mut().zip(src.iter()) {
                    *o = c.wrapping_add(base);
                }
            }
        }
        16 => {
            for (src, [d0, d1]) in rows.iter().zip(dst_rows.as_chunks_mut::<2>().0.iter_mut()) {
                for (o, &c) in d0.iter_mut().zip(src.iter()) {
                    *o = (c & 0xffff).wrapping_add(base);
                }
                for (o, &c) in d1.iter_mut().zip(src.iter()) {
                    *o = c.wrapping_shr(16).wrapping_add(base);
                }
            }
        }
        1 => {
            if let Some(first) = rows.first() {
                let mut cur = *first;
                for [d0, d1, d2, d3, d4, d5, d6, d7] in dst_rows.as_chunks_mut::<8>().0.iter_mut() {
                    for (o, &c) in d0.iter_mut().zip(cur.iter()) {
                        *o = (c & 1).wrapping_add(base);
                    }
                    for (o, &c) in d1.iter_mut().zip(cur.iter()) {
                        *o = (c.wrapping_shr(1) & 1).wrapping_add(base);
                    }
                    for (o, &c) in d2.iter_mut().zip(cur.iter()) {
                        *o = (c.wrapping_shr(2) & 1).wrapping_add(base);
                    }
                    for (o, &c) in d3.iter_mut().zip(cur.iter()) {
                        *o = (c.wrapping_shr(3) & 1).wrapping_add(base);
                    }
                    for (o, &c) in d4.iter_mut().zip(cur.iter()) {
                        *o = (c.wrapping_shr(4) & 1).wrapping_add(base);
                    }
                    for (o, &c) in d5.iter_mut().zip(cur.iter()) {
                        *o = (c.wrapping_shr(5) & 1).wrapping_add(base);
                    }
                    for (o, &c) in d6.iter_mut().zip(cur.iter()) {
                        *o = (c.wrapping_shr(6) & 1).wrapping_add(base);
                    }
                    for (o, &c) in d7.iter_mut().zip(cur.iter()) {
                        *o = (c.wrapping_shr(7) & 1).wrapping_add(base);
                    }
                    for c in cur.iter_mut() {
                        *c = c.wrapping_shr(8);
                    }
                }
            }
        }
        8 => unpack_period4_u32::<W, W32, 1>(rows, base, dst_rows),
        24 => unpack_period4_u32::<W, W32, 3>(rows, base, dst_rows),
        4 => unpack_period8_u32::<W, W32, 1>(rows, base, dst_rows),
        12 => unpack_period8_u32::<W, W32, 3>(rows, base, dst_rows),
        20 => unpack_period8_u32::<W, W32, 5>(rows, base, dst_rows),
        28 => unpack_period8_u32::<W, W32, 7>(rows, base, dst_rows),
        2 => unpack_period16_u32::<W, W32, 1>(rows, base, dst_rows),
        6 => unpack_period16_u32::<W, W32, 3>(rows, base, dst_rows),
        10 => unpack_period16_u32::<W, W32, 5>(rows, base, dst_rows),
        14 => unpack_period16_u32::<W, W32, 7>(rows, base, dst_rows),
        18 => unpack_period16_u32::<W, W32, 9>(rows, base, dst_rows),
        22 => unpack_period16_u32::<W, W32, 11>(rows, base, dst_rows),
        26 => unpack_period16_u32::<W, W32, 13>(rows, base, dst_rows),
        30 => unpack_period16_u32::<W, W32, 15>(rows, base, dst_rows),
        _ => {
            unpack_rows_u32!(
                W, W32, rows, base, dst_rows;
                (0, d0), (1, d1), (2, d2), (3, d3), (4, d4), (5, d5), (6, d6), (7, d7),
                (8, d8), (9, d9), (10, d10), (11, d11), (12, d12), (13, d13), (14, d14), (15, d15),
                (16, d16), (17, d17), (18, d18), (19, d19), (20, d20), (21, d21), (22, d22), (23, d23),
                (24, d24), (25, d25), (26, d26), (27, d27), (28, d28), (29, d29), (30, d30), (31, d31),
            );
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
        width: NonZeroU32,
        offset: u64,
        span: u64,
        invert: bool,
    },
}

fn compile_filter(base: u64, width: u32, op: FilterOp) -> CompiledFilter {
    let Some(width_nz) = NonZeroU32::new(width) else {
        return if op.matches(base) {
            CompiledFilter::All
        } else {
            CompiledFilter::None
        };
    };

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
        width: width_nz,
        offset: lo.wrapping_sub(base),
        span: hi.wrapping_sub(lo),
        invert,
    }
}

fn filter_interleaved_scan<const W: usize, const W32: u32>(
    words: &[u64],
    len: usize,
    offset: u64,
    span: u64,
    invert: bool,
    out_indices: &mut Vec<u32>,
) -> Result<(), CodecError> {
    let (lane_rows, lane_rem) = words.as_chunks::<LANES>();
    let (vectors, vec_rem) = lane_rows.as_chunks::<W>();
    if !lane_rem.is_empty() || !vec_rem.is_empty() || vectors.len() != len.div_ceil(VECTOR) {
        return Err(CodecError::Corrupt(
            "fastlanes: filter buffer is not aligned to whole vectors",
        ));
    }
    let mut shifted = [[0u64; LANES]; ROWS_U64];
    let mut vec_mask = [0u64; VECTOR_MASK_WORDS];
    let mut base_row = 0u32;
    let mut remaining = len;
    let neg_offset = offset.wrapping_neg();
    for vector in vectors {
        let valid = remaining.min(VECTOR);
        unpack_interleaved_vector::<W, W32>(vector, neg_offset, &mut shifted);
        compare_pack_vector_u64(&shifted, span, invert, &mut vec_mask);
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
    Ok(())
}

fn filter_interleaved_bitmask_scan<const W: usize, const W32: u32>(
    words: &[u64],
    len: usize,
    offset: u64,
    span: u64,
    invert: bool,
    out_mask: &mut [u64],
) -> Result<usize, CodecError> {
    let (lane_rows, lane_rem) = words.as_chunks::<LANES>();
    let (vectors, vec_rem) = lane_rows.as_chunks::<W>();
    if !lane_rem.is_empty() || !vec_rem.is_empty() || vectors.len() != len.div_ceil(VECTOR) {
        return Err(CodecError::Corrupt(
            "fastlanes: bitmask filter buffer is not aligned to whole vectors",
        ));
    }
    let mut shifted = [[0u64; LANES]; ROWS_U64];
    let mut vec_mask = [0u64; VECTOR_MASK_WORDS];
    let mut matched = 0usize;
    let mut remaining = len;
    let neg_offset = offset.wrapping_neg();
    for (vector, dst_words) in vectors.iter().zip(out_mask.chunks_mut(VECTOR_MASK_WORDS)) {
        let valid = remaining.min(VECTOR);
        unpack_interleaved_vector::<W, W32>(vector, neg_offset, &mut shifted);
        compare_pack_vector_u64(&shifted, span, invert, &mut vec_mask);
        mask_tail_vector(&mut vec_mask, valid);
        for (dst, &src) in dst_words.iter_mut().zip(vec_mask.iter()) {
            *dst = src;
            matched = matched.saturating_add(src.count_ones() as usize);
        }
        remaining = remaining.saturating_sub(valid);
    }
    Ok(matched)
}

#[inline(always)]
fn filter_interleaved_vector_slice<const W: usize, const W32: u32>(
    vector: &[u64],
    offset: u64,
    span: u64,
    invert: bool,
    out_mask: &mut [u64; VECTOR_MASK_WORDS],
) -> Result<(), CodecError> {
    let (rows_slice, rows_rem) = vector.as_chunks::<LANES>();
    if !rows_rem.is_empty() {
        return Err(CodecError::Corrupt(
            "fastlanes: filter vector words not aligned to 16 lanes",
        ));
    }
    let rows = <&[[u64; LANES]; W]>::try_from(rows_slice)
        .map_err(|_| CodecError::Corrupt("fastlanes: filter vector word count mismatch"))?;
    let mut shifted = [[0u64; LANES]; ROWS_U64];
    unpack_interleaved_vector::<W, W32>(rows, offset.wrapping_neg(), &mut shifted);
    compare_pack_vector_u64(&shifted, span, invert, out_mask);
    Ok(())
}

/// 16-lane bit weights `1 << lane` packed into a `u16` per row.
const LANE_WEIGHTS_U16: [u16; LANES] = [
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

/// Auto-vectorized 1,024-value unsigned range compare (`v <= span`) and bitmask packer over an
/// L1d-resident `[[u64; 16]; 64]` vector: emits NEON `cmhs.2d`+`uzp1`+`shl`/`addv`, x86_64 SSE2
/// `pcmpgtd`+`pcmpeqd`+`pmovmskb`, and AVX2 `vpcmpgtq`+`vpmovmskb` in 100% safe Rust.
#[inline(never)]
fn compare_pack_vector_u64(
    shifted: &[[u64; LANES]; ROWS_U64],
    span: u64,
    invert: bool,
    out_mask: &mut [u64; VECTOR_MASK_WORDS],
) {
    let pack_row = |row: &[u64; LANES]| -> u64 {
        let mut bits = [0u16; LANES];
        for ((dst, &v), &w) in bits.iter_mut().zip(row.iter()).zip(LANE_WEIGHTS_U16.iter()) {
            *dst = if v <= span { w } else { 0 };
        }
        let mut acc = 0u16;
        for &b in &bits {
            acc |= b;
        }
        u64::from(acc)
    };
    let (quads, _) = shifted.as_chunks::<4>();
    for ([r0, r1, r2, r3], dst_m) in quads.iter().zip(out_mask.iter_mut()) {
        let word = pack_row(r0)
            | pack_row(r1).wrapping_shl(16)
            | pack_row(r2).wrapping_shl(32)
            | pack_row(r3).wrapping_shl(48);
        *dst_m = if invert { !word } else { word };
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
