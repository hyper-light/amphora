//! GF(2^8): bytes are polynomials over GF(2) of degree below 8, added by XOR and multiplied modulo
//! x^8 + x^4 + x^3 + x^2 + 1 (0x11D), the primitive polynomial of storage Reed-Solomon codes
//! (Plank, "A Tutorial on Reed-Solomon Coding for Fault-Tolerance in RAID-like Systems", 1997;
//! RFC 8681 §3.7.1). Being primitive, 2 generates every nonzero element, so a scalar product is a
//! sum of logarithms ([`EXP`], [`LOG`]).
//!
//! A scalar product by a constant reads its nibble tables ([`MulTable`]): `c·x` is
//! `c·(x & 0xF) ^ c·(x & 0xF0)`, two 16-entry lookups (Plank, Greenan and Miller, "Screaming Fast
//! Galois Field Arithmetic Using Intel SIMD Instructions", USENIX FAST 2013). Slices go 16 bytes at
//! a time by shift-and-add instead (`portable`), which the compiler vectorizes with no lookup; the
//! byte shuffle that would vectorize the tables needs an `unsafe` call site.

use crate::{ErasureError, reserved};

/// x^8 + x^4 + x^3 + x^2 + 1, its x^8 term included.
pub const POLYNOMIAL: u16 = 0x11D;

/// What x^8 reduces to: [`POLYNOMIAL`] without its x^8 term.
const REDUCTION: u8 = 0x1D;

/// Order of the multiplicative group: the nonzero elements.
const GROUP_ORDER: usize = 255;

/// Bytes in one 128-bit vector register (Arm A64 Advanced SIMD `V` registers; x86 SSE `XMM`).
pub const LANES: usize = 16;

/// `EXP[i]` is 2^i for i below 512: twice the group's order, so the sum of two logarithms indexes
/// it without a remainder.
pub const EXP: [u8; 512] = exp_table();

/// `LOG[x]` is the logarithm of `x` to the base 2; `LOG[0]` is no logarithm and nothing reads it.
pub const LOG: [u8; 256] = log_table();

/// `x · 2`.
const fn xtime(x: u8) -> u8 {
    let shifted = x.wrapping_shl(1);
    if x & 0x80 == 0 {
        shifted
    } else {
        shifted ^ REDUCTION
    }
}

const fn exp_table() -> [u8; 512] {
    let mut table = [0u8; 512];
    let mut power = 1u8;
    let mut rest: &mut [u8] = &mut table;
    while let [slot, tail @ ..] = rest {
        *slot = power;
        power = xtime(power);
        rest = tail;
    }
    table
}

/// The exponent `e` below 255 with 2^e = `x`, or 0 for `x = 0`, which has none.
const fn discrete_log(x: u8) -> u8 {
    let mut power = 1u8;
    let mut exponent = 0u8;
    while exponent < u8::MAX {
        if power == x {
            return exponent;
        }
        power = xtime(power);
        exponent = exponent.wrapping_add(1);
    }
    0
}

const fn log_table() -> [u8; 256] {
    let mut table = [0u8; 256];
    let mut value = 0u8;
    let mut rest: &mut [u8] = &mut table;
    while let [slot, tail @ ..] = rest {
        *slot = discrete_log(value);
        value = value.wrapping_add(1);
        rest = tail;
    }
    table
}

fn exp(exponent: usize) -> u8 {
    EXP.get(exponent).copied().unwrap_or(0)
}

fn log(x: u8) -> usize {
    usize::from(LOG.get(usize::from(x)).copied().unwrap_or(0))
}

/// `a · b`.
#[must_use]
pub fn mul(a: u8, b: u8) -> u8 {
    if a == 0 || b == 0 {
        return 0;
    }
    log(a).checked_add(log(b)).map_or(0, exp)
}

/// `a^-1`, or `None` for 0.
#[must_use]
pub fn inv(a: u8) -> Option<u8> {
    if a == 0 {
        return None;
    }
    GROUP_ORDER.checked_sub(log(a)).map(exp)
}

/// `a^exponent`.
#[must_use]
pub fn pow(a: u8, exponent: usize) -> u8 {
    if exponent == 0 {
        return 1;
    }
    if a == 0 {
        return 0;
    }
    log(a)
        .checked_mul(exponent % GROUP_ORDER)
        .map_or(0, |e| exp(e % GROUP_ORDER))
}

/// One coefficient as the kernels read it: its products with every low nibble and every high
/// nibble, and its bits as the vector kernel's lane masks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MulTable {
    low: [u8; LANES],
    high: [u8; LANES],
    bits: lanes::Bits,
}

impl MulTable {
    #[must_use]
    pub fn new(coefficient: u8) -> Self {
        let mut low = [0u8; LANES];
        let mut high = [0u8; LANES];
        for (nibble, (low, high)) in (0u8..).zip(low.iter_mut().zip(high.iter_mut())) {
            *low = mul(coefficient, nibble);
            *high = mul(coefficient, nibble.wrapping_shl(4));
        }
        Self {
            low,
            high,
            bits: lanes::Bits::new(coefficient),
        }
    }

    /// `coefficient · x`.
    #[must_use]
    pub fn product(&self, x: u8) -> u8 {
        let low = self.low.get(usize::from(x & 0x0F)).copied().unwrap_or(0);
        let high = self
            .high
            .get(usize::from(x.wrapping_shr(4)))
            .copied()
            .unwrap_or(0);
        low ^ high
    }
}

/// `dst ^= coefficient · src`, the coefficient given by its `table`.
pub fn mul_add_slice(dst: &mut [u8], src: &[u8], table: &MulTable) -> Result<(), ErasureError> {
    if dst.len() != src.len() {
        return Err(ErasureError::InvalidShardLength {
            expected: dst.len(),
            actual: src.len(),
        });
    }
    let (dst_blocks, dst_tail) = dst.as_chunks_mut::<LANES>();
    let (src_blocks, src_tail) = src.as_chunks::<LANES>();
    for (dst, src) in dst_blocks.iter_mut().zip(src_blocks) {
        let sum = lanes::mul_xor(lanes::load(dst), lanes::load(src), &table.bits);
        lanes::store(sum, dst);
    }
    for (dst, &src) in dst_tail.iter_mut().zip(src_tail) {
        *dst ^= table.product(src);
    }
    Ok(())
}

/// One nonzero coefficient of a row: input `input` times `table`'s coefficient.
#[derive(Clone, Copy, Debug)]
struct Term {
    input: usize,
    table: MulTable,
}

/// A matrix of coefficients mapping `inputs` slices to one output slice per row, its zero entries
/// left out.
#[derive(Clone, Debug)]
pub(crate) struct Coefficients {
    inputs: usize,
    /// The most terms in any row: the sources one combination reads at a time.
    widest: usize,
    rows: Vec<Vec<Term>>,
}

impl Coefficients {
    /// The coefficients of `rows` rows over `inputs` inputs, `entry(row, input)` each.
    pub(crate) fn from_fn(rows: usize, inputs: usize, entry: impl Fn(usize, usize) -> u8) -> Self {
        let rows = (0..rows)
            .map(|row| {
                (0..inputs)
                    .filter_map(|input| {
                        let coefficient = entry(row, input);
                        (coefficient != 0).then(|| Term {
                            input,
                            table: MulTable::new(coefficient),
                        })
                    })
                    .collect()
            })
            .collect::<Vec<Vec<Term>>>();
        let widest = rows.iter().map(Vec::len).max().unwrap_or(0);
        Self {
            inputs,
            widest,
            rows,
        }
    }
}

/// `outputs[r] = Σ_j coefficients(r, j) · inputs[j]`, all slices one length.
pub(crate) fn linear_combine<O, I>(
    outputs: &mut [O],
    inputs: &[I],
    coefficients: &Coefficients,
) -> Result<(), ErasureError>
where
    O: AsRef<[u8]> + AsMut<[u8]>,
    I: AsRef<[u8]>,
{
    if outputs.len() != coefficients.rows.len() {
        return Err(ErasureError::WrongShardCount {
            expected: coefficients.rows.len(),
            actual: outputs.len(),
        });
    }
    if inputs.len() != coefficients.inputs {
        return Err(ErasureError::WrongShardCount {
            expected: coefficients.inputs,
            actual: inputs.len(),
        });
    }
    let length = outputs
        .first()
        .map(|output| output.as_ref().len())
        .or_else(|| inputs.first().map(|input| input.as_ref().len()))
        .unwrap_or(0);
    let mismatched = outputs
        .iter()
        .map(|output| output.as_ref().len())
        .chain(inputs.iter().map(|input| input.as_ref().len()))
        .find(|&len| len != length);
    if let Some(actual) = mismatched {
        return Err(ErasureError::InvalidShardLength {
            expected: length,
            actual,
        });
    }
    let mut sources = reserved(coefficients.widest)?;
    for (output, row) in outputs.iter_mut().zip(&coefficients.rows) {
        sources.clear();
        for term in row {
            let input = inputs.get(term.input).map(AsRef::as_ref).ok_or(
                ErasureError::ShardIndexOutOfRange {
                    index: term.input,
                    shards: inputs.len(),
                },
            )?;
            let (blocks, tail) = input.as_chunks::<LANES>();
            sources.push(Source {
                blocks,
                tail,
                table: &term.table,
            });
        }
        combine_row(output.as_mut(), &sources);
    }
    Ok(())
}

/// A term's input as the kernel reads it: whole vectors, the bytes after them, and the
/// coefficient.
struct Source<'a> {
    blocks: &'a [[u8; LANES]],
    tail: &'a [u8],
    table: &'a MulTable,
}

/// One output of [`linear_combine`]: each whole vector summed over the row's sources, then each
/// byte after the last vector.
fn combine_row(output: &mut [u8], sources: &[Source<'_>]) {
    let (out_blocks, out_tail) = output.as_chunks_mut::<LANES>();
    for (index, out) in out_blocks.iter_mut().enumerate() {
        let mut sum = lanes::zero();
        for source in sources {
            if let Some(block) = source.blocks.get(index) {
                sum = lanes::mul_xor(sum, lanes::load(block), &source.table.bits);
            }
        }
        lanes::store(sum, out);
    }
    for (index, out) in out_tail.iter_mut().enumerate() {
        *out = sources.iter().fold(0, |sum, source| {
            sum ^ source
                .tail
                .get(index)
                .map_or(0, |&byte| source.table.product(byte))
        });
    }
}

use portable as lanes;

/// Sixteen bytes at a time by shift-and-add: `c·x = Σ_{bit b of c} x·2^b`, each doubling a shift
/// and a conditional XOR of the reduction, each term a mask. Every step is the same operation on
/// all 16 lanes with no lookup, so the compiler vectorizes it on every target; a byte-shuffle
/// lookup (NEON `TBL`, SSSE3 `PSHUFB`) would need an `unsafe` call site, and this crate has none.
/// The steps stop at the coefficient's highest set bit, which depends on the coefficient only.
mod portable {
    use super::{LANES, REDUCTION};

    pub(super) type Vector = [u8; LANES];

    /// The coefficient's bits as lane masks, and how many of them reach its highest set bit.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) struct Bits {
        masks: [u8; 8],
        steps: usize,
    }

    impl Bits {
        pub(super) fn new(coefficient: u8) -> Self {
            let mut masks = [0u8; 8];
            for (bit, mask) in (0u32..).zip(masks.iter_mut()) {
                *mask = 0u8.wrapping_sub(coefficient.wrapping_shr(bit) & 1);
            }
            let steps = usize::try_from(u8::BITS.saturating_sub(coefficient.leading_zeros()))
                .unwrap_or(masks.len());
            Self { masks, steps }
        }
    }

    pub(super) fn zero() -> Vector {
        [0; LANES]
    }

    pub(super) fn load(bytes: &[u8; LANES]) -> Vector {
        *bytes
    }

    pub(super) fn store(vector: Vector, bytes: &mut [u8; LANES]) {
        *bytes = vector;
    }

    fn double(vector: Vector) -> Vector {
        let mut out = [0u8; LANES];
        for (out, x) in out.iter_mut().zip(vector) {
            *out = x.wrapping_shl(1) ^ (0u8.wrapping_sub(x.wrapping_shr(7)) & REDUCTION);
        }
        out
    }

    pub(super) fn mul_xor(sum: Vector, x: Vector, bits: &Bits) -> Vector {
        let mut out = sum;
        let mut power = x;
        for (step, &mask) in bits.masks.iter().take(bits.steps).enumerate() {
            if step != 0 {
                power = double(power);
            }
            for (out, power) in out.iter_mut().zip(power) {
                *out ^= power & mask;
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Shift-and-add multiplication modulo 0x11D: the field's definition, sharing no table with
    /// the code under test.
    fn reference_mul(a: u8, b: u8) -> u8 {
        let mut a = u16::from(a);
        let mut b = b;
        let mut product = 0u16;
        while b != 0 {
            if b & 1 != 0 {
                product ^= a;
            }
            a <<= 1;
            if a & 0x100 != 0 {
                a ^= POLYNOMIAL;
            }
            b >>= 1;
        }
        u8::try_from(product).unwrap()
    }

    fn bytes(seed: u64, len: usize) -> Vec<u8> {
        let mut state = seed | 1;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[4]
            })
            .collect()
    }

    // DISTRIBUTED.md item 14.4 (GF(2^8) multiply): the field's tables agree with its definition for every pair of elements.
    #[test]
    fn mul_matches_shift_and_add_for_every_pair() {
        for a in 0..=255u8 {
            let table = MulTable::new(a);
            for b in 0..=255u8 {
                let expected = reference_mul(a, b);
                assert_eq!(mul(a, b), expected, "{a} * {b}");
                assert_eq!(table.product(b), expected, "table {a} * {b}");
            }
        }
    }

    #[test]
    fn every_nonzero_element_has_an_inverse_and_zero_has_none() {
        assert_eq!(inv(0), None);
        for a in 1..=255u8 {
            let inverse = inv(a).unwrap();
            assert_eq!(reference_mul(a, inverse), 1, "{a}");
        }
    }

    #[test]
    fn two_generates_the_multiplicative_group() {
        let mut seen = [false; 256];
        for exponent in 0..255 {
            seen[usize::from(EXP[exponent])] = true;
            assert_eq!(usize::from(LOG[usize::from(EXP[exponent])]), exponent);
        }
        assert!(!seen[0]);
        assert_eq!(seen.iter().filter(|&&s| s).count(), 255);
        assert_eq!(u16::from(REDUCTION), POLYNOMIAL & 0xFF);
    }

    #[test]
    fn pow_is_repeated_multiplication() {
        for a in 0..=255u8 {
            let mut expected = 1u8;
            for exponent in 0..600 {
                assert_eq!(pow(a, exponent), expected, "{a}^{exponent}");
                expected = reference_mul(expected, a);
            }
        }
    }

    // The slice kernel (shift-and-add over 16-byte vectors, nibble tables for the bytes after the
    // last vector) equals the byte-at-a-time definition for every coefficient at every length
    // around the vector boundary.
    #[test]
    fn mul_add_slice_matches_bytewise_reference_for_every_coefficient() {
        for len in [0, 1, 15, 16, 17, 31, 32, 33, 255, 1000] {
            for coefficient in 0..=255u8 {
                let src = bytes(len as u64 + 7, len);
                let mut dst = bytes(len as u64 + 99, len);
                let expected: Vec<u8> = dst
                    .iter()
                    .zip(&src)
                    .map(|(&d, &s)| d ^ reference_mul(coefficient, s))
                    .collect();
                mul_add_slice(&mut dst, &src, &MulTable::new(coefficient)).unwrap();
                assert_eq!(dst, expected, "len {len} coefficient {coefficient}");
            }
        }
    }

    #[test]
    fn linear_combine_matches_bytewise_reference() {
        let inputs: Vec<Vec<u8>> = (0..5).map(|i| bytes(i, 77)).collect();
        let coefficient =
            |row: usize, input: usize| u8::try_from((row * 31 + input * 7) % 5).unwrap() * 0x33;
        let coefficients = Coefficients::from_fn(3, 5, coefficient);
        let mut outputs = vec![vec![0xAAu8; 77]; 3];
        let mut views: Vec<&mut [u8]> = outputs.iter_mut().map(Vec::as_mut_slice).collect();
        let input_views: Vec<&[u8]> = inputs.iter().map(Vec::as_slice).collect();
        linear_combine(&mut views, &input_views, &coefficients).unwrap();
        for (row, output) in outputs.iter().enumerate() {
            for (at, &byte) in output.iter().enumerate() {
                let expected = inputs.iter().enumerate().fold(0, |sum, (input, data)| {
                    sum ^ reference_mul(coefficient(row, input), data[at])
                });
                assert_eq!(byte, expected, "row {row} byte {at}");
            }
        }
    }

    // REV-P14-4A-ERASURE P3: a combination with no outputs takes its length from its inputs.
    #[test]
    fn a_combination_with_no_outputs_accepts_inputs_of_one_length() {
        let coefficients = Coefficients::from_fn(0, 2, |_, _| 1);
        let mut outputs: [&mut [u8]; 0] = [];
        let inputs: [&[u8]; 2] = [&[1, 2, 3], &[4, 5, 6]];
        assert_eq!(linear_combine(&mut outputs, &inputs, &coefficients), Ok(()));
        let ragged: [&[u8]; 2] = [&[1, 2, 3], &[4, 5]];
        assert_eq!(
            linear_combine(&mut outputs, &ragged, &coefficients),
            Err(ErasureError::InvalidShardLength {
                expected: 3,
                actual: 2
            })
        );
    }

    #[test]
    fn mismatched_lengths_are_refused() {
        let mut dst = [0u8; 4];
        assert_eq!(
            mul_add_slice(&mut dst, &[1, 2, 3], &MulTable::new(3)),
            Err(ErasureError::InvalidShardLength {
                expected: 4,
                actual: 3
            })
        );
    }
}
