//! FSST (Fast Symbol-Table) string compression (Boncz, Neumann, Leis — PVLDB 2020),
//! in 100% safe, non-recursive Rust (`CLAUDE.md` §1, §11, §12).
//!
//! A [`SymbolTable`] maps up to 255 1-to-8-byte symbols to single-byte codes `0..=254`;
//! byte `0xFF` ([`ESCAPE_CODE`]) escapes one literal byte (`[0xFF, b] -> b`), so arbitrary
//! binary and UTF-8 payloads (including `0x00` and `0xFF`) round-trip losslessly.

use std::collections::HashMap;

use crate::{CodecError, Strings};

/// Escape byte in the FSST stream (PVLDB 2020 §3): the following byte is emitted literally.
pub const ESCAPE_CODE: u8 = 0xFF;
/// Maximum symbols in one table (`0..=254`, reserving `0xFF` for [`ESCAPE_CODE`], PVLDB 2020 §3).
pub const MAX_SYMBOLS: usize = 255;
/// Maximum byte length of one symbol (fits in one 64-bit word, PVLDB 2020 §3).
pub const MAX_SYMBOL_LEN: usize = 8;

/// Training generations in FSST Algorithm 3 (PVLDB 2020 §4.2).
const TRAIN_GENERATIONS: usize = 5;
/// Maximum training sample size in bytes (`FSST_SAMPLEMAXSZ = 1 << 14`, PVLDB 2020 §4.2).
const SAMPLE_BYTES: usize = 1 << 14;
/// Progressive sample fraction numerator per generation out of 128 (PVLDB 2020 §4.2, Alg. 3).
const GEN_FRAC: [usize; TRAIN_GENERATIONS] = [8, 38, 68, 98, 128];
const GEN_FRAC_DENOM: usize = 128;
/// Single-byte gain multiplier (`MAX_SYMBOL_LEN`, PVLDB 2020 `libfsst` `makeTable`) so standalone
/// fallback bytes are kept ahead of marginal multi-byte symbols and avoid 2-byte escapes.
const SINGLE_BYTE_GAIN_WEIGHT: u64 = MAX_SYMBOL_LEN as u64;

/// Open-addressed lookup table capacity (`FSST_HASH_LOG2SIZE = 10`, PVLDB 2020 §3.2):
/// >= 4x [`MAX_SYMBOLS`], keeping load factor <= 25%.
const HASH_TABLE_SIZE: usize = 1024;
const HASH_TABLE_MASK: usize = HASH_TABLE_SIZE - 1;
const HASH_TABLE_MASK_U32: u32 = 1023;
/// Multiplicative hash prime for 3-byte prefixes (PVLDB 2020 §3.2).
const HASH3_PRIME: u32 = 2_971_215_073;
/// Knuth 32-bit golden-ratio multiplier for 2-byte keys.
const HASH2_PRIME: u32 = 2_654_435_761;

/// Code-space offset for literal single bytes during training (`0..255` = active symbols,
/// `256..512` = literal bytes `0..=255`, PVLDB 2020 Alg. 3).
const LITERAL_BASE: usize = 256;
const LITERAL_BASE_U32: u32 = 256;
const TRAIN_CODE_SPACE: usize = 512;

/// Fixed 256-slot table dimension covering every possible `u8` code (`0..=255`).
const CODE_SLOTS: usize = 256;
/// Single-string stack staging buffer flush threshold (`128 B + 8 B` slack for branchless 8-byte writes).
const SINGLE_STAGE_FLUSH: usize = 128;
const SINGLE_STAGE_CAP: usize = SINGLE_STAGE_FLUSH + MAX_SYMBOL_LEN;
/// Column-decode stack staging buffer flush threshold (`4 KiB + 8 B` slack, hoisted across rows).
const BULK_STAGE_FLUSH: usize = 4096;
const BULK_STAGE_CAP: usize = BULK_STAGE_FLUSH + MAX_SYMBOL_LEN;

/// A trained or constructed FSST symbol table (at most 255 symbols of 1..=8 bytes).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SymbolTable {
    /// Symbol bytes, zero-padded to 8 bytes in little-endian word order; slots `0..symbol_count`
    /// hold active symbols and unused slots stay zeroed.
    symbols: [[u8; MAX_SYMBOL_LEN]; CODE_SLOTS],
    /// Active byte length (`1..=8`) of each symbol; unused slots and `ESCAPE_CODE` hold `0`.
    lengths: [u8; CODE_SLOTS],
    /// Number of active symbols (`0..=255`).
    symbol_count: u8,
}

impl Default for SymbolTable {
    fn default() -> Self {
        Self {
            symbols: [[0u8; MAX_SYMBOL_LEN]; CODE_SLOTS],
            lengths: [0u8; CODE_SLOTS],
            symbol_count: 0,
        }
    }
}

/// Fast L1/L2-resident lookup tables derived from a [`SymbolTable`] for encoding.
#[derive(Clone, Debug)]
pub struct Compressor {
    table: SymbolTable,
    single: [u8; 256],
    pair_slots: Box<[PairSlot; HASH_TABLE_SIZE]>,
    long_slots: Box<[LongSlot; HASH_TABLE_SIZE]>,
    has_pairs: bool,
    max_len: u8,
}

#[derive(Clone, Copy, Debug)]
struct PairSlot {
    key: u16,
    code: u8,
}

#[derive(Clone, Copy, Debug)]
struct LongSlot {
    word: u64,
    code: u8,
    len: u8,
}

impl SymbolTable {
    /// Builds a symbol table from explicit symbol slices, validating format bounds
    /// (`<= 255` symbols, each `1..=8` bytes).
    pub fn from_symbols(syms: &[&[u8]]) -> Result<Self, CodecError> {
        let count = u8::try_from(syms.len())
            .ok()
            .filter(|&n| usize::from(n) <= MAX_SYMBOLS)
            .ok_or(CodecError::Invalid("fsst: more than 255 symbols"))?;
        let mut table = Self {
            symbols: [[0u8; MAX_SYMBOL_LEN]; CODE_SLOTS],
            lengths: [0u8; CODE_SLOTS],
            symbol_count: count,
        };
        for (idx, &s) in syms.iter().enumerate() {
            let Some((word, len)) = symbol_from_slice(s) else {
                return Err(CodecError::Invalid(
                    "fsst: symbol length must be 1..=8 bytes",
                ));
            };
            if let (Some(sym_slot), Some(len_slot)) =
                (table.symbols.get_mut(idx), table.lengths.get_mut(idx))
            {
                *sym_slot = word.to_le_bytes();
                *len_slot = len;
            }
        }
        Ok(table)
    }

    /// Trains an FSST symbol table over `inputs` via 5-generation gain maximization
    /// (Boncz et al., PVLDB 2020 Algorithm 3), sampling evenly up to `16 KiB` when inputs exceed
    /// the FSST sample budget.
    pub fn train(inputs: &[&[u8]]) -> Self {
        let sample = collect_sample(inputs);
        Self::train_on_sample(&sample)
    }

    /// Trains an FSST symbol table directly from a [`Strings`] column without materializing a
    /// full-column slice vector, sampling evenly up to [`SAMPLE_BYTES`] (PVLDB 2020 §4.2).
    /// When `even_only` is true, only even-indexed rows are eligible so odd-indexed rows remain
    /// an unbiased holdout evaluation set during cascade scheme selection.
    pub(crate) fn train_from_strings(strings: &Strings, even_only: bool) -> Self {
        let sample = collect_sample_from_strings(strings, even_only);
        Self::train_on_sample(&sample)
    }

    fn train_on_sample(sample: &[&[u8]]) -> Self {
        if sample.is_empty() {
            return Self::default();
        }
        let sample_bytes: usize = sample
            .iter()
            .map(|s| s.len())
            .fold(0usize, usize::saturating_add);
        if sample_bytes == 0 {
            return Self::default();
        }

        let mut compressor = Self::default().compressor();
        let mut count1 = [0u32; TRAIN_CODE_SPACE];
        let mut pairs: Vec<u32> = Vec::with_capacity(sample_bytes);
        let mut gains: HashMap<(u64, u8), u64> = HashMap::new();
        let mut candidates: Vec<((u64, u8), u64)> = Vec::new();

        for (gen_idx, &frac) in GEN_FRAC.iter().enumerate() {
            let final_gen = gen_idx.saturating_add(1) == TRAIN_GENERATIONS;
            let budget = sample_bytes
                .saturating_mul(frac)
                .div_ceil(GEN_FRAC_DENOM)
                .max(1);
            count1.fill(0);
            pairs.clear();
            compress_count(
                &compressor,
                sample,
                budget,
                final_gen,
                &mut count1,
                &mut pairs,
            );
            let next_table = make_table(
                &compressor.table,
                &count1,
                &mut pairs,
                &mut gains,
                &mut candidates,
            );
            if final_gen {
                return next_table;
            }
            compressor = next_table.compressor();
        }
        compressor.into_table()
    }

    /// Number of symbols in this table (`0..=255`).
    pub fn symbol_count(&self) -> usize {
        usize::from(self.symbol_count)
    }

    /// Returns the byte slice for `code`, or `None` if `code` is not a table symbol.
    pub fn symbol(&self, code: u8) -> Option<&[u8]> {
        let idx = usize::from(code);
        let len = usize::from(*self.lengths.get(idx)?);
        if len == 0 {
            return None;
        }
        self.symbols.get(idx)?.get(..len)
    }

    /// Serialized header footprint of this symbol table: 1 count byte, 1 length byte per symbol,
    /// and the concatenated symbol bytes.
    pub fn encoded_bytes(&self) -> usize {
        let count = self.symbol_count();
        let payload: usize = self
            .lengths
            .get(..count)
            .unwrap_or(&[])
            .iter()
            .map(|&l| usize::from(l))
            .fold(0usize, usize::saturating_add);
        1usize.saturating_add(count).saturating_add(payload)
    }

    /// Builds a reusable [`Compressor`] with fast lookup tables for this symbol table.
    pub fn compressor(&self) -> Compressor {
        Compressor::from_table(self.clone())
    }

    /// Compresses every string in `strings` into one flat byte buffer and per-string compressed
    /// lengths.
    pub fn compress_all(&self, strings: &Strings) -> Result<(Vec<u8>, Vec<u64>), CodecError> {
        self.compressor().compress_all(strings)
    }

    /// Branchless 8-byte staged decoder (PVLDB 2020 §3.1) over a caller-owned staging buffer.
    #[inline(always)]
    fn decompress_slice_staged<const FLUSH: usize, const CAP: usize>(
        &self,
        compressed: &[u8],
        out: &mut Vec<u8>,
        stage: &mut [u8; CAP],
        w_io: &mut usize,
    ) -> Result<(), CodecError> {
        let mut w = *w_io;
        let mut pos = 0usize;
        while let Some(&code) = compressed.get(pos) {
            pos = pos.wrapping_add(1);
            if w >= FLUSH {
                if let Some(filled) = stage.get(..w) {
                    out.extend_from_slice(filled);
                }
                w = 0;
            }
            if code == ESCAPE_CODE {
                let &lit = compressed
                    .get(pos)
                    .ok_or(CodecError::Corrupt("fsst: truncated escape sequence"))?;
                pos = pos.wrapping_add(1);
                if let Some(slot) = stage.get_mut(w) {
                    *slot = lit;
                }
                w = w.wrapping_add(1);
            } else {
                let idx = usize::from(code);
                let len = usize::from(self.lengths.get(idx).copied().unwrap_or(0));
                if len == 0 {
                    return Err(CodecError::Corrupt("fsst: symbol code out of bounds"));
                }
                if let (Some(sym), Some(dst)) = (
                    self.symbols.get(idx),
                    stage.get_mut(w..w.wrapping_add(MAX_SYMBOL_LEN)),
                ) {
                    dst.copy_from_slice(sym);
                }
                w = w.wrapping_add(len);
            }
        }
        *w_io = w;
        Ok(())
    }

    /// Appends the decompressed bytes of `compressed` to `out`, returning the number of bytes
    /// written. Reusing `out` with sufficient capacity performs zero heap allocations.
    pub fn decompress_into(
        &self,
        compressed: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<usize, CodecError> {
        let start_len = out.len();
        let mut stage = [0u8; SINGLE_STAGE_CAP];
        let mut w = 0usize;
        self.decompress_slice_staged::<SINGLE_STAGE_FLUSH, SINGLE_STAGE_CAP>(
            compressed, out, &mut stage, &mut w,
        )?;
        if w > 0
            && let Some(filled) = stage.get(..w)
        {
            out.extend_from_slice(filled);
        }
        Ok(out.len().saturating_sub(start_len))
    }

    /// Decompresses `compressed` into a newly allocated byte vector.
    pub fn decompress(&self, compressed: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::with_capacity(compressed.len().saturating_mul(2));
        self.decompress_into(compressed, &mut out)?;
        Ok(out)
    }

    /// Decompresses a concatenated FSST string column given each row's compressed byte length.
    pub fn decompress_strings(
        &self,
        compressed: &[u8],
        lengths: &[u64],
    ) -> Result<Strings, CodecError> {
        let mut bytes = Vec::with_capacity(compressed.len().saturating_mul(4));
        let mut offsets = Vec::with_capacity(lengths.len().saturating_add(1));
        offsets.push(0usize);
        let mut stage = [0u8; BULK_STAGE_CAP];
        let mut w = 0usize;
        let mut cursor = 0usize;
        for &len in lengths {
            let chunk_len = usize::try_from(len).map_err(|_| CodecError::Overflow)?;
            let next = cursor.checked_add(chunk_len).ok_or(CodecError::Overflow)?;
            let slice = compressed.get(cursor..next).ok_or(CodecError::Corrupt(
                "fsst: compressed string lengths exceed buffer",
            ))?;
            self.decompress_slice_staged::<BULK_STAGE_FLUSH, BULK_STAGE_CAP>(
                slice, &mut bytes, &mut stage, &mut w,
            )?;
            offsets.push(bytes.len().saturating_add(w));
            cursor = next;
        }
        if w > 0
            && let Some(filled) = stage.get(..w)
        {
            bytes.extend_from_slice(filled);
        }
        if cursor != compressed.len() {
            return Err(CodecError::Corrupt(
                "fsst: compressed string lengths do not add up to buffer",
            ));
        }
        Ok(Strings { bytes, offsets })
    }

    fn word_and_len(&self, idx: usize) -> Option<(u64, u8)> {
        if idx >= self.symbol_count() {
            return None;
        }
        let raw = self.symbols.get(idx)?;
        let len = *self.lengths.get(idx)?;
        Some((u64::from_le_bytes(*raw), len))
    }
}

impl Compressor {
    fn from_table(table: SymbolTable) -> Self {
        let mut single = [ESCAPE_CODE; 256];
        let mut pair_slots = Box::new(
            [PairSlot {
                key: 0,
                code: ESCAPE_CODE,
            }; HASH_TABLE_SIZE],
        );
        let mut long_slots = Box::new(
            [LongSlot {
                word: 0,
                code: ESCAPE_CODE,
                len: 0,
            }; HASH_TABLE_SIZE],
        );
        let mut has_pairs = false;
        let mut max_len = 0u8;

        // Collect long symbols (len 3..=8) and insert longest-first so the first probe match
        // during compression is guaranteed to be the longest matching symbol.
        let mut long_entries: Vec<(u64, u8, u8)> = Vec::new();
        let count = table.symbol_count();
        for (idx, (raw, &len)) in table
            .symbols
            .iter()
            .zip(table.lengths.iter())
            .take(count)
            .enumerate()
        {
            let Ok(code) = u8::try_from(idx) else {
                break;
            };
            if len > max_len {
                max_len = len;
            }
            match len {
                1 => {
                    if let Some(&b0) = raw.first()
                        && let Some(slot) = single.get_mut(usize::from(b0))
                        && *slot == ESCAPE_CODE
                    {
                        *slot = code;
                    }
                }
                2 => {
                    if let Some(&[b0, b1]) = raw.first_chunk::<2>() {
                        let key = u16::from_le_bytes([b0, b1]);
                        insert_pair(&mut pair_slots, key, code);
                        has_pairs = true;
                    }
                }
                3..=8 => {
                    long_entries.push((u64::from_le_bytes(*raw), code, len));
                }
                _ => {}
            }
        }
        long_entries.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.1.cmp(&b.1)));
        for (word, code, len) in long_entries {
            insert_long(&mut long_slots, word, code, len);
        }

        Self {
            table,
            single,
            pair_slots,
            long_slots,
            has_pairs,
            max_len,
        }
    }

    /// Returns the underlying symbol table.
    pub fn table(&self) -> &SymbolTable {
        &self.table
    }

    /// Consumes the compressor and returns its symbol table.
    pub fn into_table(self) -> SymbolTable {
        self.table
    }

    /// Compresses every string in `strings` using this prebuilt lookup table, returning the
    /// concatenated compressed bytes and per-string compressed lengths.
    pub fn compress_all(&self, strings: &Strings) -> Result<(Vec<u8>, Vec<u64>), CodecError> {
        strings.check()?;
        let mut bytes = Vec::with_capacity(strings.bytes.len());
        let mut lengths = Vec::with_capacity(strings.len());
        for entry in strings.iter() {
            let entry =
                entry.ok_or(CodecError::Invalid("string offsets do not cut their bytes"))?;
            let written = self.compress_into(entry, &mut bytes);
            let written_u64 = u64::try_from(written).map_err(|_| CodecError::Overflow)?;
            lengths.push(written_u64);
        }
        Ok((bytes, lengths))
    }

    /// Appends the FSST-compressed form of `input` into `out`, returning the number of compressed
    /// bytes written. Reusing `out` with sufficient capacity performs zero heap allocations.
    pub fn compress_into(&self, input: &[u8], out: &mut Vec<u8>) -> usize {
        let start_len = out.len();
        let mut tail = input;
        while let Some(&b0) = tail.first() {
            match self.find_longest(tail, b0) {
                Some((code, sym_len)) => {
                    out.push(code);
                    tail = tail.get(usize::from(sym_len)..).unwrap_or(&[]);
                }
                None => {
                    out.push(ESCAPE_CODE);
                    out.push(b0);
                    tail = tail.get(1..).unwrap_or(&[]);
                }
            }
        }
        out.len().saturating_sub(start_len)
    }

    /// Compresses `input` into a newly allocated byte vector.
    pub fn compress(&self, input: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(input.len());
        self.compress_into(input, &mut out);
        out
    }

    /// Finds the longest symbol matching the start of `tail` (given `b0 == tail[0]`).
    #[inline]
    fn find_longest(&self, tail: &[u8], b0: u8) -> Option<(u8, u8)> {
        let rem = tail.len();
        if self.max_len >= 3
            && let Some(&[p0, p1, p2]) = tail.first_chunk::<3>()
        {
            let word = load_le_u64(tail);
            let start = hash3_bytes(p0, p1, p2);
            for step in 0..HASH_TABLE_SIZE {
                let slot_idx = start.wrapping_add(step) & HASH_TABLE_MASK;
                let Some(slot) = self.long_slots.get(slot_idx) else {
                    break;
                };
                if slot.code == ESCAPE_CODE {
                    break;
                }
                if usize::from(slot.len) <= rem && (word & len_mask(slot.len)) == slot.word {
                    return Some((slot.code, slot.len));
                }
            }
        }
        if self.has_pairs
            && let Some(&[p0, p1]) = tail.first_chunk::<2>()
        {
            let key = u16::from_le_bytes([p0, p1]);
            let start = hash2(key);
            for step in 0..HASH_TABLE_SIZE {
                let slot_idx = start.wrapping_add(step) & HASH_TABLE_MASK;
                let Some(slot) = self.pair_slots.get(slot_idx) else {
                    break;
                };
                if slot.code == ESCAPE_CODE {
                    break;
                }
                if slot.key == key {
                    return Some((slot.code, 2));
                }
            }
        }
        let code = self
            .single
            .get(usize::from(b0))
            .copied()
            .unwrap_or(ESCAPE_CODE);
        if code != ESCAPE_CODE {
            Some((code, 1))
        } else {
            None
        }
    }
}

fn insert_pair(slots: &mut [PairSlot; HASH_TABLE_SIZE], key: u16, code: u8) {
    let start = hash2(key);
    for step in 0..HASH_TABLE_SIZE {
        let idx = start.wrapping_add(step) & HASH_TABLE_MASK;
        let Some(slot) = slots.get_mut(idx) else {
            break;
        };
        if slot.code == ESCAPE_CODE {
            *slot = PairSlot { key, code };
            return;
        }
        if slot.key == key {
            return;
        }
    }
}

fn insert_long(slots: &mut [LongSlot; HASH_TABLE_SIZE], word: u64, code: u8, len: u8) {
    let raw = word.to_le_bytes();
    let Some(&[p0, p1, p2]) = raw.first_chunk::<3>() else {
        return;
    };
    let start = hash3_bytes(p0, p1, p2);
    for step in 0..HASH_TABLE_SIZE {
        let idx = start.wrapping_add(step) & HASH_TABLE_MASK;
        let Some(slot) = slots.get_mut(idx) else {
            break;
        };
        if slot.code == ESCAPE_CODE {
            *slot = LongSlot { word, code, len };
            return;
        }
        if slot.len == len && slot.word == word {
            return;
        }
    }
}

#[inline]
const fn hash3_bytes(b0: u8, b1: u8, b2: u8) -> usize {
    let prefix3 = (b0 as u32) | ((b1 as u32) << 8) | ((b2 as u32) << 16);
    let h = prefix3.wrapping_mul(HASH3_PRIME);
    ((h ^ h.wrapping_shr(15)) & HASH_TABLE_MASK_U32) as usize
}

#[inline]
const fn hash2(key: u16) -> usize {
    let h = (key as u32).wrapping_mul(HASH2_PRIME);
    (h.wrapping_shr(22) & HASH_TABLE_MASK_U32) as usize
}

#[inline]
const fn len_mask(len: u8) -> u64 {
    match len {
        0 => 0,
        1 => 0x0000_0000_0000_00FF,
        2 => 0x0000_0000_0000_FFFF,
        3 => 0x0000_0000_00FF_FFFF,
        4 => 0x0000_0000_FFFF_FFFF,
        5 => 0x0000_00FF_FFFF_FFFF,
        6 => 0x0000_FFFF_FFFF_FFFF,
        7 => 0x00FF_FFFF_FFFF_FFFF,
        _ => 0xFFFF_FFFF_FFFF_FFFF,
    }
}

#[inline]
fn load_le_u64(slice: &[u8]) -> u64 {
    if let Some(chunk) = slice.first_chunk::<8>() {
        u64::from_le_bytes(*chunk)
    } else {
        let mut buf = [0u8; MAX_SYMBOL_LEN];
        for (dst, &src) in buf.iter_mut().zip(slice.iter()) {
            *dst = src;
        }
        u64::from_le_bytes(buf)
    }
}

fn symbol_from_slice(slice: &[u8]) -> Option<(u64, u8)> {
    let len = u8::try_from(slice.len()).ok()?;
    if len == 0 || usize::from(len) > MAX_SYMBOL_LEN {
        return None;
    }
    let mut buf = [0u8; MAX_SYMBOL_LEN];
    for (dst, &src) in buf.iter_mut().zip(slice.iter()) {
        *dst = src;
    }
    Some((u64::from_le_bytes(buf), len))
}

/// Collects up to [`SAMPLE_BYTES`] bytes drawn evenly across `strings` without allocating a
/// full-column slice vector.
fn collect_sample_from_strings(strings: &Strings, even_only: bool) -> Vec<&[u8]> {
    let total_rows = strings.len();
    let total_bytes = strings.bytes.len();
    if total_rows == 0 || total_bytes == 0 {
        return Vec::new();
    }
    let step_unit = if even_only { 2usize } else { 1usize };
    let eligible = if even_only {
        total_rows.div_ceil(2)
    } else {
        total_rows
    };
    if eligible == 0 {
        return Vec::new();
    }
    let avg = total_bytes.checked_div(total_rows).unwrap_or(1).max(1);
    let target_rows = SAMPLE_BYTES.div_ceil(avg).max(1).min(eligible);
    let stride_eligible = eligible.checked_div(target_rows).unwrap_or(1).max(1);

    let mut out = Vec::with_capacity(target_rows);
    let mut collected = 0usize;
    for offset in 0..stride_eligible {
        let mut slot = offset;
        while slot < eligible {
            let idx = slot.saturating_mul(step_unit);
            if let Some(s) = strings.get(idx)
                && !s.is_empty()
            {
                let room = SAMPLE_BYTES.saturating_sub(collected);
                if room == 0 {
                    return out;
                }
                let take = s.get(..s.len().min(room)).unwrap_or(s);
                out.push(take);
                collected = collected.saturating_add(take.len());
                if collected >= SAMPLE_BYTES {
                    return out;
                }
            }
            match slot.checked_add(stride_eligible) {
                Some(next) => slot = next,
                None => break,
            }
        }
    }
    out
}

/// Collects up to [`SAMPLE_BYTES`] bytes drawn evenly across `inputs`.
fn collect_sample<'a>(inputs: &[&'a [u8]]) -> Vec<&'a [u8]> {
    if inputs.is_empty() {
        return Vec::new();
    }
    let total_bytes: usize = inputs
        .iter()
        .map(|s| s.len())
        .fold(0usize, usize::saturating_add);
    if total_bytes == 0 {
        return Vec::new();
    }
    if total_bytes <= SAMPLE_BYTES {
        return inputs.iter().copied().filter(|s| !s.is_empty()).collect();
    }

    let avg = total_bytes.checked_div(inputs.len()).unwrap_or(1).max(1);
    let target_rows = SAMPLE_BYTES.div_ceil(avg).max(1).min(inputs.len());
    let stride = inputs.len().checked_div(target_rows).unwrap_or(1).max(1);

    let mut out = Vec::with_capacity(target_rows);
    let mut collected = 0usize;
    for offset in 0..stride {
        let mut idx = offset;
        while let Some(&s) = inputs.get(idx) {
            if !s.is_empty() {
                let room = SAMPLE_BYTES.saturating_sub(collected);
                if room == 0 {
                    return out;
                }
                let take = s.get(..s.len().min(room)).unwrap_or(s);
                out.push(take);
                collected = collected.saturating_add(take.len());
                if collected >= SAMPLE_BYTES {
                    return out;
                }
            }
            match idx.checked_add(stride) {
                Some(next) => idx = next,
                None => break,
            }
        }
    }
    out
}

/// Counts single-symbol and adjacent-pair frequencies under `compressor` across `sample` up to
/// `byte_budget` bytes (PVLDB 2020 Algorithm 3 `compressCount`).
fn compress_count(
    compressor: &Compressor,
    sample: &[&[u8]],
    byte_budget: usize,
    final_gen: bool,
    count1: &mut [u32; TRAIN_CODE_SPACE],
    pairs: &mut Vec<u32>,
) {
    let mut remaining = byte_budget;
    for &s in sample {
        if remaining == 0 {
            break;
        }
        let slice = s.get(..s.len().min(remaining)).unwrap_or(s);
        remaining = remaining.saturating_sub(slice.len());

        let mut tail = slice;
        let mut prev_code: Option<u32> = None;
        while let Some(&b0) = tail.first() {
            let (cur_code, sym_len) = match compressor.find_longest(tail, b0) {
                Some((code, len)) => (u32::from(code), len),
                None => (u32::from(b0).wrapping_add(LITERAL_BASE_U32), 1u8),
            };
            if let Some(slot) = count1.get_mut(cur_code as usize) {
                *slot = slot.saturating_add(1);
            }
            if let Some(prev) = prev_code {
                pairs.push(prev.wrapping_shl(9) | cur_code);
                // On non-final generations, also credit the leading byte of a multi-byte symbol
                // so shorter extensions of `prev` remain discoverable (PVLDB 2020 §4.2).
                if !final_gen && sym_len > 1 {
                    let lit_code = u32::from(b0).wrapping_add(LITERAL_BASE_U32);
                    if let Some(slot) = count1.get_mut(lit_code as usize) {
                        *slot = slot.saturating_add(1);
                    }
                    pairs.push(prev.wrapping_shl(9) | lit_code);
                }
            }
            prev_code = Some(cur_code);
            tail = tail.get(usize::from(sym_len)..).unwrap_or(&[]);
        }
    }
}

/// Builds the next-generation symbol table from observed single and pair counts
/// (PVLDB 2020 Algorithm 3 `makeTable`).
fn make_table(
    prev_table: &SymbolTable,
    count1: &[u32; TRAIN_CODE_SPACE],
    pairs: &mut [u32],
    gains: &mut HashMap<(u64, u8), u64>,
    candidates: &mut Vec<((u64, u8), u64)>,
) -> SymbolTable {
    gains.clear();
    let resolve = |code: usize| -> Option<(u64, u8)> {
        if code < prev_table.symbol_count() {
            prev_table.word_and_len(code)
        } else if code >= LITERAL_BASE {
            let byte = u8::try_from(code.checked_sub(LITERAL_BASE)?).ok()?;
            Some((u64::from(byte), 1u8))
        } else {
            None
        }
    };

    for (code, &cnt) in count1.iter().enumerate() {
        if cnt == 0 {
            continue;
        }
        if let Some((word, len)) = resolve(code) {
            let weight = if len == 1 {
                SINGLE_BYTE_GAIN_WEIGHT
            } else {
                u64::from(len)
            };
            let gain = weight.saturating_mul(u64::from(cnt));
            let entry = gains.entry((word, len)).or_insert(0);
            *entry = entry.saturating_add(gain);
        }
    }

    pairs.sort_unstable();
    let mut i = 0usize;
    while let Some(&key) = pairs.get(i) {
        let mut run = 1u32;
        i = i.wrapping_add(1);
        while pairs.get(i).copied() == Some(key) {
            run = run.saturating_add(1);
            i = i.wrapping_add(1);
        }
        let prev = (key.wrapping_shr(9) & 0x1FF) as usize;
        let cur = (key & 0x1FF) as usize;
        if let (Some((w1, l1)), Some((w2, l2))) = (resolve(prev), resolve(cur)) {
            let total_len = l1.saturating_add(l2);
            if usize::from(total_len) <= MAX_SYMBOL_LEN {
                let combined_word = w1 | w2.wrapping_shl(u32::from(l1).wrapping_mul(8));
                let gain = u64::from(total_len).saturating_mul(u64::from(run));
                let entry = gains.entry((combined_word, total_len)).or_insert(0);
                *entry = entry.saturating_add(gain);
            }
        }
    }

    candidates.clear();
    candidates.extend(gains.iter().map(|(&sym, &gain)| (sym, gain)));
    candidates.sort_by(|a, b| {
        b.1.cmp(&a.1)
            .then_with(|| b.0.1.cmp(&a.0.1))
            .then_with(|| a.0.0.cmp(&b.0.0))
    });

    let take = candidates.len().min(MAX_SYMBOLS);
    let mut table = SymbolTable {
        symbols: [[0u8; MAX_SYMBOL_LEN]; CODE_SLOTS],
        lengths: [0u8; CODE_SLOTS],
        symbol_count: u8::try_from(take).unwrap_or(255),
    };
    for (idx, &((word, len), _)) in candidates.iter().take(take).enumerate() {
        if let (Some(sym_slot), Some(len_slot)) =
            (table.symbols.get_mut(idx), table.lengths.get_mut(idx))
        {
            *sym_slot = word.to_le_bytes();
            *len_slot = len;
        }
    }
    table
}
