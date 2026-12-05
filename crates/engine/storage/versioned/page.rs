//! Amphora: a page of the versioned storage's B-link trees (Amphora's `docs/design/engine.md`,
//! decision 3): sorted cells reached through a slot array, its right sibling, and its upper bound.
//!
//! A page covers the keys from the upper bound of the page to its left (or the least key) up to,
//! not including, its own upper bound (`high`, none on the rightmost page of a level): a reader that
//! finds its key at or past a page's bound moves right, which is how readers stay correct while
//! pages split under them (Lehman and Yao). Cells grow down from the page's end, slots up from its
//! header, in key order.
//!
//! Header, little-endian:
//!
//! | bytes  | field                                                           |
//! |--------|-----------------------------------------------------------------|
//! | 0      | kind: 1 a leaf, 2 an inner page                                 |
//! | 1      | level: 0 a leaf, one more for each level of inner pages above   |
//! | 2..4   | cells                                                           |
//! | 4..6   | where the cells begin                                           |
//! | 6..8   | the upper bound's cell (0: none)                                |
//! | 8..16  | the right sibling (0: none)                                     |
//! | 16..24 | an inner page's first child: keys below its first cell's key    |
//!
//! A leaf's cell is a key and a value, an inner page's a key and the child for keys from it, each
//! length a little-endian `u16`; the upper bound is a key alone. A key's length keeps two flags in
//! its top bits (decision 4): the row has versions older than the cell's, kept beside the page, and
//! the cell's version is the row's removal.

use crate::error::LimboError;
use crate::Result;
use smallvec::SmallVec;
use std::cmp::Ordering;

/// Bytes of a page.
pub const PAGE_SIZE: usize = 4096;

/// Bytes of the header.
const HEADER: usize = 24;

/// Bytes of a slot.
const SLOT: usize = 2;

/// The largest cell: four fit in a page with their slots, so a page split in two always has room
/// for the cell that split it.
pub const MAX_CELL: usize = (PAGE_SIZE - HEADER) / 4 - SLOT;

/// A key's length's bits; above them, its cell's flags.
/// `MAX_CELL` is 1016 bytes (`< 0x0400`), so 13 length bits (`0x1fff` = 8191) cover every valid key.
pub(super) const KEY_LEN: u16 = 0x1fff;
pub(super) const VERSIONED: u16 = 0x8000;
pub(super) const REMOVED: u16 = 0x4000;
/// Bit 13: cell stores an 8-byte little-endian MVCC writer (`TX | id` or committed `ts`) directly
/// after the key (`[k_hdr: u16][key][writer: u64 LE][vlen: u16][val]`), always paired with
/// `VERSIONED = 1` and `REMOVED = 0`.
pub(super) const INLINE_WRITER: u16 = 0x2000;
/// Width of the inline MVCC writer field in bytes.
pub(super) const INLINE_WRITER_BYTES: usize = 8;
/// High bit identifying an uncommitted transaction ID (`TX | id`) vs a committed timestamp `ts`.
const TX_WRITER_BIT: u64 = 1u64 << 63;

/// A cell's flags.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Flags {
    /// The row has versions older than this cell's, which a snapshot may need: kept beside the
    /// page, by key (or inline when `inline_writer` is set).
    pub versioned: bool,
    /// This cell's version is the row's removal: the row is absent from it on.
    pub removed: bool,
    /// This cell carries its 8-byte little-endian MVCC writer inline immediately after the key.
    pub inline_writer: bool,
}

impl Flags {
    #[inline]
    pub(super) fn bits(self) -> u16 {
        (if self.versioned { VERSIONED } else { 0 })
            | (if self.removed { REMOVED } else { 0 })
            | (if self.inline_writer { INLINE_WRITER } else { 0 })
    }

    #[inline]
    pub(super) fn from_bits(b: u16) -> Self {
        Self {
            versioned: b & VERSIONED != 0,
            removed: b & REMOVED != 0,
            inline_writer: b & INLINE_WRITER != 0,
        }
    }

    #[inline]
    pub(super) const fn inline_live() -> Self {
        Self {
            versioned: true,
            removed: false,
            inline_writer: true,
        }
    }
}

/// What a page holds.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    /// Keys and their values.
    Leaf,
    /// Keys and the children under them.
    Inner,
}

/// Orders two keys.
pub type Compare<'a> = &'a dyn Fn(&[u8], &[u8]) -> Ordering;

fn corrupt(what: &str) -> LimboError {
    LimboError::Corrupt(format!("versioned page: {what}"))
}

/// Compact `Copy` error for inner B-link page loops (zero `Drop` glue in binary search, cell
/// access, compaction, and split loops; converted to [`LimboError`] once at boundary calls).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum PageErr {
    Overflow,
    TooBig,
    Corrupt(&'static str),
}

impl PageErr {
    #[cold]
    #[inline(never)]
    pub(super) fn into_limbo(self) -> LimboError {
        match self {
            Self::Overflow => LimboError::IntegerOverflow,
            Self::TooBig => LimboError::TooBig,
            Self::Corrupt(what) => corrupt(what),
        }
    }
}

type PageResult<T> = std::result::Result<T, PageErr>;

#[inline]
fn get_u16(p: &[u8], at: usize) -> PageResult<u16> {
    let end = at.checked_add(2).ok_or(PageErr::Overflow)?;
    let b = p
        .get(at..end)
        .ok_or(PageErr::Corrupt("a field past the page"))?;
    let b: [u8; 2] = b
        .try_into()
        .map_err(|_| PageErr::Corrupt("a field's width"))?;
    Ok(u16::from_le_bytes(b))
}

#[inline]
fn set_u16(p: &mut [u8], at: usize, v: u16) -> PageResult<()> {
    let end = at.checked_add(2).ok_or(PageErr::Overflow)?;
    p.get_mut(at..end)
        .ok_or(PageErr::Corrupt("a field past the page"))?
        .copy_from_slice(&v.to_le_bytes());
    Ok(())
}

#[inline]
fn get_u64(p: &[u8], at: usize) -> PageResult<u64> {
    let end = at.checked_add(8).ok_or(PageErr::Overflow)?;
    let b = p
        .get(at..end)
        .ok_or(PageErr::Corrupt("a field past the page"))?;
    let b: [u8; 8] = b
        .try_into()
        .map_err(|_| PageErr::Corrupt("a field's width"))?;
    Ok(u64::from_le_bytes(b))
}

#[inline]
fn set_u64(p: &mut [u8], at: usize, v: u64) -> PageResult<()> {
    let end = at.checked_add(8).ok_or(PageErr::Overflow)?;
    p.get_mut(at..end)
        .ok_or(PageErr::Corrupt("a field past the page"))?
        .copy_from_slice(&v.to_le_bytes());
    Ok(())
}

#[inline]
fn to_u16(v: usize) -> PageResult<u16> {
    u16::try_from(v).map_err(|_| PageErr::Overflow)
}

fn init_raw(p: &mut [u8], kind: Kind, first: u64) -> PageResult<()> {
    if p.len() != PAGE_SIZE {
        return Err(PageErr::Corrupt("a buffer not a page long"));
    }
    p.fill(0);
    let byte = p.first_mut().ok_or(PageErr::Corrupt("an empty buffer"))?;
    *byte = match kind {
        Kind::Leaf => 1,
        Kind::Inner => 2,
    };
    set_u16(p, 4, to_u16(PAGE_SIZE)?)?;
    set_u64(p, 16, first)
}

/// Makes `p` an empty page of `kind`, unbounded, with no right sibling; an inner page's keys below
/// its first cell go to `first`.
pub fn init(p: &mut [u8], kind: Kind, first: u64) -> Result<()> {
    init_raw(p, kind, first).map_err(PageErr::into_limbo)
}

#[inline]
fn kind_raw(p: &[u8]) -> PageResult<Kind> {
    match p.first() {
        Some(1) => Ok(Kind::Leaf),
        Some(2) => Ok(Kind::Inner),
        _ => Err(PageErr::Corrupt("an unknown kind")),
    }
}

pub fn kind(p: &[u8]) -> Result<Kind> {
    kind_raw(p).map_err(PageErr::into_limbo)
}

#[inline]
fn count_raw(p: &[u8]) -> PageResult<usize> {
    Ok(usize::from(get_u16(p, 2)?))
}

pub fn count(p: &[u8]) -> Result<usize> {
    count_raw(p).map_err(PageErr::into_limbo)
}

#[inline]
fn right_raw(p: &[u8]) -> PageResult<Option<u64>> {
    let r = get_u64(p, 8)?;
    Ok(if r == 0 { None } else { Some(r) })
}

/// The right sibling (none on the rightmost page of its level).
pub fn right(p: &[u8]) -> Result<Option<u64>> {
    right_raw(p).map_err(PageErr::into_limbo)
}

#[inline]
fn level_raw(p: &[u8]) -> PageResult<u8> {
    p.get(1).copied().ok_or(PageErr::Corrupt("an empty buffer"))
}

/// The page's level: 0 a leaf, each level of inner pages one more.
pub fn level(p: &[u8]) -> Result<u8> {
    level_raw(p).map_err(PageErr::into_limbo)
}

#[inline]
fn set_level_raw(p: &mut [u8], level: u8) -> PageResult<()> {
    let byte = p.get_mut(1).ok_or(PageErr::Corrupt("an empty buffer"))?;
    *byte = level;
    Ok(())
}

pub fn set_level(p: &mut [u8], level: u8) -> Result<()> {
    set_level_raw(p, level).map_err(PageErr::into_limbo)
}

#[inline]
fn set_right_raw(p: &mut [u8], right: Option<u64>) -> PageResult<()> {
    set_u64(p, 8, right.unwrap_or(0))
}

pub fn set_right(p: &mut [u8], right: Option<u64>) -> Result<()> {
    set_right_raw(p, right).map_err(PageErr::into_limbo)
}

#[inline]
fn first_raw(p: &[u8]) -> PageResult<u64> {
    get_u64(p, 16)
}

/// An inner page's child for keys below its first cell's key.
pub fn first(p: &[u8]) -> Result<u64> {
    first_raw(p).map_err(PageErr::into_limbo)
}

#[inline]
fn content(p: &[u8]) -> PageResult<usize> {
    Ok(usize::from(get_u16(p, 4)?))
}

#[inline]
fn slot_at(i: usize) -> PageResult<usize> {
    i.checked_mul(SLOT)
        .and_then(|o| o.checked_add(HEADER))
        .ok_or(PageErr::Overflow)
}

#[inline]
fn cell_offset(p: &[u8], i: usize) -> PageResult<usize> {
    if i >= count_raw(p)? {
        return Err(PageErr::Corrupt("a slot past the cells"));
    }
    Ok(usize::from(get_u16(p, slot_at(i)?)?))
}

/// The key of the cell at `at`, and where what follows it begins.
#[inline]
fn key_at(p: &[u8], at: usize) -> PageResult<(&[u8], usize)> {
    let len = usize::from(get_u16(p, at)? & KEY_LEN);
    let start = at.checked_add(2).ok_or(PageErr::Overflow)?;
    let end = start.checked_add(len).ok_or(PageErr::Overflow)?;
    let key = p
        .get(start..end)
        .ok_or(PageErr::Corrupt("a key past the page"))?;
    Ok((key, end))
}

#[inline]
fn key_raw(p: &[u8], i: usize) -> PageResult<&[u8]> {
    key_at(p, cell_offset(p, i)?).map(|(k, _)| k)
}

/// The key of cell `i`.
pub fn key(p: &[u8], i: usize) -> Result<&[u8]> {
    key_raw(p, i).map_err(PageErr::into_limbo)
}

#[inline]
fn flags_raw(p: &[u8], i: usize) -> PageResult<Flags> {
    Ok(Flags::from_bits(get_u16(p, cell_offset(p, i)?)?))
}

/// The flags of cell `i`.
pub fn flags(p: &[u8], i: usize) -> Result<Flags> {
    flags_raw(p, i).map_err(PageErr::into_limbo)
}

/// Sets the flags of cell `i` without altering its layout (`inline_writer` must stay unchanged).
pub fn set_flags(p: &mut [u8], i: usize, flags: Flags) -> Result<()> {
    (|| -> PageResult<()> {
        let at = cell_offset(p, i)?;
        let raw = get_u16(p, at)?;
        if (raw & INLINE_WRITER != 0) != flags.inline_writer {
            return Err(PageErr::Corrupt(
                "cannot toggle inline_writer flag without rewriting cell",
            ));
        }
        let len = raw & KEY_LEN;
        set_u16(p, at, len | flags.bits())
    })()
    .map_err(PageErr::into_limbo)
}

#[inline]
fn leaf_cell_raw(p: &[u8], i: usize) -> PageResult<(Flags, Option<u64>, &[u8])> {
    let at = cell_offset(p, i)?;
    let raw = get_u16(p, at)?;
    let flags = Flags::from_bits(raw);
    let (_, after_key) = key_at(p, at)?;
    let (writer, vlen_off) = if flags.inline_writer {
        let w = get_u64(p, after_key)?;
        let vo = after_key
            .checked_add(INLINE_WRITER_BYTES)
            .ok_or(PageErr::Overflow)?;
        (Some(w), vo)
    } else {
        (None, after_key)
    };
    let len = usize::from(get_u16(p, vlen_off)?);
    let start = vlen_off.checked_add(2).ok_or(PageErr::Overflow)?;
    let end = start.checked_add(len).ok_or(PageErr::Overflow)?;
    let val = p
        .get(start..end)
        .ok_or(PageErr::Corrupt("a value past the page"))?;
    Ok((flags, writer, val))
}

/// The flags, optional inline MVCC writer, and value of leaf cell `i`.
#[inline]
pub fn leaf_cell(p: &[u8], i: usize) -> Result<(Flags, Option<u64>, &[u8])> {
    leaf_cell_raw(p, i).map_err(PageErr::into_limbo)
}

#[inline]
fn inline_writer_raw(p: &[u8], i: usize) -> PageResult<Option<u64>> {
    let at = cell_offset(p, i)?;
    let raw = get_u16(p, at)?;
    if raw & INLINE_WRITER == 0 {
        return Ok(None);
    }
    let (_, after_key) = key_at(p, at)?;
    get_u64(p, after_key).map(Some)
}

/// The inline MVCC writer of leaf cell `i`, if `Flags::inline_writer` is set.
#[inline]
pub fn inline_writer(p: &[u8], i: usize) -> Result<Option<u64>> {
    inline_writer_raw(p, i).map_err(PageErr::into_limbo)
}

#[inline]
fn value_raw(p: &[u8], i: usize) -> PageResult<&[u8]> {
    leaf_cell_raw(p, i).map(|(_, _, v)| v)
}

/// The value of leaf cell `i`.
pub fn value(p: &[u8], i: usize) -> Result<&[u8]> {
    value_raw(p, i).map_err(PageErr::into_limbo)
}

#[inline]
fn child_raw(p: &[u8], i: usize) -> PageResult<u64> {
    let (_, at) = key_at(p, cell_offset(p, i)?)?;
    get_u64(p, at)
}

/// The child of inner cell `i`: keys from its key up to the next cell's.
pub fn child(p: &[u8], i: usize) -> Result<u64> {
    child_raw(p, i).map_err(PageErr::into_limbo)
}

#[inline]
fn high_raw(p: &[u8]) -> PageResult<Option<&[u8]>> {
    let at = usize::from(get_u16(p, 6)?);
    if at == 0 {
        return Ok(None);
    }
    key_at(p, at).map(|(k, _)| Some(k))
}

/// The page's upper bound (none: unbounded).
pub fn high(p: &[u8]) -> Result<Option<&[u8]>> {
    high_raw(p).map_err(PageErr::into_limbo)
}

/// Whether `key` is at or past the page's upper bound: its place is to the right.
pub fn beyond(p: &[u8], key: &[u8], cmp: Compare) -> Result<bool> {
    Ok(high_raw(p)
        .map_err(PageErr::into_limbo)?
        .is_some_and(|h| cmp(key, h) != Ordering::Less))
}

fn search_raw(p: &[u8], key: &[u8], cmp: Compare) -> PageResult<std::result::Result<usize, usize>> {
    let (mut lo, mut hi) = (0usize, count_raw(p)?);
    while lo < hi {
        let mid = lo
            .checked_add(hi.checked_sub(lo).ok_or(PageErr::Overflow)? / 2)
            .ok_or(PageErr::Overflow)?;
        match cmp(key_raw(p, mid)?, key) {
            Ordering::Less => lo = mid.checked_add(1).ok_or(PageErr::Overflow)?,
            Ordering::Greater => hi = mid,
            Ordering::Equal => return Ok(Ok(mid)),
        }
    }
    Ok(Err(lo))
}

/// Where `key` is among the cells (`Ok`), or where it would go (`Err`).
pub fn search(p: &[u8], key: &[u8], cmp: Compare) -> Result<std::result::Result<usize, usize>> {
    search_raw(p, key, cmp).map_err(PageErr::into_limbo)
}

/// The child of an inner page whose keys include `key`.
pub fn route(p: &[u8], key: &[u8], cmp: Compare) -> Result<u64> {
    (|| -> PageResult<u64> {
        match search_raw(p, key, cmp)? {
            Ok(i) => child_raw(p, i),
            Err(0) => first_raw(p),
            Err(i) => child_raw(p, i.checked_sub(1).ok_or(PageErr::Overflow)?),
        }
    })()
    .map_err(PageErr::into_limbo)
}

/// What a cell carries after its key.
#[derive(Clone, Copy, Debug)]
pub enum Tail<'a> {
    /// A leaf's value.
    Value(&'a [u8]),
    /// A leaf's value preceded by an 8-byte little-endian MVCC writer (`TX | id` or committed `ts`).
    InlineValue { writer: u64, value: &'a [u8] },
    /// An inner page's child.
    Child(u64),
    /// Nothing: the upper bound.
    Bound,
}

#[inline]
fn cell_len(key: &[u8], tail: Tail) -> PageResult<usize> {
    if key.len() > usize::from(KEY_LEN) {
        return Err(PageErr::TooBig);
    }
    let tail = match tail {
        Tail::Value(v) => v.len().checked_add(2).ok_or(PageErr::Overflow)?,
        Tail::InlineValue { value, .. } => value
            .len()
            .checked_add(INLINE_WRITER_BYTES)
            .and_then(|n| n.checked_add(2))
            .ok_or(PageErr::Overflow)?,
        Tail::Child(_) => 8,
        Tail::Bound => 0,
    };
    key.len()
        .checked_add(2)
        .and_then(|n| n.checked_add(tail))
        .ok_or(PageErr::Overflow)
}

/// Whether a cell of `key` and `tail` fits any page: larger rows are refused (`TooBig`).
pub fn fits(key: &[u8], tail: Tail) -> Result<bool> {
    Ok(cell_len(key, tail).map_err(PageErr::into_limbo)? <= MAX_CELL)
}

/// Whether `(key, value)` plus an 8-byte inline MVCC writer fits inside [`MAX_CELL`].
#[inline]
pub fn fits_inline_writer(key: &[u8], value: &[u8]) -> Result<bool> {
    Ok(
        cell_len(key, Tail::InlineValue { writer: 0, value }).map_err(PageErr::into_limbo)?
            <= MAX_CELL,
    )
}

/// Writes a cell into the free space below the cells; where it begins, or None without room.
fn put_cell(
    p: &mut [u8],
    key: &[u8],
    tail: Tail,
    flags: Flags,
    slots_after: usize,
) -> PageResult<Option<usize>> {
    let eff_flags = match tail {
        Tail::InlineValue { .. } => {
            if flags.removed {
                return Err(PageErr::Corrupt("inline_writer cell cannot be removed"));
            }
            Flags::inline_live()
        }
        Tail::Value(_) | Tail::Child(_) | Tail::Bound => {
            if flags.inline_writer {
                return Err(PageErr::Corrupt(
                    "inline_writer flag set without Tail::InlineValue",
                ));
            }
            flags
        }
    };
    let len = cell_len(key, tail)?;
    let top = content(p)?;
    let floor = slot_at(slots_after)?;
    let Some(at) = top.checked_sub(len).filter(|&at| at >= floor) else {
        return Ok(None);
    };
    set_u16(p, at, to_u16(key.len())? | eff_flags.bits())?;
    let key_start = at.checked_add(2).ok_or(PageErr::Overflow)?;
    let key_end = key_start.checked_add(key.len()).ok_or(PageErr::Overflow)?;
    p.get_mut(key_start..key_end)
        .ok_or(PageErr::Corrupt("a key past the page"))?
        .copy_from_slice(key);
    match tail {
        Tail::Value(v) => {
            set_u16(p, key_end, to_u16(v.len())?)?;
            let start = key_end.checked_add(2).ok_or(PageErr::Overflow)?;
            let end = start.checked_add(v.len()).ok_or(PageErr::Overflow)?;
            p.get_mut(start..end)
                .ok_or(PageErr::Corrupt("a value past the page"))?
                .copy_from_slice(v);
        }
        Tail::InlineValue { writer, value } => {
            set_u64(p, key_end, writer)?;
            let vlen_off = key_end
                .checked_add(INLINE_WRITER_BYTES)
                .ok_or(PageErr::Overflow)?;
            set_u16(p, vlen_off, to_u16(value.len())?)?;
            let start = vlen_off.checked_add(2).ok_or(PageErr::Overflow)?;
            let end = start.checked_add(value.len()).ok_or(PageErr::Overflow)?;
            p.get_mut(start..end)
                .ok_or(PageErr::Corrupt("a value past the page"))?
                .copy_from_slice(value);
        }
        Tail::Child(c) => set_u64(p, key_end, c)?,
        Tail::Bound => {}
    }
    set_u16(p, 4, to_u16(at)?)?;
    Ok(Some(at))
}

/// Whether an `INLINE_WRITER` word still names its transaction (`TX | id`) rather than the
/// commit timestamp its commit stamped in.
#[inline]
pub fn unstamped(writer: u64) -> bool {
    (writer & TX_WRITER_BIT) != 0
}

#[inline]
fn should_strip_inline(writer: u64, strip_le_ts: Option<u64>) -> bool {
    strip_le_ts.is_some_and(|lwm| (writer & TX_WRITER_BIT) == 0 && writer <= lwm)
}

/// Inserts a cell at slot `at` (cells from `at` on move one slot up): whether it had room, after
/// compacting if what deletions freed was needed.
pub fn insert(p: &mut [u8], at: usize, key: &[u8], tail: Tail) -> Result<bool> {
    insert_flagged(p, at, key, tail, Flags::default())
}

/// Total byte footprint of all live cells and upper bound on `p` (excluding header and slot array),
/// accounting for any committed inline-writer cells eligible for stripping at `strip_le_ts`.
fn live_content_bytes(p: &[u8], n: usize, strip_le_ts: Option<u64>) -> PageResult<usize> {
    let page_kind = kind_raw(p)?;
    let mut live = match high_raw(p)? {
        Some(h) => cell_len(h, Tail::Bound)?,
        None => 0usize,
    };
    for i in 0..n {
        let k = key_raw(p, i)?;
        let t = match page_kind {
            Kind::Leaf => {
                let (_, iw, v) = leaf_cell_raw(p, i)?;
                match iw {
                    Some(w) if !should_strip_inline(w, strip_le_ts) => Tail::InlineValue {
                        writer: w,
                        value: v,
                    },
                    _ => Tail::Value(v),
                }
            }
            Kind::Inner => Tail::Child(child_raw(p, i)?),
        };
        live = live.checked_add(cell_len(k, t)?).ok_or(PageErr::Overflow)?;
    }
    Ok(live)
}

fn insert_flagged_raw(
    p: &mut [u8],
    at: usize,
    key: &[u8],
    tail: Tail,
    flags: Flags,
    strip_le_ts: Option<u64>,
) -> PageResult<bool> {
    let n = count_raw(p)?;
    if at > n || matches!(tail, Tail::Bound) {
        return Err(PageErr::Corrupt("an insert past the cells"));
    }
    let after = n.checked_add(1).ok_or(PageErr::Overflow)?;
    let offset = match put_cell(p, key, tail, flags, after)? {
        Some(offset) => offset,
        None => {
            let need = cell_len(key, tail)?;
            let floor = slot_at(after)?;
            let live = live_content_bytes(p, n, strip_le_ts)?;
            let required = floor
                .checked_add(live)
                .and_then(|v| v.checked_add(need))
                .ok_or(PageErr::Overflow)?;
            if required > p.len() {
                return Ok(false);
            }
            compact_raw(p, strip_le_ts)?;
            match put_cell(p, key, tail, flags, after)? {
                Some(offset) => offset,
                None => return Ok(false),
            }
        }
    };
    // The slots from `at` move up by one, last first.
    let mut i = n;
    while i > at {
        let prev = i.checked_sub(1).ok_or(PageErr::Overflow)?;
        let v = get_u16(p, slot_at(prev)?)?;
        set_u16(p, slot_at(i)?, v)?;
        i = prev;
    }
    set_u16(p, slot_at(at)?, to_u16(offset)?)?;
    set_u16(p, 2, to_u16(after)?)?;
    Ok(true)
}

/// [`insert`], the cell with `flags`.
pub fn insert_flagged(
    p: &mut [u8],
    at: usize,
    key: &[u8],
    tail: Tail,
    flags: Flags,
) -> Result<bool> {
    insert_flagged_raw(p, at, key, tail, flags, None).map_err(PageErr::into_limbo)
}

/// [`insert_flagged`], stripping committed `INLINE_WRITER` cells `<= lwm` on compaction.
pub fn insert_flagged_with_lwm(
    p: &mut [u8],
    at: usize,
    key: &[u8],
    tail: Tail,
    flags: Flags,
    strip_le_ts: Option<u64>,
) -> Result<bool> {
    insert_flagged_raw(p, at, key, tail, flags, strip_le_ts).map_err(PageErr::into_limbo)
}

fn remove_raw(p: &mut [u8], at: usize) -> PageResult<()> {
    let n = count_raw(p)?;
    if at >= n {
        return Err(PageErr::Corrupt("a removal past the cells"));
    }
    let last = n.checked_sub(1).ok_or(PageErr::Overflow)?;
    let mut i = at;
    while i < last {
        let next = i.checked_add(1).ok_or(PageErr::Overflow)?;
        let v = get_u16(p, slot_at(next)?)?;
        set_u16(p, slot_at(i)?, v)?;
        i = next;
    }
    set_u16(p, 2, to_u16(last)?)
}

/// Removes the cell at slot `at`; its bytes are reclaimed by the next compaction.
pub fn remove(p: &mut [u8], at: usize) -> Result<()> {
    remove_raw(p, at).map_err(PageErr::into_limbo)
}

/// Replaces leaf cell `at`'s value, keeping its flags (and inline writer, if any): whether it had
/// room.
pub fn replace(p: &mut [u8], at: usize, value: &[u8]) -> Result<bool> {
    let (flags, iw, _) = leaf_cell(p, at)?;
    if let Some(writer) = iw {
        (|| -> PageResult<bool> {
            let key: SmallVec<[u8; 32]> = SmallVec::from_slice(key_raw(p, at)?);
            let old: SmallVec<[u8; 128]> = SmallVec::from_slice(value_raw(p, at)?);
            remove_raw(p, at)?;
            if insert_flagged_raw(
                p,
                at,
                &key,
                Tail::InlineValue { writer, value },
                flags,
                None,
            )? {
                return Ok(true);
            }
            if !insert_flagged_raw(
                p,
                at,
                &key,
                Tail::InlineValue {
                    writer,
                    value: &old,
                },
                flags,
                None,
            )? {
                return Err(PageErr::Corrupt("a cell that no longer fits"));
            }
            Ok(false)
        })()
        .map_err(PageErr::into_limbo)
    } else {
        replace_flagged(p, at, value, flags)
    }
}

/// Replaces leaf cell `at`'s value and flags: whether it had room (without, the cell is as it was).
pub fn replace_flagged(p: &mut [u8], at: usize, value: &[u8], flags: Flags) -> Result<bool> {
    (|| -> PageResult<bool> {
        let key: SmallVec<[u8; 32]> = SmallVec::from_slice(key_raw(p, at)?);
        let (old_flags, old_writer, old_val) = leaf_cell_raw(p, at)?;
        let old: SmallVec<[u8; 128]> = SmallVec::from_slice(old_val);
        remove_raw(p, at)?;
        if insert_flagged_raw(p, at, &key, Tail::Value(value), flags, None)? {
            return Ok(true);
        }
        // No room for the new value: the old goes back, which had room.
        let old_tail = match old_writer {
            Some(writer) => Tail::InlineValue {
                writer,
                value: &old,
            },
            None => Tail::Value(&old),
        };
        if !insert_flagged_raw(p, at, &key, old_tail, old_flags, None)? {
            return Err(PageErr::Corrupt("a cell that no longer fits"));
        }
        Ok(false)
    })()
    .map_err(PageErr::into_limbo)
}

fn compact_raw(p: &mut [u8], strip_le_ts: Option<u64>) -> PageResult<()> {
    if p.len() == PAGE_SIZE {
        let mut image = [0u8; PAGE_SIZE];
        image.copy_from_slice(p);
        rebuild(p, &image, strip_le_ts)
    } else {
        let image = p.to_vec();
        rebuild(p, &image, strip_le_ts)
    }
}

/// The page's cells, upper bound and header, rewritten with no space between the cells.
pub fn compact(p: &mut [u8]) -> Result<()> {
    compact_raw(p, None).map_err(PageErr::into_limbo)
}

/// Compacts `p` while stripping any committed `INLINE_WRITER` cell with `writer <= strip_le_ts`
/// back into a plain unversioned cell (`Flags::default()`), reclaiming 8 bytes per cell.
pub fn compact_stripping_inline(p: &mut [u8], strip_le_ts: u64) -> Result<()> {
    compact_raw(p, Some(strip_le_ts)).map_err(PageErr::into_limbo)
}

/// Writes `image`'s header, upper bound and cells into `p`, the cells end to end; it touches the
/// cells directly, so nothing it calls compacts again.
fn rebuild(p: &mut [u8], image: &[u8], strip_le_ts: Option<u64>) -> PageResult<()> {
    let kind = kind_raw(image)?;
    let n = count_raw(image)?;
    init_raw(p, kind, first_raw(image)?)?;
    set_level_raw(p, level_raw(image)?)?;
    set_right_raw(p, right_raw(image)?)?;
    if let Some(h) = high_raw(image)? {
        let at = put_cell(p, h, Tail::Bound, Flags::default(), n)?
            .ok_or(PageErr::Corrupt("no room for the bound"))?;
        set_u16(p, 6, to_u16(at)?)?;
    }
    for i in 0..n {
        let k = key_raw(image, i)?;
        let (tail, flags) = match kind {
            Kind::Leaf => {
                let (f, iw, v) = leaf_cell_raw(image, i)?;
                match iw {
                    Some(w) if should_strip_inline(w, strip_le_ts) => {
                        (Tail::Value(v), Flags::default())
                    }
                    Some(w) => (
                        Tail::InlineValue {
                            writer: w,
                            value: v,
                        },
                        f,
                    ),
                    None => (Tail::Value(v), f),
                }
            }
            Kind::Inner => (Tail::Child(child_raw(image, i)?), flags_raw(image, i)?),
        };
        let at = put_cell(p, k, tail, flags, n)?
            .ok_or(PageErr::Corrupt("cells that no longer fit their page"))?;
        set_u16(p, slot_at(i)?, to_u16(at)?)?;
    }
    set_u16(p, 2, to_u16(n)?)
}

fn set_high_raw(p: &mut [u8], high: Option<&[u8]>) -> PageResult<()> {
    let Some(h) = high else {
        return set_u16(p, 6, 0);
    };
    let n = count_raw(p)?;
    let at = match put_cell(p, h, Tail::Bound, Flags::default(), n)? {
        Some(at) => at,
        None => {
            set_u16(p, 6, 0)?;
            compact_raw(p, None)?;
            put_cell(p, h, Tail::Bound, Flags::default(), n)?
                .ok_or(PageErr::Corrupt("no room for the bound"))?
        }
    };
    set_u16(p, 6, to_u16(at)?)
}

/// Sets the page's upper bound (none: unbounded); it must fit, as a key of a cell that did.
pub fn set_high(p: &mut [u8], high: Option<&[u8]>) -> Result<()> {
    set_high_raw(p, high).map_err(PageErr::into_limbo)
}

/// A cell of a page being split.
struct Moved<'a> {
    key: &'a [u8],
    tail: Tail<'a>,
    flags: Flags,
    size: usize,
}

/// Splits the full page `p` into it and `right` (page `right_no`, which takes the upper keys, the
/// right link and the upper bound) with the cell of `key`, `tail` and `flags` inserted where it
/// belongs; returns the separator, `right`'s lower bound. A leaf keeps its separator as `right`'s
/// first cell; an inner page moves it up, its child becoming `right`'s first child.
///
/// The halves are chosen by bytes, the new cell counted (AC-NS.2.4): the split falls at the first
/// cell past half the cells' bytes. Each half then holds at most half the bytes plus one cell and
/// one bound, which [`MAX_CELL`] (a quarter page with its slot) keeps within a page; a split by
/// count leaves no room once cells near [`MAX_CELL`] gather on one side.
/// Split behavior controls for [`split_with_lwm`].
#[derive(Clone, Copy, Debug, Default)]
pub struct SplitOpts {
    /// Strip committed `INLINE_WRITER` metadata (`writer <= ts`) back to plain cells during split.
    pub strip_le_ts: Option<u64>,
    /// True when consecutive inserts landed immediately adjacent on this leaf, indicating a
    /// partitioned sequential append whose trapped trailing keys should be ejected onto `right`.
    pub sequential_at_ins: bool,
}

pub fn split(
    p: &mut [u8],
    right: &mut [u8],
    right_no: u64,
    new: (&[u8], Tail, Flags),
    cmp: Compare,
) -> Result<Vec<u8>> {
    split_with_lwm(p, right, right_no, new, cmp, SplitOpts::default())
}

/// [`split`], applying [`SplitOpts`] (LWM inline-writer stripping and partitioned-sequential
/// right-edge leaf split) while building the two halves.
pub fn split_with_lwm(
    p: &mut [u8],
    right: &mut [u8],
    right_no: u64,
    new: (&[u8], Tail, Flags),
    cmp: Compare,
    opts: SplitOpts,
) -> Result<Vec<u8>> {
    if p.len() == PAGE_SIZE {
        let mut stack_image = [0u8; PAGE_SIZE];
        stack_image.copy_from_slice(p);
        split_from_image(&stack_image, p, right, right_no, new, cmp, opts)
    } else {
        let heap_image = p.to_vec();
        split_from_image(&heap_image, p, right, right_no, new, cmp, opts)
    }
    .map_err(PageErr::into_limbo)
}

fn split_from_image(
    image: &[u8],
    p: &mut [u8],
    right: &mut [u8],
    right_no: u64,
    new: (&[u8], Tail, Flags),
    cmp: Compare,
    opts: SplitOpts,
) -> PageResult<Vec<u8>> {
    let strip_le_ts = opts.strip_le_ts;
    let kind = kind_raw(image)?;
    let n = count_raw(image)?;
    // Inline stack buffer holds up to 128 cells (typical 4 KiB leaf holds ~60-90 cells).
    let mut cells: SmallVec<[Moved<'_>; 128]> = SmallVec::new();
    if n.saturating_add(1) > cells.capacity() {
        cells.reserve(n.saturating_add(1).saturating_sub(cells.capacity()));
    }
    let mut total = 0usize;
    for i in 0..n {
        let k = key_raw(image, i)?;
        let (t, f) = match kind {
            Kind::Leaf => {
                let (fl, iw, v) = leaf_cell_raw(image, i)?;
                match iw {
                    Some(w) if should_strip_inline(w, strip_le_ts) => {
                        (Tail::Value(v), Flags::default())
                    }
                    Some(w) => (
                        Tail::InlineValue {
                            writer: w,
                            value: v,
                        },
                        fl,
                    ),
                    None => (Tail::Value(v), fl),
                }
            }
            Kind::Inner => (Tail::Child(child_raw(image, i)?), flags_raw(image, i)?),
        };
        let sz = cell_len(k, t)?.checked_add(SLOT).ok_or(PageErr::Overflow)?;
        total = total.checked_add(sz).ok_or(PageErr::Overflow)?;
        cells.push(Moved {
            key: k,
            tail: t,
            flags: f,
            size: sz,
        });
    }
    let at = match search_raw(image, new.0, cmp)? {
        Ok(_) => return Err(PageErr::Corrupt("a split inserting a key the page holds")),
        Err(i) => i,
    };
    if at > cells.len() {
        return Err(PageErr::Corrupt("a split's cell past the page"));
    }
    let new_sz = cell_len(new.0, new.1)?
        .checked_add(SLOT)
        .ok_or(PageErr::Overflow)?;
    total = total.checked_add(new_sz).ok_or(PageErr::Overflow)?;
    cells.insert(
        at,
        Moved {
            key: new.0,
            tail: new.1,
            flags: new.2,
            size: new_sz,
        },
    );
    let last = cells
        .len()
        .checked_sub(1)
        .filter(|&l| l >= 1)
        .ok_or(PageErr::Corrupt("a split of fewer than two cells"))?;
    let mut mid_opt: Option<usize> = None;
    let right_edge_split =
        kind == Kind::Leaf && (at >= last.saturating_sub(1) || (opts.sequential_at_ins && at > 0));
    if right_edge_split {
        // Right-edge sequential leaf split (`at == last`) or partitioned-sequential append
        // (`at < last` with consecutive inserts at `at - 1`, `at`): split immediately after the
        // appended run (`cand = at + 1`, or `last` at the true edge) so trapped higher-partition
        // keys move onto `right` in one split (`AC-NS.2.4`), adjusting only if either half plus
        // its bound key exceeds `PAGE_SIZE`.
        let usable = PAGE_SIZE.saturating_sub(HEADER);
        let old_high_bytes = match high_raw(image)? {
            Some(h) => cell_len(h, Tail::Bound)?,
            None => 0,
        };
        let initial_cand = if at == last {
            last
        } else {
            at.saturating_add(1).min(last)
        };
        let mut left_bytes = 0usize;
        for c in cells.get(..initial_cand).unwrap_or_default() {
            left_bytes = left_bytes.checked_add(c.size).ok_or(PageErr::Overflow)?;
        }
        let mut right_bytes = total.saturating_sub(left_bytes);
        let mut cand = initial_cand;
        // Each step moves `cand` one cell; a page whose halves fit no separator would swing it
        // between two cells forever, so the walk ends after one step per cell.
        let mut steps = cells.len();
        while let Some(c) = cells.get(cand) {
            let Some(left_steps) = steps.checked_sub(1) else {
                break;
            };
            steps = left_steps;
            let sep_bytes = cell_len(c.key, Tail::Bound)?;
            let left_need = left_bytes.checked_add(sep_bytes).ok_or(PageErr::Overflow)?;
            let right_need = right_bytes
                .checked_add(old_high_bytes)
                .ok_or(PageErr::Overflow)?;
            if left_need <= usable && right_need <= usable {
                mid_opt = Some(cand);
                break;
            }
            if left_need > usable {
                if cand <= 1 {
                    break;
                }
                cand = cand.saturating_sub(1);
                if let Some(moved) = cells.get(cand) {
                    left_bytes = left_bytes.saturating_sub(moved.size);
                    right_bytes = right_bytes.saturating_add(moved.size);
                }
            } else {
                // `right_need > usable`: advance `cand` right so `right` fits.
                if cand >= last {
                    break;
                }
                if let Some(moved) = cells.get(cand) {
                    left_bytes = left_bytes.saturating_add(moved.size);
                    right_bytes = right_bytes.saturating_sub(moved.size);
                }
                cand = cand.saturating_add(1);
            }
        }
    }
    let mid = match mid_opt {
        Some(m) => m,
        None => {
            let half = total.checked_div(2).unwrap_or(0);
            let mut m = 0usize;
            let mut before = 0usize;
            for c in &cells {
                let next = before.checked_add(c.size).ok_or(PageErr::Overflow)?;
                if next > half {
                    break;
                }
                before = next;
                m = m.checked_add(1).ok_or(PageErr::Overflow)?;
            }
            m.clamp(1, last)
        }
    };
    let sep = cells
        .get(mid)
        .ok_or(PageErr::Corrupt("a split point past the cells"))?;
    let separator = sep.key.to_vec();
    let (right_first, from) = match (kind, sep.tail) {
        (Kind::Leaf, _) => (0, mid),
        (Kind::Inner, Tail::Child(c)) => (c, mid.checked_add(1).ok_or(PageErr::Overflow)?),
        (Kind::Inner, _) => return Err(PageErr::Corrupt("an inner page's cell without a child")),
    };
    let full = PageErr::Corrupt("half a split page without room for its cell");
    init_raw(right, kind, right_first)?;
    set_level_raw(right, level_raw(image)?)?;
    set_right_raw(right, right_raw(image)?)?;
    set_high_raw(right, high_raw(image)?)?;
    for (j, c) in cells.get(from..).unwrap_or_default().iter().enumerate() {
        if !insert_flagged_raw(right, j, c.key, c.tail, c.flags, None)? {
            return Err(full);
        }
    }
    init_raw(p, kind, first_raw(image)?)?;
    set_level_raw(p, level_raw(image)?)?;
    set_right_raw(p, Some(right_no))?;
    set_high_raw(p, Some(&separator))?;
    for (j, c) in cells.get(..mid).unwrap_or_default().iter().enumerate() {
        if !insert_flagged_raw(p, j, c.key, c.tail, c.flags, None)? {
            return Err(full);
        }
    }
    Ok(separator)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn bytes(a: &[u8], b: &[u8]) -> Ordering {
        a.cmp(b)
    }

    fn leaf() -> Vec<u8> {
        let mut p = vec![0u8; PAGE_SIZE];
        init(&mut p, Kind::Leaf, 0).unwrap();
        p
    }

    fn cells(p: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        (0..count(p).unwrap())
            .map(|i| (key(p, i).unwrap().to_vec(), value(p, i).unwrap().to_vec()))
            .collect()
    }

    /// Do: insert, replace and remove random keys in a leaf, compacting when full. Expect: the
    /// page's cells, in order, are a sorted map's; inserts refused only when the page is full.
    #[test]
    fn a_leaf_keeps_its_cells_as_a_sorted_map_does() {
        let cmp: Compare = &bytes;
        let mut p = leaf();
        let mut model = BTreeMap::new();
        let mut seed = 7u64;
        for _ in 0..5_000 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let k = format!("k{:04}", (seed >> 33) % 300).into_bytes();
            let v = vec![b'v'; usize::try_from((seed >> 20) % 40).unwrap()];
            match (seed >> 60) % 3 {
                0 | 1 => match search(&p, &k, cmp).unwrap() {
                    Ok(i) => {
                        if replace(&mut p, i, &v).unwrap() {
                            model.insert(k, v);
                        }
                    }
                    Err(i) => {
                        if insert(&mut p, i, &k, Tail::Value(&v)).unwrap() {
                            model.insert(k, v);
                        } else {
                            assert!(model.len() > 20, "refused with {} cells", model.len());
                        }
                    }
                },
                _ => {
                    if let Ok(i) = search(&p, &k, cmp).unwrap() {
                        remove(&mut p, i).unwrap();
                        model.remove(&k);
                    }
                }
            }
            assert_eq!(cells(&p), model.clone().into_iter().collect::<Vec<_>>());
        }
    }

    /// Do: fill a leaf and split it, then an inner page. Expect: the leaf's cells divided in order
    /// at the separator, the left bound by it and linked to the right, the right taking the old
    /// bound; the inner page's separator moved up, its child the right page's first.
    #[test]
    fn a_split_divides_cells_at_the_separator_and_links_the_halves() {
        let cmp: Compare = &bytes;
        let mut p = leaf();
        set_high(&mut p, Some(b"zz")).unwrap();
        set_right(&mut p, Some(99)).unwrap();
        let mut i = 0;
        while insert(
            &mut p,
            i,
            format!("k{i:04}").as_bytes(),
            Tail::Value(&[1; 30]),
        )
        .unwrap()
        {
            i += 1;
        }
        let mut all = cells(&p);
        all.push((b"k0050z".to_vec(), vec![1; 30]));
        all.sort();
        let mut r = vec![0u8; PAGE_SIZE];
        let sep = split(
            &mut p,
            &mut r,
            5,
            (b"k0050z", Tail::Value(&[1; 30]), Flags::default()),
            cmp,
        )
        .unwrap();
        let (left, right_cells) = (cells(&p), cells(&r));
        assert_eq!([left.clone(), right_cells.clone()].concat(), all);
        assert!(
            left.len().abs_diff(right_cells.len()) <= 1,
            "equal cells split evenly"
        );
        assert_eq!(sep, right_cells[0].0);
        assert_eq!(high(&p).unwrap(), Some(sep.as_slice()));
        assert_eq!(right(&p).unwrap(), Some(5));
        assert_eq!(high(&r).unwrap(), Some(&b"zz"[..]));
        assert_eq!(right(&r).unwrap(), Some(99));
        assert!(beyond(&p, &sep, cmp).unwrap() && !beyond(&p, &left[0].0, cmp).unwrap());

        let mut inner = vec![0u8; PAGE_SIZE];
        init(&mut inner, Kind::Inner, 1).unwrap();
        for c in 0..10u64 {
            let k = format!("s{c:02}");
            insert(
                &mut inner,
                usize::try_from(c).unwrap(),
                k.as_bytes(),
                Tail::Child(10 + c),
            )
            .unwrap();
        }
        let mut r = vec![0u8; PAGE_SIZE];
        let sep = split(
            &mut inner,
            &mut r,
            6,
            (b"s10", Tail::Child(20), Flags::default()),
            cmp,
        )
        .unwrap();
        assert_eq!(sep, b"s05");
        assert_eq!(first(&r).unwrap(), 15);
        assert_eq!(count(&inner).unwrap() + count(&r).unwrap(), 10);
        assert_eq!(route(&r, b"s10", cmp).unwrap(), 20);
        assert_eq!(route(&inner, b"s00", cmp).unwrap(), 10);
        assert_eq!(route(&inner, b"a", cmp).unwrap(), 1);
        assert_eq!(route(&r, b"s07", cmp).unwrap(), 17);
    }

    /// Do: flag cells versioned and removed, then remove, compact, replace and split around them.
    /// Expect: each cell keeps its flags through all of it; its key and value unchanged.
    #[test]
    fn flags_stay_with_their_cells_through_compaction_and_splits() {
        let mut p = leaf();
        let flag = |i: usize| Flags {
            versioned: i.is_multiple_of(2),
            removed: i.is_multiple_of(3),
            inline_writer: false,
        };
        let mut i = 0;
        while insert_flagged(
            &mut p,
            i,
            format!("k{i:04}").as_bytes(),
            Tail::Value(&[2; 20]),
            flag(i),
        )
        .unwrap()
        {
            i += 1;
        }
        remove(&mut p, 1).unwrap();
        compact(&mut p).unwrap();
        assert!(replace(&mut p, 0, &[3; 10]).unwrap());
        let check = |p: &[u8]| {
            for j in 0..count(p).unwrap() {
                let k = std::str::from_utf8(key(p, j).unwrap()).unwrap();
                let n: usize = k[1..].parse().unwrap();
                assert_eq!(flags(p, j).unwrap(), flag(n), "{k}");
            }
        };
        check(&p);
        let mut r = vec![0u8; PAGE_SIZE];
        let new = format!("k{:04}", 9998);
        split(
            &mut p,
            &mut r,
            2,
            (new.as_bytes(), Tail::Value(&[2; 20]), flag(9998)),
            &bytes,
        )
        .unwrap();
        check(&p);
        check(&r);
        set_flags(&mut r, 0, Flags::default()).unwrap();
        assert_eq!(flags(&r, 0).unwrap(), Flags::default());
        assert!(key(&r, 0).unwrap().starts_with(b"k"));
    }

    /// Do: fill a bounded leaf with small cells and cells of the largest size, gathered at its
    /// upper end, then split it inserting another of the largest at each place. Expect: every
    /// split fits both halves, its cells all kept in order (AC-NS.2.4: values that overflow fill
    /// cells to the largest size).
    #[test]
    fn ns2_4_splits_by_bytes_fit_cells_of_the_largest_size() {
        let cmp: Compare = &bytes;
        let big = |k: &[u8]| vec![7u8; MAX_CELL - 4 - k.len()];
        for small in [0usize, 1, 3, 10, 40] {
            let mut p = leaf();
            set_high(&mut p, Some(&[b'z'; 200])).unwrap();
            let mut n = 0;
            for i in 0..small {
                let k = format!("a{i:04}");
                if !insert(&mut p, n, k.as_bytes(), Tail::Value(&[1; 8])).unwrap() {
                    break;
                }
                n += 1;
            }
            for i in 0..4 {
                let k = format!("m{i:04}");
                if !insert(&mut p, n, k.as_bytes(), Tail::Value(&big(k.as_bytes()))).unwrap() {
                    break;
                }
                n += 1;
            }
            for new in ["a", "a00005", "m00005", "y"] {
                let mut q = p.clone();
                let mut r = vec![0u8; PAGE_SIZE];
                let v = big(new.as_bytes());
                let sep = split(
                    &mut q,
                    &mut r,
                    3,
                    (new.as_bytes(), Tail::Value(&v), Flags::default()),
                    cmp,
                )
                .unwrap();
                let mut want = cells(&p);
                want.push((new.as_bytes().to_vec(), v.clone()));
                want.sort();
                assert_eq!(
                    [cells(&q), cells(&r)].concat(),
                    want,
                    "{small} small, {new}"
                );
                assert_eq!(sep, cells(&r)[0].0);
            }
        }
    }

    /// Do: read a page whose header points past its end. Expect: a typed error, no panic.
    #[test]
    fn a_damaged_page_is_refused_as_corrupt() {
        let mut p = leaf();
        insert(&mut p, 0, b"a", Tail::Value(b"b")).unwrap();
        set_u16(&mut p, HEADER, 4095).unwrap();
        assert!(matches!(key(&p, 0), Err(LimboError::Corrupt(_))));
        assert!(matches!(key(&p, 5), Err(LimboError::Corrupt(_))));
    }

    /// Do: fill both a rightmost leaf (`right == None`) and an interior leaf (`right == Some(99)`)
    /// sequentially, then split on a key strictly past the highest cell (`at == last`), including
    /// a tightly packed leaf whose new separator `high_key` forces backing off by one cell.
    /// Expect: the left leaf stays packed near full, the new key lands on the right leaf, all
    /// cells stay ordered, and tight high-key back-off satisfies `AC-NS.2.4` with zero overflow.
    #[test]
    fn right_edge_sequential_leaf_split_packs_left_full_and_backs_off_for_high_key() {
        let cmp: Compare = &bytes;
        for (bounded, old_high, old_right) in
            [(false, None, None), (true, Some(&b"zz"[..]), Some(99u64))]
        {
            let mut p = leaf();
            if let Some(h) = old_high {
                set_high(&mut p, Some(h)).unwrap();
            }
            if let Some(rn) = old_right {
                set_right(&mut p, Some(rn)).unwrap();
            }
            let mut i = 0usize;
            while insert(
                &mut p,
                i,
                format!("k{i:04}").as_bytes(),
                Tail::Value(&[1; 30]),
            )
            .unwrap()
            {
                i += 1;
            }
            let existing = count(&p).unwrap();
            let mut all = cells(&p);
            all.push((b"k9999".to_vec(), vec![1; 30]));
            let mut r = vec![0u8; PAGE_SIZE];
            let sep = split(
                &mut p,
                &mut r,
                7,
                (b"k9999", Tail::Value(&[1; 30]), Flags::default()),
                cmp,
            )
            .unwrap();
            let (left, right_cells) = (cells(&p), cells(&r));
            assert_eq!([left.clone(), right_cells.clone()].concat(), all);
            assert!(
                left.len() >= existing - 1,
                "bounded={bounded}: expected left packed (>= {}), got {} vs right {}",
                existing - 1,
                left.len(),
                right_cells.len()
            );
            assert!(
                right_cells.len() <= 2,
                "bounded={bounded}: expected right <= 2 cells, got {}",
                right_cells.len()
            );
            assert_eq!(sep, right_cells[0].0);
            assert_eq!(high(&p).unwrap(), Some(sep.as_slice()));
            assert_eq!(right(&p).unwrap(), Some(7));
            assert_eq!(high(&r).unwrap(), old_high);
            assert_eq!(right(&r).unwrap(), old_right);
        }

        // Tightly packed rightmost leaf (`old_high == None`) with a large new separator key:
        // left page must back off by one cell so `left + separator` still fits in `PAGE_SIZE`.
        let mut p = leaf();
        let mut i = 0usize;
        while insert(
            &mut p,
            i,
            format!("a{i:04}").as_bytes(),
            Tail::Value(&[3; 10]),
        )
        .unwrap()
        {
            i += 1;
        }
        let existing = count(&p).unwrap();
        let big_sep_key = vec![b'z'; 512];
        let mut all = cells(&p);
        all.push((big_sep_key.clone(), vec![4; 10]));
        let mut r = vec![0u8; PAGE_SIZE];
        let sep = split(
            &mut p,
            &mut r,
            11,
            (&big_sep_key, Tail::Value(&[4; 10]), Flags::default()),
            cmp,
        )
        .unwrap();
        let (left, right_cells) = (cells(&p), cells(&r));
        assert_eq!([left.clone(), right_cells.clone()].concat(), all);
        assert!(left.len() < existing, "must back off to fit 512B separator");
        assert!(left.len() > existing / 2, "must still pack far past half");
        assert_eq!(sep, right_cells[0].0);
        assert_eq!(high(&p).unwrap(), Some(sep.as_slice()));
    }

    #[test]
    fn penultimate_leaf_split_ejects_trailing_partition_sentinel() {
        let cmp: Compare = &|a: &[u8], b: &[u8]| a.cmp(b);
        let mut p = leaf();
        let sentinel = 1_000_000_001u64.to_be_bytes().to_vec();
        let val = [7u8; 40];
        assert!(insert(&mut p, 0, &sentinel, Tail::Value(&val)).unwrap());
        let mut seq = 1u64;
        loop {
            let k = seq.to_be_bytes();
            let pos = count(&p).unwrap() - 1;
            if !insert(&mut p, pos, &k, Tail::Value(&val)).unwrap() {
                break;
            }
            seq += 1;
        }
        let existing = count(&p).unwrap();
        let new_k = seq.to_be_bytes().to_vec();
        let mut expected = cells(&p);
        expected.insert(existing - 1, (new_k.clone(), val.to_vec()));
        let mut r = vec![0u8; PAGE_SIZE];
        let sep = split(
            &mut p,
            &mut r,
            19,
            (&new_k, Tail::Value(&val), Flags::default()),
            cmp,
        )
        .unwrap();
        let (left, right_cells) = (cells(&p), cells(&r));
        assert_eq!([left.clone(), right_cells.clone()].concat(), expected);
        assert_eq!(
            right_cells,
            vec![(sentinel.clone(), val.to_vec())],
            "trailing partition sentinel must be ejected alone onto right leaf"
        );
        assert_eq!(left.len(), existing);
        assert_eq!(sep, sentinel);
        assert_eq!(high(&p).unwrap(), Some(sentinel.as_slice()));
    }

    #[test]
    fn inline_writer_insert_read_compact_and_split_strip_lwm() {
        let cmp: Compare = &bytes;
        let mut p = leaf();
        // Open TX writer (bit 63 set), committed > lwm, committed <= lwm, and plain cell.
        let tx_open = TX_WRITER_BIT | 9;
        assert!(insert_flagged(
            &mut p,
            0,
            b"k0",
            Tail::InlineValue {
                writer: tx_open,
                value: b"v0-open",
            },
            Flags::inline_live(),
        )
        .unwrap());
        assert!(insert_flagged(
            &mut p,
            1,
            b"k1",
            Tail::InlineValue {
                writer: 100,
                value: b"v1-new",
            },
            Flags::inline_live(),
        )
        .unwrap());
        assert!(insert_flagged(
            &mut p,
            2,
            b"k2",
            Tail::InlineValue {
                writer: 50,
                value: b"v2-old",
            },
            Flags::inline_live(),
        )
        .unwrap());
        assert!(insert(&mut p, 3, b"k3", Tail::Value(b"v3-plain")).unwrap());

        assert_eq!(
            leaf_cell(&p, 0).unwrap(),
            (Flags::inline_live(), Some(tx_open), &b"v0-open"[..])
        );
        assert_eq!(
            leaf_cell(&p, 1).unwrap(),
            (Flags::inline_live(), Some(100), &b"v1-new"[..])
        );
        assert_eq!(
            leaf_cell(&p, 2).unwrap(),
            (Flags::inline_live(), Some(50), &b"v2-old"[..])
        );
        assert_eq!(
            leaf_cell(&p, 3).unwrap(),
            (Flags::default(), None, &b"v3-plain"[..])
        );

        // Toggling `inline_writer` in place via `set_flags` must be refused as Corrupt.
        assert!(matches!(
            set_flags(&mut p, 0, Flags::default()),
            Err(LimboError::Corrupt(_))
        ));
        assert!(matches!(
            set_flags(&mut p, 3, Flags::inline_live()),
            Err(LimboError::Corrupt(_))
        ));

        // Compact stripping committed <= 60: strips k2, keeps k0 (open TX) and k1 (100 > 60).
        compact_stripping_inline(&mut p, 60).unwrap();
        assert_eq!(
            leaf_cell(&p, 0).unwrap(),
            (Flags::inline_live(), Some(tx_open), &b"v0-open"[..])
        );
        assert_eq!(
            leaf_cell(&p, 1).unwrap(),
            (Flags::inline_live(), Some(100), &b"v1-new"[..])
        );
        assert_eq!(
            leaf_cell(&p, 2).unwrap(),
            (Flags::default(), None, &b"v2-old"[..])
        );
        assert_eq!(
            leaf_cell(&p, 3).unwrap(),
            (Flags::default(), None, &b"v3-plain"[..])
        );

        // Fill a leaf with committed inline cells (writer <= 50 and > 50), split with lwm=50.
        let mut q = leaf();
        let val = [9u8; 40];
        let mut n = 0usize;
        for i in 0..100u64 {
            let k = i.to_be_bytes();
            let writer = if i.is_multiple_of(2) { 40 } else { 80 };
            if !insert_flagged(
                &mut q,
                n,
                &k,
                Tail::InlineValue {
                    writer,
                    value: &val,
                },
                Flags::inline_live(),
            )
            .unwrap()
            {
                break;
            }
            n += 1;
        }
        let mut r = vec![0u8; PAGE_SIZE];
        let extra = (n as u64).to_be_bytes();
        let _sep = split_with_lwm(
            &mut q,
            &mut r,
            7,
            (
                &extra,
                Tail::InlineValue {
                    writer: 90,
                    value: &val,
                },
                Flags::inline_live(),
            ),
            cmp,
            SplitOpts {
                strip_le_ts: Some(50),
                sequential_at_ins: false,
            },
        )
        .unwrap();
        for side in [&q, &r] {
            for i in 0..count(side).unwrap() {
                let k = key(side, i).unwrap();
                let id = u64::from_be_bytes(k.try_into().unwrap());
                let (fl, w, v) = leaf_cell(side, i).unwrap();
                assert_eq!(v, &val[..]);
                if id == n as u64 {
                    assert_eq!((fl, w), (Flags::inline_live(), Some(90)));
                } else if id.is_multiple_of(2) {
                    assert_eq!((fl, w), (Flags::default(), None));
                } else {
                    assert_eq!((fl, w), (Flags::inline_live(), Some(80)));
                }
            }
        }
    }

    #[test]
    fn partitioned_sequential_split_ejects_trapped_trailing_keys_in_one_split() {
        let cmp: Compare = &|a, b| a.cmp(b);
        // Fill a leaf with partition-A keys (`1..=a_cnt`) followed by 8 trapped partition-B keys
        // (`1_000_000_001..=1_000_000_008`) so inserting `a_cnt + 1` overflows the page.
        let val = [7u8; 40];
        let mut p = leaf();
        let trapped = 8u64;
        for b in 1..=trapped {
            let k = (1_000_000_000u64 + b).to_be_bytes();
            assert!(insert(&mut p, (b - 1) as usize, &k, Tail::Value(&val)).unwrap());
        }
        let mut a_cnt = 0u64;
        loop {
            let next_a = a_cnt + 1;
            let k = next_a.to_be_bytes();
            if !insert(&mut p, a_cnt as usize, &k, Tail::Value(&val)).unwrap() {
                break;
            }
            a_cnt = next_a;
        }
        assert!(a_cnt >= 30);

        let mut p_seq = p.clone();
        let mut r_seq = vec![0u8; PAGE_SIZE];
        let new_k = (a_cnt + 1).to_be_bytes();
        let sep_seq = split_with_lwm(
            &mut p_seq,
            &mut r_seq,
            9,
            (&new_k, Tail::Value(&val), Flags::default()),
            cmp,
            SplitOpts {
                strip_le_ts: None,
                sequential_at_ins: true,
            },
        )
        .unwrap();
        // Sequential partitioned split ejects all 8 trapped partition-B keys onto `r_seq`,
        // keeping all partition-A keys on `p_seq` with `high_key == 1_000_000_001`.
        assert_eq!(sep_seq, 1_000_000_001u64.to_be_bytes());
        assert_eq!(count(&p_seq).unwrap(), (a_cnt + 1) as usize);
        assert_eq!(count(&r_seq).unwrap(), trapped as usize);
        assert_eq!(
            high(&p_seq).unwrap(),
            Some(&1_000_000_001u64.to_be_bytes()[..])
        );

        // Non-sequential (`sequential_at_ins = false`) preserves balanced 50/50 split.
        let mut p_bal = p;
        let mut r_bal = vec![0u8; PAGE_SIZE];
        let sep_bal = split_with_lwm(
            &mut p_bal,
            &mut r_bal,
            9,
            (&new_k, Tail::Value(&val), Flags::default()),
            cmp,
            SplitOpts {
                strip_le_ts: None,
                sequential_at_ins: false,
            },
        )
        .unwrap();
        assert_ne!(sep_bal, 1_000_000_001u64.to_be_bytes());
        assert!(count(&r_bal).unwrap() > trapped as usize);
    }
}
