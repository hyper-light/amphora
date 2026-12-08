//! Contiguous reusable transaction scratch arena, buffered writes, O(1) savepoint rollback,
//! and single-path database header metadata (`docs/CONCURRENCY_DESIGN.md`, Phase 1 Item 1.5).
//!
//! Each worker owns a reusable [`TxnArena`] backed by flat, contiguous buffers with zero
//! nested `Vec<Vec<u8>>`, zero `Arc`/`Mutex`/`RwLock`, and zero `unsafe`:
//! - `bytes`: single contiguous slab holding write keys, write values, encoded headers, and
//!   tracked read-point/read-span bounds.
//! - `writes`: flat 24-byte [`BufferedWrite`] log in mutation order (`Put`, `Remove`,
//!   `HeaderUpdate`).
//! - `ryow_slots`: generation-stamped open-addressed Robin Hood hash table (Celis, Larson &
//!   Munro, FOCS 1985, load factor `<= 3/4`) mapping `(tree, key)` to the latest index in
//!   `writes` for O(1) read-your-own-writes lookup and O(1) `reset()` via a single generation
//!   increment (zeroing slots only on `u32` generation wrap).
//! - `read_points` / `read_spans`: flat validation descriptors referencing `bytes`.
//!
//! Every capacity growth reserves its exact byte delta from [`CreditLease::reserve`] with tag
//! [`ARENA_BUDGET_TAG`] BEFORE calling `try_reserve_exact`, degrading from CLRS §17.4 `2×`
//! growth to exact-fit near the ceiling and returning [`LimboError::MemoryBudget`] with zero
//! partial mutation on refusal. [`Drop`] returns all remaining charged bytes to the parent
//! [`HierarchicalBudget`].

use super::credit_lease::{CreditLease, HierarchicalBudget};
use super::memory::Source;
use crate::error::LimboError;
use crate::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use crate::sync::Arc;
use crate::Result;
use rapidhash::fast::RapidHasher;
use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::iter::FusedIterator;
use std::mem::size_of;
use std::ops::Bound;

/// Memory budget category tag charged to [`CreditLease::reserve`] on every arena capacity growth.
pub const ARENA_BUDGET_TAG: &str = "txn_arena";

/// Reserved system tree ID for database header metadata records (`switch.rs`: tree 0 is unused by
/// SQLite root pages, which start at 1).
pub const HEADER_META_TREE: u64 = 0;

/// CLRS §17.4 dynamic-table geometric growth multiplier (`2×`).
const GROWTH_MULTIPLIER: usize = 2;
/// CLRS §17.4 dynamic-table contraction high-water multiplier (`4×` learned EWMA).
const CONTRACTION_HIGH_WATER_MULTIPLIER: u64 = 4;
/// CLRS §17.4 dynamic-table contraction target multiplier (`2×` learned EWMA).
const CONTRACTION_TARGET_MULTIPLIER: u64 = 2;
/// RFC 6298 §2.3 (Jacobson/Karels) EWMA smoothing denominator (`α = 1/8`), matching `credit_lease.rs`.
const EWMA_DENOMINATOR: u64 = 8;

/// Robin Hood open-addressing maximum load factor numerator (`3/4`, Celis/Larson/Munro FOCS 1985).
const ROBIN_HOOD_LOAD_NUM: usize = 3;
/// Robin Hood open-addressing maximum load factor denominator (`3/4`, Celis/Larson/Munro FOCS 1985).
const ROBIN_HOOD_LOAD_DEN: usize = 4;
/// Smallest power-of-two Robin Hood table holding 1 entry at load `<= 3/4` (`1/2 <= 3/4`).
const MIN_RYOW_CAP: usize = 2;

/// Packed 2-bit [`WriteKind`] tags occupying bits `[31:30]` of [`WriteMeta`].
const KIND_PUT_BITS: u32 = 0x0000_0000;
const KIND_REMOVE_BITS: u32 = 0x4000_0000;
const KIND_HEADER_BITS: u32 = 0x8000_0000;
const KIND_MASK: u32 = 0xC000_0000;
/// Lower 30 bits of [`WriteMeta`] hold the previous write index for the same key (`NO_PREV` = none).
const PREV_MASK: u32 = 0x3FFF_FFFF;
const NO_PREV: u32 = PREV_MASK;

fn next_arena_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, AtomicOrdering::Relaxed)
}

/// Atomic database header metadata committed inside the single versioned log path
/// (`docs/CONCURRENCY_DESIGN.md`, Phase 1 Item 1.5; `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.1).
///
/// Compact v1 28-byte little-endian layout (used when all 8 extended fields equal SQLite defaults):
/// - `0..4`:   magic (`b"AHDR"`)
/// - `4`:      format version (`1`)
/// - `5..8`:   reserved zero bytes (`[0, 0, 0]`)
/// - `8..12`:  `schema_cookie` (`u32` LE)
/// - `12..16`: `user_version` (`i32` LE)
/// - `16..20`: `application_id` (`i32` LE)
/// - `20..24`: `pg_next_oid` (`u32` LE; `0` for SQLite dialect, monotonic high-water for PG)
/// - `24..28`: CRC32C checksum (`u32` LE) over bytes `0..24`
///
/// Full v2 60-byte little-endian layout (used whenever any extended SQLite cookie differs from default):
/// - `0..24`:  same prefix as v1 with format version `2`
/// - `24..28`: `database_format` (`u32` LE)
/// - `28..32`: `default_page_cache_size` (`i32` LE)
/// - `32..36`: `largest_root_page_number` (`u32` LE)
/// - `36..40`: `text_encoding` (`u32` LE; `1` = UTF-8, `2` = UTF-16le, `3` = UTF-16be)
/// - `40..44`: `incremental_vacuum` (`u32` LE)
/// - `44..48`: `version_valid_for` (`u32` LE)
/// - `48..52`: `free_page_count` (`u32` LE)
/// - `52..56`: `page_size` (`u32` LE)
/// - `56..60`: CRC32C checksum (`u32` LE) over bytes `0..56`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeaderMetadata {
    pub schema_cookie: u32,
    pub user_version: i32,
    pub application_id: i32,
    pub pg_next_oid: u32,
    pub database_format: u32,
    pub default_page_cache_size: i32,
    pub largest_root_page_number: u32,
    pub text_encoding: u32,
    pub incremental_vacuum: u32,
    pub version_valid_for: u32,
    pub free_page_count: u32,
    pub page_size: u32,
}

impl Default for HeaderMetadata {
    fn default() -> Self {
        Self::new(0, 0, 0, 0)
    }
}

/// Wire format version of a decoded [`HeaderMetadata`] record (`no-implicit-states`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeaderFormat {
    /// Compact 28-byte v1 record carrying only the 4 core fields (`schema_cookie`, `user_version`,
    /// `application_id`, `pg_next_oid`).
    V1,
    /// Full 60-byte v2 record carrying all 12 database header fields.
    V2,
}

impl HeaderFormat {
    /// Returns the richer format between `self` and `other` (`V2` dominates `V1`).
    #[inline]
    #[must_use]
    pub const fn max(self, other: Self) -> Self {
        match (self, other) {
            (Self::V2, _) | (_, Self::V2) => Self::V2,
            (Self::V1, Self::V1) => Self::V1,
        }
    }
}

/// Stack-allocated encoded [`HeaderMetadata`] bytes (v1 28-byte compact or v2 60-byte full).
#[derive(Debug, Clone, Copy)]
pub enum EncodedHeader {
    V1([u8; HeaderMetadata::ENCODED_LEN]),
    V2([u8; HeaderMetadata::FULL_ENCODED_LEN]),
}

impl EncodedHeader {
    #[inline]
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            Self::V1(bytes) => bytes.as_slice(),
            Self::V2(bytes) => bytes.as_slice(),
        }
    }
}

impl HeaderMetadata {
    /// Exact encoded byte width of one compact v1 [`HeaderMetadata`] record.
    pub const ENCODED_LEN: usize = 28;
    /// Exact encoded byte width of one full v2 [`HeaderMetadata`] record carrying all 12 fields.
    pub const FULL_ENCODED_LEN: usize = 60;
    /// Compact v1 wire format version tag.
    pub const FORMAT_VERSION: u8 = 1;
    /// Full v2 wire format version tag carrying all 12 header fields.
    pub const FULL_FORMAT_VERSION: u8 = 2;
    /// Four-byte record magic (`b"AHDR"`).
    pub const MAGIC: [u8; 4] = *b"AHDR";

    /// SQLite default schema format number (`DatabaseHeader::default().schema_format`).
    pub const DEFAULT_DATABASE_FORMAT: u32 = 4;
    /// SQLite default page cache size (`CacheSize::DEFAULT`).
    pub const DEFAULT_PAGE_CACHE_SIZE: i32 = -2000;
    /// SQLite UTF-8 text encoding cookie value (`TextEncoding::Utf8`).
    pub const DEFAULT_TEXT_ENCODING: u32 = 1;
    /// SQLite default `version_valid_for` (`DatabaseHeader::default().version_valid_for`).
    pub const DEFAULT_VERSION_VALID_FOR: u32 = 3_047_000;
    /// SQLite default page size in bytes (`PageSize::DEFAULT`).
    pub const DEFAULT_PAGE_SIZE: u32 = 4096;

    /// Constructs a [`HeaderMetadata`] value from its four core fields with SQLite defaults for
    /// the remaining extended cookies.
    pub const fn new(
        schema_cookie: u32,
        user_version: i32,
        application_id: i32,
        pg_next_oid: u32,
    ) -> Self {
        Self {
            schema_cookie,
            user_version,
            application_id,
            pg_next_oid,
            database_format: Self::DEFAULT_DATABASE_FORMAT,
            default_page_cache_size: Self::DEFAULT_PAGE_CACHE_SIZE,
            largest_root_page_number: 0,
            text_encoding: Self::DEFAULT_TEXT_ENCODING,
            incremental_vacuum: 0,
            version_valid_for: Self::DEFAULT_VERSION_VALID_FOR,
            free_page_count: 0,
            page_size: Self::DEFAULT_PAGE_SIZE,
        }
    }

    /// Imports all 11 SQLite cookies plus `version_valid_for` and `pg_next_oid` from a legacy
    /// pager page-1 [`crate::storage::sqlite3_ondisk::DatabaseHeader`].
    pub fn from_database_header(header: &crate::storage::sqlite3_ondisk::DatabaseHeader) -> Self {
        let text_encoding = match header.text_encoding {
            crate::storage::sqlite3_ondisk::TextEncoding::Unset
            | crate::storage::sqlite3_ondisk::TextEncoding::Utf8 => 1,
            crate::storage::sqlite3_ondisk::TextEncoding::Utf16Le => 2,
            crate::storage::sqlite3_ondisk::TextEncoding::Utf16Be => 3,
            _ => 0,
        };
        let page_size = header.page_size.get();
        let page_size = if page_size == 0 {
            Self::DEFAULT_PAGE_SIZE
        } else {
            page_size
        };
        Self {
            schema_cookie: header.schema_cookie.get(),
            user_version: header.user_version.get(),
            application_id: header.application_id.get(),
            pg_next_oid: header.pg_next_oid.get(),
            database_format: header.schema_format.get(),
            default_page_cache_size: header.default_page_cache_size.get(),
            largest_root_page_number: header.vacuum_mode_largest_root_page.get(),
            text_encoding,
            incremental_vacuum: header.incremental_vacuum_enabled.get(),
            version_valid_for: header.version_valid_for.get(),
            free_page_count: header.freelist_pages.get(),
            page_size,
        }
    }

    /// True iff any extended cookie field differs from SQLite defaults and requires v2 encoding.
    #[inline]
    pub const fn uses_extended_fields(&self) -> bool {
        self.database_format != Self::DEFAULT_DATABASE_FORMAT
            || self.default_page_cache_size != Self::DEFAULT_PAGE_CACHE_SIZE
            || self.largest_root_page_number != 0
            || self.text_encoding != Self::DEFAULT_TEXT_ENCODING
            || self.incremental_vacuum != 0
            || self.version_valid_for != Self::DEFAULT_VERSION_VALID_FOR
            || self.free_page_count != 0
            || self.page_size != Self::DEFAULT_PAGE_SIZE
    }

    /// Exact byte width emitted by [`Self::encode_compact`].
    #[inline]
    pub const fn encoded_len(&self) -> usize {
        if self.uses_extended_fields() {
            Self::FULL_ENCODED_LEN
        } else {
            Self::ENCODED_LEN
        }
    }

    #[inline]
    const fn pack_pair(lo: u32, hi: u32) -> u64 {
        let [a0, a1, a2, a3] = lo.to_le_bytes();
        let [b0, b1, b2, b3] = hi.to_le_bytes();
        u64::from_le_bytes([a0, a1, a2, a3, b0, b1, b2, b3])
    }

    #[inline]
    const fn unpack_pair(word: u64) -> (u32, u32) {
        let [a0, a1, a2, a3, b0, b1, b2, b3] = word.to_le_bytes();
        (
            u32::from_le_bytes([a0, a1, a2, a3]),
            u32::from_le_bytes([b0, b1, b2, b3]),
        )
    }

    /// Packs all 12 32-bit header fields losslessly into 6 `u64` words for lock-free atomic
    /// seqlock publication without `unsafe`.
    #[inline]
    #[must_use]
    pub const fn to_words(self) -> [u64; 6] {
        [
            Self::pack_pair(self.schema_cookie, self.user_version.cast_unsigned()),
            Self::pack_pair(self.application_id.cast_unsigned(), self.pg_next_oid),
            Self::pack_pair(
                self.database_format,
                self.default_page_cache_size.cast_unsigned(),
            ),
            Self::pack_pair(self.largest_root_page_number, self.text_encoding),
            Self::pack_pair(self.incremental_vacuum, self.version_valid_for),
            Self::pack_pair(self.free_page_count, self.page_size),
        ]
    }

    /// Reconstructs a [`HeaderMetadata`] from the 6 `u64` words produced by [`Self::to_words`].
    #[inline]
    #[must_use]
    pub const fn from_words(words: [u64; 6]) -> Self {
        let [w0, w1, w2, w3, w4, w5] = words;
        let (schema_cookie, user_version_u32) = Self::unpack_pair(w0);
        let (application_id_u32, pg_next_oid) = Self::unpack_pair(w1);
        let (database_format, default_page_cache_size_u32) = Self::unpack_pair(w2);
        let (largest_root_page_number, text_encoding) = Self::unpack_pair(w3);
        let (incremental_vacuum, version_valid_for) = Self::unpack_pair(w4);
        let (free_page_count, page_size) = Self::unpack_pair(w5);
        Self {
            schema_cookie,
            user_version: user_version_u32.cast_signed(),
            application_id: application_id_u32.cast_signed(),
            pg_next_oid,
            database_format,
            default_page_cache_size: default_page_cache_size_u32.cast_signed(),
            largest_root_page_number,
            text_encoding,
            incremental_vacuum,
            version_valid_for,
            free_page_count,
            page_size,
        }
    }

    /// Encodes the four core header fields into a fixed-width 28-byte v1 little-endian array.
    pub fn encode(&self) -> [u8; Self::ENCODED_LEN] {
        let [m0, m1, m2, m3] = Self::MAGIC;
        let [s0, s1, s2, s3] = self.schema_cookie.to_le_bytes();
        let [u0, u1, u2, u3] = self.user_version.to_le_bytes();
        let [a0, a1, a2, a3] = self.application_id.to_le_bytes();
        let [o0, o1, o2, o3] = self.pg_next_oid.to_le_bytes();
        let payload = [
            m0,
            m1,
            m2,
            m3,
            Self::FORMAT_VERSION,
            0,
            0,
            0,
            s0,
            s1,
            s2,
            s3,
            u0,
            u1,
            u2,
            u3,
            a0,
            a1,
            a2,
            a3,
            o0,
            o1,
            o2,
            o3,
        ];
        let [c0, c1, c2, c3] = crc32c::crc32c(&payload).to_le_bytes();
        [
            m0,
            m1,
            m2,
            m3,
            Self::FORMAT_VERSION,
            0,
            0,
            0,
            s0,
            s1,
            s2,
            s3,
            u0,
            u1,
            u2,
            u3,
            a0,
            a1,
            a2,
            a3,
            o0,
            o1,
            o2,
            o3,
            c0,
            c1,
            c2,
            c3,
        ]
    }

    /// Encodes all 12 header fields into a fixed-width 60-byte v2 little-endian array (zero alloc).
    pub fn encode_full(&self) -> [u8; Self::FULL_ENCODED_LEN] {
        let mut out = [0u8; Self::FULL_ENCODED_LEN];
        let mut write4 = |off: usize, src: [u8; 4]| {
            if let Some(slot) = out.get_mut(off..off.saturating_add(4)) {
                slot.copy_from_slice(&src);
            }
        };
        write4(0, Self::MAGIC);
        write4(4, [Self::FULL_FORMAT_VERSION, 0, 0, 0]);
        write4(8, self.schema_cookie.to_le_bytes());
        write4(12, self.user_version.to_le_bytes());
        write4(16, self.application_id.to_le_bytes());
        write4(20, self.pg_next_oid.to_le_bytes());
        write4(24, self.database_format.to_le_bytes());
        write4(28, self.default_page_cache_size.to_le_bytes());
        write4(32, self.largest_root_page_number.to_le_bytes());
        write4(36, self.text_encoding.to_le_bytes());
        write4(40, self.incremental_vacuum.to_le_bytes());
        write4(44, self.version_valid_for.to_le_bytes());
        write4(48, self.free_page_count.to_le_bytes());
        write4(52, self.page_size.to_le_bytes());
        drop(write4);
        let crc = out.get(..56).map_or(0, crc32c::crc32c);
        if let Some(slot) = out.get_mut(56..60) {
            slot.copy_from_slice(&crc.to_le_bytes());
        }
        out
    }

    /// Encodes compact v1 (28 bytes) when extended fields equal SQLite defaults, else full v2
    /// (60 bytes), with zero heap allocations.
    #[inline]
    pub fn encode_compact(&self) -> EncodedHeader {
        if self.uses_extended_fields() {
            EncodedHeader::V2(self.encode_full())
        } else {
            EncodedHeader::V1(self.encode())
        }
    }

    /// Encodes this header record into the prefix of `dst`, returning bytes written.
    ///
    /// Returns [`LimboError::InvalidArgument`] if `dst` is shorter than [`Self::encoded_len`].
    pub fn encode_into(&self, dst: &mut [u8]) -> Result<usize> {
        let encoded = self.encode_compact();
        let bytes = encoded.as_slice();
        let Some(out) = dst.get_mut(..bytes.len()) else {
            return Err(LimboError::InvalidArgument(format!(
                "header metadata destination too short: need {} bytes, got {}",
                bytes.len(),
                dst.len()
            )));
        };
        out.copy_from_slice(bytes);
        Ok(bytes.len())
    }

    /// Decodes a 28-byte v1 or 60-byte v2 [`HeaderMetadata`] record, rejecting truncated,
    /// oversized, bad-magic, mismatched-version, non-zero-reserved, or checksum-corrupted slices
    /// with [`LimboError::Corrupt`].
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_versioned(bytes).map(|(meta, _)| meta)
    }

    /// Decodes a 28-byte v1 or 60-byte v2 [`HeaderMetadata`] record along with its wire
    /// [`HeaderFormat`] tag so recovery distinguishes partial v1 headers from full v2 headers.
    pub fn decode_versioned(bytes: &[u8]) -> Result<(Self, HeaderFormat)> {
        match bytes.len() {
            Self::ENCODED_LEN => {
                let arr: [u8; Self::ENCODED_LEN] = bytes.try_into().map_err(|_| {
                    LimboError::Corrupt("header metadata: v1 frame length mismatch".to_string())
                })?;
                let [m0, m1, m2, m3, version, r0, r1, r2, s0, s1, s2, s3, u0, u1, u2, u3, a0, a1, a2, a3, o0, o1, o2, o3, c0, c1, c2, c3] =
                    arr;
                if [m0, m1, m2, m3] != Self::MAGIC {
                    return Err(LimboError::Corrupt(
                        "header metadata: invalid magic".to_string(),
                    ));
                }
                if version != Self::FORMAT_VERSION {
                    return Err(LimboError::Corrupt(format!(
                        "header metadata: unsupported format version {version}"
                    )));
                }
                if [r0, r1, r2] != [0, 0, 0] {
                    return Err(LimboError::Corrupt(
                        "header metadata: non-zero reserved bytes".to_string(),
                    ));
                }
                let payload = [
                    m0, m1, m2, m3, version, r0, r1, r2, s0, s1, s2, s3, u0, u1, u2, u3, a0, a1,
                    a2, a3, o0, o1, o2, o3,
                ];
                let expected_crc = crc32c::crc32c(&payload);
                let stored_crc = u32::from_le_bytes([c0, c1, c2, c3]);
                if expected_crc != stored_crc {
                    return Err(LimboError::Corrupt(format!(
                        "header metadata: CRC32C mismatch (expected {expected_crc:#010x}, got {stored_crc:#010x})"
                    )));
                }
                Ok((
                    Self::new(
                        u32::from_le_bytes([s0, s1, s2, s3]),
                        i32::from_le_bytes([u0, u1, u2, u3]),
                        i32::from_le_bytes([a0, a1, a2, a3]),
                        u32::from_le_bytes([o0, o1, o2, o3]),
                    ),
                    HeaderFormat::V1,
                ))
            }
            Self::FULL_ENCODED_LEN => {
                let read4 = |off: usize| -> Result<[u8; 4]> {
                    let slice = bytes.get(off..off.saturating_add(4)).ok_or_else(|| {
                        LimboError::Corrupt("header metadata: truncated v2".into())
                    })?;
                    slice
                        .try_into()
                        .map_err(|_| LimboError::Corrupt("header metadata: bad v2 slice".into()))
                };
                if read4(0)? != Self::MAGIC {
                    return Err(LimboError::Corrupt(
                        "header metadata: invalid magic".to_string(),
                    ));
                }
                let [version, r0, r1, r2] = read4(4)?;
                if version != Self::FULL_FORMAT_VERSION {
                    return Err(LimboError::Corrupt(format!(
                        "header metadata: unsupported v2 format version {version}"
                    )));
                }
                if [r0, r1, r2] != [0, 0, 0] {
                    return Err(LimboError::Corrupt(
                        "header metadata: non-zero reserved bytes".to_string(),
                    ));
                }
                let payload = bytes
                    .get(..56)
                    .ok_or_else(|| LimboError::Corrupt("header metadata: truncated v2".into()))?;
                let expected_crc = crc32c::crc32c(payload);
                let stored_crc = u32::from_le_bytes(read4(56)?);
                if expected_crc != stored_crc {
                    return Err(LimboError::Corrupt(format!(
                        "header metadata: CRC32C mismatch (expected {expected_crc:#010x}, got {stored_crc:#010x})"
                    )));
                }
                Ok((
                    Self {
                        schema_cookie: u32::from_le_bytes(read4(8)?),
                        user_version: i32::from_le_bytes(read4(12)?),
                        application_id: i32::from_le_bytes(read4(16)?),
                        pg_next_oid: u32::from_le_bytes(read4(20)?),
                        database_format: u32::from_le_bytes(read4(24)?),
                        default_page_cache_size: i32::from_le_bytes(read4(28)?),
                        largest_root_page_number: u32::from_le_bytes(read4(32)?),
                        text_encoding: u32::from_le_bytes(read4(36)?),
                        incremental_vacuum: u32::from_le_bytes(read4(40)?),
                        version_valid_for: u32::from_le_bytes(read4(44)?),
                        free_page_count: u32::from_le_bytes(read4(48)?),
                        page_size: u32::from_le_bytes(read4(52)?),
                    },
                    HeaderFormat::V2,
                ))
            }
            got => Err(LimboError::Corrupt(format!(
                "header metadata: expected {} or {} bytes, got {got}",
                Self::ENCODED_LEN,
                Self::FULL_ENCODED_LEN
            ))),
        }
    }

    /// Returns a copy whose `pg_next_oid` is at least `oid_floor` (never regressing).
    pub const fn with_monotonic_oid(mut self, oid_floor: u32) -> Self {
        if oid_floor > self.pg_next_oid {
            self.pg_next_oid = oid_floor;
        }
        self
    }

    /// Monotonically advances `pg_next_oid` to `max(self.pg_next_oid, next_oid)`.
    pub fn advance_pg_next_oid(&mut self, next_oid: u32) {
        self.pg_next_oid = self.pg_next_oid.max(next_oid);
    }
}

/// Per-field header update carrying a `u16` bitmask so concurrent independent cookie updates
/// (e.g., `PRAGMA user_version=7` vs `PRAGMA application_id=9`) validate and merge per field
/// without clobbering unrelated fields (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HeaderDelta {
    pub mask: u16,
    pub values: HeaderMetadata,
}

impl HeaderDelta {
    pub const BIT_SCHEMA_COOKIE: u16 = 1 << 0;
    pub const BIT_USER_VERSION: u16 = 1 << 1;
    pub const BIT_APPLICATION_ID: u16 = 1 << 2;
    pub const BIT_PG_NEXT_OID: u16 = 1 << 3;
    pub const BIT_DATABASE_FORMAT: u16 = 1 << 4;
    pub const BIT_DEFAULT_PAGE_CACHE_SIZE: u16 = 1 << 5;
    pub const BIT_LARGEST_ROOT_PAGE_NUMBER: u16 = 1 << 6;
    pub const BIT_TEXT_ENCODING: u16 = 1 << 7;
    pub const BIT_INCREMENTAL_VACUUM: u16 = 1 << 8;
    pub const BIT_VERSION_VALID_FOR: u16 = 1 << 9;
    pub const BIT_FREE_PAGE_COUNT: u16 = 1 << 10;
    pub const BIT_PAGE_SIZE: u16 = 1 << 11;

    /// Total number of bit-indexed fields in [`HeaderMetadata`].
    pub const FIELD_COUNT: usize = 12;

    /// Bitmask covering every non-OID header field (used by whole-header `set_header`).
    pub const ALL_CONTENT_MASK: u16 = ((1u16 << Self::FIELD_COUNT) - 1) & !Self::BIT_PG_NEXT_OID;

    /// Whole-header delta updating every non-OID field (and `pg_next_oid` when non-zero).
    #[inline]
    pub const fn from_full(values: HeaderMetadata) -> Self {
        let mask = if values.pg_next_oid > 0 {
            Self::ALL_CONTENT_MASK | Self::BIT_PG_NEXT_OID
        } else {
            Self::ALL_CONTENT_MASK
        };
        Self { mask, values }
    }

    #[inline]
    pub const fn schema_cookie(value: u32) -> Self {
        let mut values = HeaderMetadata::new(0, 0, 0, 0);
        values.schema_cookie = value;
        Self {
            mask: Self::BIT_SCHEMA_COOKIE,
            values,
        }
    }

    #[inline]
    pub const fn user_version(value: i32) -> Self {
        let mut values = HeaderMetadata::new(0, 0, 0, 0);
        values.user_version = value;
        Self {
            mask: Self::BIT_USER_VERSION,
            values,
        }
    }

    #[inline]
    pub const fn application_id(value: i32) -> Self {
        let mut values = HeaderMetadata::new(0, 0, 0, 0);
        values.application_id = value;
        Self {
            mask: Self::BIT_APPLICATION_ID,
            values,
        }
    }

    #[inline]
    pub const fn pg_next_oid(value: u32) -> Self {
        let mut values = HeaderMetadata::new(0, 0, 0, 0);
        values.pg_next_oid = value;
        Self {
            mask: Self::BIT_PG_NEXT_OID,
            values,
        }
    }

    #[inline]
    pub const fn database_format(value: u32) -> Self {
        let mut values = HeaderMetadata::new(0, 0, 0, 0);
        values.database_format = value;
        Self {
            mask: Self::BIT_DATABASE_FORMAT,
            values,
        }
    }

    #[inline]
    pub const fn default_page_cache_size(value: i32) -> Self {
        let mut values = HeaderMetadata::new(0, 0, 0, 0);
        values.default_page_cache_size = value;
        Self {
            mask: Self::BIT_DEFAULT_PAGE_CACHE_SIZE,
            values,
        }
    }

    #[inline]
    pub const fn largest_root_page_number(value: u32) -> Self {
        let mut values = HeaderMetadata::new(0, 0, 0, 0);
        values.largest_root_page_number = value;
        Self {
            mask: Self::BIT_LARGEST_ROOT_PAGE_NUMBER,
            values,
        }
    }

    #[inline]
    pub const fn text_encoding(value: u32) -> Self {
        let mut values = HeaderMetadata::new(0, 0, 0, 0);
        values.text_encoding = value;
        Self {
            mask: Self::BIT_TEXT_ENCODING,
            values,
        }
    }

    #[inline]
    pub const fn incremental_vacuum(value: u32) -> Self {
        let mut values = HeaderMetadata::new(0, 0, 0, 0);
        values.incremental_vacuum = value;
        Self {
            mask: Self::BIT_INCREMENTAL_VACUUM,
            values,
        }
    }

    #[inline]
    pub const fn version_valid_for(value: u32) -> Self {
        let mut values = HeaderMetadata::new(0, 0, 0, 0);
        values.version_valid_for = value;
        Self {
            mask: Self::BIT_VERSION_VALID_FOR,
            values,
        }
    }

    #[inline]
    pub const fn free_page_count(value: u32) -> Self {
        let mut values = HeaderMetadata::new(0, 0, 0, 0);
        values.free_page_count = value;
        Self {
            mask: Self::BIT_FREE_PAGE_COUNT,
            values,
        }
    }

    #[inline]
    pub const fn page_size(value: u32) -> Self {
        let mut values = HeaderMetadata::new(0, 0, 0, 0);
        values.page_size = value;
        Self {
            mask: Self::BIT_PAGE_SIZE,
            values,
        }
    }

    /// Bitmask of non-OID content fields modified by this delta.
    #[inline]
    pub const fn content_mask(self) -> u16 {
        self.mask & !Self::BIT_PG_NEXT_OID
    }

    /// True iff no header field is selected by this delta.
    #[inline]
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.mask == 0
    }

    /// Merges `newer` on top of `self`, preserving monotonic `pg_next_oid`.
    #[inline]
    #[must_use]
    pub const fn merge(self, newer: Self) -> Self {
        let values = newer.apply_to(self.values);
        Self {
            mask: self.mask | newer.mask,
            values,
        }
    }

    /// Applies only the fields selected by `self.mask` onto `base`, enforcing monotonic
    /// `pg_next_oid`.
    pub const fn apply_to(self, mut base: HeaderMetadata) -> HeaderMetadata {
        if (self.mask & Self::BIT_SCHEMA_COOKIE) != 0 {
            base.schema_cookie = self.values.schema_cookie;
        }
        if (self.mask & Self::BIT_USER_VERSION) != 0 {
            base.user_version = self.values.user_version;
        }
        if (self.mask & Self::BIT_APPLICATION_ID) != 0 {
            base.application_id = self.values.application_id;
        }
        if (self.mask & Self::BIT_PG_NEXT_OID) != 0 && self.values.pg_next_oid > base.pg_next_oid {
            base.pg_next_oid = self.values.pg_next_oid;
        }
        if (self.mask & Self::BIT_DATABASE_FORMAT) != 0 {
            base.database_format = self.values.database_format;
        }
        if (self.mask & Self::BIT_DEFAULT_PAGE_CACHE_SIZE) != 0 {
            base.default_page_cache_size = self.values.default_page_cache_size;
        }
        if (self.mask & Self::BIT_LARGEST_ROOT_PAGE_NUMBER) != 0 {
            base.largest_root_page_number = self.values.largest_root_page_number;
        }
        if (self.mask & Self::BIT_TEXT_ENCODING) != 0 {
            base.text_encoding = self.values.text_encoding;
        }
        if (self.mask & Self::BIT_INCREMENTAL_VACUUM) != 0 {
            base.incremental_vacuum = self.values.incremental_vacuum;
        }
        if (self.mask & Self::BIT_VERSION_VALID_FOR) != 0 {
            base.version_valid_for = self.values.version_valid_for;
        }
        if (self.mask & Self::BIT_FREE_PAGE_COUNT) != 0 {
            base.free_page_count = self.values.free_page_count;
        }
        if (self.mask & Self::BIT_PAGE_SIZE) != 0 {
            base.page_size = self.values.page_size;
        }
        base
    }
}

/// Kind of buffered mutation recorded in [`TxnArena`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum WriteKind {
    Put = 0,
    Remove = 1,
    HeaderUpdate = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
struct WriteMeta(u32);

impl WriteMeta {
    fn new(kind: WriteKind, prev: Option<u32>) -> Result<Self> {
        let prev_bits = match prev {
            None => NO_PREV,
            Some(idx) if idx < NO_PREV => idx,
            Some(_) => return Err(LimboError::TooBig),
        };
        let kind_bits = match kind {
            WriteKind::Put => KIND_PUT_BITS,
            WriteKind::Remove => KIND_REMOVE_BITS,
            WriteKind::HeaderUpdate => KIND_HEADER_BITS,
        };
        Ok(Self(kind_bits | prev_bits))
    }

    #[inline]
    const fn kind(self) -> WriteKind {
        match self.0 & KIND_MASK {
            KIND_PUT_BITS => WriteKind::Put,
            KIND_REMOVE_BITS => WriteKind::Remove,
            _ => WriteKind::HeaderUpdate,
        }
    }

    #[inline]
    const fn prev(self) -> Option<u32> {
        let idx = self.0 & PREV_MASK;
        if idx == NO_PREV {
            None
        } else {
            Some(idx)
        }
    }
}

/// Compact 24-byte write log descriptor indexing into [`TxnArena`]'s contiguous byte slab.
///
/// Key bytes live at `bytes[key_offset() .. key_offset() + key_len()]`.
/// Value bytes (for `Put` and `HeaderUpdate`) live immediately after at
/// `bytes[val_offset() .. val_offset() + val_len()]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BufferedWrite {
    tree: u64,
    off: u32,
    key_len: u32,
    val_len: u32,
    meta: WriteMeta,
}

impl BufferedWrite {
    #[inline]
    pub const fn tree(&self) -> u64 {
        self.tree
    }

    #[inline]
    pub const fn kind(&self) -> WriteKind {
        self.meta.kind()
    }

    #[inline]
    pub const fn key_offset(&self) -> u32 {
        self.off
    }

    #[inline]
    pub const fn key_len(&self) -> u32 {
        self.key_len
    }

    #[inline]
    pub const fn val_offset(&self) -> u32 {
        self.off.saturating_add(self.key_len)
    }

    #[inline]
    pub const fn val_len(&self) -> u32 {
        self.val_len
    }

    #[inline]
    const fn prev(&self) -> Option<u32> {
        self.meta.prev()
    }
}

/// Result of an O(1) read-your-own-writes lookup in [`TxnArena`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BufferedLookup<'a> {
    Put(&'a [u8]),
    Remove,
}

/// One deduplicated key mutation yielded in sorted key order by [`MergedWritesIter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BufferedEntry<'a> {
    pub key: &'a [u8],
    pub state: BufferedLookup<'a>,
}

/// Flat key descriptor referencing a key stored in [`TxnArena`]'s byte slab.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeySlice {
    pub tree: u64,
    pub off: u32,
    pub len: u32,
}

/// One endpoint of a tracked read span inside [`TxnArena`]'s byte slab.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpanBound {
    Unbounded,
    Included { off: u32, len: u32 },
    Excluded { off: u32, len: u32 },
}

/// Flat read-range descriptor referencing bounds stored in [`TxnArena`]'s byte slab.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpanSlice {
    pub tree: u64,
    pub start: SpanBound,
    pub end: SpanBound,
}

/// Opaque O(1) savepoint bookmark for [`TxnArena::rollback_to`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SavepointMark {
    arena_id: u64,
    txn_epoch: u64,
    writes_len: usize,
    bytes_len: usize,
    latest_header_idx: Option<u32>,
    tail_epoch: u64,
}

impl SavepointMark {
    /// Number of buffered writes present when this savepoint was marked.
    pub const fn writes_len(&self) -> usize {
        self.writes_len
    }

    /// Slab byte cursor when this savepoint was marked.
    pub const fn bytes_len(&self) -> usize {
        self.bytes_len
    }
}

/// Generation-stamped Robin Hood open-addressed slot mapping `(tree, key)` -> latest index in
/// `writes`. A slot is live iff `gen == arena.ryow_gen` (which is always non-zero).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RyowSlot {
    gen: u32,
    write_idx: u32,
    hash: u64,
}

impl RyowSlot {
    const EMPTY: Self = Self {
        gen: 0,
        write_idx: 0,
        hash: 0,
    };
}

/// Default lexicographic key comparator function pointer used by [`OverlayRangeIter`].
pub type KeyComparator = fn(&[u8], &[u8]) -> Ordering;

/// Sorted, deduplicated iterator over latest buffered writes for one tree.
#[derive(Clone)]
pub struct MergedWritesIter<'a> {
    bytes: &'a [u8],
    writes: &'a [BufferedWrite],
    indices: std::slice::Iter<'a, u32>,
}

impl<'a> MergedWritesIter<'a> {
    /// Streams an ordered range overlay of these buffered writes on top of `base` (byte order).
    pub fn overlay<I>(self, base: I) -> OverlayRangeIter<'a, I, KeyComparator>
    where
        I: Iterator<Item = (&'a [u8], &'a [u8])>,
    {
        self.overlay_by(base, <[u8]>::cmp)
    }

    /// Streams an ordered range overlay of these buffered writes on top of `base` using `cmp`.
    ///
    /// Both `base` and `self` must be sorted according to `cmp`.
    pub fn overlay_by<I, F>(self, base: I, cmp: F) -> OverlayRangeIter<'a, I, F>
    where
        I: Iterator<Item = (&'a [u8], &'a [u8])>,
        F: FnMut(&[u8], &[u8]) -> Ordering,
    {
        OverlayRangeIter {
            base: base.peekable(),
            writes: self.peekable(),
            cmp,
        }
    }

    fn entry_at(&self, idx: u32) -> Option<BufferedEntry<'a>> {
        let write = self.writes.get(usize::try_from(idx).ok()?)?;
        let key = slice_range(self.bytes, write.off, write.key_len)?;
        let state = match write.kind() {
            WriteKind::Put => {
                let val = slice_range(self.bytes, write.val_offset(), write.val_len)?;
                BufferedLookup::Put(val)
            }
            WriteKind::Remove => BufferedLookup::Remove,
            WriteKind::HeaderUpdate => return None,
        };
        Some(BufferedEntry { key, state })
    }
}

impl<'a> Iterator for MergedWritesIter<'a> {
    type Item = BufferedEntry<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let &idx = self.indices.next()?;
        self.entry_at(idx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.indices.size_hint()
    }
}

impl DoubleEndedIterator for MergedWritesIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let &idx = self.indices.next_back()?;
        self.entry_at(idx)
    }
}

impl ExactSizeIterator for MergedWritesIter<'_> {
    fn len(&self) -> usize {
        self.indices.len()
    }
}

impl FusedIterator for MergedWritesIter<'_> {}

/// Zero-allocation streaming range-merge iterator overlaying sorted buffered writes onto a sorted
/// base iterator of committed `(key, value)` rows.
pub struct OverlayRangeIter<'a, I, F = KeyComparator>
where
    I: Iterator<Item = (&'a [u8], &'a [u8])>,
{
    base: std::iter::Peekable<I>,
    writes: std::iter::Peekable<MergedWritesIter<'a>>,
    cmp: F,
}

impl<'a, I, F> Iterator for OverlayRangeIter<'a, I, F>
where
    I: Iterator<Item = (&'a [u8], &'a [u8])>,
    F: FnMut(&[u8], &[u8]) -> Ordering,
{
    type Item = (&'a [u8], &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match (self.base.peek().copied(), self.writes.peek().copied()) {
                (None, None) => return None,
                (Some(_), None) => return self.base.next(),
                (None, Some(_)) => match self.writes.next()? {
                    BufferedEntry {
                        key,
                        state: BufferedLookup::Put(val),
                    } => return Some((key, val)),
                    BufferedEntry {
                        state: BufferedLookup::Remove,
                        ..
                    } => continue,
                },
                (Some((bk, _)), Some(w)) => match (self.cmp)(bk, w.key) {
                    Ordering::Less => return self.base.next(),
                    Ordering::Equal => {
                        let _ = self.base.next();
                        let entry = self.writes.next()?;
                        match entry.state {
                            BufferedLookup::Put(val) => return Some((entry.key, val)),
                            BufferedLookup::Remove => continue,
                        }
                    }
                    Ordering::Greater => {
                        let entry = self.writes.next()?;
                        match entry.state {
                            BufferedLookup::Put(val) => return Some((entry.key, val)),
                            BufferedLookup::Remove => continue,
                        }
                    }
                },
            }
        }
    }
}

impl<'a, I, F> FusedIterator for OverlayRangeIter<'a, I, F>
where
    I: FusedIterator<Item = (&'a [u8], &'a [u8])>,
    F: FnMut(&[u8], &[u8]) -> Ordering,
{
}

enum BudgetRef<'a> {
    Borrowed(&'a HierarchicalBudget),
    Shared(Arc<HierarchicalBudget>),
}

impl BudgetRef<'_> {
    #[inline]
    fn as_ref(&self) -> &HierarchicalBudget {
        match self {
            Self::Borrowed(b) => b,
            Self::Shared(b) => b,
        }
    }
}

/// Contiguous, budget-bounded reusable per-worker transaction scratch arena
/// (`docs/CONCURRENCY_DESIGN.md`, Phase 1 Item 1.5).
///
/// Bound to a parent [`HierarchicalBudget`] so [`Drop`] unconditionally returns 100% of remaining
/// charged capacity bytes even on early error return or arbitrary drop order. Mutating methods
/// charge capacity growth through a [`CreditLease`] acquired from that same budget.
pub struct TxnArena<'a> {
    budget: BudgetRef<'a>,
    arena_id: u64,
    txn_epoch: u64,
    bytes: Vec<u8>,
    writes: Vec<BufferedWrite>,
    read_points: Vec<KeySlice>,
    read_spans: Vec<SpanSlice>,
    ryow_slots: Vec<RyowSlot>,
    ryow_gen: u32,
    ryow_live: usize,
    order_scratch: Vec<u32>,
    peak_order_scratch_len: usize,
    read_bytes_pinned: usize,
    latest_header_idx: Option<u32>,
    pg_next_oid_high_water: u32,
    base_branch_epoch: u64,
    active_branch_epoch: u64,
    next_branch_epoch: u64,
    branch_runs: Vec<(usize, u64)>,
    charged_bytes: u64,
    ewma_txn_bytes: u64,
    ewma_bytes_slab: u64,
    ewma_writes_len: u64,
    ewma_read_points_len: u64,
    ewma_read_spans_len: u64,
    ewma_ryow_slots_len: u64,
    ewma_order_scratch_len: u64,
    ewma_branch_runs_len: u64,
    alloc_events: u64,
    last_rollback_steps: usize,
}

impl fmt::Debug for TxnArena<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TxnArena")
            .field("arena_id", &self.arena_id)
            .field("txn_epoch", &self.txn_epoch)
            .field("bytes_len", &self.bytes.len())
            .field("writes_len", &self.writes.len())
            .field("ryow_live", &self.ryow_live)
            .field("ryow_gen", &self.ryow_gen)
            .field("read_points_len", &self.read_points.len())
            .field("read_spans_len", &self.read_spans.len())
            .field("pg_next_oid_high_water", &self.pg_next_oid_high_water)
            .field("charged_bytes", &self.charged_bytes)
            .field("ewma_txn_bytes", &self.ewma_txn_bytes)
            .finish()
    }
}

impl<'a> TxnArena<'a> {
    /// Creates an empty [`TxnArena`] bound to `budget` (zero upfront heap allocations).
    pub fn new(budget: &'a HierarchicalBudget) -> Self {
        Self::with_budget_ref(BudgetRef::Borrowed(budget))
    }

    fn with_budget_ref(budget: BudgetRef<'a>) -> Self {
        Self {
            budget,
            arena_id: next_arena_id(),
            txn_epoch: 1,
            bytes: Vec::new(),
            writes: Vec::new(),
            read_points: Vec::new(),
            read_spans: Vec::new(),
            ryow_slots: Vec::new(),
            ryow_gen: 1,
            ryow_live: 0,
            order_scratch: Vec::new(),
            peak_order_scratch_len: 0,
            read_bytes_pinned: 0,
            latest_header_idx: None,
            pg_next_oid_high_water: 0,
            base_branch_epoch: 1,
            active_branch_epoch: 1,
            next_branch_epoch: 1,
            branch_runs: Vec::new(),
            charged_bytes: 0,
            ewma_txn_bytes: 0,
            ewma_bytes_slab: 0,
            ewma_writes_len: 0,
            ewma_read_points_len: 0,
            ewma_read_spans_len: 0,
            ewma_ryow_slots_len: 0,
            ewma_order_scratch_len: 0,
            ewma_branch_runs_len: 0,
            alloc_events: 0,
            last_rollback_steps: 0,
        }
    }
}

impl TxnArena<'static> {
    /// Creates an owned `'static` [`TxnArena`] bound to a shared `Arc<HierarchicalBudget>`.
    pub fn new_shared(budget: Arc<HierarchicalBudget>) -> Self {
        Self::with_budget_ref(BudgetRef::Shared(budget))
    }
}

impl<'a> TxnArena<'a> {
    /// Buffers a `Put(tree, key, value)` mutation inside the arena, updating the RYOW index.
    ///
    /// Charges any required capacity growth to `credit` before allocating; returns
    /// [`LimboError::MemoryBudget`] with zero partial mutation on refusal.
    pub fn put(
        &mut self,
        credit: &mut CreditLease<'_>,
        tree: u64,
        key: &[u8],
        value: &[u8],
    ) -> Result<()> {
        self.buffer_row_write(credit, tree, key, value, WriteKind::Put)
    }

    /// Buffers a `Remove(tree, key)` tombstone inside the arena, updating the RYOW index.
    ///
    /// Charges any required capacity growth to `credit` before allocating; returns
    /// [`LimboError::MemoryBudget`] with zero partial mutation on refusal.
    pub fn remove(&mut self, credit: &mut CreditLease<'_>, tree: u64, key: &[u8]) -> Result<()> {
        self.buffer_row_write(credit, tree, key, &[], WriteKind::Remove)
    }

    /// Buffers an atomic [`HeaderMetadata`] update inside the write log.
    ///
    /// Enforces monotonic `pg_next_oid` (never regressing below [`Self::pg_next_oid_high_water`]).
    /// On budget refusal, leaves both the write log and `pg_next_oid_high_water` completely
    /// untouched.
    pub fn put_header(
        &mut self,
        credit: &mut CreditLease<'_>,
        header: HeaderMetadata,
    ) -> Result<()> {
        let new_write_idx = self.checked_next_write_index()?;
        let write_pos = self.writes.len();
        let effective_oid = self.pg_next_oid_high_water.max(header.pg_next_oid);
        let encoded = header.with_monotonic_oid(effective_oid).encode_compact();
        let encoded_slice = encoded.as_slice();
        let new_bytes_len = checked_slab_end(self.bytes.len(), 0, encoded_slice.len())?;
        let new_writes_len = self.writes.len().checked_add(1).ok_or(LimboError::TooBig)?;
        let new_runs_len = self.next_branch_runs_len()?;

        let meta = WriteMeta::new(WriteKind::HeaderUpdate, self.latest_header_idx)?;

        let _ =
            self.reserve_write_buffers(credit, new_bytes_len, new_writes_len, new_runs_len, None)?;

        let off = u32::try_from(self.bytes.len()).map_err(|_| LimboError::TooBig)?;
        let val_len = u32::try_from(encoded_slice.len()).map_err(|_| LimboError::TooBig)?;
        self.bytes.extend_from_slice(encoded_slice);
        self.writes.push(BufferedWrite {
            tree: HEADER_META_TREE,
            off,
            key_len: 0,
            val_len,
            meta,
        });
        self.record_write_branch(write_pos);
        self.latest_header_idx = Some(new_write_idx);
        self.pg_next_oid_high_water = effective_oid;
        Ok(())
    }

    /// Seeds the monotonic `pg_next_oid` floor from persisted database header state on open.
    pub fn seed_pg_next_oid(&mut self, committed_next_oid: u32) {
        self.pg_next_oid_high_water = self.pg_next_oid_high_water.max(committed_next_oid);
    }

    /// Monotonic high-water `pg_next_oid` observed by this arena (survives rollbacks & resets).
    pub const fn pg_next_oid_high_water(&self) -> u32 {
        self.pg_next_oid_high_water
    }

    /// Returns the latest uncommitted [`HeaderMetadata`] update buffered in this transaction
    /// (with monotonic `pg_next_oid` applied), or `Ok(None)` if none is active.
    pub fn latest_header(&self) -> Result<Option<HeaderMetadata>> {
        let Some(idx) = self.latest_header_idx else {
            return Ok(None);
        };
        let idx_usize = usize::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
        let write = self.writes.get(idx_usize).ok_or_else(|| {
            LimboError::InternalError("txn_arena: latest header index out of bounds".into())
        })?;
        if write.kind() != WriteKind::HeaderUpdate {
            return Err(LimboError::InternalError(
                "txn_arena: latest header index does not reference a HeaderUpdate".into(),
            ));
        }
        let raw = slice_range(&self.bytes, write.val_offset(), write.val_len).ok_or_else(|| {
            LimboError::InternalError("txn_arena: latest header bytes out of bounds".into())
        })?;
        let decoded = HeaderMetadata::decode(raw)?;
        Ok(Some(
            decoded.with_monotonic_oid(self.pg_next_oid_high_water),
        ))
    }

    /// Computes the effective [`HeaderMetadata`] combining `committed_base`, any uncommitted
    /// transactional [`HeaderUpdate`](WriteKind::HeaderUpdate), and the non-transactional
    /// monotonic [`Self::pg_next_oid_high_water`].
    pub fn effective_header(&self, committed_base: HeaderMetadata) -> Result<HeaderMetadata> {
        let oid_floor = committed_base.pg_next_oid.max(self.pg_next_oid_high_water);
        let base = match self.latest_header()? {
            Some(buffered) => buffered,
            None => committed_base,
        };
        Ok(base.with_monotonic_oid(oid_floor))
    }

    /// Captures an O(1) savepoint bookmark for later [`Self::rollback_to`].
    #[inline]
    pub fn mark(&self) -> SavepointMark {
        SavepointMark {
            arena_id: self.arena_id,
            txn_epoch: self.txn_epoch,
            writes_len: self.writes.len(),
            bytes_len: self.bytes.len(),
            latest_header_idx: self.latest_header_idx,
            tail_epoch: self.last_write_epoch(),
        }
    }

    /// Rolls back all writes buffered after `mark` in-place with zero heap allocations.
    ///
    /// - Full transaction abort (`mark.writes_len == 0`): O(1) generation increment (0 per-entry
    ///   steps).
    /// - Partial savepoint rollback: `O(min(rolled_back, surviving))`, either reverse-unwinding
    ///   rolled-back entries via `prev` pointers and Robin Hood backward-shift deletion, or
    ///   bumping generation and replaying surviving writes in-place.
    /// - Preserves tracked reads (`read_points` / `read_spans`) for serializability validation and
    ///   preserves monotonic `pg_next_oid_high_water`.
    /// - Rejects foreign, stale-epoch, invalidated-branch, or rolled-past savepoints with
    ///   [`LimboError::TxError`].
    pub fn rollback_to(&mut self, mark: SavepointMark) -> Result<()> {
        if mark.arena_id != self.arena_id
            || mark.txn_epoch != self.txn_epoch
            || mark.writes_len > self.writes.len()
            || mark.bytes_len > self.bytes.len()
        {
            return Err(LimboError::TxError(
                "txn_arena: savepoint mark is invalid, stale, or already rolled past".into(),
            ));
        }
        if mark.writes_len == 0 {
            if mark.tail_epoch != 0 || mark.latest_header_idx.is_some() {
                return Err(LimboError::TxError(
                    "txn_arena: malformed savepoint mark".into(),
                ));
            }
        } else {
            let Some(tail_idx) = mark.writes_len.checked_sub(1) else {
                return Err(LimboError::TxError(
                    "txn_arena: malformed savepoint mark".into(),
                ));
            };
            if self.epoch_at_write(tail_idx) != mark.tail_epoch {
                return Err(LimboError::TxError(
                    "txn_arena: savepoint mark belongs to a rolled-back branch".into(),
                ));
            }
        }
        if let Some(hdr_idx) = mark.latest_header_idx {
            let hdr_usize = usize::try_from(hdr_idx).map_err(|_| LimboError::IntegerOverflow)?;
            let Some(hdr_write) = self.writes.get(hdr_usize) else {
                return Err(LimboError::TxError(
                    "txn_arena: savepoint header index out of range".into(),
                ));
            };
            if hdr_usize >= mark.writes_len || hdr_write.kind() != WriteKind::HeaderUpdate {
                return Err(LimboError::TxError(
                    "txn_arena: savepoint header index no longer references a HeaderUpdate".into(),
                ));
            }
        }

        let cur_len = self.writes.len();
        let target_len = mark.writes_len;
        let new_bytes_len = mark
            .bytes_len
            .max(self.read_bytes_pinned)
            .min(self.bytes.len());

        if target_len == cur_len {
            self.bytes.truncate(new_bytes_len);
            self.latest_header_idx = mark.latest_header_idx;
            self.last_rollback_steps = 0;
            return Ok(());
        }

        let next_epoch = self
            .next_branch_epoch
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        while self
            .branch_runs
            .last()
            .is_some_and(|&(start, _)| start >= target_len)
        {
            let _ = self.branch_runs.pop();
        }
        self.next_branch_epoch = next_epoch;
        self.active_branch_epoch = next_epoch;

        if target_len == 0 {
            self.writes.clear();
            self.bytes.truncate(new_bytes_len);
            self.latest_header_idx = None;
            self.advance_generation();
            self.last_rollback_steps = 0;
            return Ok(());
        }

        let rolled_back = cur_len.saturating_sub(target_len);
        if rolled_back <= target_len {
            self.unwind_ryow_suffix(target_len, cur_len);
            self.writes.truncate(target_len);
            self.bytes.truncate(new_bytes_len);
            self.latest_header_idx = mark.latest_header_idx;
            self.last_rollback_steps = rolled_back;
        } else {
            self.writes.truncate(target_len);
            self.bytes.truncate(new_bytes_len);
            self.latest_header_idx = mark.latest_header_idx;
            self.advance_generation();
            self.replay_surviving_into_ryow();
            self.last_rollback_steps = target_len;
        }
        Ok(())
    }

    /// Resets logical lengths for the next transaction in O(1) while retaining warm slab capacity.
    ///
    /// Updates the RFC 6298 §2.3 EWMA (`α = 1/8`) of the transaction working set, feeds it to
    /// [`CreditLease::record_txn_footprint`], and smoothly contracts idle capacity down to `2×`
    /// EWMA only when excess sits past `4×` EWMA (CLRS §17.4). Preserves monotonic
    /// `pg_next_oid_high_water`.
    pub fn reset(&mut self, credit: &mut CreditLease<'_>) {
        let used_bytes = u64::try_from(self.bytes.len()).unwrap_or(u64::MAX);
        let used_writes = u64::try_from(self.writes.len()).unwrap_or(u64::MAX);
        let used_rp = u64::try_from(self.read_points.len()).unwrap_or(u64::MAX);
        let used_rs = u64::try_from(self.read_spans.len()).unwrap_or(u64::MAX);
        let used_ryow_slots = u64::try_from(required_ryow_cap(self.ryow_live)).unwrap_or(u64::MAX);
        let used_order = u64::try_from(self.peak_order_scratch_len).unwrap_or(u64::MAX);
        let used_runs = u64::try_from(self.branch_runs.len()).unwrap_or(u64::MAX);

        let txn_footprint = used_bytes
            .saturating_add(used_writes.saturating_mul(elem_bytes::<BufferedWrite>()))
            .saturating_add(used_rp.saturating_mul(elem_bytes::<KeySlice>()))
            .saturating_add(used_rs.saturating_mul(elem_bytes::<SpanSlice>()))
            .saturating_add(used_ryow_slots.saturating_mul(elem_bytes::<RyowSlot>()))
            .saturating_add(used_order.saturating_mul(elem_bytes::<u32>()))
            .saturating_add(used_runs.saturating_mul(elem_bytes::<(usize, u64)>()));

        update_ewma(&mut self.ewma_txn_bytes, txn_footprint);
        update_ewma(&mut self.ewma_bytes_slab, used_bytes);
        update_ewma(&mut self.ewma_writes_len, used_writes);
        update_ewma(&mut self.ewma_read_points_len, used_rp);
        update_ewma(&mut self.ewma_read_spans_len, used_rs);
        update_ewma(&mut self.ewma_ryow_slots_len, used_ryow_slots);
        update_ewma(&mut self.ewma_order_scratch_len, used_order);
        update_ewma(&mut self.ewma_branch_runs_len, used_runs);

        credit.record_txn_footprint(txn_footprint);

        self.bytes.clear();
        self.writes.clear();
        self.read_points.clear();
        self.read_spans.clear();
        self.order_scratch.clear();
        self.branch_runs.clear();
        self.base_branch_epoch = 1;
        self.active_branch_epoch = 1;
        self.next_branch_epoch = 1;
        self.peak_order_scratch_len = 0;
        self.read_bytes_pinned = 0;
        self.latest_header_idx = None;
        self.advance_generation();
        self.txn_epoch = self.txn_epoch.wrapping_add(1);

        self.maybe_contract_all(credit);
    }

    /// Explicitly deallocates every internal buffer and returns 100% of charged bytes to `credit`.
    pub fn release_memory(&mut self, credit: &mut CreditLease<'_>) {
        self.bytes = Vec::new();
        self.writes = Vec::new();
        self.read_points = Vec::new();
        self.read_spans = Vec::new();
        self.ryow_slots = Vec::new();
        self.order_scratch = Vec::new();
        self.branch_runs = Vec::new();
        self.base_branch_epoch = 1;
        self.active_branch_epoch = 1;
        self.next_branch_epoch = 1;
        self.ryow_live = 0;
        self.peak_order_scratch_len = 0;
        self.read_bytes_pinned = 0;
        self.latest_header_idx = None;
        self.txn_epoch = self.txn_epoch.wrapping_add(1);

        let returned = self.charged_bytes;
        self.charged_bytes = 0;
        if returned > 0 {
            self.alloc_events = self.alloc_events.saturating_add(1);
            credit.release(returned);
        }
    }

    /// O(1) read-your-own-writes lookup for `(tree, key)`.
    pub fn get(&self, tree: u64, key: &[u8]) -> Option<BufferedLookup<'_>> {
        let hash = hash_tree_key(tree, key);
        let slot_pos = self.ryow_find_slot(tree, key, hash)?;
        let slot = self.ryow_slots.get(slot_pos)?;
        let write = self.writes.get(usize::try_from(slot.write_idx).ok()?)?;
        match write.kind() {
            WriteKind::Put => {
                let val = slice_range(&self.bytes, write.val_offset(), write.val_len)?;
                Some(BufferedLookup::Put(val))
            }
            WriteKind::Remove => Some(BufferedLookup::Remove),
            WriteKind::HeaderUpdate => None,
        }
    }

    /// Returns a sorted, deduplicated iterator over the latest buffered writes for `tree` in
    /// ascending byte order, reusing the arena's budget-charged scratch buffer.
    pub fn merged_writes_for_tree<'s>(
        &'s mut self,
        credit: &mut CreditLease<'_>,
        tree: u64,
    ) -> Result<MergedWritesIter<'s>> {
        self.merged_writes_for_tree_by(credit, tree, <[u8]>::cmp)
    }

    /// Returns a sorted, deduplicated iterator over the latest buffered writes for `tree` ordered
    /// by `cmp`, reusing the arena's budget-charged scratch buffer.
    pub fn merged_writes_for_tree_by<'s, F>(
        &'s mut self,
        credit: &mut CreditLease<'_>,
        tree: u64,
        mut cmp: F,
    ) -> Result<MergedWritesIter<'s>>
    where
        F: FnMut(&[u8], &[u8]) -> Ordering,
    {
        self.order_scratch.clear();
        if self.ryow_live == 0 {
            return Ok(MergedWritesIter {
                bytes: &self.bytes,
                writes: &self.writes,
                indices: self.order_scratch.iter(),
            });
        }

        let needed = if self.order_scratch.capacity() >= self.ryow_live {
            self.ryow_live
        } else {
            self.count_live_writes_for_tree(tree)
        };
        if needed == 0 {
            return Ok(MergedWritesIter {
                bytes: &self.bytes,
                writes: &self.writes,
                indices: self.order_scratch.iter(),
            });
        }

        self.reserve_order_scratch(credit, needed)?;
        self.collect_live_writes_for_tree(tree);
        self.peak_order_scratch_len = self.peak_order_scratch_len.max(self.order_scratch.len());

        let bytes = &self.bytes;
        let writes = &self.writes;
        self.order_scratch.sort_unstable_by(|&a, &b| {
            let ka = key_of_write_idx(bytes, writes, a).unwrap_or(&[]);
            let kb = key_of_write_idx(bytes, writes, b).unwrap_or(&[]);
            cmp(ka, kb)
        });

        Ok(MergedWritesIter {
            bytes: &self.bytes,
            writes: &self.writes,
            indices: self.order_scratch.iter(),
        })
    }

    /// Records a point read `(tree, key)` inside the arena's flat read-set for validation.
    pub fn record_read_point(
        &mut self,
        credit: &mut CreditLease<'_>,
        tree: u64,
        key: &[u8],
    ) -> Result<()> {
        let new_bytes_len = checked_slab_end(self.bytes.len(), key.len(), 0)?;
        let new_rp_len = self
            .read_points
            .len()
            .checked_add(1)
            .ok_or(LimboError::TooBig)?;
        reserve_pair_buffers(
            &mut self.bytes,
            &mut self.read_points,
            new_bytes_len,
            new_rp_len,
            credit,
            &mut self.charged_bytes,
            &mut self.alloc_events,
        )?;

        let off = u32::try_from(self.bytes.len()).map_err(|_| LimboError::TooBig)?;
        let len = u32::try_from(key.len()).map_err(|_| LimboError::TooBig)?;
        self.bytes.extend_from_slice(key);
        self.read_points.push(KeySlice { tree, off, len });
        self.read_bytes_pinned = self.read_bytes_pinned.max(self.bytes.len());
        Ok(())
    }

    /// Records a read range `(tree, start..end)` inside the arena's flat read-span list.
    pub fn record_read_span(
        &mut self,
        credit: &mut CreditLease<'_>,
        tree: u64,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<()> {
        let start_slice = bound_bytes(start);
        let end_slice = bound_bytes(end);
        let new_bytes_len = checked_slab_end(
            self.bytes.len(),
            start_slice.map_or(0, <[u8]>::len),
            end_slice.map_or(0, <[u8]>::len),
        )?;
        let new_rs_len = self
            .read_spans
            .len()
            .checked_add(1)
            .ok_or(LimboError::TooBig)?;
        reserve_pair_buffers(
            &mut self.bytes,
            &mut self.read_spans,
            new_bytes_len,
            new_rs_len,
            credit,
            &mut self.charged_bytes,
            &mut self.alloc_events,
        )?;

        let start_bound = self.append_span_bound(start)?;
        let end_bound = self.append_span_bound(end)?;
        self.read_spans.push(SpanSlice {
            tree,
            start: start_bound,
            end: end_bound,
        });
        self.read_bytes_pinned = self.read_bytes_pinned.max(self.bytes.len());
        Ok(())
    }

    /// Flat mutation log in exact execution order (ready for Resolver / VirtualLog encoding).
    pub fn writes(&self) -> &[BufferedWrite] {
        &self.writes
    }

    /// Borrows the key slice for `write` directly from the contiguous byte slab.
    pub fn write_key(&self, write: &BufferedWrite) -> Option<&[u8]> {
        slice_range(&self.bytes, write.off, write.key_len)
    }

    /// Borrows the value slice (or encoded header bytes) for `write` from the contiguous byte slab.
    pub fn write_value(&self, write: &BufferedWrite) -> Option<&[u8]> {
        slice_range(&self.bytes, write.val_offset(), write.val_len)
    }

    /// Flat list of tracked point reads for validation.
    pub fn read_points(&self) -> &[KeySlice] {
        &self.read_points
    }

    /// Flat list of tracked range reads for validation.
    pub fn read_spans(&self) -> &[SpanSlice] {
        &self.read_spans
    }

    /// Resolves a [`KeySlice`] back to its key bytes inside the contiguous slab.
    pub fn resolve_key_slice(&self, slice: KeySlice) -> Option<&[u8]> {
        slice_range(&self.bytes, slice.off, slice.len)
    }

    /// Resolves a [`SpanBound`] back to a `Bound<&[u8]>` inside the contiguous slab.
    pub fn resolve_span_bound(&self, bound: SpanBound) -> Option<Bound<&[u8]>> {
        match bound {
            SpanBound::Unbounded => Some(Bound::Unbounded),
            SpanBound::Included { off, len } => {
                slice_range(&self.bytes, off, len).map(Bound::Included)
            }
            SpanBound::Excluded { off, len } => {
                slice_range(&self.bytes, off, len).map(Bound::Excluded)
            }
        }
    }

    /// Logical byte length currently populated in the contiguous byte slab.
    pub fn bytes_len(&self) -> usize {
        self.bytes.len()
    }

    /// Number of write entries currently buffered in this transaction.
    pub fn writes_len(&self) -> usize {
        self.writes.len()
    }

    /// Number of distinct live `(tree, key)` pairs tracked in the RYOW index.
    pub const fn distinct_keys_len(&self) -> usize {
        self.ryow_live
    }

    /// Returns `true` when no writes or tracked reads are active in this transaction.
    pub fn is_empty(&self) -> bool {
        self.writes.is_empty() && self.read_points.is_empty() && self.read_spans.is_empty()
    }

    /// Exact bytes currently charged to the parent [`HierarchicalBudget`].
    pub const fn charged_bytes(&self) -> u64 {
        self.charged_bytes
    }

    /// Exact sum of allocated heap capacity bytes across all internal buffers.
    pub fn capacity_bytes(&self) -> u64 {
        vec_cap_bytes(&self.bytes)
            .saturating_add(vec_cap_bytes(&self.writes))
            .saturating_add(vec_cap_bytes(&self.read_points))
            .saturating_add(vec_cap_bytes(&self.read_spans))
            .saturating_add(vec_cap_bytes(&self.ryow_slots))
            .saturating_add(vec_cap_bytes(&self.order_scratch))
            .saturating_add(vec_cap_bytes(&self.branch_runs))
    }

    /// Allocated byte capacity of the contiguous `bytes` slab.
    pub fn slab_capacity(&self) -> usize {
        self.bytes.capacity()
    }

    /// Allocated element capacity of the flat `writes` log.
    pub fn writes_capacity(&self) -> usize {
        self.writes.capacity()
    }

    /// Allocated slot count of the generation-stamped Robin Hood `ryow_slots` table.
    pub fn ryow_capacity(&self) -> usize {
        self.ryow_slots.len()
    }

    /// Allocated element capacity of the flat `read_points` buffer.
    pub fn read_points_capacity(&self) -> usize {
        self.read_points.capacity()
    }

    /// Allocated element capacity of the flat `read_spans` buffer.
    pub fn read_spans_capacity(&self) -> usize {
        self.read_spans.capacity()
    }

    /// Allocated element capacity of the reusable `order_scratch` range-merge buffer.
    pub fn order_scratch_capacity(&self) -> usize {
        self.order_scratch.capacity()
    }

    /// Learned transaction working-set EWMA in bytes (`0` before first reset).
    pub const fn ewma_txn_bytes(&self) -> u64 {
        self.ewma_txn_bytes
    }

    /// Current non-zero generation stamp of the Robin Hood RYOW index.
    pub const fn ryow_generation(&self) -> u32 {
        self.ryow_gen
    }

    /// Monotonic count of heap growth or contraction events performed by this arena.
    pub const fn alloc_events(&self) -> u64 {
        self.alloc_events
    }

    /// Number of per-write index steps performed by the most recent [`Self::rollback_to`] call
    /// (`0` on O(1) full-transaction abort).
    pub const fn last_rollback_steps(&self) -> usize {
        self.last_rollback_steps
    }

    fn buffer_row_write(
        &mut self,
        credit: &mut CreditLease<'_>,
        tree: u64,
        key: &[u8],
        value: &[u8],
        kind: WriteKind,
    ) -> Result<()> {
        let new_write_idx = self.checked_next_write_index()?;
        let write_pos = self.writes.len();
        let new_bytes_len = checked_slab_end(self.bytes.len(), key.len(), value.len())?;
        let new_writes_len = self.writes.len().checked_add(1).ok_or(LimboError::TooBig)?;
        let new_runs_len = self.next_branch_runs_len()?;

        let hash = hash_tree_key(tree, key);
        let existing_slot = self.ryow_find_slot(tree, key, hash);
        let prev_write_idx = match existing_slot {
            Some(pos) => self.ryow_slots.get(pos).map(|s| s.write_idx),
            None => None,
        };
        let meta = WriteMeta::new(kind, prev_write_idx)?;

        let new_ryow_len = if existing_slot.is_some() {
            None
        } else {
            let next_live = self
                .ryow_live
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
            self.ryow_growth_target(next_live)?
        };

        let new_ryow_vec = self.reserve_write_buffers(
            credit,
            new_bytes_len,
            new_writes_len,
            new_runs_len,
            new_ryow_len,
        )?;

        let off = u32::try_from(self.bytes.len()).map_err(|_| LimboError::TooBig)?;
        let key_len = u32::try_from(key.len()).map_err(|_| LimboError::TooBig)?;
        let val_len = u32::try_from(value.len()).map_err(|_| LimboError::TooBig)?;
        self.bytes.extend_from_slice(key);
        self.bytes.extend_from_slice(value);
        self.writes.push(BufferedWrite {
            tree,
            off,
            key_len,
            val_len,
            meta,
        });
        self.record_write_branch(write_pos);

        if let Some(pos) = existing_slot {
            if let Some(slot) = self.ryow_slots.get_mut(pos) {
                slot.write_idx = new_write_idx;
            }
        } else if let Some((mut table, table_len)) = new_ryow_vec {
            table.resize(table_len, RyowSlot::EMPTY);
            self.rehash_into(&mut table);
            robin_hood_insert_new(
                &mut table,
                RyowSlot {
                    gen: self.ryow_gen,
                    write_idx: new_write_idx,
                    hash,
                },
                self.ryow_gen,
            );
            let old_ryow = std::mem::replace(&mut self.ryow_slots, table);
            let old_ryow_bytes = vec_cap_bytes(&old_ryow);
            drop(old_ryow);
            self.charged_bytes = self.charged_bytes.saturating_sub(old_ryow_bytes);
            if old_ryow_bytes > 0 {
                credit.release(old_ryow_bytes);
            }
            self.ryow_live = self.ryow_live.saturating_add(1);
        } else {
            robin_hood_insert_new(
                &mut self.ryow_slots,
                RyowSlot {
                    gen: self.ryow_gen,
                    write_idx: new_write_idx,
                    hash,
                },
                self.ryow_gen,
            );
            self.ryow_live = self.ryow_live.saturating_add(1);
        }
        Ok(())
    }

    #[inline]
    fn last_write_epoch(&self) -> u64 {
        if self.writes.is_empty() {
            0
        } else {
            self.branch_runs
                .last()
                .map_or(self.base_branch_epoch, |&(_, epoch)| epoch)
        }
    }

    #[inline]
    fn epoch_at_write(&self, idx: usize) -> u64 {
        if self.branch_runs.is_empty() {
            return self.base_branch_epoch;
        }
        let pos = self.branch_runs.partition_point(|&(start, _)| start <= idx);
        match pos.checked_sub(1).and_then(|i| self.branch_runs.get(i)) {
            Some(&(_, epoch)) => epoch,
            None => self.base_branch_epoch,
        }
    }

    #[inline]
    fn next_branch_runs_len(&self) -> Result<usize> {
        if !self.writes.is_empty() && self.last_write_epoch() != self.active_branch_epoch {
            self.branch_runs
                .len()
                .checked_add(1)
                .ok_or(LimboError::TooBig)
        } else {
            Ok(self.branch_runs.len())
        }
    }

    #[inline]
    fn record_write_branch(&mut self, write_pos: usize) {
        if write_pos == 0 {
            self.base_branch_epoch = self.active_branch_epoch;
        } else if self.last_write_epoch() != self.active_branch_epoch {
            self.branch_runs.push((write_pos, self.active_branch_epoch));
        }
    }

    fn checked_next_write_index(&self) -> Result<u32> {
        let idx = u32::try_from(self.writes.len()).map_err(|_| LimboError::TooBig)?;
        if idx >= NO_PREV {
            return Err(LimboError::TooBig);
        }
        Ok(idx)
    }

    fn ryow_growth_target(&self, next_live: usize) -> Result<Option<usize>> {
        let cur_len = self.ryow_slots.len();
        if cur_len == 0 {
            return Ok(Some(MIN_RYOW_CAP));
        }
        let lhs = next_live
            .checked_mul(ROBIN_HOOD_LOAD_DEN)
            .ok_or(LimboError::IntegerOverflow)?;
        let rhs = cur_len
            .checked_mul(ROBIN_HOOD_LOAD_NUM)
            .ok_or(LimboError::IntegerOverflow)?;
        if lhs > rhs {
            let next_len = cur_len
                .checked_mul(GROWTH_MULTIPLIER)
                .ok_or(LimboError::TooBig)?;
            Ok(Some(next_len))
        } else {
            Ok(None)
        }
    }

    fn ryow_find_slot(&self, tree: u64, key: &[u8], hash: u64) -> Option<usize> {
        let cap = self.ryow_slots.len();
        if cap == 0 || self.ryow_live == 0 {
            return None;
        }
        let mask = cap.saturating_sub(1);
        let mut pos = bucket_index(hash, mask);
        let mut dist: usize = 0;
        for _ in 0..cap {
            let slot = self.ryow_slots.get(pos)?;
            if slot.gen != self.ryow_gen {
                return None;
            }
            let occ_dist = probe_distance(pos, slot.hash, mask);
            if dist > occ_dist {
                return None;
            }
            if slot.hash == hash && self.write_matches_key(slot.write_idx, tree, key) {
                return Some(pos);
            }
            pos = pos.wrapping_add(1) & mask;
            dist = dist.saturating_add(1);
        }
        None
    }

    fn write_matches_key(&self, write_idx: u32, tree: u64, key: &[u8]) -> bool {
        let Some(idx) = usize::try_from(write_idx).ok() else {
            return false;
        };
        let Some(write) = self.writes.get(idx) else {
            return false;
        };
        if write.tree != tree || write.kind() == WriteKind::HeaderUpdate {
            return false;
        }
        slice_range(&self.bytes, write.off, write.key_len) == Some(key)
    }

    fn rehash_into(&self, dst: &mut [RyowSlot]) {
        for slot in &self.ryow_slots {
            if slot.gen == self.ryow_gen {
                robin_hood_insert_new(dst, *slot, self.ryow_gen);
            }
        }
    }

    fn advance_generation(&mut self) {
        if let Some(next_gen) = self.ryow_gen.checked_add(1) {
            self.ryow_gen = next_gen;
        } else {
            for slot in &mut self.ryow_slots {
                slot.gen = 0;
            }
            self.ryow_gen = 1;
        }
        self.ryow_live = 0;
    }

    fn unwind_ryow_suffix(&mut self, target_len: usize, cur_len: usize) {
        for idx in (target_len..cur_len).rev() {
            let Some(write) = self.writes.get(idx).copied() else {
                continue;
            };
            if write.kind() == WriteKind::HeaderUpdate {
                continue;
            }
            let Some(key) = slice_range(&self.bytes, write.off, write.key_len) else {
                continue;
            };
            let hash = hash_tree_key(write.tree, key);
            let Some(pos) = self.ryow_find_slot(write.tree, key, hash) else {
                continue;
            };
            match write.prev() {
                Some(prev_idx) => {
                    if let Some(slot) = self.ryow_slots.get_mut(pos) {
                        slot.write_idx = prev_idx;
                    }
                }
                None => {
                    self.ryow_backward_shift_delete(pos);
                }
            }
        }
    }

    fn ryow_backward_shift_delete(&mut self, del_pos: usize) {
        let cap = self.ryow_slots.len();
        if cap == 0 {
            return;
        }
        let mask = cap.saturating_sub(1);
        let mut cur = del_pos;
        for _ in 0..cap {
            let next = cur.wrapping_add(1) & mask;
            let Some(next_slot) = self.ryow_slots.get(next).copied() else {
                break;
            };
            if next_slot.gen != self.ryow_gen || probe_distance(next, next_slot.hash, mask) == 0 {
                if let Some(cur_slot) = self.ryow_slots.get_mut(cur) {
                    cur_slot.gen = 0;
                }
                break;
            }
            if let Some(cur_slot) = self.ryow_slots.get_mut(cur) {
                *cur_slot = next_slot;
            }
            cur = next;
        }
        self.ryow_live = self.ryow_live.saturating_sub(1);
    }

    fn replay_surviving_into_ryow(&mut self) {
        let len = self.writes.len();
        for idx in 0..len {
            let Some(write) = self.writes.get(idx).copied() else {
                continue;
            };
            if write.kind() == WriteKind::HeaderUpdate {
                continue;
            }
            let Some(idx_u32) = u32::try_from(idx).ok() else {
                continue;
            };
            let Some(key) = slice_range(&self.bytes, write.off, write.key_len) else {
                continue;
            };
            let hash = hash_tree_key(write.tree, key);
            if let Some(pos) = self.ryow_find_slot(write.tree, key, hash) {
                if let Some(slot) = self.ryow_slots.get_mut(pos) {
                    slot.write_idx = idx_u32;
                }
            } else {
                robin_hood_insert_new(
                    &mut self.ryow_slots,
                    RyowSlot {
                        gen: self.ryow_gen,
                        write_idx: idx_u32,
                        hash,
                    },
                    self.ryow_gen,
                );
                self.ryow_live = self.ryow_live.saturating_add(1);
            }
        }
    }

    fn count_live_writes_for_tree(&self, tree: u64) -> usize {
        let mut count: usize = 0;
        if self.writes.len() < self.ryow_slots.len() {
            for (idx, write) in self.writes.iter().enumerate() {
                if write.tree != tree || write.kind() == WriteKind::HeaderUpdate {
                    continue;
                }
                if self.is_latest_write(idx, write) {
                    count = count.saturating_add(1);
                }
            }
        } else {
            for slot in &self.ryow_slots {
                if slot.gen != self.ryow_gen {
                    continue;
                }
                let Some(idx) = usize::try_from(slot.write_idx).ok() else {
                    continue;
                };
                if let Some(write) = self.writes.get(idx) {
                    if write.tree == tree && write.kind() != WriteKind::HeaderUpdate {
                        count = count.saturating_add(1);
                    }
                }
            }
        }
        count
    }

    fn collect_live_writes_for_tree(&mut self, tree: u64) {
        if self.writes.len() < self.ryow_slots.len() {
            for idx in 0..self.writes.len() {
                let Some(write) = self.writes.get(idx).copied() else {
                    continue;
                };
                if write.tree != tree || write.kind() == WriteKind::HeaderUpdate {
                    continue;
                }
                if self.is_latest_write(idx, &write) {
                    if let Ok(idx_u32) = u32::try_from(idx) {
                        self.order_scratch.push(idx_u32);
                    }
                }
            }
        } else {
            for slot in &self.ryow_slots {
                if slot.gen != self.ryow_gen {
                    continue;
                }
                let Some(idx) = usize::try_from(slot.write_idx).ok() else {
                    continue;
                };
                if let Some(write) = self.writes.get(idx) {
                    if write.tree == tree && write.kind() != WriteKind::HeaderUpdate {
                        self.order_scratch.push(slot.write_idx);
                    }
                }
            }
        }
    }

    fn is_latest_write(&self, idx: usize, write: &BufferedWrite) -> bool {
        let Some(key) = slice_range(&self.bytes, write.off, write.key_len) else {
            return false;
        };
        let hash = hash_tree_key(write.tree, key);
        let Some(pos) = self.ryow_find_slot(write.tree, key, hash) else {
            return false;
        };
        let Some(slot) = self.ryow_slots.get(pos) else {
            return false;
        };
        usize::try_from(slot.write_idx).ok() == Some(idx)
    }

    fn append_span_bound(&mut self, bound: Bound<&[u8]>) -> Result<SpanBound> {
        match bound {
            Bound::Unbounded => Ok(SpanBound::Unbounded),
            Bound::Included(bytes) => {
                let off = u32::try_from(self.bytes.len()).map_err(|_| LimboError::TooBig)?;
                let len = u32::try_from(bytes.len()).map_err(|_| LimboError::TooBig)?;
                self.bytes.extend_from_slice(bytes);
                Ok(SpanBound::Included { off, len })
            }
            Bound::Excluded(bytes) => {
                let off = u32::try_from(self.bytes.len()).map_err(|_| LimboError::TooBig)?;
                let len = u32::try_from(bytes.len()).map_err(|_| LimboError::TooBig)?;
                self.bytes.extend_from_slice(bytes);
                Ok(SpanBound::Excluded { off, len })
            }
        }
    }

    fn reserve_write_buffers(
        &mut self,
        credit: &mut CreditLease<'_>,
        bytes_needed: usize,
        writes_needed: usize,
        runs_needed: usize,
        new_ryow_len: Option<usize>,
    ) -> Result<Option<(Vec<RyowSlot>, usize)>> {
        let bytes_cur_cap = self.bytes.capacity();
        let writes_cur_cap = self.writes.capacity();
        let runs_cur_cap = self.branch_runs.capacity();

        let bytes_min_cap = bytes_needed.max(bytes_cur_cap);
        let writes_min_cap = writes_needed.max(writes_cur_cap);
        let runs_min_cap = runs_needed.max(runs_cur_cap);
        let bytes_target_cap = geometric_target(bytes_cur_cap, bytes_needed);
        let writes_target_cap = geometric_target(writes_cur_cap, writes_needed);
        let runs_target_cap = geometric_target(runs_cur_cap, runs_needed);

        let ryow_alloc_bytes = match new_ryow_len {
            Some(n) => checked_array_bytes::<RyowSlot>(n)?,
            None => 0,
        };
        let total_min = checked_growth_delta::<u8>(bytes_cur_cap, bytes_min_cap)?
            .checked_add(checked_growth_delta::<BufferedWrite>(
                writes_cur_cap,
                writes_min_cap,
            )?)
            .and_then(|v| {
                v.checked_add(
                    checked_growth_delta::<(usize, u64)>(runs_cur_cap, runs_min_cap).ok()?,
                )
            })
            .and_then(|v| v.checked_add(ryow_alloc_bytes))
            .ok_or(LimboError::IntegerOverflow)?;
        if total_min == 0 {
            return Ok(None);
        }

        let total_target = checked_growth_delta::<u8>(bytes_cur_cap, bytes_target_cap)?
            .checked_add(checked_growth_delta::<BufferedWrite>(
                writes_cur_cap,
                writes_target_cap,
            )?)
            .and_then(|v| {
                v.checked_add(
                    checked_growth_delta::<(usize, u64)>(runs_cur_cap, runs_target_cap).ok()?,
                )
            })
            .and_then(|v| v.checked_add(ryow_alloc_bytes))
            .ok_or(LimboError::IntegerOverflow)?;

        let (grant_bytes_cap, grant_writes_cap, grant_runs_cap, reserved) =
            match reserve_with_exact_fallback(credit, total_target, total_min)? {
                ReserveGrant::Geometric => (
                    bytes_target_cap,
                    writes_target_cap,
                    runs_target_cap,
                    total_target,
                ),
                ReserveGrant::ExactFit => (bytes_min_cap, writes_min_cap, runs_min_cap, total_min),
            };

        if let Err(err) = grow_vec_exact(&mut self.bytes, grant_bytes_cap, &mut self.alloc_events) {
            self.rollback_write_growth(
                bytes_cur_cap,
                writes_cur_cap,
                runs_cur_cap,
                reserved,
                credit,
            );
            return Err(err);
        }
        if let Err(err) = grow_vec_exact(&mut self.writes, grant_writes_cap, &mut self.alloc_events)
        {
            self.rollback_write_growth(
                bytes_cur_cap,
                writes_cur_cap,
                runs_cur_cap,
                reserved,
                credit,
            );
            return Err(err);
        }
        if let Err(err) = grow_vec_exact(
            &mut self.branch_runs,
            grant_runs_cap,
            &mut self.alloc_events,
        ) {
            self.rollback_write_growth(
                bytes_cur_cap,
                writes_cur_cap,
                runs_cur_cap,
                reserved,
                credit,
            );
            return Err(err);
        }
        let new_ryow = if let Some(n) = new_ryow_len {
            let mut table: Vec<RyowSlot> = Vec::new();
            if table.try_reserve_exact(n).is_err() {
                self.rollback_write_growth(
                    bytes_cur_cap,
                    writes_cur_cap,
                    runs_cur_cap,
                    reserved,
                    credit,
                );
                return Err(LimboError::OutOfMemory);
            }
            self.alloc_events = self.alloc_events.saturating_add(1);
            Some((table, n))
        } else {
            None
        };

        let new_ryow_cap_bytes = new_ryow.as_ref().map_or(0, |(v, _)| vec_cap_bytes(v));
        let actual_delta = vec_cap_bytes(&self.bytes)
            .saturating_sub(cap_bytes_sat::<u8>(bytes_cur_cap))
            .saturating_add(vec_cap_bytes(&self.writes).saturating_sub(cap_bytes_sat::<
                BufferedWrite,
            >(
                writes_cur_cap
            )))
            .saturating_add(
                vec_cap_bytes(&self.branch_runs)
                    .saturating_sub(cap_bytes_sat::<(usize, u64)>(runs_cur_cap)),
            )
            .saturating_add(new_ryow_cap_bytes);

        if let Err(err) =
            finalize_reserved_delta(credit, &mut self.charged_bytes, reserved, actual_delta)
        {
            drop(new_ryow);
            self.rollback_write_growth(
                bytes_cur_cap,
                writes_cur_cap,
                runs_cur_cap,
                reserved,
                credit,
            );
            return Err(err);
        }
        Ok(new_ryow)
    }

    fn rollback_write_growth(
        &mut self,
        old_bytes_cap: usize,
        old_writes_cap: usize,
        old_runs_cap: usize,
        reserved: u64,
        credit: &mut CreditLease<'_>,
    ) {
        restore_vec_cap(&mut self.bytes, old_bytes_cap);
        restore_vec_cap(&mut self.writes, old_writes_cap);
        restore_vec_cap(&mut self.branch_runs, old_runs_cap);
        let remaining = vec_cap_bytes(&self.bytes)
            .saturating_sub(cap_bytes_sat::<u8>(old_bytes_cap))
            .saturating_add(vec_cap_bytes(&self.writes).saturating_sub(cap_bytes_sat::<
                BufferedWrite,
            >(
                old_writes_cap
            )))
            .saturating_add(
                vec_cap_bytes(&self.branch_runs)
                    .saturating_sub(cap_bytes_sat::<(usize, u64)>(old_runs_cap)),
            );
        let kept = remaining.min(reserved);
        self.charged_bytes = self.charged_bytes.saturating_add(kept);
        credit.release(reserved.saturating_sub(kept));
    }

    fn reserve_order_scratch(&mut self, credit: &mut CreditLease<'_>, needed: usize) -> Result<()> {
        let cur_cap = self.order_scratch.capacity();
        if needed <= cur_cap {
            return Ok(());
        }
        let target_cap = geometric_target(cur_cap, needed);
        let min_delta = checked_growth_delta::<u32>(cur_cap, needed)?;
        let target_delta = checked_growth_delta::<u32>(cur_cap, target_cap)?;

        let (grant_cap, reserved) =
            match reserve_with_exact_fallback(credit, target_delta, min_delta)? {
                ReserveGrant::Geometric => (target_cap, target_delta),
                ReserveGrant::ExactFit => (needed, min_delta),
            };

        if let Err(err) = grow_vec_exact(&mut self.order_scratch, grant_cap, &mut self.alloc_events)
        {
            restore_vec_cap(&mut self.order_scratch, cur_cap);
            let actual =
                vec_cap_bytes(&self.order_scratch).saturating_sub(cap_bytes_sat::<u32>(cur_cap));
            let kept = actual.min(reserved);
            self.charged_bytes = self.charged_bytes.saturating_add(kept);
            credit.release(reserved.saturating_sub(kept));
            return Err(err);
        }

        let actual_delta =
            vec_cap_bytes(&self.order_scratch).saturating_sub(cap_bytes_sat::<u32>(cur_cap));
        if let Err(err) =
            finalize_reserved_delta(credit, &mut self.charged_bytes, reserved, actual_delta)
        {
            restore_vec_cap(&mut self.order_scratch, cur_cap);
            let remaining =
                vec_cap_bytes(&self.order_scratch).saturating_sub(cap_bytes_sat::<u32>(cur_cap));
            let kept = remaining.min(reserved);
            self.charged_bytes = self.charged_bytes.saturating_add(kept);
            credit.release(reserved.saturating_sub(kept));
            return Err(err);
        }
        Ok(())
    }

    fn maybe_contract_all(&mut self, credit: &mut CreditLease<'_>) {
        let mut freed_total = 0u64;
        freed_total = freed_total.saturating_add(contract_vec(
            &mut self.bytes,
            self.ewma_bytes_slab,
            &mut self.alloc_events,
        ));
        freed_total = freed_total.saturating_add(contract_vec(
            &mut self.writes,
            self.ewma_writes_len,
            &mut self.alloc_events,
        ));
        freed_total = freed_total.saturating_add(contract_vec(
            &mut self.read_points,
            self.ewma_read_points_len,
            &mut self.alloc_events,
        ));
        freed_total = freed_total.saturating_add(contract_vec(
            &mut self.read_spans,
            self.ewma_read_spans_len,
            &mut self.alloc_events,
        ));
        freed_total = freed_total.saturating_add(contract_vec(
            &mut self.order_scratch,
            self.ewma_order_scratch_len,
            &mut self.alloc_events,
        ));
        freed_total = freed_total.saturating_add(contract_vec(
            &mut self.branch_runs,
            self.ewma_branch_runs_len,
            &mut self.alloc_events,
        ));
        freed_total = freed_total.saturating_add(contract_ryow_slots(
            &mut self.ryow_slots,
            self.ewma_ryow_slots_len,
            &mut self.alloc_events,
        ));

        if freed_total > 0 {
            self.charged_bytes = self.charged_bytes.saturating_sub(freed_total);
            credit.release(freed_total);
        }
    }
}

impl Drop for TxnArena<'_> {
    fn drop(&mut self) {
        let bytes = self.charged_bytes;
        self.charged_bytes = 0;
        if bytes > 0 {
            self.bytes = Vec::new();
            self.writes = Vec::new();
            self.read_points = Vec::new();
            self.read_spans = Vec::new();
            self.ryow_slots = Vec::new();
            self.order_scratch = Vec::new();
            self.branch_runs = Vec::new();
            self.budget.as_ref().give(bytes);
        }
    }
}

#[derive(Clone, Copy)]
enum ReserveGrant {
    Geometric,
    ExactFit,
}

fn reserve_with_exact_fallback(
    credit: &mut CreditLease<'_>,
    total_target: u64,
    total_min: u64,
) -> Result<ReserveGrant> {
    match credit.reserve(ARENA_BUDGET_TAG, total_target) {
        Ok(()) => Ok(ReserveGrant::Geometric),
        Err(LimboError::MemoryBudget(_)) if total_target > total_min => {
            credit.reserve(ARENA_BUDGET_TAG, total_min)?;
            Ok(ReserveGrant::ExactFit)
        }
        Err(err) => Err(err),
    }
}

fn reserve_pair_buffers<T>(
    bytes: &mut Vec<u8>,
    secondary: &mut Vec<T>,
    bytes_needed: usize,
    sec_needed: usize,
    credit: &mut CreditLease<'_>,
    charged_bytes: &mut u64,
    alloc_events: &mut u64,
) -> Result<()> {
    let bytes_cur_cap = bytes.capacity();
    let sec_cur_cap = secondary.capacity();

    let bytes_min_cap = bytes_needed.max(bytes_cur_cap);
    let sec_min_cap = sec_needed.max(sec_cur_cap);
    let bytes_target_cap = geometric_target(bytes_cur_cap, bytes_needed);
    let sec_target_cap = geometric_target(sec_cur_cap, sec_needed);

    let total_min = checked_growth_delta::<u8>(bytes_cur_cap, bytes_min_cap)?
        .checked_add(checked_growth_delta::<T>(sec_cur_cap, sec_min_cap)?)
        .ok_or(LimboError::IntegerOverflow)?;
    if total_min == 0 {
        return Ok(());
    }
    let total_target = checked_growth_delta::<u8>(bytes_cur_cap, bytes_target_cap)?
        .checked_add(checked_growth_delta::<T>(sec_cur_cap, sec_target_cap)?)
        .ok_or(LimboError::IntegerOverflow)?;

    let (grant_bytes_cap, grant_sec_cap, reserved) =
        match reserve_with_exact_fallback(credit, total_target, total_min)? {
            ReserveGrant::Geometric => (bytes_target_cap, sec_target_cap, total_target),
            ReserveGrant::ExactFit => (bytes_min_cap, sec_min_cap, total_min),
        };

    if let Err(err) = grow_vec_exact(bytes, grant_bytes_cap, alloc_events) {
        rollback_pair_growth(
            bytes,
            secondary,
            bytes_cur_cap,
            sec_cur_cap,
            reserved,
            credit,
            charged_bytes,
        );
        return Err(err);
    }
    if let Err(err) = grow_vec_exact(secondary, grant_sec_cap, alloc_events) {
        rollback_pair_growth(
            bytes,
            secondary,
            bytes_cur_cap,
            sec_cur_cap,
            reserved,
            credit,
            charged_bytes,
        );
        return Err(err);
    }

    let actual_delta = vec_cap_bytes(bytes)
        .saturating_sub(cap_bytes_sat::<u8>(bytes_cur_cap))
        .saturating_add(vec_cap_bytes(secondary).saturating_sub(cap_bytes_sat::<T>(sec_cur_cap)));
    if let Err(err) = finalize_reserved_delta(credit, charged_bytes, reserved, actual_delta) {
        rollback_pair_growth(
            bytes,
            secondary,
            bytes_cur_cap,
            sec_cur_cap,
            reserved,
            credit,
            charged_bytes,
        );
        return Err(err);
    }
    Ok(())
}

fn finalize_reserved_delta(
    credit: &mut CreditLease<'_>,
    charged_bytes: &mut u64,
    reserved: u64,
    actual_delta: u64,
) -> Result<()> {
    if actual_delta <= reserved {
        *charged_bytes = charged_bytes.saturating_add(actual_delta);
        let excess = reserved.saturating_sub(actual_delta);
        if excess > 0 {
            credit.release(excess);
        }
        Ok(())
    } else {
        let extra = actual_delta.saturating_sub(reserved);
        credit.reserve(ARENA_BUDGET_TAG, extra)?;
        *charged_bytes = charged_bytes.saturating_add(actual_delta);
        Ok(())
    }
}

fn restore_vec_cap<T>(vec: &mut Vec<T>, old_cap: usize) {
    if old_cap == 0 && vec.is_empty() {
        *vec = Vec::new();
    } else if vec.capacity() > old_cap {
        vec.shrink_to(old_cap);
    }
}

fn rollback_pair_growth<T>(
    bytes: &mut Vec<u8>,
    secondary: &mut Vec<T>,
    old_bytes_cap: usize,
    old_sec_cap: usize,
    reserved: u64,
    credit: &mut CreditLease<'_>,
    charged_bytes: &mut u64,
) {
    restore_vec_cap(bytes, old_bytes_cap);
    restore_vec_cap(secondary, old_sec_cap);
    let remaining = vec_cap_bytes(bytes)
        .saturating_sub(cap_bytes_sat::<u8>(old_bytes_cap))
        .saturating_add(vec_cap_bytes(secondary).saturating_sub(cap_bytes_sat::<T>(old_sec_cap)));
    let kept = remaining.min(reserved);
    *charged_bytes = charged_bytes.saturating_add(kept);
    credit.release(reserved.saturating_sub(kept));
}

#[inline]
fn hash_tree_key(tree: u64, key: &[u8]) -> u64 {
    let mut hasher = RapidHasher::default();
    tree.hash(&mut hasher);
    key.hash(&mut hasher);
    hasher.finish()
}

#[inline]
fn bucket_index(hash: u64, mask: usize) -> usize {
    let mask_u64 = u64::try_from(mask).unwrap_or(u64::MAX);
    usize::try_from(hash & mask_u64).unwrap_or(0)
}

#[inline]
fn probe_distance(pos: usize, hash: u64, mask: usize) -> usize {
    let home = bucket_index(hash, mask);
    pos.wrapping_sub(home) & mask
}

/// Inserts a key known to be absent into a power-of-two Robin Hood table with `load <= 3/4`.
fn robin_hood_insert_new(table: &mut [RyowSlot], mut incoming: RyowSlot, live_gen: u32) {
    let cap = table.len();
    if cap == 0 {
        return;
    }
    let mask = cap.saturating_sub(1);
    let mut pos = bucket_index(incoming.hash, mask);
    let mut dist: usize = 0;

    for _ in 0..cap {
        let Some(slot) = table.get_mut(pos) else {
            return;
        };
        if slot.gen != live_gen {
            *slot = incoming;
            return;
        }
        let occ_dist = probe_distance(pos, slot.hash, mask);
        if dist > occ_dist {
            std::mem::swap(&mut incoming, slot);
            dist = occ_dist;
        }
        pos = pos.wrapping_add(1) & mask;
        dist = dist.saturating_add(1);
    }
}

#[inline]
fn slice_range(bytes: &[u8], off: u32, len: u32) -> Option<&[u8]> {
    let start = usize::try_from(off).ok()?;
    let width = usize::try_from(len).ok()?;
    let end = start.checked_add(width)?;
    bytes.get(start..end)
}

#[inline]
fn key_of_write_idx<'a>(bytes: &'a [u8], writes: &[BufferedWrite], idx: u32) -> Option<&'a [u8]> {
    let write = writes.get(usize::try_from(idx).ok()?)?;
    slice_range(bytes, write.off, write.key_len)
}

fn bound_bytes(bound: Bound<&[u8]>) -> Option<&[u8]> {
    match bound {
        Bound::Unbounded => None,
        Bound::Included(b) | Bound::Excluded(b) => Some(b),
    }
}

fn checked_slab_end(cur_len: usize, first: usize, second: usize) -> Result<usize> {
    let end = cur_len
        .checked_add(first)
        .and_then(|n| n.checked_add(second))
        .ok_or(LimboError::TooBig)?;
    let _ = u32::try_from(end).map_err(|_| LimboError::TooBig)?;
    Ok(end)
}

fn geometric_target(cur_cap: usize, needed: usize) -> usize {
    if needed <= cur_cap {
        return cur_cap;
    }
    cur_cap
        .checked_mul(GROWTH_MULTIPLIER)
        .map_or(needed, |doubled| doubled.max(needed))
}

fn grow_vec_exact<T>(vec: &mut Vec<T>, target_cap: usize, alloc_events: &mut u64) -> Result<()> {
    if target_cap <= vec.capacity() {
        return Ok(());
    }
    let additional = target_cap.saturating_sub(vec.len());
    vec.try_reserve_exact(additional)
        .map_err(|_| LimboError::OutOfMemory)?;
    *alloc_events = alloc_events.saturating_add(1);
    Ok(())
}

#[inline]
fn elem_bytes<T>() -> u64 {
    u64::try_from(size_of::<T>()).unwrap_or(u64::MAX)
}

fn checked_array_bytes<T>(count: usize) -> Result<u64> {
    let count_u64 = u64::try_from(count).map_err(|_| LimboError::IntegerOverflow)?;
    count_u64
        .checked_mul(elem_bytes::<T>())
        .ok_or(LimboError::IntegerOverflow)
}

fn checked_growth_delta<T>(cur_cap: usize, new_cap: usize) -> Result<u64> {
    let delta_elems = new_cap.saturating_sub(cur_cap);
    checked_array_bytes::<T>(delta_elems)
}

#[inline]
fn cap_bytes_sat<T>(cap: usize) -> u64 {
    u64::try_from(cap)
        .unwrap_or(u64::MAX)
        .saturating_mul(elem_bytes::<T>())
}

#[inline]
fn vec_cap_bytes<T>(vec: &Vec<T>) -> u64 {
    cap_bytes_sat::<T>(vec.capacity())
}

fn required_ryow_cap(live: usize) -> usize {
    if live == 0 {
        return 0;
    }
    let min_slots = live
        .saturating_mul(ROBIN_HOOD_LOAD_DEN)
        .saturating_add(ROBIN_HOOD_LOAD_NUM.saturating_sub(1))
        .checked_div(ROBIN_HOOD_LOAD_NUM)
        .unwrap_or(live);
    min_slots
        .max(MIN_RYOW_CAP)
        .checked_next_power_of_two()
        .unwrap_or(min_slots)
}

/// RFC 6298 §2.3 EWMA (`α = 1/8`), seeding directly on first non-zero sample.
fn update_ewma(ewma: &mut u64, sample: u64) {
    if *ewma == 0 {
        *ewma = sample;
        return;
    }
    if sample > *ewma {
        let diff = sample.saturating_sub(*ewma);
        let step = diff
            .saturating_sub(1)
            .checked_div(EWMA_DENOMINATOR)
            .unwrap_or(0)
            .saturating_add(1);
        *ewma = ewma.saturating_add(step);
    } else if sample < *ewma {
        let diff = ewma.saturating_sub(sample);
        let step = diff
            .saturating_sub(1)
            .checked_div(EWMA_DENOMINATOR)
            .unwrap_or(0)
            .saturating_add(1);
        *ewma = ewma.saturating_sub(step);
    }
}

/// Contracts an empty `Vec<T>` down to `2× ewma_len` when `cap > 4× ewma_len` (CLRS §17.4).
fn contract_vec<T>(vec: &mut Vec<T>, ewma_len: u64, alloc_events: &mut u64) -> u64 {
    let cur_cap = vec.capacity();
    if cur_cap == 0 {
        return 0;
    }
    let cur_cap_u64 = u64::try_from(cur_cap).unwrap_or(u64::MAX);
    let high_water = ewma_len.saturating_mul(CONTRACTION_HIGH_WATER_MULTIPLIER);
    if cur_cap_u64 <= high_water {
        return 0;
    }
    let target_u64 = ewma_len.saturating_mul(CONTRACTION_TARGET_MULTIPLIER);
    let target = usize::try_from(target_u64).unwrap_or(cur_cap);
    if target >= cur_cap {
        return 0;
    }
    let old_bytes = vec_cap_bytes(vec);
    if target == 0 {
        *vec = Vec::new();
    } else {
        vec.shrink_to(target);
    }
    let new_bytes = vec_cap_bytes(vec);
    let freed = old_bytes.saturating_sub(new_bytes);
    if freed > 0 {
        *alloc_events = alloc_events.saturating_add(1);
    }
    freed
}

/// Contracts a generation-invalidated `ryow_slots` table while preserving the power-of-two length
/// invariant (`0` or `2^k >= MIN_RYOW_CAP`).
fn contract_ryow_slots(slots: &mut Vec<RyowSlot>, ewma_slots: u64, alloc_events: &mut u64) -> u64 {
    let cur_cap = slots.capacity();
    if cur_cap == 0 {
        return 0;
    }
    let cur_len = slots.len();
    let cur_cap_u64 = u64::try_from(cur_cap).unwrap_or(u64::MAX);
    let high_water = ewma_slots.saturating_mul(CONTRACTION_HIGH_WATER_MULTIPLIER);
    if cur_cap_u64 <= high_water {
        return 0;
    }
    let target_u64 = ewma_slots.saturating_mul(CONTRACTION_TARGET_MULTIPLIER);
    let old_bytes = vec_cap_bytes(slots);
    if target_u64 == 0 {
        *slots = Vec::new();
    } else {
        let target_raw = usize::try_from(target_u64).unwrap_or(cur_len);
        let target_pow2 = target_raw
            .max(MIN_RYOW_CAP)
            .checked_next_power_of_two()
            .unwrap_or(cur_len);
        if target_pow2 >= cur_len {
            return 0;
        }
        slots.truncate(target_pow2);
        slots.shrink_to(target_pow2);
    }
    let new_bytes = vec_cap_bytes(slots);
    let freed = old_bytes.saturating_sub(new_bytes);
    if freed > 0 {
        *alloc_events = alloc_events.saturating_add(1);
    }
    freed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ryow_generation_wrap_clears_stale_slots_without_ghost_resurrection() {
        let budget = HierarchicalBudget::new(1024 * 1024, 2);
        let mut credit = budget.acquire_lease().expect("acquire lease");
        let mut arena = TxnArena::new(&budget);

        arena
            .put(&mut credit, 1, b"ghost-from-gen-1", b"stale")
            .expect("put gen 1");
        assert_eq!(arena.ryow_generation(), 1);
        arena.reset(&mut credit);

        arena.ryow_gen = u32::MAX;
        arena
            .put(&mut credit, 1, b"key-at-max-gen", b"live")
            .expect("put at u32::MAX");
        assert_eq!(
            arena.get(1, b"key-at-max-gen"),
            Some(BufferedLookup::Put(b"live"))
        );

        arena.reset(&mut credit);
        assert_eq!(arena.ryow_generation(), 1);
        assert_eq!(arena.get(1, b"ghost-from-gen-1"), None);
        assert_eq!(arena.get(1, b"key-at-max-gen"), None);
        assert!(arena.ryow_slots.iter().all(|s| s.gen == 0));

        arena
            .put(&mut credit, 1, b"fresh-after-wrap", b"ok")
            .expect("put after wrap");
        assert_eq!(
            arena.get(1, b"fresh-after-wrap"),
            Some(BufferedLookup::Put(b"ok"))
        );

        drop(arena);
        drop(credit);
        assert_eq!(budget.global_used(), 0);
    }

    #[test]
    fn write_meta_roundtrip_and_overflow_rejection() {
        assert_eq!(size_of::<BufferedWrite>(), 24);
        for kind in [WriteKind::Put, WriteKind::Remove, WriteKind::HeaderUpdate] {
            let none_meta = WriteMeta::new(kind, None).expect("None prev");
            assert_eq!(none_meta.kind(), kind);
            assert_eq!(none_meta.prev(), None);

            let max_valid = NO_PREV - 1;
            let some_meta = WriteMeta::new(kind, Some(max_valid)).expect("max valid prev");
            assert_eq!(some_meta.kind(), kind);
            assert_eq!(some_meta.prev(), Some(max_valid));

            assert!(matches!(
                WriteMeta::new(kind, Some(NO_PREV)),
                Err(LimboError::TooBig)
            ));
        }
    }
}
