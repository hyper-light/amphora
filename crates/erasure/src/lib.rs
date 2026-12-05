//! Amphora's erasure codes: the stripe codecs of the sovereign chunk mesh (DISTRIBUTED.md items 14.4
//! and 17.4), sans-IO, over GF(2^8).
//!
//! - [`Lrc`]: Local Reconstruction Codes (Huang et al., "Erasure Coding in Windows Azure Storage",
//!   USENIX ATC 2012). `LRC(12,2,2)` keeps 12 data shards in two local groups of 6, each with an XOR
//!   parity, plus 2 global parities: 16 shards, 1.33x storage, any single shard rebuilt from the 6
//!   other shards of its group, every 3-shard loss and every information-theoretically recoverable
//!   4-shard loss (1,568 of 1,820) rebuilt. `LRC(4,2,1)` is the 7-shard stripe of small clusters.
//! - [`Clay`]: Clay codes (Vajha et al., "Clay Codes: Moulding MDS Codes to Yield an MSR Code",
//!   USENIX FAST 2018). `Clay(14,10)` is MDS (any 4 of 14 shards rebuilt) and minimum-storage
//!   regenerating: one lost shard is rebuilt from a quarter of each of the 13 others, 3.25 shards of
//!   traffic where Reed-Solomon reads 10.
//! - [`ShardDigests`]: CRC-32C per shard, so a reader finds a damaged shard and rebuilds it.
//!
//! Every slice operation runs through [`gf256`]'s portable kernel: shift-and-add over 16-byte
//! vectors, and the coefficient's nibble tables ([`gf256::MulTable`]) for the bytes after the last
//! whole vector. It is one code path on every target, with no `unsafe`.
#![forbid(unsafe_code)]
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

pub mod clay;
pub mod gf256;
pub mod integrity;
pub mod lrc;
mod matrix;

use std::fmt;

pub use clay::Clay;
pub use integrity::{ShardDigests, crc32c};
pub use lrc::{Healing, Lrc, LrcProfile, RepairPlan};

/// Why a codec refused an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErasureError {
    /// A stripe was given `actual` shards where its code has `expected`.
    WrongShardCount { expected: usize, actual: usize },
    /// A shard (or slice) has `actual` bytes where the operation needs `expected`.
    InvalidShardLength { expected: usize, actual: usize },
    /// `index` names no shard of a code with `shards` shards.
    ShardIndexOutOfRange { index: usize, shards: usize },
    /// `lost` shards are gone and the code rebuilds at most `tolerable`.
    InsufficientShards { lost: usize, tolerable: usize },
    /// The surviving shards do not determine the lost ones.
    UnrecoverablePattern { lost: ShardMask },
    /// Shard `shard`'s bytes do not match the digest recorded when it was written.
    CorruptedShard { shard: usize },
    /// `hosts` fault domains cannot hold one shard each of the smallest stripe, which needs `needed`.
    InsufficientHosts { hosts: usize, needed: usize },
    /// A code with these shard counts is outside what GF(2^8) and [`ShardMask`] represent.
    InvalidGeometry {
        data_shards: usize,
        parity_shards: usize,
    },
    /// `bytes` of scratch memory for a decode could not be reserved.
    ScratchUnavailable { bytes: usize },
}

impl fmt::Display for ErasureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongShardCount { expected, actual } => {
                write!(f, "stripe has {actual} shards, its code has {expected}")
            }
            Self::InvalidShardLength { expected, actual } => {
                write!(f, "shard has {actual} bytes, the stripe needs {expected}")
            }
            Self::ShardIndexOutOfRange { index, shards } => {
                write!(f, "shard {index} is outside a stripe of {shards}")
            }
            Self::InsufficientShards { lost, tolerable } => {
                write!(
                    f,
                    "{lost} shards lost, the code rebuilds at most {tolerable}"
                )
            }
            Self::UnrecoverablePattern { lost } => {
                write!(
                    f,
                    "lost shards {lost:?} are not determined by the survivors"
                )
            }
            Self::CorruptedShard { shard } => {
                write!(f, "shard {shard} does not match its recorded digest")
            }
            Self::InsufficientHosts { hosts, needed } => {
                write!(
                    f,
                    "{hosts} hosts cannot hold a stripe needing {needed} fault domains"
                )
            }
            Self::InvalidGeometry {
                data_shards,
                parity_shards,
            } => write!(
                f,
                "no code with {data_shards} data and {parity_shards} parity shards over GF(2^8)"
            ),
            Self::ScratchUnavailable { bytes } => {
                write!(f, "could not reserve {bytes} bytes of decode scratch")
            }
        }
    }
}

impl std::error::Error for ErasureError {}

/// A set of shard indices of one stripe, below [`ShardMask::CAPACITY`].
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ShardMask(u32);

impl ShardMask {
    /// Indices a mask can hold: the bits of its word.
    pub const CAPACITY: usize = 32;

    pub const EMPTY: Self = Self(0);

    /// The set of `indices`, refusing one at or above [`ShardMask::CAPACITY`].
    pub fn from_indices(indices: impl IntoIterator<Item = usize>) -> Result<Self, ErasureError> {
        indices
            .into_iter()
            .try_fold(Self::EMPTY, |mask, index| mask.with(index))
    }

    /// This set with `index` added.
    pub fn with(self, index: usize) -> Result<Self, ErasureError> {
        Self::bit(index)
            .map(|bit| Self(self.0 | bit))
            .ok_or(ErasureError::ShardIndexOutOfRange {
                index,
                shards: Self::CAPACITY,
            })
    }

    fn bit(index: usize) -> Option<u32> {
        u32::try_from(index)
            .ok()
            .and_then(|shift| 1u32.checked_shl(shift))
    }

    #[must_use]
    pub fn contains(self, index: usize) -> bool {
        Self::bit(index).is_some_and(|bit| self.0 & bit != 0)
    }

    #[must_use]
    pub fn count(self) -> usize {
        self.iter().count()
    }

    #[must_use]
    pub fn is_empty(self) -> bool {
        self.0 == 0
    }

    #[must_use]
    pub fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// The indices in ascending order.
    pub fn iter(self) -> impl Iterator<Item = usize> {
        (0..Self::CAPACITY).filter(move |&index| self.contains(index))
    }
}

impl fmt::Debug for ShardMask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

/// Checks that `shards` is a stripe of `count` shards of one common length and returns it.
fn stripe_length(shards: &[&mut [u8]], count: usize) -> Result<usize, ErasureError> {
    if shards.len() != count {
        return Err(ErasureError::WrongShardCount {
            expected: count,
            actual: shards.len(),
        });
    }
    let length = shards.first().map_or(0, |shard| shard.len());
    match shards.iter().find(|shard| shard.len() != length) {
        Some(shard) => Err(ErasureError::InvalidShardLength {
            expected: length,
            actual: shard.len(),
        }),
        None => Ok(length),
    }
}

/// Refuses a mask naming a shard at or past `shards`.
fn check_mask(mask: ShardMask, shards: usize) -> Result<(), ErasureError> {
    match mask.iter().find(|&index| index >= shards) {
        Some(index) => Err(ErasureError::ShardIndexOutOfRange { index, shards }),
        None => Ok(()),
    }
}

/// Splits a stripe into the shards it rebuilds (`outputs`, in ascending index order) and the
/// shards it reads (`inputs`, ascending), so one pass can write the first from the second.
fn split_shards<'a>(
    shards: &'a mut [&mut [u8]],
    outputs: ShardMask,
    inputs: ShardMask,
) -> (Vec<&'a mut [u8]>, Vec<&'a [u8]>) {
    let mut written = Vec::with_capacity(outputs.count());
    let mut read = Vec::with_capacity(inputs.count());
    for (index, shard) in shards.iter_mut().enumerate() {
        if outputs.contains(index) {
            written.push(&mut **shard);
        } else if inputs.contains(index) {
            read.push(&**shard);
        }
    }
    (written, read)
}

/// An empty vector with room for `count` items, or the typed refusal when the allocator cannot
/// supply it; a request past `usize::MAX` bytes reports `usize::MAX`.
fn reserved<T>(count: usize) -> Result<Vec<T>, ErasureError> {
    let mut items = Vec::new();
    items
        .try_reserve_exact(count)
        .map_err(|_| ErasureError::ScratchUnavailable {
            bytes: count.saturating_mul(size_of::<T>()),
        })?;
    Ok(items)
}

/// A zeroed buffer of `bytes`, or the typed refusal when the allocator cannot supply it.
fn scratch(bytes: usize) -> Result<Vec<u8>, ErasureError> {
    let mut buffer = reserved(bytes)?;
    buffer.resize(bytes, 0);
    Ok(buffer)
}
