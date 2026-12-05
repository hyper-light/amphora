//! CRC-32C shard digests (Castagnoli, Bräuer and Herrmann, "Optimization of Cyclic Redundancy-Check
//! Codes with 24 and 32 Parity Bits", IEEE Trans. Commun. 41(6), 1993; the iSCSI CRC of RFC 3720
//! §12.1 and Appendix B.4). A CRC whose generator has more than one term detects every single-bit
//! error, and a degree-32 generator every burst of up to 32 bits, at any length. It finds damage,
//! not an adversary: authenticating a shard is the sealing layer's work.

use crate::{ErasureError, ShardMask};

/// The Castagnoli polynomial 0x1EDC6F41, bit-reversed for least-significant-bit-first processing.
pub const CASTAGNOLI: u32 = 0x82F6_3B78;

const TABLE: [u32; 256] = table();

/// One bit of the reflected division.
const fn step(crc: u32) -> u32 {
    if crc & 1 == 0 {
        crc.wrapping_shr(1)
    } else {
        crc.wrapping_shr(1) ^ CASTAGNOLI
    }
}

const fn table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut value = 0u32;
    let mut rest: &mut [u32] = &mut table;
    while let [slot, tail @ ..] = rest {
        *slot = step(step(step(step(step(step(step(step(value))))))));
        value = value.wrapping_add(1);
        rest = tail;
    }
    table
}

/// The CRC-32C of `bytes` (initial value and final XOR all ones, RFC 3720 §B.4).
#[must_use]
pub fn crc32c(bytes: &[u8]) -> u32 {
    let crc = bytes.iter().fold(u32::MAX, |crc, &byte| {
        let [low, ..] = crc.to_le_bytes();
        TABLE.get(usize::from(low ^ byte)).copied().unwrap_or(0) ^ crc.wrapping_shr(8)
    });
    !crc
}

/// The digest of every shard of a stripe, taken when it was written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardDigests {
    digests: Vec<u32>,
}

impl ShardDigests {
    #[must_use]
    pub fn of(shards: &[&[u8]]) -> Self {
        Self {
            digests: shards.iter().map(|shard| crc32c(shard)).collect(),
        }
    }

    /// Digests recorded earlier, one per shard in stripe order, as [`ShardDigests::as_slice`]
    /// gave them.
    #[must_use]
    pub fn from_digests(digests: Vec<u32>) -> Self {
        Self { digests }
    }

    /// One digest per shard, in stripe order: what a writer stores beside the stripe.
    #[must_use]
    pub fn as_slice(&self) -> &[u32] {
        &self.digests
    }

    /// The shards of the stripe these digests were taken of.
    #[must_use]
    pub fn len(&self) -> usize {
        self.digests.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.digests.is_empty()
    }

    /// Refuses `shard` when its bytes are not the ones recorded for index `index`.
    pub fn verify(&self, index: usize, shard: &[u8]) -> Result<(), ErasureError> {
        let recorded = self
            .digests
            .get(index)
            .ok_or(ErasureError::ShardIndexOutOfRange {
                index,
                shards: self.digests.len(),
            })?;
        if crc32c(shard) == *recorded {
            Ok(())
        } else {
            Err(ErasureError::CorruptedShard { shard: index })
        }
    }

    /// The shards among `shards` that no longer match their digests; a stripe of more shards than
    /// a [`ShardMask`] holds is refused at the first index it cannot name.
    pub fn corrupted(&self, shards: &[&[u8]]) -> Result<ShardMask, ErasureError> {
        if self.digests.len() > ShardMask::CAPACITY {
            return Err(ErasureError::ShardIndexOutOfRange {
                index: ShardMask::CAPACITY,
                shards: ShardMask::CAPACITY,
            });
        }
        if shards.len() != self.digests.len() {
            return Err(ErasureError::WrongShardCount {
                expected: self.digests.len(),
                actual: shards.len(),
            });
        }
        shards
            .iter()
            .enumerate()
            .try_fold(ShardMask::EMPTY, |mask, (index, shard)| {
                match self.verify(index, shard) {
                    Ok(()) => Ok(mask),
                    Err(ErasureError::CorruptedShard { .. }) => mask.with(index),
                    Err(other) => Err(other),
                }
            })
    }
}

impl From<Vec<u32>> for ShardDigests {
    fn from(digests: Vec<u32>) -> Self {
        Self::from_digests(digests)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // RFC 3720 Appendix B.4's CRC-32C examples, and the "123456789" check value of the
    // Castagnoli polynomial.
    #[test]
    fn crc32c_matches_rfc_3720_examples() {
        assert_eq!(crc32c(&[0u8; 32]), 0x8A91_36AA);
        assert_eq!(crc32c(&[0xFFu8; 32]), 0x62A8_AB43);
        let ascending: Vec<u8> = (0u8..32).collect();
        assert_eq!(crc32c(&ascending), 0x46DD_794E);
        let descending: Vec<u8> = (0u8..32).rev().collect();
        assert_eq!(crc32c(&descending), 0x113F_DB5C);
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn digests_find_exactly_the_changed_shard() {
        let shards: Vec<Vec<u8>> = (0..4u8).map(|i| vec![i; 40]).collect();
        let views: Vec<&[u8]> = shards.iter().map(Vec::as_slice).collect();
        let digests = ShardDigests::of(&views);
        let mut changed = shards.clone();
        changed[2][17] ^= 0x10;
        let changed_views: Vec<&[u8]> = changed.iter().map(Vec::as_slice).collect();
        assert_eq!(
            digests.corrupted(&changed_views).unwrap(),
            ShardMask::from_indices([2]).unwrap()
        );
        assert_eq!(
            digests.verify(2, &changed[2]),
            Err(ErasureError::CorruptedShard { shard: 2 })
        );
        assert_eq!(
            digests.corrupted(&changed_views[..3]),
            Err(ErasureError::WrongShardCount {
                expected: 4,
                actual: 3
            })
        );
    }

    // REV-P14-4A-ERASURE P4: a stripe of more shards than a ShardMask holds is refused whole, even
    // when every shard is sound, never judged up to the first index the mask cannot name.
    #[test]
    fn digests_of_more_shards_than_a_mask_holds_are_refused() {
        let shards: Vec<Vec<u8>> = (0..=ShardMask::CAPACITY)
            .map(|i| vec![u8::try_from(i).unwrap(); 8])
            .collect();
        let views: Vec<&[u8]> = shards.iter().map(Vec::as_slice).collect();
        let digests = ShardDigests::of(&views);
        assert_eq!(
            digests.corrupted(&views),
            Err(ErasureError::ShardIndexOutOfRange {
                index: 32,
                shards: 32
            })
        );
    }
}
