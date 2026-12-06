//! The order degraded stripes are rebuilt in (DISTRIBUTED.md item 15.4): the stripe closest to
//! loss first.

use std::cmp::Ordering;

use amphora_erasure::LrcProfile;

use super::RepairError;

/// How urgent a stripe's repair is, most urgent first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RepairTier {
    /// Missing two or more shards, or one more failure from the edge of what the code is sure to
    /// rebuild: rebuilt at once, with no grace window, ahead of every other tier.
    Emergency,
    /// Missing one shard: rebuilt once the churn-dampening grace window confirms the loss.
    Degraded,
    /// At full redundancy but leaving a draining host: moved once nothing more urgent waits.
    Background,
}

/// A stripe's place in the repair queue. Ordered most urgent first: more missing shards, then a
/// smaller remaining fault margin (a larger `inv_fault_margin`), then the lower `stripe_id`, so a
/// sorted queue is the repair order and ties break the same way on every node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RepairPriority {
    pub missing_chunks: u8,
    /// The bitwise complement of the remaining fault margin: `u8::MAX` when the next single
    /// failure may lose data.
    pub inv_fault_margin: u8,
    pub stripe_id: u64,
}

impl RepairPriority {
    /// The priority of stripe `stripe_id` of `profile` with `missing` shards unavailable.
    ///
    /// A maximally recoverable LRC(k, l, r) has minimum distance `r + 2` (Huang et al., "Erasure
    /// Coding in Windows Azure Storage", USENIX ATC 2012, §2.2: LRC(12,2,2) "can tolerate
    /// arbitrary 3 failures"), so any `r + 1` losses are rebuildable and the margin left is
    /// `r + 1 - missing`, zero once past it.
    ///
    /// # Errors
    /// [`RepairError::Overflow`] for more missing shards than a `u8` counts.
    pub fn new(stripe_id: u64, profile: LrcProfile, missing: usize) -> Result<Self, RepairError> {
        let missing_chunks = u8::try_from(missing).map_err(|_| RepairError::Overflow {
            what: "missing shard count",
        })?;
        let margin = guaranteed_tolerance(profile)?.saturating_sub(missing_chunks);
        Ok(Self {
            missing_chunks,
            inv_fault_margin: !margin,
            stripe_id,
        })
    }

    /// How many more arbitrary shard losses the stripe is sure to survive.
    #[must_use]
    pub fn remaining_fault_margin(self) -> u8 {
        !self.inv_fault_margin
    }

    #[must_use]
    pub fn tier(self) -> RepairTier {
        if self.missing_chunks == 0 {
            RepairTier::Background
        } else if self.missing_chunks >= 2 || self.remaining_fault_margin() <= 1 {
            RepairTier::Emergency
        } else {
            RepairTier::Degraded
        }
    }
}

/// The arbitrary losses `profile` always rebuilds: its global parities plus one.
fn guaranteed_tolerance(profile: LrcProfile) -> Result<u8, RepairError> {
    profile
        .global_parities()
        .checked_add(1)
        .and_then(|tolerance| u8::try_from(tolerance).ok())
        .ok_or(RepairError::Overflow {
            what: "fault tolerance",
        })
}

impl Ord for RepairPriority {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .missing_chunks
            .cmp(&self.missing_chunks)
            .then(other.inv_fault_margin.cmp(&self.inv_fault_margin))
            .then(self.stripe_id.cmp(&other.stripe_id))
    }
}

impl PartialOrd for RepairPriority {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
