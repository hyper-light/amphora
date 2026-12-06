//! The background scrubber (DISTRIBUTED.md item 15.4, "continuous background scrubbing"): visits
//! every chunk of every tracked stripe in turn, at the Tier 2 rate, and checks it against the
//! CRC-32C recorded when it was written ([`amphora_erasure::ShardDigests`]). A CRC detects every
//! single-bit error and every burst up to its 32-bit width (Castagnoli, Bräuer and Herrmann,
//! "Optimization of Cyclic Redundancy-Check Codes with 24 and 32 Parity Bits", IEEE Trans.
//! Communications 41(6), 1993), so a flipped bit is always found. A damaged or vanished chunk is
//! quarantined, which queues its stripe for a rebuild with no grace window.

use super::coordinator::{HostState, RepairCoordinator};
use super::pacer::Pace;
use super::priority::RepairTier;
use super::{ChunkStore, RepairError, StoreError};

/// What one scrub step did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScrubStep {
    /// The chunk matched its digest.
    Verified { stripe_id: u64, shard: usize },
    /// The chunk was damaged or gone; it is quarantined and its stripe queued for a rebuild.
    Corrupt { stripe_id: u64, shard: usize },
    /// Not read: its host is not serving, or it is already quarantined.
    Skipped { stripe_id: u64, shard: usize },
    /// Every chunk has been visited; the next step starts the next cycle.
    CycleComplete,
    /// The pacer holds the next read until this monotonic instant.
    WakeAt(u64),
    /// The pacer's rate is zero until the next foreground observation.
    AwaitTelemetry,
    /// No stripe is tracked.
    Empty,
}

/// A cursor over (stripe, shard) and the one buffer its reads land in.
#[derive(Debug, Clone, Default)]
pub struct Scrubber {
    cursor: Option<(u64, usize)>,
    buffer: Vec<u8>,
    cycles: u64,
}

impl Scrubber {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Full passes over every chunk finished so far.
    #[must_use]
    pub fn cycles(&self) -> u64 {
        self.cycles
    }

    /// Checks the next chunk if the pacer admits its bytes at `now_ns`. The read buffer grows to
    /// the largest shard visited, which [`RepairCoordinator::track_stripe`] bounds.
    ///
    /// # Errors
    /// [`RepairError::ClockRegressed`] from the pacer; [`RepairError::Codec`] or
    /// [`RepairError::UnknownStripe`] from the coordinator.
    pub fn step(
        &mut self,
        now_ns: u64,
        coordinator: &mut RepairCoordinator,
        store: &mut impl ChunkStore,
    ) -> Result<ScrubStep, RepairError> {
        let Some(chunk) = coordinator.chunk_after(self.cursor) else {
            if self.cursor.take().is_none() {
                return Ok(ScrubStep::Empty);
            }
            self.cycles = self.cycles.saturating_add(1);
            return Ok(ScrubStep::CycleComplete);
        };
        let at = (chunk.stripe_id, chunk.shard);
        let serving = matches!(chunk.host_state, HostState::Live | HostState::Draining);
        if !serving || chunk.quarantined {
            self.cursor = Some(at);
            return Ok(ScrubStep::Skipped {
                stripe_id: chunk.stripe_id,
                shard: chunk.shard,
            });
        }
        let bytes = u64::try_from(chunk.shard_len).map_err(|_| RepairError::Overflow {
            what: "shard length",
        })?;
        match coordinator
            .pacer_mut()
            .admit(now_ns, RepairTier::Background, bytes)?
        {
            Pace::Go => {}
            Pace::WakeAt(at) => return Ok(ScrubStep::WakeAt(at)),
            Pace::AwaitTelemetry => return Ok(ScrubStep::AwaitTelemetry),
        }
        self.buffer.resize(chunk.shard_len, 0);
        let sound = match store.read(chunk.host, chunk.stripe_id, chunk.shard, &mut self.buffer) {
            Ok(()) => coordinator.verify_chunk(chunk.stripe_id, chunk.shard, &self.buffer)?,
            Err(StoreError::Missing { .. } | StoreError::LengthMismatch { .. }) => false,
            Err(StoreError::Unreachable { .. }) => {
                self.cursor = Some(at);
                return Ok(ScrubStep::Skipped {
                    stripe_id: chunk.stripe_id,
                    shard: chunk.shard,
                });
            }
        };
        self.cursor = Some(at);
        if sound {
            return Ok(ScrubStep::Verified {
                stripe_id: chunk.stripe_id,
                shard: chunk.shard,
            });
        }
        coordinator.quarantine(chunk.stripe_id, chunk.shard)?;
        Ok(ScrubStep::Corrupt {
            stripe_id: chunk.stripe_id,
            shard: chunk.shard,
        })
    }
}
