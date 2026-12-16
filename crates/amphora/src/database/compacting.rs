//! When the replicated owner compacts its raft log (replication.md, "Decision (lane constants): the
//! compaction's expansion learned where it runs"; CT.1). Ongaro's thesis §5.1.2 makes the log due
//! once it holds more than its last image times an expansion factor, which it leaves to the owner
//! (hyper-durable's [`Compaction`]). The owner learns the factor from what it measures where it
//! runs: the nanoseconds a byte of image takes to make, and those a byte of log takes to replay
//! (to apply, as a restart or a member behind does). The log is due once replaying it would cost
//! more than making a fresh image of the state it leads to: the break-even of ski rental (Karlin,
//! Manasse, McGeoch and Owicki, "Competitive Randomized Algorithms for Non-Uniform Problems",
//! SODA 1990: buying once the rent paid reaches the price is within twice the best in hindsight),
//! the log's bytes the rent and the image the price. So `expansion = image cost / replay cost`,
//! raised to the whole factor the rule takes: never due before the break-even.
//!
//! A pure core: the owner tells it the bytes and nanoseconds each image and each drive that applied
//! entries took, on its own clock, and asks it for the rule. Each cost is a decaying ratio of sums,
//! nanoseconds over bytes, each sum kept at seven eighths of itself before a sample is added: RFC
//! 6298 §2's smoothing gain of 1/8 (Jacobson, "Congestion Avoidance and Control", SIGCOMM 1988),
//! weighted by the bytes each sample measured, so the costs follow the host and its load as they
//! move. A sample that took no time on the clock is below its resolution and tells nothing.
//!
//! Before both costs are measured, the factor is one: with nothing measured, a byte of log costs a
//! byte of image, whose break-even is the log at its image's own size.
//!
//! That rule weighs the log against its image alone, and the log has bounds of its own, in entries
//! and in bytes, past which it refuses a write until a compaction frees it. [`Filling`] makes the
//! log due before that, once what comes while one compaction runs would no longer fit
//! (replication.md, "Decision (W47B)"). [`Index`] counts the memory that finds its entries.

use hyper_durable::Compaction;
use hyper_timing::ExchangeRtt;

use super::api::Refusal;

/// One cost: the nanoseconds and bytes measured, each decayed by the gain at every sample.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Cost {
    nanos: u64,
    bytes: u64,
}

impl Cost {
    fn add(&mut self, bytes: u64, nanos: u64) {
        if bytes == 0 || nanos == 0 {
            return;
        }
        // RFC 6298 §2's gain: the old sums keep seven eighths, a shift of three.
        let decay = |sum: u64| sum.saturating_sub(sum.checked_shr(3).unwrap_or(0));
        self.nanos = decay(self.nanos).saturating_add(nanos);
        self.bytes = decay(self.bytes).saturating_add(bytes);
    }
    fn measured(self) -> bool {
        self.nanos > 0 && self.bytes > 0
    }
}

/// What the owner measured of its images and its log's replay, and the compaction rule from them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Costs {
    image: Cost,
    replay: Cost,
}

impl Costs {
    /// An image of `bytes` took `nanos` to make.
    pub(super) fn imaged(&mut self, bytes: u64, nanos: u64) {
        self.image.add(bytes, nanos);
    }
    /// A drive applied `bytes` of entries in `nanos`.
    pub(super) fn replayed(&mut self, bytes: u64, nanos: u64) {
        self.replay.add(bytes, nanos);
    }
    /// The expansion factor in force: the image's cost a byte over the replay's, raised to a whole
    /// factor; one before both are measured.
    pub(super) fn expansion(&self) -> u64 {
        if !self.image.measured() || !self.replay.measured() {
            return 1;
        }
        // (image nanos / image bytes) / (replay nanos / replay bytes), in u128: no product of two
        // u64 overflows it.
        let over = u128::from(self.image.nanos).saturating_mul(u128::from(self.replay.bytes));
        let under = u128::from(self.image.bytes).saturating_mul(u128::from(self.replay.nanos));
        let ratio = over.div_ceil(under.max(1));
        u64::try_from(ratio).unwrap_or(u64::MAX).max(1)
    }
    /// The rule hyper-durable's `Replica::compaction_due` weighs the log by.
    pub(super) fn rule(&self) -> Compaction {
        Compaction {
            expansion: self.expansion(),
        }
    }
}

/// The bytes that find one entry of a log in memory, beside its cached bytes: hyper-log's slot of
/// it and hyper-durable's count of its length (`Replica::bytes_after`).
const INDEX_BYTES: u64 = (hyper_log::ENTRY_INDEX_BYTES + std::mem::size_of::<u32>()) as u64;

/// The entries a group's log may retain: what `memory` bytes find. Both rings that find them double
/// as they fill, so it is the largest power of two that fits.
pub(crate) fn retained_entries(memory: u64) -> Result<u64, Refusal> {
    memory
        .checked_div(INDEX_BYTES)
        .and_then(u64::checked_ilog2)
        .and_then(|doublings| 1u64.checked_shl(doublings))
        .ok_or_else(|| {
            Refusal::Unavailable(format!(
                "{memory} bytes find no entry of a replication log, which takes {INDEX_BYTES}"
            ))
        })
}

/// The memory that finds a log's entries: a ring that doubles as they fill it and keeps its length
/// as they go.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Index {
    slots: u64,
}

impl Index {
    /// The bytes it takes with `held` entries: the ring's, and those of the one twice as long it
    /// moves to once `coming` more no longer fit, as both are held while it moves.
    pub(super) fn bytes(&mut self, held: u64, coming: u64) -> u64 {
        let ring = |entries: u64| entries.checked_next_power_of_two().unwrap_or(entries);
        self.slots = self.slots.max(ring(held));
        let next = ring(held.saturating_add(coming));
        let moving = if next > self.slots { next } else { 0 };
        self.slots
            .saturating_add(moving)
            .saturating_mul(INDEX_BYTES)
    }
}

/// What a log holds of one of its bounds, and the most it may.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Held {
    pub(super) now: u64,
    pub(super) most: u64,
}

impl Held {
    /// Whether `more` would leave it no room.
    fn filled_by(self, more: u64) -> bool {
        self.most.saturating_sub(self.now) <= more
    }
}

/// How fast something comes to a log: an amount over the nanoseconds it came in, each sum decayed
/// as [`Cost`]'s are. A time in which nothing came counts, so the rate falls as a load ends.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Rate {
    amount: u64,
    nanos: u64,
}

impl Rate {
    fn add(&mut self, amount: u64, nanos: u64) {
        if nanos == 0 {
            return;
        }
        let decay = |sum: u64| sum.saturating_sub(sum.checked_shr(3).unwrap_or(0));
        self.amount = decay(self.amount).saturating_add(amount);
        self.nanos = decay(self.nanos).saturating_add(nanos);
    }
    /// What comes in `nanos` at this rate, raised to the whole.
    fn over(self, nanos: u64) -> u64 {
        let amount = u128::from(self.amount).saturating_mul(u128::from(nanos));
        u64::try_from(amount.div_ceil(u128::from(self.nanos).max(1))).unwrap_or(u64::MAX)
    }
}

/// When a log comes to be due for want of room: once what comes to it while one compaction runs
/// would no longer fit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Filling {
    entries: Rate,
    bytes: Rate,
    /// From a compaction coming due to its start being durable, as RFC 9002 §5.3 smooths a round
    /// trip.
    took: ExchangeRtt,
    /// The last flush of the database and the last write of the log: what a compaction waits for,
    /// and so what the first is taken to last.
    flush: u64,
    write: u64,
}

impl Filling {
    /// `entries` of `bytes` came to the log in `nanos`.
    pub(super) fn came(&mut self, entries: u64, bytes: u64, nanos: u64) {
        self.entries.add(entries, nanos);
        self.bytes.add(bytes, nanos);
    }
    /// The entries that come in `nanos`.
    pub(super) fn coming(&self, nanos: u64) -> u64 {
        self.entries.over(nanos)
    }
    /// A flush of the database took `nanos`.
    pub(super) fn flushed(&mut self, nanos: u64) {
        self.flush = nanos;
    }
    /// A write of the log took `nanos`.
    pub(super) fn wrote(&mut self, nanos: u64) {
        self.write = nanos;
    }
    /// A compaction took `nanos`, from coming due to its start being durable.
    pub(super) fn compacted(&mut self, nanos: u64) {
        self.took.on_sample(nanos);
    }
    /// Whether the log is due, by its `entries` or by its `bytes`: the time a compaction takes is
    /// bounded by its mean and four deviations (RFC 9002 §6.2.1).
    pub(super) fn due(&self, entries: Held, bytes: Held) -> bool {
        let took = self
            .took
            .tail_ns(0)
            .unwrap_or_else(|| self.flush.saturating_add(self.write));
        entries.filled_by(self.entries.over(took)) || bytes.filled_by(self.bytes.over(took))
    }
}

#[cfg(test)]
mod tests {
    use super::{Costs, Filling, Held, INDEX_BYTES, Index, retained_entries};

    /// T-CT.1.1: nothing measured, or only one of the two costs, or samples that took no time on
    /// the driven clock — passes when the factor is one throughout.
    #[test]
    fn compaction_the_factor_is_one_until_both_costs_are_measured() {
        let mut costs = Costs::default();
        assert_eq!(costs.expansion(), 1);
        costs.imaged(1 << 20, 0);
        costs.replayed(1 << 20, 0);
        assert_eq!(
            costs.expansion(),
            1,
            "a sample below the clock's resolution"
        );
        costs.imaged(1 << 20, 4_000_000);
        assert_eq!(costs.expansion(), 1, "the replay not yet measured");
        let mut costs = Costs::default();
        costs.replayed(1 << 20, 1_000_000);
        assert_eq!(costs.expansion(), 1, "the image not yet measured");
    }

    /// T-CT.1.2: images four times dearer a byte than replay, then a third as dear, then dearer
    /// again as the host slows its images — passes when the factor is four, then one (never due
    /// before the break-even), then follows the images' cost up.
    #[test]
    fn compaction_the_factor_is_the_image_cost_over_the_replay_cost() {
        let mut costs = Costs::default();
        // 1 MiB of image in 4 ms, 1 MiB of log replayed in 1 ms.
        costs.imaged(1 << 20, 4_000_000);
        costs.replayed(1 << 20, 1_000_000);
        assert_eq!(costs.expansion(), 4);
        assert_eq!(costs.rule().expansion, 4);
        let mut cheap = Costs::default();
        cheap.imaged(3 << 20, 1_000_000);
        cheap.replayed(1 << 20, 1_000_000);
        assert_eq!(
            cheap.expansion(),
            1,
            "a third rounds up to the whole factor"
        );
        // The images grow dearer: each sample moves the factor up, by RFC 6298's gain.
        let before = costs.expansion();
        for _ in 0..64 {
            costs.imaged(1 << 20, 16_000_000);
        }
        let after = costs.expansion();
        assert!(after > before, "{before} -> {after}");
        assert_eq!(after, 16, "the old samples decayed away");
    }

    /// T-CT.1.3: a large sample beside a small one — passes when each weighs by its bytes.
    #[test]
    fn compaction_samples_weigh_by_their_bytes() {
        let mut costs = Costs::default();
        costs.replayed(1 << 20, 1_000_000);
        // A tiny drive that took long (a step's other work) moves the cost little.
        costs.replayed(1, 1_000_000);
        costs.imaged(1 << 20, 8_000_000);
        let factor = costs.expansion();
        assert!((3..=8).contains(&factor), "{factor}");
    }

    /// CP-T1.8 (AC-T1.8.5; replication.md, "Decision (W47B)"). Do: a log of 1,000 entries and
    /// 1,000,000 bytes takes 10 entries of 100 bytes a millisecond, its last database flush 4 ms and
    /// its last write 1 ms; then compactions of 20 ms each. Expect: due with 50 entries of room left
    /// and not with 55, by what the flush and the write took; due with 200 and not with 210 once the
    /// compactions are timed; by its bytes alone as well; and, the load gone, not with 50 any more,
    /// but with none.
    #[test]
    fn w47b_a_log_is_due_before_what_comes_no_longer_fits() {
        let entries = |room: u64| Held {
            now: 1_000 - room,
            most: 1_000,
        };
        let bytes = |room: u64| Held {
            now: 1_000_000 - room,
            most: 1_000_000,
        };
        let mut filling = Filling::default();
        for _ in 0..64 {
            filling.came(10, 1_000, 1_000_000);
        }
        filling.flushed(4_000_000);
        filling.wrote(1_000_000);
        assert!(filling.due(entries(50), bytes(500_000)));
        assert!(!filling.due(entries(55), bytes(500_000)));
        for _ in 0..64 {
            filling.compacted(20_000_000);
        }
        assert!(filling.due(entries(200), bytes(500_000)));
        assert!(!filling.due(entries(210), bytes(500_000)));
        assert!(filling.due(entries(500), bytes(20_000)));
        assert!(!filling.due(entries(500), bytes(21_000)));
        for _ in 0..256 {
            filling.came(0, 0, 1_000_000);
        }
        assert!(!filling.due(entries(50), bytes(5_000)));
        assert!(filling.due(entries(0), bytes(5_000)));
    }

    /// CP-T1.8 (MB.1). Do: ask the entries that budgets find, and count a ring's bytes as entries
    /// come, go and come again. Expect: the largest power of two whose ring fits, none where one
    /// entry's does not; the ring's own bytes while what comes fits, both rings' as it moves, and
    /// its length kept once the entries went.
    #[test]
    fn w46a_an_index_is_counted_as_the_ring_it_is() {
        assert_eq!(retained_entries(1_024 * INDEX_BYTES).unwrap(), 1_024);
        assert_eq!(retained_entries(2_048 * INDEX_BYTES - 1).unwrap(), 1_024);
        assert_eq!(retained_entries(INDEX_BYTES).unwrap(), 1);
        assert!(retained_entries(INDEX_BYTES - 1).is_err());
        let mut index = Index::default();
        assert_eq!(index.bytes(1_000, 24), 1_024 * INDEX_BYTES);
        assert_eq!(index.bytes(1_000, 25), (1_024 + 2_048) * INDEX_BYTES);
        assert_eq!(index.bytes(1_025, 0), 2_048 * INDEX_BYTES);
        assert_eq!(index.bytes(10, 0), 2_048 * INDEX_BYTES);
    }
}
