//! The schema lease and the two-version fence (docs/design/DISTRIBUTED.md, item 14.6; Rae,
//! Rollins, Shute, Sodhi and Vingralek, "Online, Asynchronous Schema Change in F1", PVLDB 6(11),
//! 2013, §2.3 and §3; Corbett et al., "Spanner", OSDI 2012, §3 for the bounded-clock interval).
//!
//! Every clock here returns an interval `[earliest, latest]` that holds true time `t`.
//!
//! - A node executes against version `v` only while its own `latest < lease_expiry_hlc`
//!   ([`SchemaLease::assert_valid`]), at statement begin and again at commit. Since
//!   `t <= latest`, a node uses a lease only while `t < lease_expiry_hlc`.
//! - Leases on version `v` are granted only while `v` is current, so the largest expiry ever
//!   granted on `v` is fixed the moment `v + 1` commits; the store raises the next descriptor's
//!   `prior_lease_horizon_hlc` to it and never lowers it, so it bounds every earlier version's
//!   leases (under skewed clocks, `v`'s can outlast all of `v + 1`'s).
//! - The coordinator commits `v + 2` only once its own `earliest > prior_lease_horizon_hlc` of
//!   `v + 1` (at least the horizon of `v`). Since `earliest <= t`, by then `t` is past every lease
//!   on `v`.
//!
//! So when `v + 2` commits no node can still use `v`: the versions in use are always one current
//! version and the one before it, adjacent states of one element. The argument uses only each
//! node's own interval, so it holds for any number of nodes, partitioned or dead, and the
//! coordinator never asks any of them.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering, fence};

use serde::{Deserialize, Serialize};

use super::backfill::StorageFence;
use crate::replication::bounded_clock::{
    BoundedClock, LocalHlcClock, ShmBoundedClock, SimulatedBoundedClock, TimeInterval,
};

/// Where one schema element (a column, index or constraint) stands. At most two adjacent states
/// are in use across the cluster at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum SchemaElementState {
    /// No node knows the element.
    Absent = 0,
    /// Writes remove the element's entries for the rows they delete or change; nothing adds one.
    DeleteOnly = 1,
    /// Writes maintain the element in full; readers can't see it while backfill fills old rows.
    WriteOnly = 2,
    /// Readers and the planner see the element.
    Public = 3,
}

/// What a schema element is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SchemaElementKind {
    Column,
    Index,
    UniqueIndex,
    CheckConstraint,
}

/// Which way an element moves through the states.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SchemaDirection {
    /// `Absent -> DeleteOnly -> WriteOnly -> Public`.
    Adding,
    /// `Public -> WriteOnly -> DeleteOnly -> Absent`.
    Dropping,
}

impl SchemaElementState {
    /// The state one step along `direction`, or `None` at its end.
    #[must_use]
    pub const fn step(self, direction: SchemaDirection) -> Option<Self> {
        match (self, direction) {
            (Self::Absent, SchemaDirection::Adding) => Some(Self::DeleteOnly),
            (Self::DeleteOnly, SchemaDirection::Adding) => Some(Self::WriteOnly),
            (Self::WriteOnly, SchemaDirection::Adding) => Some(Self::Public),
            (Self::Public, SchemaDirection::Dropping) => Some(Self::WriteOnly),
            (Self::WriteOnly, SchemaDirection::Dropping) => Some(Self::DeleteOnly),
            (Self::DeleteOnly, SchemaDirection::Dropping) => Some(Self::Absent),
            (Self::Public, SchemaDirection::Adding) | (Self::Absent, SchemaDirection::Dropping) => {
                None
            }
        }
    }

    /// Whether `self` and `other` are equal or one step apart: the only pairs that may coexist.
    #[must_use]
    pub const fn adjacent(self, other: Self) -> bool {
        (self as u8).abs_diff(other as u8) <= 1
    }
}

/// Why a schema operation was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SchemaRefusal {
    /// The node's clock may be at or past the lease's expiry: it must not execute.
    #[error("table {table_id}'s schema lease on version {version} expired")]
    LeaseExpired { table_id: u64, version: u64 },
    /// The clock can't bound time, so no lease can be shown valid and no wait shown over.
    #[error("the bounded clock is disrupted")]
    ClockDisrupted,
    /// The node holds no lease on the table.
    #[error("no schema lease is held on table {table_id}")]
    NoLease { table_id: u64 },
    /// `u64::MAX` marks a free slot in a lease table and names no table.
    #[error("table id {table_id} is reserved")]
    ReservedTableId { table_id: u64 },
    /// Every slot of the lease table holds another table.
    #[error("the lease table's {capacity} slots are all taken")]
    LeaseTableFull { capacity: usize },
    /// The table's lease was being rewritten through a read and its retry.
    #[error("table {table_id}'s lease is being rewritten")]
    LeaseContended { table_id: u64 },
    #[error("table {table_id} is unknown")]
    UnknownTable { table_id: u64 },
    #[error("the schema store holds {capacity} tables and all are taken")]
    TableCapacity { capacity: usize },
    #[error("element {element_id} of table {table_id} is unknown")]
    UnknownElement { table_id: u64, element_id: u64 },
    #[error("table {table_id} holds its {capacity} elements")]
    ElementCapacity { table_id: u64, capacity: usize },
    /// Another coordinator moved the table first.
    #[error("table {table_id} is at version {found}, not {expected}")]
    VersionConflict {
        table_id: u64,
        expected: u64,
        found: u64,
    },
    /// Statement schema version and target schema version exceed F1's two-version window (`|v_a - v_b| > 1`).
    #[error(
        "table {table_id} schema version {expected} is outside the two-version window of {current}"
    )]
    TwoVersionWindowViolated {
        table_id: u64,
        expected: u64,
        current: u64,
    },
    /// Another coordinator saved the backfill cursor first.
    #[error("element {element_id} of table {table_id}'s backfill cursor moved")]
    CursorConflict { table_id: u64, element_id: u64 },
    #[error("{from:?} -> {to:?} is not a legal step")]
    IllegalTransition {
        from: SchemaElementState,
        to: SchemaElementState,
    },
    /// At most one schema change per element is in flight.
    #[error("element {element_id} of table {table_id} already has a schema change in flight")]
    TransitionInFlight { table_id: u64, element_id: u64 },
    #[error("element {element_id} of table {table_id} has no schema change in flight")]
    NoJob { table_id: u64, element_id: u64 },
    /// A step of job `job_id` arrived after job `current` replaced it: a delayed coordinator's
    /// write is fenced off.
    #[error("schema job {job_id} is fenced off by job {current}")]
    JobFenced { job_id: u64, current: u64 },
    /// A write to the element's storage carried a fence below one the storage already took: a
    /// delayed write of an earlier job, or of an earlier phase of the same job.
    #[error("storage write at {fence:?} is fenced off by {current:?}")]
    StorageFenced {
        fence: StorageFence,
        current: StorageFence,
    },
    /// A backfill cursor exists only while the element is `WriteOnly`.
    #[error("element {element_id} of table {table_id} is {state:?}, not WriteOnly")]
    NotWriteOnly {
        table_id: u64,
        element_id: u64,
        state: SchemaElementState,
    },
    /// A drop named the element as another kind than the table lists it as.
    #[error("element {element_id} of table {table_id} is a {listed:?}, not a {requested:?}")]
    ElementKindMismatch {
        table_id: u64,
        element_id: u64,
        listed: SchemaElementKind,
        requested: SchemaElementKind,
    },
    /// A row breaks the unique index or check constraint being added.
    #[error("row {primary_key} breaks element {element_id} of table {table_id}")]
    ConstraintViolation {
        table_id: u64,
        element_id: u64,
        primary_key: u64,
    },
    /// A scan said rows remain but returned none, so the cursor can't move.
    #[error("the backfill scan made no progress")]
    BackfillStalled,
    #[error("the schema store is unavailable")]
    StoreUnavailable,
    #[error("a timestamp or version overflowed")]
    Overflow,
}

/// A node's lease on one version of a table's schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaLease {
    pub table_id: u64,
    pub version: u64,
    pub lease_expiry_hlc: u64,
}

impl SchemaLease {
    /// Refuses once `now_latest_hlc`, the node's `latest` bound, reaches the expiry: the early
    /// side of the fence, so the node stops before true time can.
    #[inline]
    pub fn assert_valid(&self, now_latest_hlc: u64) -> Result<(), SchemaRefusal> {
        if now_latest_hlc >= self.lease_expiry_hlc {
            return Err(SchemaRefusal::LeaseExpired {
                table_id: self.table_id,
                version: self.version,
            });
        }
        Ok(())
    }

    /// [`SchemaLease::assert_valid`] on `clock`'s reading, refusing on a disrupted clock.
    #[inline]
    pub fn assert_valid_with_clock<C: LeaseClock + ?Sized>(
        &self,
        clock: &C,
    ) -> Result<(), SchemaRefusal> {
        self.assert_valid(clock.reading()?.latest_ns)
    }

    /// Returns `true` iff `v_a` and `v_b` lie within F1's two-version window (`|v_a - v_b| <= 1`).
    #[inline]
    #[must_use]
    pub const fn within_two_version_window(v_a: u64, v_b: u64) -> bool {
        v_a.abs_diff(v_b) <= 1
    }

    /// Validates that this lease is unexpired at `now_latest_hlc`, that `expected_version` lies
    /// within F1's two-version window of `current_version`, and that the statement executes on one
    /// exact schema version (`self.version == expected_version == current_version`).
    #[inline]
    pub fn validate_for_statement(
        &self,
        expected_version: u64,
        current_version: u64,
        now_latest_hlc: u64,
    ) -> Result<(), SchemaRefusal> {
        self.assert_valid(now_latest_hlc)?;
        if !Self::within_two_version_window(expected_version, current_version)
            || !Self::within_two_version_window(self.version, current_version)
        {
            return Err(SchemaRefusal::TwoVersionWindowViolated {
                table_id: self.table_id,
                expected: expected_version,
                current: current_version,
            });
        }
        if self.version != expected_version || expected_version != current_version {
            return Err(SchemaRefusal::VersionConflict {
                table_id: self.table_id,
                expected: expected_version,
                found: current_version,
            });
        }
        Ok(())
    }
}

/// A bounded clock that also says when its interval can't be trusted. A disrupted
/// [`ShmBoundedClock`] holds `latest` at its monotonic floor, which would keep an expired lease
/// looking valid, so every lease check and coordinator wait reads time through this.
pub trait LeaseClock: BoundedClock {
    fn reading(&self) -> Result<TimeInterval, SchemaRefusal>;
}

impl LeaseClock for ShmBoundedClock {
    #[inline]
    fn reading(&self) -> Result<TimeInterval, SchemaRefusal> {
        self.now_bounds_checked()
            .ok_or(SchemaRefusal::ClockDisrupted)
    }
}

impl LeaseClock for SimulatedBoundedClock {
    #[inline]
    fn reading(&self) -> Result<TimeInterval, SchemaRefusal> {
        self.now_bounds_checked()
            .ok_or(SchemaRefusal::ClockDisrupted)
    }
}

impl LeaseClock for LocalHlcClock {
    #[inline]
    fn reading(&self) -> Result<TimeInterval, SchemaRefusal> {
        Ok(self.now_bounds())
    }
}

/// Marks a free slot, so it names no table: every lookup of it is refused.
const FREE_SLOT: u64 = u64::MAX;

/// Reads of a slot before refusing with [`SchemaRefusal::LeaseContended`] rather than waiting on
/// a stalled writer: one per byte of the slot, the derivation of the shm clock cell's seqlock
/// spin budget (`SEQLOCK_SPIN_BUDGET`, `crates/engine/storage/versioned/shm_clock.rs:29`).
const READ_ATTEMPTS: usize = std::mem::size_of::<LeaseSlot>();

struct LeaseSlot {
    table_id: AtomicU64,
    /// Seqlock word: odd while the lease is rewritten, zero until the first lease is written.
    seq: AtomicU64,
    version: AtomicU64,
    expiry: AtomicU64,
}

impl LeaseSlot {
    const fn free() -> Self {
        Self {
            table_id: AtomicU64::new(FREE_SLOT),
            seq: AtomicU64::new(0),
            version: AtomicU64::new(0),
            expiry: AtomicU64::new(0),
        }
    }
}

/// What [`SchemaLeaseCache::install`] did with a lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseInstall {
    /// The lease replaced an older one, or was the first.
    Installed,
    /// A newer lease (higher version, or the same version expiring later) was already held; a
    /// grant delivered late never moves a node back.
    KeptNewer { held: SchemaLease },
}

/// A node's leases, one per table, in a fixed table allocated once: reads take no lock and make
/// no allocation or syscall (a seqlock per slot, Boehm, "Can seqlocks get along with programming
/// language memory models?", MSPC 2012), and slots are never freed, so a probe stops at the first
/// free slot.
pub struct SchemaLeaseCache {
    slots: Box<[LeaseSlot]>,
}

impl SchemaLeaseCache {
    /// A table of `capacity` slots: the number of tables the node serves.
    #[must_use]
    pub fn new(capacity: NonZeroUsize) -> Self {
        Self {
            slots: (0..capacity.get()).map(|_| LeaseSlot::free()).collect(),
        }
    }

    /// The table's slot, claiming a free one when `claim`. `FREE_SLOT` is refused: it would
    /// match a free slot a concurrent install may be claiming for another table.
    fn slot(&self, table_id: u64, claim: bool) -> Result<Option<&LeaseSlot>, SchemaRefusal> {
        if table_id == FREE_SLOT {
            return Err(SchemaRefusal::ReservedTableId { table_id });
        }
        let len = self.slots.len();
        let len_u64 = u64::try_from(len).map_err(|_| SchemaRefusal::Overflow)?;
        let home = table_id
            .checked_rem(len_u64)
            .and_then(|h| usize::try_from(h).ok())
            .ok_or(SchemaRefusal::Overflow)?;
        for probe in 0..len {
            let at = home
                .checked_add(probe)
                .and_then(|i| i.checked_rem(len))
                .ok_or(SchemaRefusal::Overflow)?;
            let Some(slot) = self.slots.get(at) else {
                return Err(SchemaRefusal::Overflow);
            };
            let held = slot.table_id.load(Ordering::Acquire);
            if held == table_id {
                return Ok(Some(slot));
            }
            if held != FREE_SLOT {
                continue;
            }
            if !claim {
                return Ok(None);
            }
            match slot.table_id.compare_exchange(
                FREE_SLOT,
                table_id,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(Some(slot)),
                Err(raced) if raced == table_id => return Ok(Some(slot)),
                Err(_) => {}
            }
        }
        if claim {
            return Err(SchemaRefusal::LeaseTableFull { capacity: len });
        }
        Ok(None)
    }

    /// The lease held on `table_id`.
    #[inline]
    pub fn lease(&self, table_id: u64) -> Result<SchemaLease, SchemaRefusal> {
        let Some(slot) = self.slot(table_id, false)? else {
            return Err(SchemaRefusal::NoLease { table_id });
        };
        for _ in 0..READ_ATTEMPTS {
            let before = slot.seq.load(Ordering::Acquire);
            if before == 0 {
                return Err(SchemaRefusal::NoLease { table_id });
            }
            if before & 1 == 0 {
                let version = slot.version.load(Ordering::Relaxed);
                let lease_expiry_hlc = slot.expiry.load(Ordering::Relaxed);
                fence(Ordering::Acquire);
                if slot.seq.load(Ordering::Relaxed) == before {
                    return Ok(SchemaLease {
                        table_id,
                        version,
                        lease_expiry_hlc,
                    });
                }
            }
            std::hint::spin_loop();
        }
        Err(SchemaRefusal::LeaseContended { table_id })
    }

    /// The lease on `table_id` if it is valid on `clock` now: the per-statement check.
    #[inline]
    pub fn check<C: LeaseClock + ?Sized>(
        &self,
        table_id: u64,
        clock: &C,
    ) -> Result<SchemaLease, SchemaRefusal> {
        let lease = self.lease(table_id)?;
        lease.assert_valid_with_clock(clock)?;
        Ok(lease)
    }

    /// Installs a granted lease unless a newer one is held.
    pub fn install(&self, lease: SchemaLease) -> Result<LeaseInstall, SchemaRefusal> {
        let Some(slot) = self.slot(lease.table_id, true)? else {
            return Err(SchemaRefusal::LeaseTableFull {
                capacity: self.slots.len(),
            });
        };
        let before = slot.seq.load(Ordering::Acquire);
        if before & 1 == 1 {
            return Err(SchemaRefusal::LeaseContended {
                table_id: lease.table_id,
            });
        }
        if before != 0 {
            let held = SchemaLease {
                table_id: lease.table_id,
                version: slot.version.load(Ordering::Relaxed),
                lease_expiry_hlc: slot.expiry.load(Ordering::Relaxed),
            };
            fence(Ordering::Acquire);
            let newer =
                (held.version, held.lease_expiry_hlc) >= (lease.version, lease.lease_expiry_hlc);
            if newer && slot.seq.load(Ordering::Relaxed) == before {
                return Ok(LeaseInstall::KeptNewer { held });
            }
        }
        if slot
            .seq
            .compare_exchange(before, before | 1, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return Err(SchemaRefusal::LeaseContended {
                table_id: lease.table_id,
            });
        }
        fence(Ordering::Release);
        slot.version.store(lease.version, Ordering::Relaxed);
        slot.expiry.store(lease.lease_expiry_hlc, Ordering::Relaxed);
        // Zero marks a slot never written, so a wrapping sequence skips it.
        slot.seq
            .store(before.wrapping_add(2).max(2), Ordering::Release);
        Ok(LeaseInstall::Installed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cache(slots: usize) -> SchemaLeaseCache {
        SchemaLeaseCache::new(NonZeroUsize::new(slots).unwrap())
    }

    /// The lease fence: a lease is valid strictly before its expiry and refused at it.
    #[test]
    fn a_lease_is_refused_from_the_instant_latest_reaches_its_expiry() {
        let lease = SchemaLease {
            table_id: 7,
            version: 3,
            lease_expiry_hlc: 1_000,
        };
        assert_eq!(lease.assert_valid(999), Ok(()));
        assert_eq!(
            lease.assert_valid(1_000),
            Err(SchemaRefusal::LeaseExpired {
                table_id: 7,
                version: 3
            })
        );
    }

    /// A disrupted clock fails every lease check closed, whatever its frozen `latest` says.
    #[test]
    fn a_disrupted_clock_refuses_a_lease_its_frozen_floor_would_pass() {
        let clock = SimulatedBoundedClock::new(1_000, 10, 1_000_000).unwrap();
        let lease = SchemaLease {
            table_id: 1,
            version: 1,
            lease_expiry_hlc: 1_000_000,
        };
        assert_eq!(lease.assert_valid_with_clock(&clock), Ok(()));
        clock.set_disrupted(true);
        assert_eq!(
            lease.assert_valid_with_clock(&clock),
            Err(SchemaRefusal::ClockDisrupted)
        );
        clock.set_disrupted(false);
        clock.advance_ns(100);
        assert_eq!(lease.assert_valid_with_clock(&clock), Ok(()));
    }

    /// Repro 1A of REV-P14-6-F1-SCHEMA-R3 P1: issuing a commit timestamp inside the lease leaves
    /// the next statement's lease check valid.
    #[test]
    fn a_commit_timestamp_issued_inside_the_lease_leaves_the_next_check_valid() {
        let clock = SimulatedBoundedClock::new(1_000, 10, 1_000_000).unwrap();
        let leases = cache(1);
        let lease = SchemaLease {
            table_id: 1,
            version: 1,
            lease_expiry_hlc: 1_000_000,
        };
        assert_eq!(leases.install(lease), Ok(LeaseInstall::Installed));
        assert_eq!(leases.check(1, &clock), Ok(lease));
        assert_eq!(clock.next_monotonic_ts(), 1_006);
        assert_eq!(leases.check(1, &clock), Ok(lease));
    }

    /// A slot's sequence wrapping past `u64::MAX` keeps the lease just written: zero marks a slot
    /// never written.
    #[test]
    fn a_lease_written_as_the_slot_sequence_wraps_is_still_held() {
        let leases = cache(1);
        let first = SchemaLease {
            table_id: 2,
            version: 1,
            lease_expiry_hlc: 10,
        };
        assert_eq!(leases.install(first), Ok(LeaseInstall::Installed));
        leases.slots[0].seq.store(u64::MAX - 1, Ordering::Relaxed);
        let renewed = SchemaLease {
            lease_expiry_hlc: 20,
            ..first
        };
        assert_eq!(leases.install(renewed), Ok(LeaseInstall::Installed));
        assert_eq!(leases.lease(2), Ok(renewed));
    }

    /// A late grant never moves a node back to an older version or a shorter lease.
    #[test]
    fn a_late_older_grant_keeps_the_newer_lease() {
        let leases = cache(2);
        let newer = SchemaLease {
            table_id: 4,
            version: 5,
            lease_expiry_hlc: 50,
        };
        let older = SchemaLease {
            version: 4,
            lease_expiry_hlc: 90,
            ..newer
        };
        assert_eq!(leases.install(newer), Ok(LeaseInstall::Installed));
        assert_eq!(
            leases.install(older),
            Ok(LeaseInstall::KeptNewer { held: newer })
        );
        assert_eq!(leases.lease(4), Ok(newer));
        let renewed = SchemaLease {
            lease_expiry_hlc: 80,
            ..newer
        };
        assert_eq!(leases.install(renewed), Ok(LeaseInstall::Installed));
        assert_eq!(leases.lease(4), Ok(renewed));
    }

    /// The table is bounded: a table past its slots is refused, a known one never is.
    #[test]
    fn a_full_lease_table_refuses_a_new_table_but_serves_its_own() {
        let leases = cache(2);
        for table_id in [10, 11] {
            let lease = SchemaLease {
                table_id,
                version: 1,
                lease_expiry_hlc: 9,
            };
            assert_eq!(leases.install(lease), Ok(LeaseInstall::Installed));
        }
        let third = SchemaLease {
            table_id: 12,
            version: 1,
            lease_expiry_hlc: 9,
        };
        assert_eq!(
            leases.install(third),
            Err(SchemaRefusal::LeaseTableFull { capacity: 2 })
        );
        assert_eq!(
            leases.lease(12),
            Err(SchemaRefusal::NoLease { table_id: 12 })
        );
        assert_eq!(leases.lease(11).map(|l| l.version), Ok(1));
        assert_eq!(
            leases.install(SchemaLease {
                table_id: FREE_SLOT,
                ..third
            }),
            Err(SchemaRefusal::ReservedTableId {
                table_id: FREE_SLOT
            })
        );
    }

    /// The free-slot marker names no table: looking it up or checking it is refused as reserved,
    /// also while installs claim the very slots its probe walks (REV-P14-6-F1-SCHEMA-R2 P2).
    #[test]
    fn the_free_slot_marker_is_refused_as_a_table_while_slots_are_claimed() {
        let clock = LocalHlcClock::new(1);
        let reserved = Err(SchemaRefusal::ReservedTableId {
            table_id: FREE_SLOT,
        });
        let caches: Vec<SchemaLeaseCache> = (0..20_000).map(|_| cache(1)).collect();
        assert_eq!(caches[0].lease(FREE_SLOT), reserved);
        assert_eq!(caches[0].check(FREE_SLOT, &clock), reserved);
        let lease = SchemaLease {
            table_id: 0,
            version: 1,
            lease_expiry_hlc: u64::MAX - 1,
        };
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for leases in &caches {
                    assert_eq!(leases.install(lease), Ok(LeaseInstall::Installed));
                }
            });
            for leases in &caches {
                assert_eq!(leases.lease(FREE_SLOT), reserved);
                assert_eq!(leases.check(FREE_SLOT, &clock), reserved);
            }
        });
        for leases in &caches {
            assert_eq!(leases.lease(0), Ok(lease));
            assert_eq!(leases.lease(FREE_SLOT), reserved);
        }
    }

    /// Readers racing a renewer on real threads never see a torn lease: every read is a pair
    /// the renewer wrote (`expiry == 2 * version`), or a typed contention refusal.
    #[test]
    fn concurrent_readers_never_see_a_torn_lease() {
        let leases = cache(1);
        let renewals = 200_000u64;
        let lease = |version: u64| SchemaLease {
            table_id: 3,
            version,
            lease_expiry_hlc: version * 2,
        };
        leases.install(lease(1)).unwrap();
        let (reads, contended) = std::thread::scope(|scope| {
            let readers: Vec<_> = (0..3)
                .map(|_| {
                    scope.spawn(|| {
                        let (mut reads, mut contended) = (0u64, 0u64);
                        loop {
                            match leases.lease(3) {
                                Ok(l) => {
                                    assert_eq!(l.lease_expiry_hlc, l.version * 2, "torn read");
                                    reads += 1;
                                    if l.version == renewals {
                                        return (reads, contended);
                                    }
                                }
                                Err(SchemaRefusal::LeaseContended { table_id: 3 }) => {
                                    contended += 1;
                                }
                                Err(other) => panic!("{other:?}"),
                            }
                        }
                    })
                })
                .collect();
            for version in 2..=renewals {
                assert_eq!(leases.install(lease(version)), Ok(LeaseInstall::Installed));
            }
            readers
                .into_iter()
                .map(|r| r.join().unwrap())
                .fold((0, 0), |(a, b), (r, c)| (a + r, b + c))
        });
        assert!(reads >= 3, "{reads} reads, {contended} contended");
    }

    /// Installers racing on one slot never report a torn held lease: every `KeptNewer` holds a
    /// pair one installer wrote (`expiry == 2 * version`).
    #[test]
    fn concurrent_installers_never_report_a_torn_held_lease() {
        let leases = cache(1);
        let lease = |version: u64| SchemaLease {
            table_id: 3,
            version,
            lease_expiry_hlc: version * 2,
        };
        leases.install(lease(1)).unwrap();
        let (upward, stale, per_writer) = (2u64, 2u64, 100_000u64);
        let kept = std::thread::scope(|scope| {
            let writers: Vec<_> = (0..upward + stale)
                .map(|writer| {
                    let leases = &leases;
                    scope.spawn(move || {
                        let mut kept = 0u64;
                        for i in 0..per_writer {
                            let version = if writer < upward {
                                2 + i * upward + writer
                            } else {
                                1
                            };
                            match leases.install(lease(version)) {
                                Ok(LeaseInstall::KeptNewer { held }) => {
                                    assert_eq!(held.lease_expiry_hlc, held.version * 2, "torn");
                                    kept += 1;
                                }
                                Ok(LeaseInstall::Installed)
                                | Err(SchemaRefusal::LeaseContended { table_id: 3 }) => {}
                                Err(other) => panic!("{other:?}"),
                            }
                        }
                        kept
                    })
                })
                .collect();
            writers.into_iter().map(|w| w.join().unwrap()).sum::<u64>()
        });
        assert!(kept > 0, "no install raced a newer lease");
    }

    /// A reading whose own observation found the clock disrupted is refused even when another
    /// reader recovers the clock before the reading returns: every reading accepted bounds true
    /// time as it stood when the reading began (`latest >= truth`).
    #[test]
    fn a_disrupted_observation_is_refused_even_when_another_reader_recovers_the_clock() {
        use amphora_engine::storage::versioned::shm_clock::{ShmClockCell, ShmClockStatus};
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        const STEP: u64 = 1 << 32;
        const LEASE: u64 = 1 << 40;
        let start = 1u64 << 34;
        let cell = Arc::new(ShmClockCell::new_local(
            start - 1,
            start,
            start + LEASE,
            ShmClockStatus::Synchronized,
        ));
        let clock = ShmBoundedClock::from_cell(Arc::clone(&cell));
        let truth = AtomicU64::new(start);
        let reads = AtomicU64::new(0);
        let done = AtomicBool::new(false);
        let (passed, refused) = std::thread::scope(|scope| {
            let reader = scope.spawn(|| {
                let (mut passed, mut refused) = (0u64, 0u64);
                while !done.load(Ordering::Acquire) {
                    let at_start = truth.load(Ordering::SeqCst);
                    match clock.reading() {
                        Ok(bounds) => {
                            assert!(
                                bounds.latest_ns >= at_start,
                                "latest {} accepted at true time {at_start}",
                                bounds.latest_ns
                            );
                            passed += 1;
                        }
                        Err(SchemaRefusal::ClockDisrupted) => refused += 1,
                        Err(other) => panic!("{other:?}"),
                    }
                    reads.fetch_add(1, Ordering::AcqRel);
                }
                (passed, refused)
            });
            let mut latest = start;
            for _ in 0..20_000u64 {
                cell.publish(
                    latest - 1,
                    latest,
                    latest + LEASE,
                    ShmClockStatus::Disrupted,
                )
                .unwrap();
                truth.store(latest + STEP / 2, Ordering::SeqCst);
                let seen = reads.load(Ordering::Acquire);
                while reads.load(Ordering::Acquire) < seen + 2 && !reader.is_finished() {
                    std::hint::spin_loop();
                }
                latest += STEP;
                cell.publish(
                    latest - 1,
                    latest,
                    latest + LEASE,
                    ShmClockStatus::Synchronized,
                )
                .unwrap();
                let _ = clock.now_bounds();
            }
            done.store(true, Ordering::Release);
            reader.join().unwrap()
        });
        assert!(
            passed > 0 && refused > 0,
            "{passed} passed, {refused} refused"
        );
    }

    #[test]
    fn states_step_along_each_direction_and_only_neighbours_are_adjacent() {
        use SchemaElementState::{Absent, DeleteOnly, Public, WriteOnly};
        let mut state = Absent;
        let mut path = vec![state];
        while let Some(next) = state.step(SchemaDirection::Adding) {
            state = next;
            path.push(state);
        }
        assert_eq!(path, [Absent, DeleteOnly, WriteOnly, Public]);
        while let Some(next) = state.step(SchemaDirection::Dropping) {
            state = next;
            path.push(state);
        }
        assert_eq!(state, Absent);
        assert!(Absent.adjacent(DeleteOnly) && WriteOnly.adjacent(Public));
        assert!(!Absent.adjacent(WriteOnly) && !DeleteOnly.adjacent(Public));
    }

    /// AC-T1.14.5: statement schema validation enforces lease expiry, F1 two-version window
    /// (`|v_a - v_b| <= 1`), and exact per-statement version match (`no statement runs on two schemas`).
    #[test]
    fn w49_5a_lease_validate_for_statement_enforces_expiry_window_and_exact_version() {
        let lease = SchemaLease {
            table_id: 42,
            version: 4,
            lease_expiry_hlc: 1_000,
        };
        assert_eq!(lease.validate_for_statement(4, 4, 999), Ok(()));
        assert_eq!(
            lease.validate_for_statement(4, 4, 1_000),
            Err(SchemaRefusal::LeaseExpired {
                table_id: 42,
                version: 4,
            })
        );
        assert_eq!(
            lease.validate_for_statement(4, 5, 999),
            Err(SchemaRefusal::VersionConflict {
                table_id: 42,
                expected: 4,
                found: 5,
            })
        );
        assert_eq!(
            lease.validate_for_statement(4, 6, 999),
            Err(SchemaRefusal::TwoVersionWindowViolated {
                table_id: 42,
                expected: 4,
                current: 6,
            })
        );
        let bytes = postcard::to_allocvec(&lease).unwrap();
        let decoded: SchemaLease = postcard::from_bytes(&bytes).unwrap();
        assert_eq!(decoded, lease);
    }
}
