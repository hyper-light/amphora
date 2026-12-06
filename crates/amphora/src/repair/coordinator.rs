//! The cell-local repair coordinator (DISTRIBUTED.md item 15.4, "Redundancy-Priority Repair
//! Scheduler"): installs linearized membership views, holds every tracked stripe in one queue
//! ordered by [`RepairPriority`], and rebuilds the most urgent stripe through the LRC codec onto
//! Fate-disjoint hosts, at the rate the [`RepairPacer`] allows.
//!
//! A host missing from a view is `Absent` for the grace window before [`QuorumGuard`] may declare
//! it `Dead`: a reboot shorter than the window costs no bulk copy, and a correlated outage
//! (`FrozenSystemic`) or a burst of deaths past the rate budget (`FrozenBudget`) keeps hosts
//! `Absent` rather than starting bulk churn. A stripe missing two shards, or at the edge of its
//! fault margin, skips the window: it is rebuilt at once, ahead of everything else.
//!
//! The queue holds at most one entry per stripe, keyed by its current priority; every change to a
//! host, a placement or a quarantine re-keys the stripes it touches, so an upgrade replaces the
//! old entry instead of adding a second.

use std::collections::{BTreeMap, BTreeSet};

use amphora_erasure::{ErasureError, Lrc, LrcProfile, ShardDigests, ShardMask};
use hyper_durable::{EvictionDecision, QuorumGuard};

use super::pacer::{Pace, RepairPacer};
use super::priority::{RepairPriority, RepairTier};
use super::{ChunkStore, RepairError, StoreError, StripeDefect};
use crate::membership::{ViewId, ViewSnapshot};
use crate::placement::copyset::{DomainKind, FailureDomain, shared_fate};
use crate::reshard::NodeId;

/// The coordinator's bounds and policy, each the caller's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RepairConfig {
    /// How long a host may be missing from the view before its chunks are rebuilt elsewhere: the
    /// measured reboot time of the fleet's hosts.
    pub grace_window_ns: u64,
    /// The level no two shards of a stripe may share a fate at.
    pub fate_level: DomainKind,
    /// Stripes the coordinator tracks at most.
    pub max_stripes: usize,
    /// The largest shard a repair holds in scratch; a stripe's scratch is its shard count times
    /// this.
    pub max_shard_bytes: usize,
}

/// A host as repair sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostState {
    Live,
    /// Missing from the view since `since_ns`, its chunks waiting out the grace window.
    Absent {
        since_ns: u64,
    },
    /// Declared gone: its chunks are rebuilt elsewhere.
    Dead,
    /// Leaving on purpose: still read from, its chunks moved off as Tier 2 work.
    Draining,
}

/// The facts of one stripe repair needs: its codec, where each shard is, and each shard's digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StripeRecord {
    pub stripe_id: u64,
    pub profile: LrcProfile,
    pub shard_len: usize,
    /// The host of each shard, shard order.
    pub placement: Vec<NodeId>,
    pub digests: ShardDigests,
}

#[derive(Debug, Clone, Copy)]
struct Host {
    domain: FailureDomain,
    state: HostState,
    /// Shards placed on the host, which replacement choice evens out.
    load: u64,
}

#[derive(Debug, Clone)]
struct Stripe {
    record: StripeRecord,
    /// Shards found damaged: lost however live their hosts are.
    quarantined: ShardMask,
    queued: Option<RepairPriority>,
    /// Refused for want of a host or of enough shards; retried at the next membership change.
    parked: bool,
}

/// What one stripe needs now.
#[derive(Debug, Clone, Copy)]
struct Need {
    priority: RepairPriority,
    /// Shards to rebuild now.
    rebuild: ShardMask,
    /// Shards on draining hosts, readable, to move.
    moving: ShardMask,
}

/// Counters of what the coordinator has done, for metrics and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RepairStats {
    pub repairs: u64,
    pub moves: u64,
    pub shards_rebuilt: u64,
    pub shards_read: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub hosts_declared_dead: u64,
    pub evictions_frozen_systemic: u64,
    pub evictions_frozen_budget: u64,
    pub rejoins: u64,
    pub quarantined: u64,
}

/// What installing a view changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewChange {
    pub view_id: ViewId,
    pub departed: usize,
    pub rejoined: usize,
    /// Stripes in the repair queue afterwards.
    pub queued: usize,
}

/// What a grace-window check decided.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TickReport {
    pub declared_dead: Vec<NodeId>,
    pub frozen_systemic: usize,
    pub frozen_budget: usize,
}

/// One finished repair or move.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepairReport {
    pub stripe_id: u64,
    pub tier: RepairTier,
    /// Each shard rebuilt or moved, with its new host.
    pub placed: Vec<(usize, NodeId)>,
    /// The shards whose bytes were read.
    pub reads: ShardMask,
    /// Old copies the store could not delete, left for its garbage collection.
    pub unreleased: Vec<(usize, NodeId)>,
}

/// What [`RepairCoordinator::repair_next`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RepairStep {
    Repaired(RepairReport),
    /// A shard read for a move failed its digest or its read: it is quarantined and its stripe
    /// queued for a rebuild.
    Quarantined {
        stripe_id: u64,
        shard: usize,
    },
    /// The pacer holds the next repair until this monotonic instant.
    WakeAt(u64),
    /// The pacer's rate is zero until the next foreground observation.
    AwaitTelemetry,
    /// Nothing is eligible: wake at [`RepairCoordinator::next_wake_ns`] or the next view.
    Idle,
}

/// A chunk the scrubber visits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkAt {
    pub stripe_id: u64,
    pub shard: usize,
    pub host: NodeId,
    pub host_state: HostState,
    pub shard_len: usize,
    pub quarantined: bool,
}

/// The repair coordinator of one cell.
#[derive(Debug, Clone)]
pub struct RepairCoordinator {
    config: RepairConfig,
    guard: QuorumGuard,
    pacer: RepairPacer,
    view: Option<ViewId>,
    hosts: BTreeMap<NodeId, Host>,
    stripes: BTreeMap<u64, Stripe>,
    queue: BTreeSet<RepairPriority>,
    lrc_12_2_2: Lrc,
    lrc_4_2_1: Lrc,
    stats: RepairStats,
}

impl RepairCoordinator {
    /// # Errors
    /// [`RepairError::ZeroConfig`] for a zero grace window, stripe bound or shard bound, or a
    /// guard whose eviction budget admits nothing (no host could ever be declared dead).
    pub fn new(
        config: RepairConfig,
        guard: QuorumGuard,
        pacer: RepairPacer,
    ) -> Result<Self, RepairError> {
        if config.grace_window_ns == 0 {
            return Err(RepairError::ZeroConfig {
                field: "grace_window_ns",
            });
        }
        if config.max_stripes == 0 {
            return Err(RepairError::ZeroConfig {
                field: "max_stripes",
            });
        }
        if config.max_shard_bytes == 0 {
            return Err(RepairError::ZeroConfig {
                field: "max_shard_bytes",
            });
        }
        if guard.limiter().next_budget_ns().is_none() {
            return Err(RepairError::ZeroConfig {
                field: "QuorumGuard eviction budget",
            });
        }
        Ok(Self {
            config,
            guard,
            pacer,
            view: None,
            hosts: BTreeMap::new(),
            stripes: BTreeMap::new(),
            queue: BTreeSet::new(),
            lrc_12_2_2: Lrc::new(LrcProfile::Lrc12_2_2),
            lrc_4_2_1: Lrc::new(LrcProfile::Lrc4_2_1),
            stats: RepairStats::default(),
        })
    }

    /// Adds a live chunk host in fate domain `domain`; stripes parked for want of a host are
    /// queued again.
    ///
    /// # Errors
    /// [`RepairError::DuplicateHost`] for a host already registered.
    pub fn register_host(
        &mut self,
        host: NodeId,
        domain: FailureDomain,
    ) -> Result<(), RepairError> {
        if self.hosts.contains_key(&host) {
            return Err(RepairError::DuplicateHost { host });
        }
        self.hosts.insert(
            host,
            Host {
                domain,
                state: HostState::Live,
                load: 0,
            },
        );
        if self.unpark_all() {
            self.requeue_all()?;
        }
        Ok(())
    }

    /// Starts tracking `record`, queueing it at once if its hosts already leave it short.
    ///
    /// # Errors
    /// [`RepairError::StripeCapacity`] past `max_stripes`; [`RepairError::DuplicateStripe`];
    /// [`RepairError::ShardTooLarge`] past `max_shard_bytes`; [`RepairError::MalformedStripe`] for
    /// a placement or digest count other than the profile's shards or empty shards;
    /// [`RepairError::UnknownHost`] for a placement naming an unregistered host.
    pub fn track_stripe(&mut self, record: StripeRecord) -> Result<(), RepairError> {
        let stripe = record.stripe_id;
        if self.stripes.len() >= self.config.max_stripes {
            return Err(RepairError::StripeCapacity {
                max: self.config.max_stripes,
            });
        }
        if self.stripes.contains_key(&stripe) {
            return Err(RepairError::DuplicateStripe { stripe });
        }
        if record.shard_len == 0 {
            return Err(RepairError::MalformedStripe {
                stripe,
                defect: StripeDefect::EmptyShards,
            });
        }
        if record.shard_len > self.config.max_shard_bytes {
            return Err(RepairError::ShardTooLarge {
                stripe,
                shard_len: record.shard_len,
                max: self.config.max_shard_bytes,
            });
        }
        let expected = record.profile.total_shards();
        if record.placement.len() != expected {
            return Err(RepairError::MalformedStripe {
                stripe,
                defect: StripeDefect::PlacementLength {
                    expected,
                    actual: record.placement.len(),
                },
            });
        }
        if record.digests.len() != expected {
            return Err(RepairError::MalformedStripe {
                stripe,
                defect: StripeDefect::DigestCount {
                    expected,
                    actual: record.digests.len(),
                },
            });
        }
        if let Some(host) = record
            .placement
            .iter()
            .find(|host| !self.hosts.contains_key(host))
        {
            return Err(RepairError::UnknownHost { host: *host });
        }
        for node in &record.placement {
            if let Some(host) = self.hosts.get_mut(node) {
                host.load = host.load.saturating_add(1);
            }
        }
        self.stripes.insert(
            stripe,
            Stripe {
                record,
                quarantined: ShardMask::EMPTY,
                queued: None,
                parked: false,
            },
        );
        self.requeue(stripe)?;
        Ok(())
    }

    /// Installs Rapid's linearized view `snapshot` (crate::membership).
    ///
    /// # Errors
    /// As [`Self::apply_view`].
    pub fn apply_snapshot(
        &mut self,
        now_ns: u64,
        snapshot: &ViewSnapshot,
    ) -> Result<ViewChange, RepairError> {
        let live = snapshot
            .members
            .iter()
            .map(|member| member.node_id)
            .collect();
        self.apply_view(now_ns, snapshot.view_id, &live)
    }

    /// Installs view `view_id` whose members are `live`: a registered host missing from it turns
    /// `Absent` from `now_ns`, and a missing host back in it turns `Live`, which cancels every
    /// repair its absence queued. A draining host that leaves the view stops draining and comes
    /// back `Live`. Members that are not registered chunk hosts are ignored.
    ///
    /// # Errors
    /// [`RepairError::StaleView`] for a view not newer than the installed one.
    pub fn apply_view(
        &mut self,
        now_ns: u64,
        view_id: ViewId,
        live: &BTreeSet<NodeId>,
    ) -> Result<ViewChange, RepairError> {
        if let Some(current) = self.view
            && view_id <= current
        {
            return Err(RepairError::StaleView {
                current,
                offered: view_id,
            });
        }
        let mut departed = 0_usize;
        let mut rejoined = 0_usize;
        for (id, host) in &mut self.hosts {
            let present = live.contains(id);
            match (host.state, present) {
                (HostState::Live | HostState::Draining, false) => {
                    host.state = HostState::Absent { since_ns: now_ns };
                    departed = departed.saturating_add(1);
                }
                (HostState::Absent { .. } | HostState::Dead, true) => {
                    host.state = HostState::Live;
                    rejoined = rejoined.saturating_add(1);
                }
                _ => {}
            }
        }
        self.view = Some(view_id);
        self.stats.rejoins = self
            .stats
            .rejoins
            .saturating_add(u64::try_from(rejoined).unwrap_or(u64::MAX));
        if departed > 0 || rejoined > 0 {
            self.unpark_all();
            self.requeue_all()?;
        }
        Ok(ViewChange {
            view_id,
            departed,
            rejoined,
            queued: self.queue.len(),
        })
    }

    /// Declares dead every host whose grace window has run out by `now_ns`, as far as the guard
    /// allows: one in a correlated outage stays `Absent` (`FrozenSystemic`), as does one past the
    /// eviction rate budget (`FrozenBudget`), until a later tick.
    ///
    /// # Errors
    /// [`RepairError::Codec`] or [`RepairError::Overflow`] from re-keying the queue.
    pub fn tick(&mut self, now_ns: u64) -> Result<TickReport, RepairError> {
        let grace = self.config.grace_window_ns;
        let expired: Vec<NodeId> = self
            .hosts
            .iter()
            .filter_map(|(id, host)| match host.state {
                HostState::Absent { since_ns }
                    if since_ns
                        .checked_add(grace)
                        .is_none_or(|deadline| deadline <= now_ns) =>
                {
                    Some(*id)
                }
                _ => None,
            })
            .collect();
        let mut report = TickReport::default();
        for id in expired {
            let voters = self
                .hosts
                .values()
                .filter(|host| host.state != HostState::Dead)
                .count();
            let suspects = self
                .hosts
                .values()
                .filter(|host| matches!(host.state, HostState::Absent { .. }))
                .count();
            match self.guard.try_evict(now_ns, voters, suspects, suspects) {
                EvictionDecision::Allow => {
                    if let Some(host) = self.hosts.get_mut(&id) {
                        host.state = HostState::Dead;
                    }
                    report.declared_dead.push(id);
                    self.stats.hosts_declared_dead =
                        self.stats.hosts_declared_dead.saturating_add(1);
                }
                EvictionDecision::FrozenSystemic => {
                    report.frozen_systemic = report.frozen_systemic.saturating_add(1);
                    self.stats.evictions_frozen_systemic =
                        self.stats.evictions_frozen_systemic.saturating_add(1);
                }
                EvictionDecision::FrozenBudget => {
                    report.frozen_budget = report.frozen_budget.saturating_add(1);
                    self.stats.evictions_frozen_budget =
                        self.stats.evictions_frozen_budget.saturating_add(1);
                }
            }
        }
        if !report.declared_dead.is_empty() {
            self.requeue_all()?;
        }
        Ok(report)
    }

    /// The next instant a tick can change anything: the earliest grace deadline still ahead, or
    /// the eviction budget's next opening for a host already past its window. `None` when only a
    /// view change can (no host absent, or every expired one frozen as systemic).
    #[must_use]
    pub fn next_wake_ns(&self, now_ns: u64) -> Option<u64> {
        let grace = self.config.grace_window_ns;
        let voters = self
            .hosts
            .values()
            .filter(|host| host.state != HostState::Dead)
            .count();
        let suspects = self
            .hosts
            .values()
            .filter(|host| matches!(host.state, HostState::Absent { .. }))
            .count();
        self.hosts
            .values()
            .filter_map(|host| match host.state {
                HostState::Absent { since_ns } => {
                    let deadline = since_ns.checked_add(grace)?;
                    if deadline > now_ns {
                        return Some(deadline);
                    }
                    match self
                        .guard
                        .check_eviction(now_ns, voters, suspects, suspects)
                    {
                        EvictionDecision::FrozenBudget => self.guard.limiter().next_budget_ns(),
                        EvictionDecision::Allow => Some(now_ns),
                        EvictionDecision::FrozenSystemic => None,
                    }
                }
                HostState::Live | HostState::Dead | HostState::Draining => None,
            })
            .min()
    }

    /// Marks live host `host` draining: its chunks queue as Tier 2 moves. Returns how many.
    ///
    /// # Errors
    /// [`RepairError::UnknownHost`]; [`RepairError::AlreadyDraining`]; [`RepairError::NotLive`]
    /// for an absent or dead host.
    pub fn begin_drain(&mut self, host: NodeId) -> Result<usize, RepairError> {
        let entry = self
            .hosts
            .get_mut(&host)
            .ok_or(RepairError::UnknownHost { host })?;
        match entry.state {
            HostState::Live => entry.state = HostState::Draining,
            HostState::Draining => return Err(RepairError::AlreadyDraining { host }),
            HostState::Absent { .. } | HostState::Dead => {
                return Err(RepairError::NotLive { host });
            }
        }
        self.requeue_all()?;
        Ok(self.chunks_on(host))
    }

    /// Returns draining host `host` to service; moves not yet made are dropped from the queue.
    ///
    /// # Errors
    /// [`RepairError::UnknownHost`]; [`RepairError::NotDraining`].
    pub fn abort_drain(&mut self, host: NodeId) -> Result<(), RepairError> {
        let entry = self
            .hosts
            .get_mut(&host)
            .ok_or(RepairError::UnknownHost { host })?;
        if entry.state != HostState::Draining {
            return Err(RepairError::NotDraining { host });
        }
        entry.state = HostState::Live;
        self.requeue_all()
    }

    /// Records shard `shard` of stripe `stripe_id` as damaged: lost however live its host, and
    /// rebuilt with no grace window. Returns whether it was newly quarantined.
    ///
    /// # Errors
    /// [`RepairError::UnknownStripe`]; [`RepairError::Codec`] for a shard outside the stripe.
    pub fn quarantine(&mut self, stripe_id: u64, shard: usize) -> Result<bool, RepairError> {
        let stripe = self
            .stripes
            .get_mut(&stripe_id)
            .ok_or(RepairError::UnknownStripe { stripe: stripe_id })?;
        let total = stripe.record.profile.total_shards();
        if shard >= total {
            return Err(RepairError::Codec {
                stripe: stripe_id,
                source: ErasureError::ShardIndexOutOfRange {
                    index: shard,
                    shards: total,
                },
            });
        }
        if stripe.quarantined.contains(shard) {
            return Ok(false);
        }
        stripe.quarantined =
            stripe
                .quarantined
                .with(shard)
                .map_err(|source| RepairError::Codec {
                    stripe: stripe_id,
                    source,
                })?;
        self.stats.quarantined = self.stats.quarantined.saturating_add(1);
        self.requeue(stripe_id)?;
        Ok(true)
    }

    /// Rebuilds or moves the most urgent queued stripe, if the pacer admits its bytes at `now_ns`.
    ///
    /// A rebuild reads only the shards [`Lrc::plan`] names (a lost data shard or local parity: the
    /// rest of its local group), checks each against its digest, widens the rebuild to any found
    /// damaged or unreadable, rebuilds, checks the rebuilt bytes, writes each onto a live host
    /// fate-disjoint from the rest of the stripe, reads it back, and only then moves the
    /// placement.
    ///
    /// # Errors
    /// [`RepairError::Unrecoverable`] or [`RepairError::NoFateDisjointHost`], after which the
    /// stripe waits for the next membership change; [`RepairError::Store`] or
    /// [`RepairError::WriteVerify`] for a write that did not land, leaving the stripe queued and
    /// its placement unchanged; [`RepairError::ClockRegressed`] from the pacer.
    pub fn repair_next(
        &mut self,
        now_ns: u64,
        store: &mut impl ChunkStore,
    ) -> Result<RepairStep, RepairError> {
        let budget = self.queue.len();
        for _ in 0..budget {
            let Some(priority) = self.queue.first().copied() else {
                return Ok(RepairStep::Idle);
            };
            let stripe_id = priority.stripe_id;
            let stripe = self
                .stripes
                .get(&stripe_id)
                .ok_or(RepairError::UnknownStripe { stripe: stripe_id })?;
            let Some(need) = Self::need(&self.hosts, stripe)? else {
                self.requeue(stripe_id)?;
                continue;
            };
            let shard_len =
                u64::try_from(stripe.record.shard_len).map_err(|_| RepairError::Overflow {
                    what: "shard length",
                })?;
            let tier = need.priority.tier();
            let (reads, writes) = if need.rebuild.is_empty() {
                (need.moving.count(), need.moving.count())
            } else {
                match self.codec(stripe.record.profile).plan(need.rebuild) {
                    Ok(plan) => (plan.reads().count(), need.rebuild.count()),
                    Err(_) => {
                        let lost = need.rebuild.count();
                        self.park(stripe_id);
                        return Err(RepairError::Unrecoverable {
                            stripe: stripe_id,
                            lost,
                        });
                    }
                }
            };
            let bytes = u64::try_from(reads.saturating_add(writes))
                .ok()
                .and_then(|shards| shards.checked_mul(shard_len))
                .ok_or(RepairError::Overflow {
                    what: "repair bytes",
                })?;
            match self.pacer.admit(now_ns, tier, bytes)? {
                Pace::Go => {}
                Pace::WakeAt(at) => return Ok(RepairStep::WakeAt(at)),
                Pace::AwaitTelemetry => return Ok(RepairStep::AwaitTelemetry),
            }
            return if need.rebuild.is_empty() {
                self.relocate(stripe_id, tier, need.moving, store)
            } else {
                self.rebuild(stripe_id, tier, need.rebuild, store)
            };
        }
        Ok(RepairStep::Idle)
    }

    /// The repair queue, most urgent first.
    pub fn queue(&self) -> impl Iterator<Item = &RepairPriority> {
        self.queue.iter()
    }

    #[must_use]
    pub fn host_state(&self, host: NodeId) -> Option<HostState> {
        self.hosts.get(&host).map(|entry| entry.state)
    }

    #[must_use]
    pub fn stripe(&self, stripe_id: u64) -> Option<&StripeRecord> {
        self.stripes.get(&stripe_id).map(|stripe| &stripe.record)
    }

    #[must_use]
    pub fn stats(&self) -> RepairStats {
        self.stats
    }

    #[must_use]
    pub fn view(&self) -> Option<ViewId> {
        self.view
    }

    pub fn pacer_mut(&mut self) -> &mut RepairPacer {
        &mut self.pacer
    }

    #[must_use]
    pub fn guard(&self) -> &QuorumGuard {
        &self.guard
    }

    /// Shards placed on `host` across every tracked stripe.
    #[must_use]
    pub fn chunks_on(&self, host: NodeId) -> usize {
        self.stripes
            .values()
            .map(|stripe| {
                stripe
                    .record
                    .placement
                    .iter()
                    .filter(|node| **node == host)
                    .count()
            })
            .fold(0_usize, usize::saturating_add)
    }

    /// Stripes with two shards on hosts that share a fate at the configured level.
    #[must_use]
    pub fn fate_violations(&self) -> usize {
        self.stripes
            .values()
            .filter(|stripe| {
                let domains: Vec<FailureDomain> = stripe
                    .record
                    .placement
                    .iter()
                    .filter_map(|node| self.hosts.get(node).map(|host| host.domain))
                    .collect();
                domains.iter().enumerate().any(|(index, a)| {
                    domains
                        .iter()
                        .skip(index.saturating_add(1))
                        .any(|b| shared_fate(a, b, self.config.fate_level).is_some())
                })
            })
            .count()
    }

    /// The chunk after `after` in (stripe, shard) order, or the first with `None`.
    #[must_use]
    pub fn chunk_after(&self, after: Option<(u64, usize)>) -> Option<ChunkAt> {
        let (from_stripe, from_shard) = match after {
            None => (0, 0),
            Some((stripe, shard)) => (stripe, shard.checked_add(1)?),
        };
        self.stripes
            .range(from_stripe..)
            .find_map(|(id, stripe)| {
                let first = if *id == from_stripe { from_shard } else { 0 };
                stripe
                    .record
                    .placement
                    .get(first)
                    .map(|host| (*id, first, *host, stripe))
            })
            .map(|(stripe_id, shard, host, stripe)| ChunkAt {
                stripe_id,
                shard,
                host,
                host_state: self
                    .hosts
                    .get(&host)
                    .map_or(HostState::Dead, |entry| entry.state),
                shard_len: stripe.record.shard_len,
                quarantined: stripe.quarantined.contains(shard),
            })
    }

    /// Whether `bytes` are shard `shard` of stripe `stripe_id` as written.
    ///
    /// # Errors
    /// [`RepairError::UnknownStripe`]; [`RepairError::Codec`] for a shard outside the stripe.
    pub fn verify_chunk(
        &self,
        stripe_id: u64,
        shard: usize,
        bytes: &[u8],
    ) -> Result<bool, RepairError> {
        let stripe = self
            .stripes
            .get(&stripe_id)
            .ok_or(RepairError::UnknownStripe { stripe: stripe_id })?;
        match stripe.record.digests.verify(shard, bytes) {
            Ok(()) => Ok(true),
            Err(ErasureError::CorruptedShard { .. }) => Ok(false),
            Err(source) => Err(RepairError::Codec {
                stripe: stripe_id,
                source,
            }),
        }
    }

    fn codec(&self, profile: LrcProfile) -> &Lrc {
        match profile {
            LrcProfile::Lrc12_2_2 => &self.lrc_12_2_2,
            LrcProfile::Lrc4_2_1 => &self.lrc_4_2_1,
        }
    }

    /// What `stripe` needs given `hosts`, or `None` when it needs nothing now (healthy, or its
    /// only loss still inside a host's grace window).
    fn need(hosts: &BTreeMap<NodeId, Host>, stripe: &Stripe) -> Result<Option<Need>, RepairError> {
        let stripe_id = stripe.record.stripe_id;
        let codec_error = |source| RepairError::Codec {
            stripe: stripe_id,
            source,
        };
        let mut settled = ShardMask::EMPTY;
        let mut waiting = ShardMask::EMPTY;
        let mut moving = ShardMask::EMPTY;
        for (shard, node) in stripe.record.placement.iter().enumerate() {
            let state = hosts
                .get(node)
                .map(|host| host.state)
                .ok_or(RepairError::UnknownHost { host: *node })?;
            if stripe.quarantined.contains(shard) {
                settled = settled.with(shard).map_err(codec_error)?;
                continue;
            }
            match state {
                HostState::Live => {}
                HostState::Absent { .. } => waiting = waiting.with(shard).map_err(codec_error)?,
                HostState::Dead => settled = settled.with(shard).map_err(codec_error)?,
                HostState::Draining => moving = moving.with(shard).map_err(codec_error)?,
            }
        }
        let missing = settled.union(waiting);
        let priority = RepairPriority::new(stripe_id, stripe.record.profile, missing.count())?;
        let rebuild = match priority.tier() {
            RepairTier::Emergency => missing,
            RepairTier::Degraded => settled,
            RepairTier::Background => ShardMask::EMPTY,
        };
        if rebuild.is_empty() && moving.is_empty() {
            return Ok(None);
        }
        Ok(Some(Need {
            priority,
            rebuild,
            moving,
        }))
    }

    fn requeue(&mut self, stripe_id: u64) -> Result<(), RepairError> {
        let stripe = self
            .stripes
            .get_mut(&stripe_id)
            .ok_or(RepairError::UnknownStripe { stripe: stripe_id })?;
        Self::rekey(&self.hosts, &mut self.queue, stripe)
    }

    fn requeue_all(&mut self) -> Result<(), RepairError> {
        for stripe in self.stripes.values_mut() {
            Self::rekey(&self.hosts, &mut self.queue, stripe)?;
        }
        Ok(())
    }

    fn rekey(
        hosts: &BTreeMap<NodeId, Host>,
        queue: &mut BTreeSet<RepairPriority>,
        stripe: &mut Stripe,
    ) -> Result<(), RepairError> {
        if let Some(old) = stripe.queued.take() {
            queue.remove(&old);
        }
        if stripe.parked {
            return Ok(());
        }
        if let Some(need) = Self::need(hosts, stripe)? {
            queue.insert(need.priority);
            stripe.queued = Some(need.priority);
        }
        Ok(())
    }

    /// Clears every park; returns whether any stripe was parked.
    fn unpark_all(&mut self) -> bool {
        let mut any = false;
        for stripe in self.stripes.values_mut() {
            any |= stripe.parked;
            stripe.parked = false;
        }
        any
    }

    fn park(&mut self, stripe_id: u64) {
        if let Some(stripe) = self.stripes.get_mut(&stripe_id) {
            if let Some(old) = stripe.queued.take() {
                self.queue.remove(&old);
            }
            stripe.parked = true;
        }
    }

    /// The least-loaded live host fate-disjoint from every host in `keep` and holding no shard of
    /// the stripe (lowest id on a tie), so a lost host's shards spread over the whole cell.
    fn choose_host(&self, record: &StripeRecord, keep: &[NodeId]) -> Option<NodeId> {
        let keep_domains: Vec<FailureDomain> = keep
            .iter()
            .filter_map(|node| self.hosts.get(node).map(|host| host.domain))
            .collect();
        self.hosts
            .iter()
            .filter(|(id, host)| {
                host.state == HostState::Live
                    && !record.placement.contains(id)
                    && !keep.contains(id)
                    && keep_domains.iter().all(|domain| {
                        shared_fate(domain, &host.domain, self.config.fate_level).is_none()
                    })
            })
            .min_by_key(|(id, host)| (host.load, **id))
            .map(|(id, _)| *id)
    }

    fn rebuild(
        &mut self,
        stripe_id: u64,
        tier: RepairTier,
        wanted: ShardMask,
        store: &mut impl ChunkStore,
    ) -> Result<RepairStep, RepairError> {
        let record = self
            .stripe(stripe_id)
            .cloned()
            .ok_or(RepairError::UnknownStripe { stripe: stripe_id })?;
        let codec_error = |source| RepairError::Codec {
            stripe: stripe_id,
            source,
        };
        let total = record.profile.total_shards();
        let mut buffers: Vec<Vec<u8>> = vec![vec![0; record.shard_len]; total];
        let mut lost = wanted;
        let mut damaged = ShardMask::EMPTY;
        let mut reads = ShardMask::EMPTY;
        let mut planned = false;
        for _ in 0..total {
            let Ok(plan) = self.codec(record.profile).plan(lost) else {
                break;
            };
            let mut widened = ShardMask::EMPTY;
            for peer in plan.reads().iter() {
                let host = *record.placement.get(peer).ok_or(codec_error(
                    ErasureError::ShardIndexOutOfRange {
                        index: peer,
                        shards: total,
                    },
                ))?;
                let buffer = buffers.get_mut(peer).ok_or(codec_error(
                    ErasureError::ShardIndexOutOfRange {
                        index: peer,
                        shards: total,
                    },
                ))?;
                reads = reads.with(peer).map_err(codec_error)?;
                self.count_read(record.shard_len);
                match store.read(host, stripe_id, peer, buffer) {
                    Ok(()) => match record.digests.verify(peer, buffer) {
                        Ok(()) => {}
                        Err(ErasureError::CorruptedShard { .. }) => {
                            damaged = damaged.with(peer).map_err(codec_error)?;
                            widened = widened.with(peer).map_err(codec_error)?;
                        }
                        Err(source) => return Err(codec_error(source)),
                    },
                    Err(
                        StoreError::Unreachable { .. }
                        | StoreError::Missing { .. }
                        | StoreError::LengthMismatch { .. },
                    ) => widened = widened.with(peer).map_err(codec_error)?,
                }
            }
            if widened.is_empty() {
                planned = true;
                break;
            }
            lost = lost.union(widened);
        }
        if !planned {
            self.park(stripe_id);
            return Err(RepairError::Unrecoverable {
                stripe: stripe_id,
                lost: lost.count(),
            });
        }
        {
            let mut shards: Vec<&mut [u8]> = buffers.iter_mut().map(Vec::as_mut_slice).collect();
            self.codec(record.profile)
                .reconstruct(&mut shards, lost)
                .map_err(codec_error)?;
        }
        for shard in lost.iter() {
            let bytes =
                buffers
                    .get(shard)
                    .ok_or(codec_error(ErasureError::ShardIndexOutOfRange {
                        index: shard,
                        shards: total,
                    }))?;
            if record.digests.verify(shard, bytes).is_err() {
                return Err(RepairError::RebuildMismatch {
                    stripe: stripe_id,
                    shard,
                });
            }
        }
        if !damaged.is_empty() {
            let stripe = self
                .stripes
                .get_mut(&stripe_id)
                .ok_or(RepairError::UnknownStripe { stripe: stripe_id })?;
            stripe.quarantined = stripe.quarantined.union(damaged);
            self.stats.quarantined = self
                .stats
                .quarantined
                .saturating_add(u64::try_from(damaged.count()).unwrap_or(u64::MAX));
            self.requeue(stripe_id)?;
        }
        let mut keep: Vec<NodeId> = record
            .placement
            .iter()
            .enumerate()
            .filter(|(shard, _)| !lost.contains(*shard))
            .map(|(_, node)| *node)
            .collect();
        let mut placed = Vec::with_capacity(lost.count());
        for shard in lost.iter() {
            let Some(host) = self.choose_host(&record, &keep) else {
                self.park(stripe_id);
                return Err(RepairError::NoFateDisjointHost {
                    stripe: stripe_id,
                    shard,
                });
            };
            keep.push(host);
            placed.push((shard, host));
        }
        let mut check = vec![0; record.shard_len];
        for (shard, host) in &placed {
            let bytes =
                buffers
                    .get(*shard)
                    .ok_or(codec_error(ErasureError::ShardIndexOutOfRange {
                        index: *shard,
                        shards: total,
                    }))?;
            self.write_verified(&record, *shard, *host, bytes, &mut check, store)?;
        }
        let unreleased = self.commit(stripe_id, &placed, store)?;
        self.stats.repairs = self.stats.repairs.saturating_add(1);
        self.stats.shards_rebuilt = self
            .stats
            .shards_rebuilt
            .saturating_add(u64::try_from(placed.len()).unwrap_or(u64::MAX));
        Ok(RepairStep::Repaired(RepairReport {
            stripe_id,
            tier,
            placed,
            reads,
            unreleased,
        }))
    }

    fn relocate(
        &mut self,
        stripe_id: u64,
        tier: RepairTier,
        moving: ShardMask,
        store: &mut impl ChunkStore,
    ) -> Result<RepairStep, RepairError> {
        let record = self
            .stripe(stripe_id)
            .cloned()
            .ok_or(RepairError::UnknownStripe { stripe: stripe_id })?;
        let mut buffer = vec![0; record.shard_len];
        let mut check = vec![0; record.shard_len];
        let mut keep: Vec<NodeId> = record
            .placement
            .iter()
            .enumerate()
            .filter(|(shard, _)| !moving.contains(*shard))
            .map(|(_, node)| *node)
            .collect();
        let mut placed = Vec::with_capacity(moving.count());
        let mut reads = ShardMask::EMPTY;
        for shard in moving.iter() {
            let from = *record
                .placement
                .get(shard)
                .ok_or(RepairError::UnknownStripe { stripe: stripe_id })?;
            reads = reads.with(shard).map_err(|source| RepairError::Codec {
                stripe: stripe_id,
                source,
            })?;
            self.count_read(record.shard_len);
            let sound = store.read(from, stripe_id, shard, &mut buffer).is_ok()
                && record.digests.verify(shard, &buffer).is_ok();
            if !sound {
                self.quarantine(stripe_id, shard)?;
                return Ok(RepairStep::Quarantined { stripe_id, shard });
            }
            let Some(to) = self.choose_host(&record, &keep) else {
                self.park(stripe_id);
                return Err(RepairError::NoFateDisjointHost {
                    stripe: stripe_id,
                    shard,
                });
            };
            self.write_verified(&record, shard, to, &buffer, &mut check, store)?;
            keep.push(to);
            placed.push((shard, to));
        }
        let unreleased = self.commit(stripe_id, &placed, store)?;
        self.stats.moves = self
            .stats
            .moves
            .saturating_add(u64::try_from(placed.len()).unwrap_or(u64::MAX));
        Ok(RepairStep::Repaired(RepairReport {
            stripe_id,
            tier,
            placed,
            reads,
            unreleased,
        }))
    }

    /// Writes `bytes` as `shard` onto `host` and reads it back into `check` against its digest.
    fn write_verified(
        &mut self,
        record: &StripeRecord,
        shard: usize,
        host: NodeId,
        bytes: &[u8],
        check: &mut [u8],
        store: &mut impl ChunkStore,
    ) -> Result<(), RepairError> {
        store.write(host, record.stripe_id, shard, bytes)?;
        self.stats.bytes_written = self
            .stats
            .bytes_written
            .saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
        store.read(host, record.stripe_id, shard, check)?;
        if record.digests.verify(shard, check).is_err() {
            return Err(RepairError::WriteVerify {
                stripe: record.stripe_id,
                shard,
                host,
            });
        }
        Ok(())
    }

    /// Moves each `placed` shard's placement to its new host, then deletes the old copy where its
    /// host still answers; returns the copies that could not be deleted.
    fn commit(
        &mut self,
        stripe_id: u64,
        placed: &[(usize, NodeId)],
        store: &mut impl ChunkStore,
    ) -> Result<Vec<(usize, NodeId)>, RepairError> {
        let stripe = self
            .stripes
            .get_mut(&stripe_id)
            .ok_or(RepairError::UnknownStripe { stripe: stripe_id })?;
        let mut released = Vec::with_capacity(placed.len());
        for (shard, host) in placed {
            let slot = stripe
                .record
                .placement
                .get_mut(*shard)
                .ok_or(RepairError::UnknownStripe { stripe: stripe_id })?;
            let old = std::mem::replace(slot, *host);
            if let Some(entry) = self.hosts.get_mut(&old) {
                entry.load = entry.load.saturating_sub(1);
            }
            if let Some(entry) = self.hosts.get_mut(host) {
                entry.load = entry.load.saturating_add(1);
            }
            released.push((*shard, old));
        }
        stripe.quarantined = ShardMask::from_indices(
            stripe
                .quarantined
                .iter()
                .filter(|shard| placed.iter().all(|(moved, _)| moved != shard)),
        )
        .map_err(|source| RepairError::Codec {
            stripe: stripe_id,
            source,
        })?;
        self.requeue(stripe_id)?;
        let mut unreleased = Vec::new();
        for (shard, old) in released {
            let answers = self
                .hosts
                .get(&old)
                .is_some_and(|host| matches!(host.state, HostState::Live | HostState::Draining));
            if !answers || store.remove(old, stripe_id, shard).is_err() {
                unreleased.push((shard, old));
            }
        }
        Ok(unreleased)
    }

    fn count_read(&mut self, shard_len: usize) {
        self.stats.shards_read = self.stats.shards_read.saturating_add(1);
        self.stats.bytes_read = self
            .stats
            .bytes_read
            .saturating_add(u64::try_from(shard_len).unwrap_or(u64::MAX));
    }
}
