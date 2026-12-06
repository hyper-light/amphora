//! One `Meta2` shard: the leaf descriptors of the ranges in its span, and the cutovers under way
//! among them. A descriptor changes only by a compare-and-set on the descriptor the caller saw, so
//! a driver acting on a stale view changes nothing.

use std::collections::{BTreeMap, BTreeSet};

use super::split::{Intent, Kind, PendingState, newer};
use super::{RangeDescriptor, RangeEpoch, RangeId, Replicas, RouteRefusal};
use crate::reshard::{OpId, Pos, Span};

/// What a change did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Applied {
    New,
    /// It was already made: a repeated request changes nothing.
    Already,
}

/// A cutover under way, as the shard keeps it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pending {
    pub intent: Intent,
    pub state: PendingState,
}

/// A shard: descriptors by their first position, covering its span exactly once.
#[derive(Debug, Clone)]
pub struct Meta2State {
    span: Span,
    ranges: BTreeMap<Pos, RangeDescriptor>,
    pending: BTreeMap<OpId, Pending>,
    /// The newest operation begun here or named by a range's version: only a newer one is begun,
    /// so one that has ended, its groups taking its steps as stale, is never begun again.
    last_op: OpId,
    capacity: usize,
}

impl Meta2State {
    /// A shard over `ranges`, which must cover `span` exactly once with distinct ids, keeping at
    /// most `capacity` descriptors (the shell derives it from the shard's memory budget), and
    /// knowing of no operation newer than their versions.
    pub fn restore(
        span: Span,
        ranges: impl IntoIterator<Item = RangeDescriptor>,
        capacity: usize,
    ) -> Result<Self, RouteRefusal> {
        Self::restore_with_last_op(span, ranges, capacity, OpId::default())
    }

    /// [`Meta2State::restore`], knowing `last_op`, the shard's [`Meta2State::last_op`] as the
    /// shell kept it: an operation given up and ended leaves no trace in the ranges' versions.
    pub fn restore_with_last_op(
        span: Span,
        ranges: impl IntoIterator<Item = RangeDescriptor>,
        capacity: usize,
        last_op: OpId,
    ) -> Result<Self, RouteRefusal> {
        let mut map = BTreeMap::new();
        let mut last_op = last_op;
        for d in ranges {
            if map.len() >= capacity {
                return Err(RouteRefusal::Full { limit: capacity });
            }
            if map.insert(d.span.lo(), d).is_some() {
                return Err(RouteRefusal::ContiguityViolation { at: d.span.lo() });
            }
            last_op = last_op.max(OpId(d.epoch.version));
        }
        let shard = Self {
            span,
            ranges: map,
            pending: BTreeMap::new(),
            last_op,
            capacity,
        };
        shard.check()?;
        Ok(shard)
    }

    #[must_use]
    pub fn span(&self) -> Span {
        self.span
    }

    /// The last operation begun here, or the newest range's version if that is newer: the shell
    /// keeps it durable and restores with it.
    #[must_use]
    pub fn last_op(&self) -> OpId {
        self.last_op
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.ranges.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    pub fn ranges(&self) -> impl Iterator<Item = &RangeDescriptor> {
        self.ranges.values()
    }

    pub fn pending(&self) -> impl Iterator<Item = &Pending> {
        self.pending.values()
    }

    /// The descriptor of the range holding `pos`.
    pub fn lookup(&self, pos: Pos) -> Result<RangeDescriptor, RouteRefusal> {
        if !self.span.contains(pos) {
            return Err(RouteRefusal::KeyOutOfBounds { pos });
        }
        match self.ranges.range(..=pos).next_back() {
            Some((_, d)) if d.span.contains(pos) => Ok(*d),
            _ => Err(RouteRefusal::ContiguityViolation { at: pos }),
        }
    }

    /// `seen`, if it is the range as the shard keeps it now: the compare of every compare-and-set.
    fn current(&self, seen: &RangeDescriptor) -> Result<RangeDescriptor, RouteRefusal> {
        let now = self.lookup(seen.span.lo())?;
        if now == *seen {
            Ok(now)
        } else {
            Err(RouteRefusal::StaleRange {
                expected: now.epoch.version,
                got: seen.epoch.version,
            })
        }
    }

    /// Refuses `range` if a cutover under way names it.
    fn busy(&self, range: RangeId) -> Result<(), RouteRefusal> {
        let taken = self
            .pending
            .values()
            .any(|p| p.intent.source() == range || p.intent.target() == range);
        if taken {
            Err(RouteRefusal::Busy { range_id: range })
        } else {
            Ok(())
        }
    }

    /// The ranges the splits under way will add when they commit.
    fn reserved(&self) -> usize {
        self.pending
            .values()
            .filter(|p| {
                p.state == PendingState::Active && matches!(p.intent.kind(), Kind::Split { .. })
            })
            .count()
    }

    /// Record `intent` before its cutover's first step, if its operation is newer than the last
    /// begun here, the ranges it names are as the shard keeps them and in no other cutover, and a
    /// split has room to commit beside every split under way. Asked again, it changes nothing
    /// while the cutover can go either way; once it is given up or committed, it is refused as
    /// such, the driver going on from the shard's record ([`super::split::Cutover::recover`]).
    pub fn begin(&mut self, intent: Intent) -> Result<Applied, RouteRefusal> {
        if let Some(p) = self.pending.get(&intent.op()) {
            if p.intent != intent {
                return Err(RouteRefusal::Busy {
                    range_id: p.intent.source(),
                });
            }
            return match p.state {
                PendingState::Active => Ok(Applied::Already),
                PendingState::Abandoned => Err(RouteRefusal::Abandoned(intent.op())),
                PendingState::Committed => Err(RouteRefusal::Committed(intent.op())),
            };
        }
        newer(intent.op(), self.last_op.0)?;
        let adds = match intent.kind() {
            Kind::Split { range, right, .. } => {
                let now = self.current(&range)?;
                newer(intent.op(), now.epoch.version)?;
                if self.ranges.values().any(|d| d.range_id == right) {
                    return Err(RouteRefusal::RangeExists(right));
                }
                1
            }
            Kind::Merge { left, right } => {
                let l = self.current(&left)?;
                let r = self.current(&right)?;
                newer(intent.op(), l.epoch.version.max(r.epoch.version))?;
                0
            }
        };
        self.busy(intent.source())?;
        self.busy(intent.target())?;
        let ranges_after = self
            .ranges
            .len()
            .checked_add(self.reserved())
            .and_then(|n| n.checked_add(adds));
        if self.pending.len() >= self.capacity || ranges_after.is_none_or(|n| n > self.capacity) {
            return Err(RouteRefusal::Full {
                limit: self.capacity,
            });
        }
        self.pending.insert(
            intent.op(),
            Pending {
                intent,
                state: PendingState::Active,
            },
        );
        self.last_op = intent.op();
        Ok(Applied::New)
    }

    /// The shard's record of cutover `op`, if it is under way.
    #[must_use]
    pub fn cutover(&self, op: OpId) -> Option<Pending> {
        self.pending.get(&op).copied()
    }

    /// Cutover `op`'s compare-and-set: the commit point.
    pub fn commit(&mut self, op: OpId) -> Result<Applied, RouteRefusal> {
        let p = self.cutover(op).ok_or(RouteRefusal::NoCutover(op))?;
        match p.state {
            PendingState::Committed => return Ok(Applied::Already),
            PendingState::Abandoned => return Err(RouteRefusal::Abandoned(op)),
            PendingState::Active => {}
        }
        let version = RangeEpoch {
            version: op.0,
            conf_version: 0,
        };
        match p.intent.kind() {
            Kind::Split {
                range,
                cut,
                right,
                replicas,
            } => {
                let now = self.current(&range)?;
                let (lo, hi) = now
                    .span
                    .cut(cut)
                    .ok_or(RouteRefusal::ContiguityViolation { at: cut })?;
                if self.ranges.len() >= self.capacity {
                    return Err(RouteRefusal::Full {
                        limit: self.capacity,
                    });
                }
                self.ranges.insert(
                    lo.lo(),
                    RangeDescriptor {
                        span: lo,
                        epoch: version,
                        ..now
                    },
                );
                self.ranges.insert(
                    hi.lo(),
                    RangeDescriptor {
                        range_id: right,
                        span: hi,
                        epoch: version,
                        replicas,
                    },
                );
            }
            Kind::Merge { left, right } => {
                let l = self.current(&left)?;
                let r = self.current(&right)?;
                let span = l
                    .span
                    .join(&r.span)
                    .filter(|s| s.lo() == l.span.lo())
                    .ok_or(RouteRefusal::ContiguityViolation { at: r.span.lo() })?;
                self.ranges.remove(&r.span.lo());
                self.ranges.insert(
                    span.lo(),
                    RangeDescriptor {
                        span,
                        epoch: version,
                        ..l
                    },
                );
            }
        }
        self.pending.insert(
            op,
            Pending {
                state: PendingState::Committed,
                ..p
            },
        );
        Ok(Applied::New)
    }

    /// Record cutover `op` as given up: refused once it is committed.
    pub fn abandon(&mut self, op: OpId) -> Result<Applied, RouteRefusal> {
        let p = self.cutover(op).ok_or(RouteRefusal::NoCutover(op))?;
        match p.state {
            PendingState::Committed => Err(RouteRefusal::Committed(op)),
            PendingState::Abandoned => Ok(Applied::Already),
            PendingState::Active => {
                self.pending.insert(
                    op,
                    Pending {
                        state: PendingState::Abandoned,
                        ..p
                    },
                );
                Ok(Applied::New)
            }
        }
    }

    /// Forget cutover `op`, ended at its groups: refused while it is neither committed nor given
    /// up, since its groups still hold their parts of it.
    pub fn end(&mut self, op: OpId) -> Result<Applied, RouteRefusal> {
        match self.pending.get(&op).map(|p| p.state) {
            None => Ok(Applied::Already),
            Some(PendingState::Active) => Err(RouteRefusal::OutOfStep(op)),
            Some(PendingState::Abandoned | PendingState::Committed) => {
                self.pending.remove(&op);
                Ok(Applied::New)
            }
        }
    }

    /// Replace `seen`'s replicas, if it is the range as the shard keeps it and in no cutover.
    pub fn move_replicas(
        &mut self,
        seen: &RangeDescriptor,
        replicas: Replicas,
    ) -> Result<RangeDescriptor, RouteRefusal> {
        let now = self.current(seen)?;
        self.busy(now.range_id)?;
        let conf_version =
            now.epoch
                .conf_version
                .checked_add(1)
                .ok_or(RouteRefusal::Exhausted {
                    range_id: now.range_id,
                })?;
        let moved = RangeDescriptor {
            replicas,
            epoch: RangeEpoch {
                conf_version,
                ..now.epoch
            },
            ..now
        };
        self.ranges.insert(moved.span.lo(), moved);
        Ok(moved)
    }

    /// Hand the ranges from `cut` on to a new shard, when the root splits this one: `cut` must
    /// begin a range, and no cutover may be under way. Both keep this one's last operation.
    pub fn split_off(&mut self, cut: Pos) -> Result<Self, RouteRefusal> {
        if let Some(p) = self.pending.values().next() {
            return Err(RouteRefusal::Busy {
                range_id: p.intent.source(),
            });
        }
        if !self.ranges.contains_key(&cut) {
            return Err(RouteRefusal::ContiguityViolation { at: cut });
        }
        let (lo, hi) = self
            .span
            .cut(cut)
            .ok_or(RouteRefusal::ContiguityViolation { at: cut })?;
        let upper = self.ranges.split_off(&cut);
        self.span = lo;
        Ok(Self {
            span: hi,
            ranges: upper,
            pending: BTreeMap::new(),
            last_op: self.last_op,
            capacity: self.capacity,
        })
    }

    /// Whether the descriptors cover the shard's span exactly once, each range under its own id.
    pub fn check(&self) -> Result<(), RouteRefusal> {
        let mut next = Some(self.span.lo());
        let mut last = None;
        let mut ids = BTreeSet::new();
        for (lo, d) in &self.ranges {
            if *lo != d.span.lo() || next != Some(d.span.lo()) {
                return Err(RouteRefusal::ContiguityViolation { at: d.span.lo() });
            }
            if !ids.insert(d.range_id) {
                return Err(RouteRefusal::RangeExists(d.range_id));
            }
            next = d.span.hi().checked_add(1);
            last = Some(d.span.hi());
        }
        match last {
            Some(hi) if hi == self.span.hi() => Ok(()),
            _ => Err(RouteRefusal::ContiguityViolation {
                at: last.unwrap_or(self.span.lo()),
            }),
        }
    }
}
