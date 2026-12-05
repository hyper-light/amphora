//! One `Meta2` shard: the leaf descriptors of the ranges in its span, and the cutovers under way
//! among them. A descriptor changes only by a compare-and-set on the descriptor the caller saw, so
//! a driver acting on a stale view changes nothing.

use std::collections::BTreeMap;

use super::split::{Intent, Kind};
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
    pub abandoned: bool,
}

/// A shard: descriptors by their first position, covering its span exactly once.
#[derive(Debug, Clone)]
pub struct Meta2State {
    span: Span,
    ranges: BTreeMap<Pos, RangeDescriptor>,
    pending: BTreeMap<OpId, Pending>,
    capacity: usize,
}

impl Meta2State {
    /// A shard over `ranges`, which must cover `span` exactly once, keeping at most `capacity`
    /// descriptors (the shell derives it from the shard's memory budget).
    pub fn restore(
        span: Span,
        ranges: impl IntoIterator<Item = RangeDescriptor>,
        capacity: usize,
    ) -> Result<Self, RouteRefusal> {
        let mut map = BTreeMap::new();
        for d in ranges {
            if map.len() >= capacity {
                return Err(RouteRefusal::Full { limit: capacity });
            }
            if map.insert(d.span.lo(), d).is_some() {
                return Err(RouteRefusal::ContiguityViolation { at: d.span.lo() });
            }
        }
        let shard = Self {
            span,
            ranges: map,
            pending: BTreeMap::new(),
            capacity,
        };
        shard.check()?;
        Ok(shard)
    }

    #[must_use]
    pub fn span(&self) -> Span {
        self.span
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

    fn busy(&self, range: RangeId, op: OpId) -> Result<(), RouteRefusal> {
        let taken = self.pending.values().any(|p| {
            p.intent.op() != op && (p.intent.source() == range || p.intent.target() == range)
        });
        if taken {
            Err(RouteRefusal::Busy { range_id: range })
        } else {
            Ok(())
        }
    }

    /// Record `intent` before its cutover's first step, if the ranges it names are as the shard
    /// keeps them and in no other cutover.
    pub fn begin(&mut self, intent: Intent) -> Result<Applied, RouteRefusal> {
        if let Some(p) = self.pending.get(&intent.op()) {
            return if p.intent == intent {
                Ok(Applied::Already)
            } else {
                Err(RouteRefusal::Busy {
                    range_id: p.intent.source(),
                })
            };
        }
        match intent.kind() {
            Kind::Split { range, right, .. } => {
                self.current(&range)?;
                if self.ranges.values().any(|d| d.range_id == right) {
                    return Err(RouteRefusal::Busy { range_id: right });
                }
            }
            Kind::Merge { left, right } => {
                self.current(&left)?;
                self.current(&right)?;
            }
        }
        self.busy(intent.source(), intent.op())?;
        self.busy(intent.target(), intent.op())?;
        if self.pending.len() >= self.capacity {
            return Err(RouteRefusal::Full {
                limit: self.capacity,
            });
        }
        self.pending.insert(
            intent.op(),
            Pending {
                intent,
                abandoned: false,
            },
        );
        Ok(Applied::New)
    }

    /// The shard's record of cutover `op`, if it is under way.
    #[must_use]
    pub fn cutover(&self, op: OpId) -> Option<Pending> {
        self.pending.get(&op).copied()
    }

    /// Whether `intent`'s compare-and-set has been made: the range it leaves carries its
    /// operation. Asked only while the cutover is under way, when no other one can change its
    /// ranges ([`Meta2State::begin`]).
    #[must_use]
    pub fn committed(&self, intent: &Intent) -> bool {
        let (at, id, hi) = match intent.kind() {
            Kind::Split { right, .. } => (intent.moving().lo(), right, intent.moving().hi()),
            Kind::Merge { left, right } => (left.span.lo(), left.range_id, right.span.hi()),
        };
        self.lookup(at).is_ok_and(|d| {
            d.range_id == id && d.epoch.version == intent.op().0 && d.span.hi() == hi
        })
    }

    /// Cutover `op`'s compare-and-set: the commit point.
    pub fn commit(&mut self, op: OpId) -> Result<Applied, RouteRefusal> {
        let p = self.cutover(op).ok_or(RouteRefusal::NoCutover(op))?;
        if self.committed(&p.intent) {
            return Ok(Applied::Already);
        }
        if p.abandoned {
            return Err(RouteRefusal::Abandoned(op));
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
        Ok(Applied::New)
    }

    /// Record cutover `op` as given up: refused once it is committed.
    pub fn abandon(&mut self, op: OpId) -> Result<Applied, RouteRefusal> {
        let p = self.cutover(op).ok_or(RouteRefusal::NoCutover(op))?;
        if self.committed(&p.intent) {
            return Err(RouteRefusal::Committed(op));
        }
        if p.abandoned {
            return Ok(Applied::Already);
        }
        self.pending.insert(
            op,
            Pending {
                abandoned: true,
                ..p
            },
        );
        Ok(Applied::New)
    }

    /// Forget cutover `op`, ended at its groups.
    pub fn end(&mut self, op: OpId) -> Applied {
        match self.pending.remove(&op) {
            Some(_) => Applied::New,
            None => Applied::Already,
        }
    }

    /// Replace `seen`'s replicas, if it is the range as the shard keeps it and in no cutover.
    pub fn move_replicas(
        &mut self,
        seen: &RangeDescriptor,
        replicas: Replicas,
    ) -> Result<RangeDescriptor, RouteRefusal> {
        let now = self.current(seen)?;
        self.busy(now.range_id, OpId(0))?;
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
    /// begin a range, and no cutover may be under way.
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
            capacity: self.capacity,
        })
    }

    /// Whether the descriptors cover the shard's span exactly once.
    pub fn check(&self) -> Result<(), RouteRefusal> {
        let mut next = Some(self.span.lo());
        let mut last = None;
        for (lo, d) in &self.ranges {
            if *lo != d.span.lo() || next != Some(d.span.lo()) {
                return Err(RouteRefusal::ContiguityViolation { at: d.span.lo() });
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
