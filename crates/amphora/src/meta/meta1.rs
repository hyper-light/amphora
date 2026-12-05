//! The root of the range directory: which `Meta2` shard indexes each span of the key space. It
//! changes only when a shard splits, so every gateway keeps all of it.

use std::collections::{BTreeMap, BTreeSet};

use super::RouteRefusal;
use crate::reshard::{Pos, Span};

/// A `Meta2` shard: one replicated group of the directory's leaves. Ids are never used again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Meta2Id(pub u64);

/// One `Meta2` shard's entry in the root: the span it indexes and the root's version of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Meta2Shard {
    pub id: Meta2Id,
    pub span: Span,
    pub version: u64,
}

/// The root: shards by the first position of their spans, together covering every position
/// exactly once.
#[derive(Debug, Clone)]
pub struct Meta1State {
    shards: BTreeMap<Pos, Meta2Shard>,
    capacity: usize,
}

impl Meta1State {
    /// A root with one shard, `first`, over every position, keeping at most `capacity` shards.
    pub fn new(first: Meta2Id, capacity: usize) -> Result<Self, RouteRefusal> {
        if capacity == 0 {
            return Err(RouteRefusal::Full { limit: capacity });
        }
        let shard = Meta2Shard {
            id: first,
            span: Span::ALL,
            version: 0,
        };
        Ok(Self {
            shards: BTreeMap::from([(Span::ALL.lo(), shard)]),
            capacity,
        })
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.shards.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.shards.is_empty()
    }

    pub fn shards(&self) -> impl Iterator<Item = &Meta2Shard> {
        self.shards.values()
    }

    /// The shard indexing `pos`.
    pub fn locate(&self, pos: Pos) -> Result<Meta2Shard, RouteRefusal> {
        match self.shards.range(..=pos).next_back() {
            Some((_, s)) if s.span.contains(pos) => Ok(*s),
            _ => Err(RouteRefusal::ContiguityViolation { at: pos }),
        }
    }

    /// Split `seen` at `cut`, if it is still the shard as the root keeps it: positions from `cut`
    /// on are indexed by `new`, an id no shard has, from now. Both halves carry the next version.
    pub fn split(
        &mut self,
        seen: Meta2Shard,
        cut: Pos,
        new: Meta2Id,
    ) -> Result<(Meta2Shard, Meta2Shard), RouteRefusal> {
        match self.shards.get(&seen.span.lo()) {
            Some(s) if *s == seen => {}
            Some(s) => {
                return Err(RouteRefusal::StaleRange {
                    expected: s.version,
                    got: seen.version,
                });
            }
            None => return Err(RouteRefusal::ContiguityViolation { at: seen.span.lo() }),
        }
        if self.shards.values().any(|s| s.id == new) {
            return Err(RouteRefusal::ShardExists(new));
        }
        if self.shards.len() >= self.capacity {
            return Err(RouteRefusal::Full {
                limit: self.capacity,
            });
        }
        let (lo, hi) = seen
            .span
            .cut(cut)
            .ok_or(RouteRefusal::ContiguityViolation { at: cut })?;
        let version = seen
            .version
            .checked_add(1)
            .ok_or(RouteRefusal::ContiguityViolation { at: cut })?;
        let left = Meta2Shard {
            id: seen.id,
            span: lo,
            version,
        };
        let right = Meta2Shard {
            id: new,
            span: hi,
            version,
        };
        self.shards.insert(lo.lo(), left);
        self.shards.insert(hi.lo(), right);
        Ok((left, right))
    }

    /// Whether the shards cover every position exactly once, each under its own id.
    pub fn check(&self) -> Result<(), RouteRefusal> {
        let mut next = Some(Span::ALL.lo());
        let mut last = None;
        let mut ids = BTreeSet::new();
        for (lo, s) in &self.shards {
            if *lo != s.span.lo() || next != Some(s.span.lo()) {
                return Err(RouteRefusal::ContiguityViolation { at: s.span.lo() });
            }
            if !ids.insert(s.id) {
                return Err(RouteRefusal::ShardExists(s.id));
            }
            next = s.span.hi().checked_add(1);
            last = Some(s.span.hi());
        }
        match last {
            Some(hi) if hi == Span::ALL.hi() => Ok(()),
            _ => Err(RouteRefusal::ContiguityViolation {
                at: last.unwrap_or(Span::ALL.lo()),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// S14.2.1 (P2-3): a root whose shards share an id fails its check, though they cover every
    /// position exactly once.
    #[test]
    fn s14_2_1_a_root_whose_shards_share_an_id_fails_its_check() {
        let mut root = Meta1State::new(Meta2Id(1), 4).unwrap();
        let (left, right) = root
            .split(root.locate(0).unwrap(), 1 << 63, Meta2Id(2))
            .unwrap();
        root.check().unwrap();
        root.shards.insert(
            right.span.lo(),
            Meta2Shard {
                id: left.id,
                ..right
            },
        );
        assert_eq!(root.check(), Err(RouteRefusal::ShardExists(Meta2Id(1))));
    }
}
