//! A split or a merge as one fenced cutover (docs/design/DISTRIBUTED.md, item 14.2): a span moves
//! from a source group to a target group, copied, then fenced at the source, caught up, committed
//! by one compare-and-set in `Meta2`, and taken up by the target as the source lets it go.
//!
//! The commit point is `Meta2`'s compare-and-set; until it, the cutover can be given up, and after
//! it, it can only finish. The shard keeps each cutover's intent and where it stands at the commit
//! point ([`PendingState`]), and each group's holding ([`crate::reshard::holding`]) keeps its own
//! part, durable with its rows, so a driver that restarts takes a cutover up again from the
//! shard's record alone ([`Cutover::recover`]): every step is idempotent at the group or shard
//! that carries it out, and a step from an operation that has ended there is refused.

use super::{RangeDescriptor, RangeId, Replicas, RouteRefusal};
use crate::reshard::holding::Holding;
use crate::reshard::{OpId, Pos, Refused, Seq, Span};

/// What a cutover does to the directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// `range` splits before `cut`; the positions from `cut` on become `right`, a new range on a
    /// new group with `replicas`.
    Split {
        range: RangeDescriptor,
        cut: Pos,
        right: RangeId,
        replicas: Replicas,
    },
    /// `right`, which begins just after `left` ends, joins `left`.
    Merge {
        left: RangeDescriptor,
        right: RangeDescriptor,
    },
}

/// A cutover as the shard records it before its first step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Intent {
    op: OpId,
    kind: Kind,
    moving: Span,
}

/// Where a cutover stands at its commit point, as `Meta2` keeps it. `Committed` and `Abandoned`
/// are final: each can only end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingState {
    /// Neither committed nor given up: it can still go either way.
    Active,
    /// Given up: it can only go back.
    Abandoned,
    /// Committed: it can only go forward.
    Committed,
}

/// Refuses `op` unless it is newer than `version`: a commit gives the ranges it makes its
/// operation's id as their version, so a range's epoch only grows.
pub(super) fn newer(op: OpId, version: u64) -> Result<(), RouteRefusal> {
    if op.0 > version {
        Ok(())
    } else {
        Err(RouteRefusal::StaleOp { op, version })
    }
}

impl Intent {
    /// Split `range` before `cut`, if both sides keep a position, by an operation newer than it,
    /// onto a range other than it.
    pub fn split(
        op: OpId,
        range: RangeDescriptor,
        cut: Pos,
        right: RangeId,
        replicas: Replicas,
    ) -> Result<Self, RouteRefusal> {
        let (_, moving) = range
            .span
            .cut(cut)
            .ok_or(RouteRefusal::ContiguityViolation { at: cut })?;
        if right == range.range_id {
            return Err(RouteRefusal::SameRange(right));
        }
        newer(op, range.epoch.version)?;
        Ok(Self {
            op,
            kind: Kind::Split {
                range,
                cut,
                right,
                replicas,
            },
            moving,
        })
    }

    /// Merge `right` into `left`, if it is another range beginning just after `left` ends, by an
    /// operation newer than both.
    pub fn merge(
        op: OpId,
        left: RangeDescriptor,
        right: RangeDescriptor,
    ) -> Result<Self, RouteRefusal> {
        if left.span.hi().checked_add(1) != Some(right.span.lo()) {
            return Err(RouteRefusal::ContiguityViolation {
                at: right.span.lo(),
            });
        }
        if left.range_id == right.range_id {
            return Err(RouteRefusal::SameRange(left.range_id));
        }
        newer(op, left.epoch.version.max(right.epoch.version))?;
        Ok(Self {
            op,
            kind: Kind::Merge { left, right },
            moving: right.span,
        })
    }

    #[must_use]
    pub fn op(&self) -> OpId {
        self.op
    }

    #[must_use]
    pub fn kind(&self) -> Kind {
        self.kind
    }

    /// The span that moves.
    #[must_use]
    pub fn moving(&self) -> Span {
        self.moving
    }

    /// The range whose group gives the span up.
    #[must_use]
    pub fn source(&self) -> RangeId {
        match self.kind {
            Kind::Split { range, .. } => range.range_id,
            Kind::Merge { right, .. } => right.range_id,
        }
    }

    /// The range whose group takes the span in.
    #[must_use]
    pub fn target(&self) -> RangeId {
        match self.kind {
            Kind::Split { right, .. } => right,
            Kind::Merge { left, .. } => left.range_id,
        }
    }
}

/// One step of a cutover, carried out by the group or shard it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// The target begins taking the span in.
    Receive,
    /// The target has copied the span's rows.
    Copy,
    /// The source fences the span with an entry in its log: it takes no write there from now.
    Fence,
    /// The target has replayed the source's log through the fence.
    Replay,
    /// `Meta2` commits the new descriptors by compare-and-set: the commit point.
    Commit,
    /// The target takes the span up.
    Activate,
    /// The source lets the span go.
    Release,
    /// `Meta2` records the cutover as given up.
    Abandon,
    /// The source lifts its fence.
    Unfence,
    /// The target throws away what it took in.
    Discard,
    /// `Meta2` forgets the ended cutover.
    End,
}

const FORWARD: [Step; 8] = [
    Step::Receive,
    Step::Copy,
    Step::Fence,
    Step::Replay,
    Step::Commit,
    Step::Activate,
    Step::Release,
    Step::End,
];
const BACK: [Step; 4] = [Step::Abandon, Step::Unfence, Step::Discard, Step::End];
/// The index of [`Step::Commit`] in [`FORWARD`].
const COMMIT: usize = 4;
/// The index of [`Step::Activate`], the first step after the commit, in [`FORWARD`].
const AFTER_COMMIT: usize = COMMIT + 1;
/// The index of [`Step::Unfence`], the first step after the give-up, in [`BACK`].
const AFTER_ABANDON: usize = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Path {
    Forward,
    Back,
}

/// A cutover's driver: the next step on its path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cutover {
    intent: Intent,
    path: Path,
    at: usize,
}

impl Cutover {
    /// A cutover whose intent the shard has just recorded.
    #[must_use]
    pub fn new(intent: Intent) -> Self {
        Self {
            intent,
            path: Path::Forward,
            at: 0,
        }
    }

    /// A restarted driver's cutover, from the shard's record of it: one given up finishes going
    /// back from its first step after the give-up, one committed finishes going forward from its
    /// first step after the commit, and any other runs forward from its first step again.
    #[must_use]
    pub fn recover(intent: Intent, state: PendingState) -> Self {
        let (path, at) = match state {
            PendingState::Abandoned => (Path::Back, AFTER_ABANDON),
            PendingState::Committed => (Path::Forward, AFTER_COMMIT),
            PendingState::Active => (Path::Forward, 0),
        };
        Self { intent, path, at }
    }

    #[must_use]
    pub fn intent(&self) -> &Intent {
        &self.intent
    }

    /// The next step; none once the cutover has ended.
    #[must_use]
    pub fn next(&self) -> Option<Step> {
        match self.path {
            Path::Forward => FORWARD.get(self.at).copied(),
            Path::Back => BACK.get(self.at).copied(),
        }
    }

    /// `step`, the next, is done and durable where it was carried out.
    pub fn done(&mut self, step: Step) -> Result<(), RouteRefusal> {
        if self.next() != Some(step) {
            return Err(RouteRefusal::OutOfStep(self.intent.op));
        }
        self.at = self
            .at
            .checked_add(1)
            .ok_or(RouteRefusal::OutOfStep(self.intent.op))?;
        Ok(())
    }

    /// Give the cutover up: refused once it is committed.
    pub fn abandon(&mut self) -> Result<(), RouteRefusal> {
        match self.path {
            Path::Back => Ok(()),
            Path::Forward if self.at > COMMIT => Err(RouteRefusal::Committed(self.intent.op)),
            Path::Forward => {
                self.path = Path::Back;
                self.at = 0;
                Ok(())
            }
        }
    }

    /// `Meta2` refused [`Step::Abandon`] as committed: the commit was made but its answer was
    /// lost, so the cutover finishes going forward from its first step after the commit.
    pub fn committed_after_all(&mut self) -> Result<(), RouteRefusal> {
        if self.next() != Some(Step::Abandon) {
            return Err(RouteRefusal::OutOfStep(self.intent.op));
        }
        self.path = Path::Forward;
        self.at = AFTER_COMMIT;
        Ok(())
    }

    /// Whether the cutover went through its commit.
    #[must_use]
    pub fn flipped(&self) -> bool {
        self.path == Path::Forward && self.at > COMMIT
    }
}

/// `step`'s change to the holdings of the cutover's `source` and `target` groups, `log` being the
/// position of the source's log it is carried out at; nothing for `Meta2`'s steps. Each is
/// idempotent, and refused once the operation has ended at that group.
pub fn apply(
    step: Step,
    intent: &Intent,
    source: &mut Holding,
    target: &mut Holding,
    log: Seq,
) -> Result<(), Refused> {
    let op = intent.op;
    let moving = intent.moving;
    match step {
        Step::Receive => target.receive(op, moving).map(drop),
        Step::Copy => target.copied(op, Some(moving.hi()), true, log).map(drop),
        Step::Fence => source.fence(op, moving, log).map(drop),
        Step::Replay => target.replayed(op, log).map(drop),
        Step::Activate => target.activate(op),
        Step::Release => source.release(op),
        Step::Unfence => source.unfence(op),
        Step::Discard => target.discard(op),
        Step::Commit | Step::Abandon | Step::End => Ok(()),
    }
}
