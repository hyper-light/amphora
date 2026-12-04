//! Per-group wedged-on-live-node overlay (`docs/timing.md` §3, item 4).
//!
//! Node-pair liveness ([`Liveness`]) keeps wire traffic `O(1)` in the number of consensus groups a
//! pair of nodes shares, so a single wedged consensus group on an otherwise healthy node does not
//! stop the node's heartbeat stream. [`GroupHealth`] is an opt-in, sans-io, bounded overlay keyed
//! by `(group, peer)` that observes per-group pending work and progress completions against the
//! peer's live node-pair stream without sending any per-group heartbeats and without any hardcoded
//! timer constants:
//! - an idle group (no pending work) is always [`GroupState::Healthy`];
//! - a group with pending work since `since_ns` is flagged [`GroupState::Wedged`] once its wait
//!   exceeds both the peer's measured node-pair freshness horizon (`η + α`, [`crate::PairReport::freshness`])
//!   and the group's own measured completion tail (RFC 6298's `SRTT + max(4·RTTVAR, G)` via
//!   [`FlushTail`]), **only while** the peer remains [`Trust::Trusted`] and its node-pair stream
//!   has delivered at least one fresh heartbeat since the wait began (proving the node is alive
//!   while the group is stuck);
//! - any group progress ([`GroupHealth::note_progress`]) or cleared wait returns the group to
//!   [`GroupState::Healthy`], and a node crash or partition leaves the node-pair detector in
//!   charge instead of blaming individual groups.

use std::collections::BTreeMap;
use std::time::Duration;

use hyper_timing::{FlushTail, Trust};

use crate::{Liveness, PeerId};

/// A consensus group's identity, as the owner names it.
pub type GroupId = u64;

/// The observed health of one consensus group hosted on a live peer ([`GroupHealth`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum GroupState {
    /// The group has no stalled work, or its peer is not yet proven live past the derived
    /// threshold.
    #[default]
    Healthy,
    /// The group has pending work without progress longer than the peer's measured freshness
    /// horizon (and the group's own measured progress tail, if any) while the peer's node-pair
    /// stream remains trusted and advancing.
    Wedged,
}

/// Why a [`GroupHealth`] operation was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupRefusal {
    /// The capacity passed to [`GroupHealth::new`] is zero.
    Limits,
    /// The overlay already tracks its maximum number of `(group, peer)` pairs.
    TooManyEntries,
}

impl std::fmt::Display for GroupRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self, f)
    }
}

impl std::error::Error for GroupRefusal {}

/// A group health transition reported by [`GroupHealth::poll`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GroupChange {
    /// The consensus group that transitioned.
    pub group: GroupId,
    /// The peer node hosting that group's replica.
    pub peer: PeerId,
    /// The group's new state.
    pub state: GroupState,
    /// When the transition was observed, nanoseconds on the caller's clock.
    pub at_ns: u64,
}

/// Pending work waiting on a peer for one group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Pending {
    /// When the oldest unprogressed work started, nanoseconds on the caller's clock.
    since_ns: u64,
    /// Heartbeats already taken from the peer on the node-pair stream when this wait started.
    taken: u64,
}

/// Per-`(group, peer)` state inside [`GroupHealth`].
#[derive(Debug, Default)]
struct Entry {
    state: GroupState,
    pending: Option<Pending>,
    /// Last observed monotonic peer incarnation (`Liveness::observed_run`), used to detect peer
    /// restarts and clear stale pending/wedged state from a previous process run.
    run: Option<u64>,
    /// A peer restart was observed in [`GroupHealth::note_pending`] while this entry was
    /// [`GroupState::Wedged`]: the next [`GroupHealth::poll`] must emit [`GroupState::Healthy`]
    /// without discarding the new incarnation's pending work.
    recovery_owed: bool,
    /// RFC 6298 tail over healthy progress completions of this `(group, peer)`.
    progress_tail: FlushTail,
}

/// Outcome of comparing a peer's currently observed incarnation against an entry's stored run.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RunCheck {
    /// Same incarnation (or no incarnation observed yet); proceed with wedge judgement.
    Same,
    /// Peer restarted on a new incarnation; stale pending work was cleared and `Option` carries
    /// `Some(GroupState::Healthy)` if a prior [`GroupState::Wedged`] state was cleared.
    Restarted(Option<GroupState>),
}

impl Entry {
    /// Checks whether `observed` reflects a new peer incarnation, clearing stale pending work and
    /// recovering any prior [`GroupState::Wedged`] state on restart.
    fn check_run(&mut self, observed: Option<u64>) -> RunCheck {
        let Some(current) = observed else {
            return RunCheck::Same;
        };
        match self.run {
            Some(prev) if prev != current => {
                self.run = Some(current);
                self.pending = None;
                self.recovery_owed = false;
                let transition = if self.state == GroupState::Wedged {
                    self.state = GroupState::Healthy;
                    Some(GroupState::Healthy)
                } else {
                    None
                };
                RunCheck::Restarted(transition)
            }
            None => {
                self.run = Some(current);
                RunCheck::Same
            }
            Some(_) => RunCheck::Same,
        }
    }

    /// Evaluates whether this entry transitions between [`GroupState::Healthy`] and
    /// [`GroupState::Wedged`] at `now_ns` given the peer's live node-pair state.
    fn judge(&mut self, peer: PeerId, now_ns: u64, liveness: &Liveness) -> Option<GroupState> {
        if let RunCheck::Restarted(transition) = self.check_run(liveness.observed_run(peer)) {
            return transition;
        }
        if self.recovery_owed {
            self.recovery_owed = false;
            self.state = GroupState::Healthy;
            return Some(GroupState::Healthy);
        }
        if self.state == GroupState::Wedged {
            return None;
        }
        let pending = self.pending.as_mut()?;
        if !matches!(liveness.trust(peer), Some(Trust::Trusted { .. })) {
            return None;
        }
        let report = liveness.report(peer)?;
        let freshness = report.freshness?;
        // A detach/reattach recreates the peer's pair with `taken` reset to 0: re-baseline
        // immediately so the next fresh heartbeat proves liveness instead of waiting for `taken`
        // to catch up to the pre-detach count.
        if report.taken < pending.taken {
            pending.taken = report.taken;
            return None;
        }
        if report.taken == pending.taken {
            return None;
        }
        let granularity = liveness.granularity().unwrap_or(Duration::ZERO);
        let threshold = self
            .progress_tail
            .tail(granularity)
            .map_or(freshness, |tail| tail.max(freshness));
        let waited = Duration::from_nanos(now_ns.saturating_sub(pending.since_ns));
        if waited > threshold {
            self.state = GroupState::Wedged;
            Some(GroupState::Wedged)
        } else {
            None
        }
    }
}

/// Opt-in, bounded per-group health overlay detecting a single wedged group on an otherwise
/// healthy peer without adding any per-group wire traffic (`docs/timing.md` §3, item 4).
#[derive(Debug)]
pub struct GroupHealth {
    max_entries: usize,
    entries: BTreeMap<(GroupId, PeerId), Entry>,
}

impl GroupHealth {
    /// Creates an empty overlay bounded to at most `max_entries` `(group, peer)` entries.
    pub fn new(max_entries: usize) -> Result<Self, GroupRefusal> {
        if max_entries == 0 {
            return Err(GroupRefusal::Limits);
        }
        Ok(Self {
            max_entries,
            entries: BTreeMap::new(),
        })
    }

    /// Maximum `(group, peer)` entries this overlay holds.
    pub fn capacity(&self) -> usize {
        self.max_entries
    }

    /// Number of tracked `(group, peer)` entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether no `(group, peer)` entries are tracked.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Registers `(group, peer)` for tracking; idempotent if already present.
    pub fn track(&mut self, group: GroupId, peer: PeerId) -> Result<(), GroupRefusal> {
        let key = (group, peer);
        if !self.entries.contains_key(&key) {
            if self.entries.len() >= self.max_entries {
                return Err(GroupRefusal::TooManyEntries);
            }
            self.entries.insert(key, Entry::default());
        }
        Ok(())
    }

    /// Stops tracking `(group, peer)`. Returns whether an entry was removed.
    pub fn untrack(&mut self, group: GroupId, peer: PeerId) -> bool {
        self.entries.remove(&(group, peer)).is_some()
    }

    /// Removes all tracked entries referencing `peer` (for example after detaching `peer`).
    pub fn untrack_peer(&mut self, peer: PeerId) {
        self.entries
            .retain(|&(_, entry_peer), _| entry_peer != peer);
    }

    /// Records that `(group, peer)` has pending work waiting on `peer` since `since_ns`, tracking
    /// `(group, peer)` if not yet registered. Keeps the oldest pending timestamp if work is
    /// already pending so queued follow-up work cannot reset a wedged wait.
    pub fn note_pending(
        &mut self,
        group: GroupId,
        peer: PeerId,
        since_ns: u64,
        liveness: &Liveness,
    ) -> Result<(), GroupRefusal> {
        self.track(group, peer)?;
        let Some(entry) = self.entries.get_mut(&(group, peer)) else {
            return Ok(());
        };
        let observed_run = liveness.observed_run(peer);
        let restarted = match (entry.run, observed_run) {
            (Some(prev), Some(current)) => prev != current,
            (None, Some(current)) => {
                entry.run = Some(current);
                false
            }
            _ => false,
        };
        // On a peer restart, anchor the new run and record its fresh pending work cleanly; if
        // the prior incarnation was `Wedged`, remember that `poll` still owes a `Healthy`
        // transition without wiping the new run's pending work.
        if restarted {
            entry.run = observed_run;
            let taken = liveness.report(peer).map_or(0, |report| report.taken);
            entry.pending = Some(Pending { since_ns, taken });
            if entry.state == GroupState::Wedged {
                entry.recovery_owed = true;
            }
            return Ok(());
        }
        match entry.pending.as_mut() {
            Some(pending) => {
                pending.since_ns = pending.since_ns.min(since_ns);
            }
            None => {
                let taken = liveness.report(peer).map_or(0, |report| report.taken);
                entry.pending = Some(Pending { since_ns, taken });
            }
        }
        Ok(())
    }

    /// Records forward progress on `(group, peer)` at `now_ns`: clears the pending wait, folds
    /// healthy completion latency into the group's progress tail, and returns
    /// `Some(GroupState::Healthy)` if the group was previously [`GroupState::Wedged`].
    pub fn note_progress(
        &mut self,
        group: GroupId,
        peer: PeerId,
        now_ns: u64,
    ) -> Option<GroupState> {
        let entry = self.entries.get_mut(&(group, peer))?;
        let was_wedged = entry.state == GroupState::Wedged;
        if let Some(pending) = entry.pending.take()
            && !was_wedged
        {
            entry.progress_tail.on_flush(pending.since_ns, now_ns);
        }
        if was_wedged {
            entry.state = GroupState::Healthy;
            entry.recovery_owed = false;
            Some(GroupState::Healthy)
        } else {
            None
        }
    }

    /// Clears pending work for `(group, peer)` without folding a completion latency sample (for
    /// example after cancellation or leadership transfer). Returns `Some(GroupState::Healthy)` if
    /// the group was previously [`GroupState::Wedged`].
    pub fn clear_pending(&mut self, group: GroupId, peer: PeerId) -> Option<GroupState> {
        let entry = self.entries.get_mut(&(group, peer))?;
        entry.pending = None;
        if entry.state == GroupState::Wedged {
            entry.state = GroupState::Healthy;
            entry.recovery_owed = false;
            Some(GroupState::Healthy)
        } else {
            None
        }
    }

    /// Evaluates every tracked `(group, peer)` at `now_ns` against `liveness`, replacing `out`
    /// with any state transitions observed. Allocates nothing once `out` has capacity.
    pub fn poll(&mut self, now_ns: u64, liveness: &Liveness, out: &mut Vec<GroupChange>) {
        out.clear();
        for (&(group, peer), entry) in &mut self.entries {
            if let Some(state) = entry.judge(peer, now_ns, liveness) {
                out.push(GroupChange {
                    group,
                    peer,
                    state,
                    at_ns: now_ns,
                });
            }
        }
    }

    /// Current health state of `(group, peer)`, or `None` if not tracked.
    pub fn state(&self, group: GroupId, peer: PeerId) -> Option<GroupState> {
        self.entries.get(&(group, peer)).map(|entry| entry.state)
    }

    /// Currently [`GroupState::Wedged`] `(group, peer)` pairs, in deterministic key order.
    pub fn wedged(&self) -> impl Iterator<Item = (GroupId, PeerId)> + '_ {
        self.entries
            .iter()
            .filter(|(_, entry)| entry.state == GroupState::Wedged)
            .map(|(&key, _)| key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Change, Output, Settings, Write};
    use hyper_timing::Exposure;

    const MS: u64 = 1_000_000;

    #[derive(Default)]
    struct Sink {
        beats: Vec<(PeerId, Vec<u8>)>,
        changes: Vec<Change>,
        flushes: usize,
    }

    impl Output for Sink {
        fn heartbeat(&mut self, peer: PeerId, message: &[u8]) {
            self.beats.push((peer, message.to_vec()));
        }
        fn flush(&mut self) {
            self.flushes += 1;
        }
        fn change(&mut self, change: Change) {
            self.changes.push(change);
        }
    }

    fn configured_pair(groups: u32) -> (Liveness, Liveness, u64) {
        let mut history = Exposure::new();
        history.on_exposure(Duration::from_secs(3_600));
        let make = |local: PeerId| {
            let mut liveness = Liveness::new(Settings {
                local,
                run: 1,
                max_peers: 8,
                history,
                resolution: Duration::from_nanos(1),
            })
            .unwrap();
            liveness.on_durable(Write::Log, 1_000, 101_000);
            liveness
        };
        let mut a = make(1);
        let mut b = make(2);
        for _ in 0..groups {
            a.attach(2).unwrap();
            b.attach(1).unwrap();
        }
        a.set_election(2, Duration::from_millis(5)).unwrap();
        b.set_election(1, Duration::from_millis(5)).unwrap();

        let mut now = MS;
        let mut sink_a = Sink::default();
        let mut sink_b = Sink::default();
        for step in 0..400u64 {
            let wake_a = a.wake();
            let wake_b = b.wake();
            let next = [wake_a, wake_b]
                .into_iter()
                .flatten()
                .min()
                .unwrap_or(now)
                .max(now);
            if let Some(w) = wake_a
                && next >= w
            {
                a.on_wait(w, next + 50_000);
            }
            if let Some(w) = wake_b
                && next >= w
            {
                b.on_wait(w, next + 50_000);
            }
            now = next + 50_000;
            let flush = 100_000 + (step % 5) * 10_000;
            a.on_durable(Write::Log, now, now + flush);
            b.on_durable(Write::Log, now, now + flush);
            now += flush;

            sink_a.beats.clear();
            sink_a.flushes = 0;
            sink_b.beats.clear();
            sink_b.flushes = 0;
            a.poll(now, &mut sink_a);
            b.poll(now, &mut sink_b);
            if sink_a.flushes > 0 {
                a.on_durable(Write::Liveness, now, now + flush);
                a.poll(now + flush, &mut sink_a);
            }
            if sink_b.flushes > 0 {
                b.on_durable(Write::Liveness, now, now + flush);
                b.poll(now + flush, &mut sink_b);
            }
            let rtt = 200_000 + (step % 7) * 20_000;
            for (_, msg) in sink_a.beats.drain(..) {
                let _ = b.on_heartbeat(1, &msg, now + rtt, &mut Sink::default());
            }
            for (_, msg) in sink_b.beats.drain(..) {
                let _ = a.on_heartbeat(2, &msg, now + rtt, &mut Sink::default());
            }
            now += rtt;
            if a.configuration(2).is_some() && matches!(a.trust(2), Some(Trust::Trusted { .. })) {
                return (a, b, now);
            }
        }
        panic!("pair did not configure");
    }

    fn exchange_once(a: &mut Liveness, b: &mut Liveness, now: &mut u64) {
        let wake_a = a.wake();
        let wake_b = b.wake();
        let next = [wake_a, wake_b]
            .into_iter()
            .flatten()
            .min()
            .unwrap_or(*now + MS)
            .max(*now);
        if let Some(w) = wake_a
            && next >= w
        {
            a.on_wait(w, next + 50_000);
        }
        if let Some(w) = wake_b
            && next >= w
        {
            b.on_wait(w, next + 50_000);
        }
        *now = next + 50_000;
        let flush = 100_000;
        a.on_durable(Write::Log, *now, *now + flush);
        b.on_durable(Write::Log, *now, *now + flush);
        *now += flush;
        let mut sink_a = Sink::default();
        let mut sink_b = Sink::default();
        a.poll(*now, &mut sink_a);
        b.poll(*now, &mut sink_b);
        if sink_a.flushes > 0 {
            a.on_durable(Write::Liveness, *now, *now + flush);
            a.poll(*now + flush, &mut sink_a);
        }
        if sink_b.flushes > 0 {
            b.on_durable(Write::Liveness, *now, *now + flush);
            b.poll(*now + flush, &mut sink_b);
        }
        let rtt = 200_000;
        for (_, msg) in sink_a.beats {
            let _ = b.on_heartbeat(1, &msg, *now + rtt, &mut Sink::default());
        }
        for (_, msg) in sink_b.beats {
            let _ = a.on_heartbeat(2, &msg, *now + rtt, &mut Sink::default());
        }
        *now += rtt;
    }

    /// `GroupHealth` flags one wedged group on a healthy node without suspecting the node or
    /// sibling groups, keeps node-pair traffic strictly `O(1)` in group count, and recovers
    /// cleanly when the group resumes progress.
    #[test]
    fn group_health_flags_one_wedged_group_without_suspecting_node_or_siblings() {
        let (mut a, mut b, mut now) = configured_pair(3);
        let mut health = GroupHealth::new(8).unwrap();
        let freshness_ns = a.report(2).unwrap().freshness.unwrap().as_nanos() as u64;
        assert!(freshness_ns > 0);
        assert_eq!(a.report(2).unwrap().groups, 3);

        // Groups 1 and 2 have pending work; group 3 is idle.
        let started = now;
        health.note_pending(1, 2, started, &a).unwrap();
        health.note_pending(2, 2, started, &a).unwrap();
        health.track(3, 2).unwrap();

        let mut changes = Vec::new();
        let sent_before = b.report(1).unwrap().sent;
        // Keep the node-pair stream healthy past `freshness_ns` (allowing for adaptive interval
        // moves), while group 2 keeps making progress and group 1 stays wedged.
        for _ in 0..200 {
            exchange_once(&mut a, &mut b, &mut now);
            // Sibling group 2 completes work and queues fresh work each turn.
            assert_eq!(health.note_progress(2, 2, now), None);
            health.note_pending(2, 2, now, &a).unwrap();
            health.poll(now, &a, &mut changes);
            if health.state(1, 2) == Some(GroupState::Wedged) {
                break;
            }
        }
        assert_eq!(health.state(1, 2), Some(GroupState::Wedged));
        assert_eq!(health.state(2, 2), Some(GroupState::Healthy));
        assert_eq!(health.state(3, 2), Some(GroupState::Healthy));
        assert_eq!(health.wedged().collect::<Vec<_>>(), vec![(1, 2)]);
        assert!(
            matches!(a.trust(2), Some(Trust::Trusted { .. })),
            "the peer node itself remains trusted"
        );
        assert!(
            changes.contains(&GroupChange {
                group: 1,
                peer: 2,
                state: GroupState::Wedged,
                at_ns: now,
            }),
            "wedged transition emitted: {changes:?}"
        );
        // Node-pair stream sent only normal O(1) heartbeats, never per-group probes.
        assert!(b.report(1).unwrap().sent > sent_before);

        // Polling again emits no duplicate transition while group 1 remains wedged.
        health.poll(now + MS, &a, &mut changes);
        assert!(changes.is_empty());

        // Group 1 recovers as soon as progress arrives.
        assert_eq!(
            health.note_progress(1, 2, now + 2 * MS),
            Some(GroupState::Healthy)
        );
        assert_eq!(health.state(1, 2), Some(GroupState::Healthy));
        assert!(health.wedged().next().is_none());
    }

    /// When the peer node itself stops heartbeating (crashes or partitions), `GroupHealth` does
    /// not falsely blame an individual group, and bounded capacity limits return typed refusals.
    #[test]
    fn group_health_ignores_node_crash_and_enforces_bounds() {
        assert_eq!(GroupHealth::new(0).err(), Some(GroupRefusal::Limits));
        let mut health = GroupHealth::new(2).unwrap();
        assert_eq!(health.capacity(), 2);
        assert!(health.is_empty());
        health.track(1, 2).unwrap();
        health.track(2, 2).unwrap();
        assert_eq!(health.track(3, 2), Err(GroupRefusal::TooManyEntries));
        assert!(health.untrack(2, 2));
        health.track(3, 2).unwrap();
        health.untrack_peer(2);
        assert!(health.is_empty());

        let (mut a, _b, now) = configured_pair(1);
        let freshness_ns = a.report(2).unwrap().freshness.unwrap().as_nanos() as u64;
        health.note_pending(1, 2, now, &a).unwrap();

        // Peer 2 crashes immediately: no more heartbeats arrive from peer 2, so `taken` never
        // increases and `a` suspects peer 2 at its freshness point.
        let mut changes = Vec::new();
        let after = now + freshness_ns + 5 * MS;
        a.on_durable(Write::Log, after - 1_000, after);
        let mut sink = Sink::default();
        a.poll(after, &mut sink);
        assert_eq!(a.trust(2), Some(Trust::Suspected));
        health.poll(after, &a, &mut changes);
        assert!(changes.is_empty());
        assert_eq!(
            health.state(1, 2),
            Some(GroupState::Healthy),
            "node crash is handled by Liveness, not flagged as wedged-on-live-node"
        );
    }

    /// Detaching and reattaching a peer resets `Pair::taken` to 0: `GroupHealth` re-baselines
    /// `pending.taken` immediately instead of waiting for `taken` to climb back past the old count.
    #[test]
    fn group_health_rebaselines_taken_after_detach_reattach() {
        let (mut a, mut b, mut now) = configured_pair(1);
        // Accumulate a large pre-detach `taken` count so any failure to re-baseline would blind
        // `GroupHealth` for hundreds of heartbeats after reattach.
        for _ in 0..250 {
            exchange_once(&mut a, &mut b, &mut now);
        }
        let old_taken = a.report(2).unwrap().taken;
        assert!(
            old_taken >= 200,
            "expected high pre-detach taken count, got {old_taken}"
        );

        let mut health = GroupHealth::new(4).unwrap();
        health.note_pending(1, 2, now, &a).unwrap();

        // Detach and reattach peer 2 on both sides (same run = 1), resetting `report.taken` to 0.
        a.detach(2).unwrap();
        b.detach(1).unwrap();
        a.attach(2).unwrap();
        b.attach(1).unwrap();
        a.set_election(2, Duration::from_millis(5)).unwrap();
        b.set_election(1, Duration::from_millis(5)).unwrap();

        let mut changes = Vec::new();
        for _ in 0..400 {
            exchange_once(&mut a, &mut b, &mut now);
            health.poll(now, &a, &mut changes);
            if health.state(1, 2) == Some(GroupState::Wedged) {
                break;
            }
        }
        assert_eq!(health.state(1, 2), Some(GroupState::Wedged));
        assert!(
            a.report(2).unwrap().taken < old_taken,
            "must detect wedge well before taken ({}) climbs back past pre-detach count ({old_taken})",
            a.report(2).unwrap().taken
        );
    }

    /// A peer restart (`observed_run` advancing) clears stale pre-restart `pending` work so the
    /// group does not falsely flip `Wedged`, AND clears a prior `Wedged` state back to `Healthy`.
    #[test]
    fn group_health_clears_pending_and_wedged_on_peer_restart() {
        let (mut a, mut b, mut now) = configured_pair(2);
        let mut health = GroupHealth::new(8).unwrap();
        // Drive group 1 into `GroupState::Wedged` on peer 2 (run = 1), while group 2 has fresh
        // pending work that has not yet wedged.
        health.note_pending(1, 2, now, &a).unwrap();
        let mut changes = Vec::new();
        for _ in 0..200 {
            exchange_once(&mut a, &mut b, &mut now);
            health.poll(now, &a, &mut changes);
            if health.state(1, 2) == Some(GroupState::Wedged) {
                break;
            }
        }
        assert_eq!(health.state(1, 2), Some(GroupState::Wedged));
        health.note_pending(2, 2, now, &a).unwrap();
        assert_eq!(health.state(2, 2), Some(GroupState::Healthy));

        // Peer 2 crashes for longer than freshness and restarts on run = 2.
        let freshness_ns = a.report(2).unwrap().freshness.unwrap().as_nanos() as u64;
        now += freshness_ns + 10 * MS;
        let mut history = Exposure::new();
        history.on_exposure(Duration::from_secs(3_600));
        let mut b_restarted = Liveness::new(Settings {
            local: 2,
            run: 2,
            max_peers: 8,
            history,
            resolution: Duration::from_nanos(1),
        })
        .unwrap();
        b_restarted.on_durable(Write::Log, now - 100_000, now);
        b_restarted.attach(1).unwrap();
        b_restarted.attach(1).unwrap();
        b_restarted
            .set_election(1, Duration::from_millis(5))
            .unwrap();

        // Exchange heartbeats so `a` observes peer 2's new run = 2.
        let mut cleared_group1 = false;
        for _ in 0..200 {
            exchange_once(&mut a, &mut b_restarted, &mut now);
            health.poll(now, &a, &mut changes);
            for &c in &changes {
                if c.group == 1 && c.peer == 2 && c.state == GroupState::Healthy {
                    cleared_group1 = true;
                }
                assert_ne!(
                    (c.group, c.state),
                    (2, GroupState::Wedged),
                    "stale pre-restart pending on group 2 must NEVER falsely trigger Wedged"
                );
            }
            if cleared_group1 && matches!(a.trust(2), Some(Trust::Trusted { .. })) {
                break;
            }
        }
        assert_eq!(a.observed_run(2), Some(2));
        assert!(
            cleared_group1,
            "peer restart must emit GroupState::Healthy for previously wedged group 1"
        );
        assert_eq!(health.state(1, 2), Some(GroupState::Healthy));
        assert_eq!(health.state(2, 2), Some(GroupState::Healthy));
        assert!(health.wedged().next().is_none());
    }

    /// `Wedged(run=1) -> restart(run=2) -> note_pending(before poll) -> poll`:
    /// the first `poll` emits `GroupState::Healthy` WITHOUT discarding the new run's pending work,
    /// so subsequent polls still detect a genuine `GroupState::Wedged` on `run=2`.
    #[test]
    fn group_health_note_pending_after_restart_before_poll_preserves_new_run_pending() {
        let (mut a, mut b, mut now) = configured_pair(1);
        let mut health = GroupHealth::new(4).unwrap();
        health.note_pending(1, 2, now, &a).unwrap();

        // Drive group 1 to Wedged on peer 2 (run = 1).
        let mut changes = Vec::new();
        for _ in 0..200 {
            exchange_once(&mut a, &mut b, &mut now);
            health.poll(now, &a, &mut changes);
            if health.state(1, 2) == Some(GroupState::Wedged) {
                break;
            }
        }
        assert_eq!(health.state(1, 2), Some(GroupState::Wedged));

        // Peer 2 restarts on run = 2 and exchanges enough heartbeats for `a` to observe run = 2
        // and trust peer 2 again BEFORE `health.poll` is called.
        let freshness_ns = a.report(2).unwrap().freshness.unwrap().as_nanos() as u64;
        now += freshness_ns + 10 * MS;
        let mut history = Exposure::new();
        history.on_exposure(Duration::from_secs(3_600));
        let mut b_restarted = Liveness::new(Settings {
            local: 2,
            run: 2,
            max_peers: 8,
            history,
            resolution: Duration::from_nanos(1),
        })
        .unwrap();
        b_restarted.on_durable(Write::Log, now - 100_000, now);
        b_restarted.attach(1).unwrap();
        b_restarted
            .set_election(1, Duration::from_millis(5))
            .unwrap();
        for _ in 0..200 {
            exchange_once(&mut a, &mut b_restarted, &mut now);
            if a.observed_run(2) == Some(2) && matches!(a.trust(2), Some(Trust::Trusted { .. })) {
                break;
            }
        }
        assert_eq!(a.observed_run(2), Some(2));

        // Caller records fresh pending work on run = 2 BEFORE polling `GroupHealth`!
        health.note_pending(1, 2, now, &a).unwrap();

        // First poll MUST emit Healthy (clearing run 1's Wedged) without wiping run 2's pending.
        health.poll(now, &a, &mut changes);
        assert_eq!(
            changes,
            vec![GroupChange {
                group: 1,
                peer: 2,
                state: GroupState::Healthy,
                at_ns: now,
            }]
        );
        assert_eq!(health.state(1, 2), Some(GroupState::Healthy));

        // Subsequent polls with no progress on run = 2 MUST detect Wedged on run = 2!
        for _ in 0..200 {
            exchange_once(&mut a, &mut b_restarted, &mut now);
            health.poll(now, &a, &mut changes);
            if health.state(1, 2) == Some(GroupState::Wedged) {
                break;
            }
        }
        assert_eq!(
            health.state(1, 2),
            Some(GroupState::Wedged),
            "new run's pending work queued before poll must not be lost on recovery"
        );
    }
}
