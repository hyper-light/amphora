//! The submits waiting behind the owner's prepared write (AUDIT 6 item 2): first come, first
//! served, and found by deadline. The owner asks for the soonest deadline and the expired every
//! step; ordered by deadline beside their order of arrival, each costs O(log N) in the waiting,
//! not a scan and a rotation of the whole queue.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

pub(super) struct Waiting<T> {
    /// Each by its place in line, with its arrival: a submit moved back to the front takes a
    /// place before the first.
    line: BTreeMap<i64, (Instant, u64, T)>,
    /// The same places by deadline, ties in line order.
    deadlines: BTreeSet<(Instant, i64)>,
    /// The submits that came to the back of the line so far: each is numbered by it as it comes,
    /// from 1. One moved back to the front is numbered 0: it came before any still waiting.
    arrivals: u64,
    /// One past the arrivals as the owner last asked for a read barrier (`fence`): a submit
    /// numbered below it was waiting then, so that barrier was asked for after it came.
    fenced: u64,
    /// One past the arrivals as the owner took its first input but a submit since that barrier
    /// (`cut`), if it took one: a submit numbered from it on came behind that input.
    cut: Option<u64>,
    /// [`Waiting::changes`].
    changes: u64,
}

impl<T> Waiting<T> {
    pub(super) fn new() -> Self {
        Self {
            line: BTreeMap::new(),
            deadlines: BTreeSet::new(),
            arrivals: 0,
            fenced: 0,
            cut: None,
            changes: 0,
        }
    }

    /// Moves with every change to the line but an item joining at its back: while it stands, the
    /// items first in line are the ones that were.
    pub(super) fn changes(&self) -> u64 {
        self.changes
    }

    fn changed(&mut self) {
        self.changes = self.changes.wrapping_add(1);
    }

    /// Those waiting, in line order.
    pub(super) fn iter(&self) -> impl Iterator<Item = &T> {
        self.line.values().map(|(_, _, item)| item)
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.line.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.line.is_empty()
    }

    /// `item`, due by `until`, last in line.
    pub(super) fn push_back(&mut self, until: Instant, item: T) {
        let place = match self.line.last_key_value() {
            None => 0,
            Some((last, _)) => match last.checked_add(1) {
                Some(place) => place,
                None => self.renumbered().saturating_add(1),
            },
        };
        // 2^64 arrivals: past them every arrival is numbered alike, and none counts as fenced.
        self.arrivals = self.arrivals.saturating_add(1);
        self.insert(place, until, self.arrivals, item);
    }

    /// `item`, due by `until`, first in line.
    pub(super) fn push_front(&mut self, until: Instant, item: T) {
        let place = match self.line.first_key_value() {
            None => 0,
            Some((first, _)) => match first.checked_sub(1) {
                Some(place) => place,
                None => {
                    // Renumbered from 0, the first stands at 0 and -1 is free.
                    self.renumbered();
                    -1
                }
            },
        };
        self.insert(place, until, 0, item);
        self.changed();
    }

    /// Every submit waiting now counts as fenced: the owner asks for a read barrier after each
    /// of them came (replication.md, "Decision (C4)").
    pub(super) fn fence(&mut self) {
        self.fenced = self.arrivals.saturating_add(1);
        self.cut = None;
    }

    /// The owner took an input that is no submit: the submits that come from here on stand
    /// behind it.
    pub(super) fn cut(&mut self) {
        self.cut.get_or_insert(self.arrivals.saturating_add(1));
    }

    /// Whether a submit that came since the last barrier (`fence`), with no other input taken
    /// between them, `joins`, as does every one before it in line.
    pub(super) fn joins_late(&self, joins: impl Fn(&T) -> bool) -> bool {
        let cut = self.cut.unwrap_or(u64::MAX);
        self.line
            .values()
            .take_while(|(_, _, item)| joins(item))
            .any(|(_, arrival, _)| (self.fenced..cut).contains(arrival))
    }

    /// The last barrier is asked for again: every submit waiting counts as fenced, up to the
    /// first input taken since it that is none (`cut`).
    pub(super) fn fence_late(&mut self) {
        self.fenced = self.cut.unwrap_or_else(|| self.arrivals.saturating_add(1));
    }

    /// The first in line, left in it, if it was waiting as the owner last asked for a read
    /// barrier (`fence`).
    pub(super) fn fenced_front(&self) -> Option<&T> {
        self.line
            .first_key_value()
            .filter(|(_, (_, arrival, _))| *arrival < self.fenced)
            .map(|(_, (_, _, item))| item)
    }

    /// The first in line, left in it.
    pub(super) fn front(&self) -> Option<&T> {
        self.line.first_key_value().map(|(_, (_, _, item))| item)
    }

    /// The first in line.
    pub(super) fn pop_front(&mut self) -> Option<T> {
        let (place, (until, _, item)) = self.line.pop_first()?;
        self.deadlines.remove(&(until, place));
        self.changed();
        Some(item)
    }

    /// The soonest deadline of those waiting.
    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.deadlines.first().map(|(until, _)| *until)
    }

    /// Those whose deadline is at or before `at`, taken out of line, soonest first; the rest
    /// keep their order.
    pub(super) fn expire(&mut self, at: Instant) -> Vec<T> {
        let mut expired = Vec::new();
        while let Some(&(until, place)) = self.deadlines.first()
            && until <= at
        {
            self.deadlines.pop_first();
            if let Some((_, _, item)) = self.line.remove(&place) {
                expired.push(item);
            }
        }
        if !expired.is_empty() {
            self.changed();
        }
        expired
    }

    fn insert(&mut self, place: i64, until: Instant, arrival: u64, item: T) {
        self.deadlines.insert((until, place));
        self.line.insert(place, (until, arrival, item));
    }

    /// Every place numbered again from 0 in line order, for a line that drifted to the end of
    /// the numbers (2^63 submits with the line never empty): the last place.
    fn renumbered(&mut self) -> i64 {
        let line = std::mem::take(&mut self.line);
        self.deadlines.clear();
        let mut last = -1;
        for (place, (_, (until, arrival, item))) in (0_i64..).zip(line) {
            self.insert(place, until, arrival, item);
            last = place;
        }
        last
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::time::Duration;

    /// AUDIT 6 item 2: the waiting line answers as the queue it replaces did. Do: submits with
    /// deadlines out of arrival order, one moved back to the front, then expire at a time between
    /// them. Expect: the expired are those due by then; the rest come out first come, first
    /// served, the moved one first; the soonest deadline is the least of those left.
    #[test]
    fn audit6_waiting_keeps_line_order_and_expires_by_deadline() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut waiting = Waiting::new();
        waiting.push_back(at(30), "a");
        waiting.push_back(at(10), "b");
        waiting.push_back(at(50), "c");
        waiting.push_back(at(20), "d");
        waiting.push_front(at(40), "front");
        assert_eq!(waiting.len(), 5);
        assert_eq!(waiting.next_deadline(), Some(at(10)));
        assert_eq!(waiting.expire(at(20)), vec!["b", "d"]);
        assert_eq!(waiting.next_deadline(), Some(at(30)));
        assert_eq!(waiting.pop_front(), Some("front"));
        assert_eq!(waiting.pop_front(), Some("a"));
        assert_eq!(waiting.next_deadline(), Some(at(50)));
        assert_eq!(waiting.pop_front(), Some("c"));
        assert!(waiting.is_empty());
        assert_eq!(waiting.next_deadline(), None);
        assert_eq!(waiting.pop_front(), None);
    }

    /// AUDIT 6 item 2: the line holds its order across either end of its numbers. Do: places
    /// at the first and last numbers, push at the front; a place at the last number again, push
    /// at the back. Expect: every item out in line order.
    #[test]
    fn audit6_waiting_renumbers_at_the_end_of_its_numbers() {
        let until = Instant::now();
        let mut waiting = Waiting::new();
        waiting.insert(i64::MIN, until, 0, 1);
        waiting.insert(i64::MAX, until, 0, 2);
        waiting.push_front(until, 0);
        waiting.insert(i64::MAX, until, 0, 3);
        waiting.push_back(until, 4);
        let order: Vec<i32> = std::iter::from_fn(|| waiting.pop_front()).collect();
        assert_eq!(order, vec![0, 1, 2, 3, 4]);
        assert!(waiting.deadlines.is_empty());
    }

    /// C4 (replication.md, "Decision (C4)"; AC-T1.10.R4): only a submit waiting as the owner
    /// asked for its last read barrier counts as fenced. Do: two submits, a fence, a third
    /// submit, one moved back to the front, then the first two taken and the rest expired and
    /// a fourth submit. Expect: the moved one and the first two fenced, in line order; the third
    /// not, nor the fourth after the line emptied, until the next fence.
    #[test]
    fn c4_waiting_fences_only_the_submits_waiting_at_the_barrier() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut waiting = Waiting::new();
        assert_eq!(waiting.fenced_front(), None);
        waiting.push_back(at(10), "a");
        waiting.push_back(at(10), "b");
        assert_eq!(waiting.fenced_front(), None, "no barrier asked for yet");
        waiting.fence();
        waiting.push_back(at(5), "late");
        waiting.push_front(at(10), "moved");
        assert_eq!(waiting.fenced_front(), Some(&"moved"));
        assert_eq!(waiting.pop_front(), Some("moved"));
        assert_eq!(waiting.fenced_front(), Some(&"a"));
        assert_eq!(waiting.pop_front(), Some("a"));
        assert_eq!(waiting.fenced_front(), Some(&"b"));
        assert_eq!(waiting.pop_front(), Some("b"));
        assert_eq!(waiting.fenced_front(), None, "it came after the barrier");
        assert_eq!(waiting.expire(at(5)), vec!["late"]);
        waiting.push_back(at(10), "next");
        assert_eq!(waiting.fenced_front(), None, "it came after the barrier");
        waiting.fence();
        assert_eq!(waiting.fenced_front(), Some(&"next"));
    }

    /// AUDIT 6 item 2's A/B: the owner's per-step work on its waiting submits with N waiting and
    /// none due, the old queue's scan and rotation against this line's. Run:
    /// `cargo test --release -p amphora --lib audit6_measure_waiting -- --ignored --nocapture`.
    #[test]
    #[ignore = "a measurement"]
    fn audit6_measure_waiting() {
        let start = Instant::now();
        let steps: u32 = 20_000;
        for n in [1_u64, 100, 1_000, 10_000] {
            // Deadlines spread over a minute, none due at `start`.
            let until =
                |i: u64| start + Duration::from_micros(1 + i.wrapping_mul(7919) % 60_000_000);
            let mut queue: VecDeque<(Instant, u64)> = (0..n).map(|i| (until(i), i)).collect();
            let mut line = Waiting::new();
            for i in 0..n {
                line.push_back(until(i), i);
            }
            let began = Instant::now();
            let mut soonest = start;
            for _ in 0..steps {
                soonest = queue
                    .iter()
                    .map(|(until, _)| *until)
                    .fold(start + Duration::from_secs(120), Instant::min);
                for _ in 0..queue.len() {
                    let Some(entry) = queue.pop_front() else {
                        break;
                    };
                    if start >= entry.0 {
                        continue;
                    }
                    queue.push_back(entry);
                }
            }
            let before = began.elapsed() / steps;
            std::hint::black_box(soonest);
            let began = Instant::now();
            let mut soonest = None;
            let mut expired = 0;
            for _ in 0..steps {
                soonest = line.next_deadline();
                expired += line.expire(start).len();
            }
            let after = began.elapsed() / steps;
            std::hint::black_box((soonest, expired));
            println!(
                "audit6 waiting n={n}: before {} ns/step, after {} ns/step",
                before.as_nanos(),
                after.as_nanos()
            );
        }
    }

    /// CP-T1.8 (replication.md, "Decision (W46B)"): the line says when the items first in it may no
    /// longer be the ones they were. Do: two items join, then one is moved to the front, one is
    /// taken, the line is asked to expire with none due, then one expires. Expect: the count still
    /// as items join and where none expired, and moved by each of the others; the items read in
    /// line order.
    #[test]
    fn w46b_the_line_counts_every_change_but_one_at_its_back() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut waiting = Waiting::new();
        waiting.push_back(at(10), "a");
        waiting.push_back(at(5), "b");
        assert_eq!(waiting.changes(), 0, "both joined at the back");
        waiting.push_front(at(20), "front");
        assert_eq!(waiting.changes(), 1);
        let line: Vec<&str> = waiting.iter().copied().collect();
        assert_eq!(line, vec!["front", "a", "b"]);
        assert_eq!(waiting.pop_front(), Some("front"));
        assert_eq!(waiting.changes(), 2);
        assert!(waiting.expire(at(1)).is_empty());
        assert_eq!(waiting.changes(), 2, "none expired");
        assert_eq!(waiting.expire(at(5)), vec!["b"]);
        assert_eq!(waiting.changes(), 3);
    }

    /// CP-T1.13 (replication.md, "Decision (`W12B-1-FIX1`)"): a barrier asked again fences the late
    /// submits up to the first other input, never past it. Do: a submit fenced, two late ones,
    /// another input, then one more; ask whether a late one may join, where all may, and where the
    /// first late one may not; fence them late; take them in line. The same with no submit before
    /// the other input; then a fence of its own. Expect: one may join, and none where the first in
    /// line may not; the first three fenced and the one behind the other input not; none may join
    /// when all the late ones stand behind it; every one fenced by the next barrier of its own.
    #[test]
    fn w12b1_a_barrier_asked_again_never_fences_past_another_input() {
        let until = Instant::now();
        let mut waiting = Waiting::new();
        waiting.push_back(until, "fenced");
        waiting.fence();
        assert!(!waiting.joins_late(|_| true), "none came late");
        waiting.push_back(until, "late");
        waiting.push_back(until, "later");
        waiting.cut();
        waiting.push_back(until, "behind");
        waiting.cut();
        assert!(waiting.joins_late(|_| true));
        assert!(!waiting.joins_late(|item| *item != "late"));
        waiting.fence_late();
        for expected in ["fenced", "late", "later"] {
            assert_eq!(waiting.fenced_front(), Some(&expected));
            assert_eq!(waiting.pop_front(), Some(expected));
        }
        assert_eq!(waiting.fenced_front(), None);
        assert_eq!(waiting.front(), Some(&"behind"));
        assert!(!waiting.joins_late(|_| true), "only one behind is left");

        waiting.fence();
        waiting.cut();
        waiting.push_back(until, "after");
        assert!(!waiting.joins_late(|_| true));
        waiting.fence_late();
        assert_eq!(waiting.pop_front(), Some("behind"));
        assert_eq!(waiting.fenced_front(), None);
        waiting.fence();
        assert_eq!(waiting.fenced_front(), Some(&"after"));
    }
}
