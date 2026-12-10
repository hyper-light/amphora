//! What blocking costs a shard in CPU, learned from the parks it pays (docs/runtime.md §3.4, §3.5;
//! docs/research `42-event-loop-under-load.md` in mantle): one park/wake cycle's CPU on the shard's own
//! thread (its re-check, the driver's wait call, the switch out and back in) and on the sender's (the kick's
//! system call), each read on that thread's CPU clock ([`crate::attribution::thread_cpu_now`]). From it comes
//! how long a side looks for work before it sleeps, and from what its waits turned out to be whether it looks
//! at all ([`Looking`]). Spin-then-block is 2-competitive in the CPU a wait spends, against an adversary who
//! knows when the next message comes [A: Karlin, Li, Manasse, Owicki, "Empirical studies of competitive
//! spinning for a shared-memory multiprocessor", SOSP 1991, where the threshold is the cost of a context
//! switch].
//!
//! **Why CPU and not the wake's latency.** The spin used to last the measured wake (kick to running), and a
//! wake's latency is mostly the scheduler's queue, which a busy host stretches: on this machine at load 60–85
//! the wake's mean ran 360–448 µs (p50 63–109 µs) in five runs while the cycle's CPU held at 4.69–4.86 µs
//! (`parkcost`, `benchmark-results/hyper-rt-vs-tokio-20261010/os-parkcost`), and boot calibrations a minute
//! apart sized the spin from 1.9 µs to 577 µs (`runs/base-f5d66a8-r1`). A spin that misses after a
//! latency-sized window burned about eighty cycles' worth of CPU that blocking would have cost, on a host
//! whose other threads needed it: 31.3 µs of CPU per request against tokio's 5.8 µs for the same closed loop.
//!
//! **Learned, not probed once.** The cost depends on the core the shard runs on and its frequency, which an
//! Apple-silicon or hybrid-x86 host changes under the shard; the shard measures the cycles it actually pays.
//! The first [`MIN_SAMPLES`] samples are averaged exactly, and their spread sizes the window of the
//! exponentially weighted mean that follows by the probes' own stopping rule
//! ([`crate::machine::wake::sample_window`]): per-cycle CPU measured with a coefficient of variation of
//! 0.34–0.38 here (`parkcv`) asks for about 222 samples, a window of 256.
//!
//! **Measured now and then.** Each measurement is two system calls beside the one it measures, so once the
//! warm-up has sized the window one cost a window is measured ([`ParkCost::due`]).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[cfg(windows)]
use crate::attribution::thread_cpu_now;
use crate::cells::Padded;
use crate::machine::bench::MIN_SAMPLES;
use crate::machine::wake::{WakeEstimate, sample_window, window_shift};

/// An online mean of one cost, in what [`crate::attribution::thread_cpu_now`] counts (nanoseconds; cycles on
/// Windows): exact over the first [`MIN_SAMPLES`] samples, then exponentially weighted over the window their
/// spread asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ParkCost {
    samples: u64,
    /// One cost in this many is measured: every one until the warm-up has sized the window, then one a window.
    every: u64,
    /// Costs gone unmeasured since the last that was.
    unmeasured: u64,
    /// The warm-up's sum and sum of squares, from which its mean and spread are read.
    sum: u128,
    squares: u128,
    /// The weighted mean, once the warm-up has sized its window.
    tracked: Option<WakeEstimate>,
}

impl ParkCost {
    /// Nothing measured yet.
    pub(crate) const fn new() -> ParkCost {
        ParkCost {
            samples: 0,
            every: 1,
            unmeasured: 0,
            sum: 0,
            squares: 0,
            tracked: None,
        }
    }

    /// Whether the cost about to be paid is to be measured.
    pub(crate) fn due(&mut self) -> bool {
        self.unmeasured = self.unmeasured.saturating_add(1);
        let due = self.unmeasured >= self.every;
        if due {
            self.unmeasured = 0;
        }
        due
    }

    /// Folds one measured cost in.
    pub(crate) fn record(&mut self, cost_ns: u64) {
        self.samples = self.samples.saturating_add(1);
        if let Some(estimate) = self.tracked.as_mut() {
            estimate.record(cost_ns);
            return;
        }
        let cost = u128::from(cost_ns);
        self.sum = self.sum.saturating_add(cost);
        self.squares = self.squares.saturating_add(cost.saturating_mul(cost));
        let warm = u64::try_from(MIN_SAMPLES).unwrap_or(u64::MAX);
        if self.samples >= warm
            && let Some((mean, sd)) = self.warm_mean_and_spread()
        {
            let window = sample_window(mean, sd);
            self.tracked = Some(WakeEstimate::new(mean, window_shift(window)));
            self.every = window;
        }
    }

    /// The warm-up's mean and population standard deviation.
    fn warm_mean_and_spread(&self) -> Option<(u64, u64)> {
        let count = u128::from(self.samples);
        let mean = self.sum.checked_div(count)?;
        let variance = self
            .squares
            .checked_div(count)?
            .saturating_sub(mean.saturating_mul(mean));
        Some((
            u64::try_from(mean).ok()?,
            u64::try_from(variance.isqrt()).ok()?,
        ))
    }

    /// The mean cost, nanoseconds; `None` before the first sample.
    pub(crate) fn mean_ns(&self) -> Option<u64> {
        match self.tracked {
            Some(estimate) => Some(estimate.mean_ns()),
            None => self
                .sum
                .checked_div(u128::from(self.samples))
                .and_then(|mean| u64::try_from(mean).ok()),
        }
    }

    /// Samples folded in.
    pub(crate) fn samples(&self) -> u64 {
        self.samples
    }
}

/// Format: a sleep's worth, the one of [`Looking`]'s fixed point.
const SLEEP: u64 = 1 << 16;
/// The most looking may earn, two sleeps' worth: one wait unlike the others never changes a side's mind and
/// two in a row do, as a two-bit branch predictor's counter does (Smith, "A study of branch prediction
/// strategies", ISCA 1981).
const MOST: u64 = SLEEP * 2;

/// Whether a side that has to wait looks for what it waits for before it sleeps: while looking pays.
///
/// A wait a look answers earns what the look saved less what it spent, which late in a look is a loss; one it
/// would not have answered costs a sleep's worth; and a side looks while it has a sleep's worth to spend. A wait
/// slept through is judged as the look it might have been, so a side that stopped starts again once its waits
/// are short.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Looking {
    /// What looking has earned, in sleeps ([`SLEEP`]): a share of the price each wait was judged by, so a price
    /// that moves changes nothing already earned.
    earned: u64,
    /// How long by the clock the last look that ran out lasted.
    ran_out_ns: Option<u64>,
}

impl Looking {
    /// Nothing seen yet: a side looks.
    pub(crate) const fn new() -> Looking {
        Looking {
            earned: MOST,
            ran_out_ns: None,
        }
    }

    /// Whether to look before the next sleep.
    pub(crate) fn pays(&self) -> bool {
        self.earned >= SLEEP
    }

    /// A wait whose answer came `after` its start, where a look that finds it saves a `sleep` and lasts `most`:
    /// all in one unit.
    pub(crate) fn answered(&mut self, sleep: u64, most: u64, after: u64) {
        let share = |part: u64| {
            part.saturating_mul(SLEEP)
                .checked_div(sleep)
                .unwrap_or(SLEEP)
        };
        self.earned = if after >= most {
            self.earned.saturating_sub(SLEEP)
        } else if let Some(saved) = sleep.checked_sub(after) {
            self.earned.saturating_add(share(saved)).min(MOST)
        } else {
            self.earned
                .saturating_sub(share(after.saturating_sub(sleep)))
        };
    }

    /// A look ran out, `lasted_ns` by the clock from its start.
    pub(crate) fn ran_out(&mut self, lasted_ns: u64) {
        self.ran_out_ns = Some(lasted_ns);
    }

    /// How long by the clock a look that may spend `spend` lasts, which waits are judged by. It is the spend
    /// itself where that is time. Where it is cycles (Windows), which do not convert to time, it is how long the
    /// last look that spent it all took; `None` before one has.
    pub(crate) fn lasts_ns(&self, spend: u64) -> Option<u64> {
        if cfg!(windows) {
            self.ran_out_ns
        } else {
            Some(spend)
        }
    }
}

/// What a look has spent of this thread's CPU, in what a sleep's cost is measured in, so that the two compare
/// as they are.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Spending {
    from: u64,
}

/// A thread that looks runs on, so what it spends is the time that passes, which costs no system call to read.
#[cfg(not(windows))]
impl Spending {
    /// From `from_ns` on, by the clock that [`Spending::by`] is given.
    pub(crate) fn since(from_ns: u64) -> Option<Spending> {
        Some(Spending { from: from_ns })
    }

    /// What has been spent by `now_ns`.
    pub(crate) fn by(self, now_ns: u64) -> u64 {
        now_ns.saturating_sub(self.from)
    }
}

/// The thread's cycles, as a sleep's cost is: "Do not attempt to convert the CPU clock cycles returned by
/// QueryThreadCycleTime to elapsed time" (Microsoft Learn, "QueryThreadCycleTime").
#[cfg(windows)]
impl Spending {
    /// From this call on.
    pub(crate) fn since(_from_ns: u64) -> Option<Spending> {
        thread_cpu_now().map(|from| Spending { from })
    }

    /// What has been spent by this call; everything, where the thread's cycles can no longer be read.
    pub(crate) fn by(self, _now_ns: u64) -> u64 {
        thread_cpu_now().map_or(u64::MAX, |now| now.saturating_sub(self.from))
    }
}

/// How many shards have a seat in [`Awake`]: every shard on macOS, and none elsewhere.
///
/// A look asks the driver over and over, and on macOS every call that names a descriptor takes the process's
/// descriptor-table lock, twice (XNU `kern_descrip.c`, `fp_lookup` and `fp_drop`). So a shard that looks while
/// others serve slows every read and write of theirs, which its own waits never show it: with one shard at a
/// time looking, 32 clients' point SELECTs ran at 0.92 of the rate they had with none, and with every shard
/// looking at 0.80 (four client threads, M5 Max, 2026-12-10). Linux finds a descriptor without a lock
/// (`fs/file.c`, RCU) and Windows asks a port by its handle.
const SEATS: usize = if cfg!(target_os = "macos") {
    crate::registry::MAX_SHARDS
} else {
    0
};

/// Which shards of the process are awake, so that one looks for work only while it is the only one
/// ([`Awake::alone`]): then at most one looks at a time, for a shard that looks is awake. Each shard writes its
/// own flag, alone on its line, as it goes to sleep and as it wakes; nothing is locked, claimed or counted.
pub(crate) struct Awake {
    /// One past the highest seat taken yet.
    taken: AtomicUsize,
    seats: [Padded<AtomicBool>; SEATS],
}

/// The process's, as its descriptor table is the process's.
pub(crate) static AWAKE: Awake = Awake::new();

impl Awake {
    const fn new() -> Awake {
        Awake {
            taken: AtomicUsize::new(0),
            seats: [const { Padded(AtomicBool::new(false)) }; SEATS],
        }
    }

    /// `shard` is awake, or asleep from here on.
    pub(crate) fn set(&self, shard: u16, awake: bool) {
        let seat = usize::from(shard);
        let Some(flag) = self.seats.get(seat) else {
            return;
        };
        flag.0.store(awake, Ordering::Release);
        if self.taken.load(Ordering::Relaxed) <= seat {
            self.taken
                .fetch_max(seat.saturating_add(1), Ordering::AcqRel);
        }
    }

    /// Whether every shard but `shard` sleeps. A shard that wakes as this answers is seen by the next ask.
    pub(crate) fn alone(&self, shard: u16) -> bool {
        self.seats
            .iter()
            .take(self.taken.load(Ordering::Acquire))
            .enumerate()
            .all(|(seat, flag)| seat == usize::from(shard) || !flag.0.load(Ordering::Acquire))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Format: the warm-up's length as a sample count.
    fn warm() -> u64 {
        u64::try_from(MIN_SAMPLES).unwrap()
    }

    #[test]
    fn nothing_measured_is_no_cost_and_the_warm_up_is_an_exact_mean() {
        let mut cost = ParkCost::new();
        assert_eq!(cost.mean_ns(), None);
        cost.record(3_000);
        cost.record(5_000);
        assert_eq!(cost.mean_ns(), Some(4_000));
        assert_eq!(cost.samples(), 2);
    }

    /// A warm-up with no spread asks for the stopping rule's floor of samples, a window of `2^6 = 64` for 59:
    /// the weighted mean then holds a constant exactly and follows a new level, crossing its midpoint about a
    /// window's worth of samples later (an exponential average's half-life, `ln 2 · 64 ≈ 44`).
    #[test]
    fn after_the_warm_up_the_mean_follows_a_new_level_over_its_window() {
        let mut cost = ParkCost::new();
        for _ in 0..warm() {
            cost.record(4_000);
        }
        assert_eq!(cost.mean_ns(), Some(4_000));
        for _ in 0..10 {
            cost.record(4_000);
        }
        assert_eq!(cost.mean_ns(), Some(4_000), "a constant is held exactly");
        let mut crossed = None;
        for step in 1..=1_000u64 {
            cost.record(8_000);
            if crossed.is_none() && cost.mean_ns().unwrap() >= 6_000 {
                crossed = Some(step);
            }
        }
        let crossed = crossed.expect("the mean followed the new level");
        assert!(
            (40..=50).contains(&crossed),
            "crossed the midpoint after {crossed} samples"
        );
        assert!(cost.mean_ns().unwrap() >= 7_990);
    }

    /// A spread warm-up sizes a longer window: the same step crosses its midpoint later than a constant's did.
    #[test]
    fn a_spread_warm_up_learns_over_a_longer_window() {
        let mut cost = ParkCost::new();
        for index in 0..warm() {
            cost.record(if index % 2 == 0 { 2_000 } else { 6_000 });
        }
        let mut crossed = None;
        for step in 1..=10_000u64 {
            cost.record(8_000);
            if crossed.is_none() && cost.mean_ns().unwrap() >= 6_000 {
                crossed = Some(step);
            }
        }
        let crossed = crossed.expect("the mean followed the new level");
        // sd/mean = 0.5 asks for (1.96 · 0.5 / 0.05)² ≈ 385 samples, a window of 512.
        assert!(crossed > 300, "crossed after {crossed} samples");
    }

    /// Do: pay costs, each measured where one is due, through the warm-up and twenty windows past it. Expect:
    /// every one of the warm-up's measured, then one in each window, and the mean the cost paid throughout.
    #[test]
    fn past_the_warm_up_one_cost_a_window_is_measured() {
        let mut cost = ParkCost::new();
        let pay = |cost: &mut ParkCost, times: u64| {
            (0..times)
                .filter(|_| {
                    let due = cost.due();
                    if due {
                        cost.record(4_000);
                    }
                    due
                })
                .count()
        };
        assert_eq!(pay(&mut cost, warm()), usize::try_from(warm()).unwrap());
        // No spread asks for the stopping rule's floor of samples, as many as the warm-up.
        assert_eq!(pay(&mut cost, 20 * warm()), 20);
        assert_eq!(cost.mean_ns(), Some(4_000));
    }

    /// Do: answer waits at once, then late, then at once again, where a look lasts as long as a sleep costs.
    /// Expect: a side looks to begin with, through one late answer and not through two running, however many more
    /// come late, and again after two quick ones; and what it earned is not lost to a price that moved between.
    #[test]
    fn looking_stops_at_two_late_answers_running_and_starts_again_at_two_quick_ones() {
        let mut looking = Looking::new();
        let mut answered = |sleep: u64, after: u64| {
            looking.answered(sleep, sleep, after);
            looking.pays()
        };
        assert!(answered(5_000, u64::MAX), "one late");
        assert!(answered(5_000, 9) && answered(5_000, 9));
        assert!(answered(9_000, 9_000), "one late, at a dearer sleep");
        assert!(!answered(5_000, 5_000), "two running");
        assert!((0..100).all(|_| !answered(5_000, u64::MAX)), "and after");
        assert!(!answered(5_000, 2_500), "one quick");
        assert!(answered(5_000, 2_500), "two quick");
        assert!(!answered(0, 0), "a free sleep is nothing to save");
    }

    /// Do: look for twice as long as finding the answer saves, and find it again and again a quarter past what it
    /// saves; then at a quarter before. Expect: looking stops, each find having cost a quarter more than it saved
    /// (two sleeps' worth, less a quarter four times, is one, and the fifth leaves less), and starts again, each
    /// having saved a quarter more than it cost.
    #[test]
    fn looking_stops_where_its_finds_cost_more_than_they_save() {
        let mut looking = Looking::new();
        let finds = |looking: &mut Looking, after: u64, pays: bool| {
            (1..=100).find(|_| {
                looking.answered(4_000, 8_000, after);
                looking.pays() == pays
            })
        };
        assert_eq!(finds(&mut looking, 5_000, false), Some(5));
        assert_eq!(finds(&mut looking, 3_000, true), Some(1));
    }

    /// Do: wake one shard, then a second, then put the second to sleep. Expect: on macOS the first alone, neither
    /// while both are awake, and the first again; elsewhere each always alone, for no lock is shared there.
    #[test]
    fn on_macos_a_shard_is_alone_only_while_every_other_sleeps() {
        let shared = cfg!(target_os = "macos");
        let awake = Box::new(Awake::new());
        awake.set(3, true);
        assert!(awake.alone(3));
        awake.set(17, true);
        assert_eq!([awake.alone(3), awake.alone(17)], [!shared; 2]);
        awake.set(17, false);
        assert!(awake.alone(3));
        assert_eq!(awake.alone(17), !shared, "the first is awake still");
    }
}
