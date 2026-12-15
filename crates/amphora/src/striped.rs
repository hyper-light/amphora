//! A value every core reads on every call and almost nothing changes (CP-T1.9: a node's route;
//! docs/design/reshard.md, decision "A route each core reads through a lock of its own").
//!
//! One lock over it is one word every reader writes twice, to take it and to let it go, so the
//! readers' cores pass that word's cache line around and reads stop growing with cores. Here each
//! core has a lock of its own over the same value: a read writes only its own thread's, and a
//! change takes them all. The value is lent through the lock's guard and never handed out, so a
//! change waits for every read under way, and no reader keeps an old value past its read.

use std::cell::Cell;
use std::ops::Deref;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Each thread's number, taken once from a counter (a write to a shared line once per thread,
/// never per read).
pub(crate) fn thread_number() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static NUMBER: Cell<Option<usize>> = const { Cell::new(None) };
    }
    NUMBER.with(|n| match n.get() {
        Some(v) => v,
        None => {
            let v = NEXT.fetch_add(1, Ordering::Relaxed);
            n.set(Some(v));
            v
        }
    })
}

/// A stripe for each core this process may run on, rounded up to a power of two so a mask of a
/// thread's number picks its stripe. One where the system doesn't say.
pub(crate) fn stripes() -> usize {
    std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .checked_next_power_of_two()
        .unwrap_or(1)
}

/// Alone on its cache line pair, as `store::checkout`'s slots are and for their reason.
#[repr(align(128))]
struct Stripe<T>(RwLock<Arc<T>>);

impl<T> Stripe<T> {
    fn write(&self) -> RwLockWriteGuard<'_, Arc<T>> {
        self.0.write().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A value with a lock a stripe over it, each holding the same one.
pub(crate) struct Striped<T> {
    first: Stripe<T>,
    /// The other stripes, one fewer than a power of two: their number is the mask.
    rest: Box<[Stripe<T>]>,
    /// Held by the one change under way.
    changing: Mutex<()>,
}

/// The value as a read found it, held still until the read lets it go.
pub(crate) struct Reading<'a, T>(RwLockReadGuard<'a, Arc<T>>);

impl<T> Deref for Reading<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

/// The value with no read under way, held so until it is [`published`](Changing::publish) anew or
/// let go as it was.
pub(crate) struct Changing<'a, T> {
    first: RwLockWriteGuard<'a, Arc<T>>,
    rest: Vec<RwLockWriteGuard<'a, Arc<T>>>,
    /// Declared last, so it is let go last: the next change finds the stripes free.
    _one: MutexGuard<'a, ()>,
}

impl<T> Deref for Changing<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.first
    }
}

impl<T> Striped<T> {
    pub(crate) fn new(value: T) -> Self {
        Self::over(stripes(), value)
    }

    /// `value` over `stripes` stripes, a power of two.
    fn over(stripes: usize, value: T) -> Self {
        let value = Arc::new(value);
        let stripe = |value: &Arc<T>| Stripe(RwLock::new(Arc::clone(value)));
        Self {
            first: stripe(&value),
            rest: (1..stripes).map(|_| stripe(&value)).collect(),
            changing: Mutex::new(()),
        }
    }

    /// The stripe of the thread numbered `thread`.
    fn stripe(&self, thread: usize) -> &Stripe<T> {
        (thread & self.rest.len())
            .checked_sub(1)
            .and_then(|at| self.rest.get(at))
            .unwrap_or(&self.first)
    }

    /// The value, under this thread's own stripe. A thread reads it once at a time: a second read
    /// under the first would wait for a change that waits for the first.
    pub(crate) fn read(&self) -> Reading<'_, T> {
        let stripe = self.stripe(thread_number());
        Reading(stripe.0.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// The value once every read under way has ended, and none begins until the change does.
    pub(crate) fn change(&self) -> Changing<'_, T> {
        let one = self.changing.lock().unwrap_or_else(PoisonError::into_inner);
        Changing {
            first: self.first.write(),
            rest: self.rest.iter().map(Stripe::write).collect(),
            _one: one,
        }
    }

    /// Whether a change holds or waits for the stripes.
    #[cfg(test)]
    pub(crate) fn is_changing(&self) -> bool {
        self.changing.try_lock().is_err()
    }
}

impl<T> Changing<'_, T> {
    /// `next` in every stripe. What only the old value held (a retired group's store) is let go
    /// after the locks are.
    pub(crate) fn publish(mut self, next: T) {
        let next = Arc::new(next);
        let old = std::mem::replace(&mut *self.first, Arc::clone(&next));
        for stripe in &mut self.rest {
            **stripe = Arc::clone(&next);
        }
        drop(self);
        drop(old);
    }
}

#[cfg(test)]
mod tests {
    use super::{Striped, stripes, thread_number};
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    /// How long a test waits for what must come before it calls it lost.
    const LOST: Duration = Duration::from_secs(60);

    /// Spins until `seen`: what it waits for is a lock's state, which nothing signals.
    fn until(mut seen: impl FnMut() -> bool) {
        let began = std::time::Instant::now();
        while !seen() {
            assert!(began.elapsed() < LOST, "what was waited for never came");
            std::thread::yield_now();
        }
    }

    /// CP-T1.9. Do: on each of eight threads in turn, hold for a change the stripe of each of the
    /// three threads numbered after it, and read. Expect: answered, so no read waits for what a
    /// read on another core takes.
    #[test]
    fn a_read_waits_for_no_other_threads_stripe() {
        let striped = Arc::new(Striped::over(4, 7));
        for _ in 0..8 {
            let (read, answered) = mpsc::channel();
            let striped = Arc::clone(&striped);
            let reader = std::thread::spawn(move || {
                for after in 1..4 {
                    let _held = striped.stripe(thread_number() + after).write();
                    read.send(*striped.read()).unwrap();
                }
            });
            for _ in 1..4 {
                assert_eq!(
                    answered.recv_timeout(LOST),
                    Ok(7),
                    "the read waited for another thread's stripe"
                );
            }
            reader.join().unwrap();
        }
    }

    /// CP-T1.9. Do: ask for the stripes of the first `2n` thread numbers, of a route made for this
    /// machine. Expect: `n` threads numbered one after another have `n` stripes, each on a line
    /// pair of its own, and there are at least as many as cores.
    #[test]
    fn threads_numbered_in_turn_have_stripes_of_their_own() {
        let n = stripes();
        assert!(n.is_power_of_two());
        assert!(n >= std::thread::available_parallelism().map_or(1, |c| c.get()));
        let striped = Striped::new(());
        let at = |thread| std::ptr::from_ref(striped.stripe(thread)).addr();
        let mut own: Vec<usize> = (0..n).map(at).collect();
        assert_eq!(own, (n..2 * n).map(at).collect::<Vec<_>>());
        own.sort_unstable();
        assert!(own.windows(2).all(|w| w[1] - w[0] >= 128), "{own:?}");
    }

    /// CP-T1.9 (a fence waits for the reads let in before it). Do: hold a read on every stripe,
    /// change from another thread, and let the reads go in order. Expect: with only the last read
    /// left, the change has every other stripe and isn't done; once it goes, the change is made
    /// and every stripe reads the new value.
    #[test]
    fn a_change_waits_for_the_read_on_every_stripe() {
        let striped = Arc::new(Striped::over(4, 1));
        let stripe = |at| striped.stripe(at).0.read().unwrap();
        let mut reads: Vec<_> = (0..4).map(stripe).collect();
        let (made, done) = mpsc::channel();
        let changer = std::thread::spawn({
            let striped = Arc::clone(&striped);
            move || {
                let change = striped.change();
                let next = *change + 1;
                change.publish(next);
                made.send(()).unwrap();
            }
        });
        until(|| striped.is_changing());
        let last = reads.pop().unwrap();
        drop(reads);
        // Read-locked by no one here, so only the change can hold them.
        until(|| (0..3).all(|at| striped.stripe(at).0.try_read().is_err()));
        assert_eq!(done.try_recv(), Err(mpsc::TryRecvError::Empty));
        assert_eq!(**last, 1);
        drop(last);
        assert_eq!(done.recv_timeout(LOST), Ok(()));
        changer.join().unwrap();
        assert!((0..4).all(|at| **stripe(at) == 2));
    }

    /// CP-T1.9 (a retired group's store goes with its route). Do: read on eight threads, which then
    /// sit idle, and publish another value. Expect: the old value gone while they still sit.
    #[test]
    fn an_idle_reader_keeps_no_old_value() {
        let striped = Arc::new(Striped::over(4, Arc::new(1)));
        let old = Arc::downgrade(&*striped.read());
        let (read, did) = mpsc::channel();
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let (striped, read) = (Arc::clone(&striped), read.clone());
                let (go, parked) = mpsc::channel::<()>();
                let thread = std::thread::spawn(move || {
                    read.send(**striped.read()).unwrap();
                    let _ = parked.recv();
                });
                (go, thread)
            })
            .collect();
        for _ in &threads {
            assert_eq!(did.recv_timeout(LOST), Ok(1));
        }
        striped.change().publish(Arc::new(2));
        assert_eq!(old.strong_count(), 0, "a reader kept the old value");
        for (go, thread) in threads {
            drop(go);
            thread.join().unwrap();
        }
        assert_eq!(**striped.read(), 2);
    }

    /// CP-T1.9. Do: begin a change and let it go with nothing published. Expect: the value as it
    /// was, and the next change finds the stripes free.
    #[test]
    fn a_change_let_go_changes_nothing() {
        let striped = Striped::over(2, 5);
        assert_eq!(*striped.change(), 5);
        assert!(!striped.is_changing());
        assert_eq!(*striped.read(), 5);
        striped.change().publish(6);
        assert_eq!(*striped.read(), 6);
    }
}
