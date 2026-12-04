//! Batched completion wakeups for async runtimes (docs/CONCURRENCY_DESIGN_PT2.md, Item 12.1:
//! "event-driven async completion bridge").
//!
//! Where the engine rings an `EventBell` for an awaited operation (commit durability, a lock
//! wait, a view's delta, a watch), it reports that operation's completion id here. The first
//! completion since the runtime last drained calls the runtime's wake callback (Python's
//! `loop.call_soon_threadsafe`, libuv's `uv_async_send`); later ones only mark their id. So any
//! number of completions between two drains cost one wakeup, and the runtime's drain takes every
//! ready id at once. Nothing polls, no thread waits, and a completion allocates nothing: it sets
//! one bit and, at most once per drain, calls the callback.
//!
//! Ids are the slots of the binding's table of pending operations, `0..capacity`. A wake is a
//! hint: the runtime checks each drained operation's state, so a late completion of an id whose
//! operation was cancelled and whose slot was reused costs only a spurious check.

use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use crate::error::FfiError;

const WORD_BITS: u32 = u64::BITS;

/// Completions waiting for the runtime, and the callback that wakes it.
pub struct WakeBatcher<W> {
    /// Bit `id % 64` of word `id / 64` is set while completion `id` waits to be drained.
    ready: Box<[AtomicU64]>,
    capacity: NonZeroU32,
    /// Set by the completion that called `wake`, cleared by the drain that answers it: while set,
    /// a wake is on its way and completions only mark their bits.
    armed: AtomicBool,
    wake: W,
}

impl<W: Fn()> WakeBatcher<W> {
    /// A batcher for completion ids `0..capacity`, waking the runtime with `wake`.
    pub fn new(capacity: NonZeroU32, wake: W) -> Result<Self, FfiError> {
        let words = usize::try_from(capacity.get().div_ceil(WORD_BITS))
            .map_err(|_| FfiError::internal("completion capacity is over the address space"))?;
        let mut ready = Vec::new();
        ready.try_reserve_exact(words).map_err(|_| {
            FfiError::memory_budget("the completion bitmap", u64::from(capacity.get()))
        })?;
        ready.extend((0..words).map(|_| AtomicU64::new(0)));
        Ok(Self {
            ready: ready.into_boxed_slice(),
            capacity,
            armed: AtomicBool::new(false),
            wake,
        })
    }

    #[must_use]
    pub fn capacity(&self) -> NonZeroU32 {
        self.capacity
    }

    /// Marks `id` complete, waking the runtime if no wake is already on its way. Completing an id
    /// twice before a drain drains it once. Refused [`crate::FfiErrorKind::InvalidInput`] for an
    /// id outside `0..capacity`.
    pub fn complete(&self, id: u32) -> Result<(), FfiError> {
        let (word, bit) = self.locate(id)?;
        word.fetch_or(bit, Ordering::SeqCst);
        if !self.armed.swap(true, Ordering::SeqCst) {
            (self.wake)();
        }
        Ok(())
    }

    /// Hands every completed id to `ready`, lowest first, and returns how many. A completion
    /// arriving during the drain is either handed over now or wakes the runtime again.
    pub fn drain(&self, mut ready: impl FnMut(u32)) -> usize {
        // Disarm before taking the bits: a completion whose bit this drain misses then finds the
        // batcher disarmed and wakes the runtime for the next.
        self.armed.store(false, Ordering::SeqCst);
        let mut count = 0usize;
        for (index, word) in self.ready.iter().enumerate() {
            // Reading first leaves an empty word's cache line shared: only a word with a bit set
            // is taken for writing.
            if word.load(Ordering::SeqCst) == 0 {
                continue;
            }
            let mut bits = word.swap(0, Ordering::SeqCst);
            while bits != 0 {
                let low = bits.trailing_zeros();
                bits &= bits.wrapping_sub(1);
                // A set bit's id is below `capacity` (`locate`), so it fits.
                let id = u32::try_from(index)
                    .ok()
                    .and_then(|index| index.checked_mul(WORD_BITS))
                    .and_then(|base| base.checked_add(low));
                if let Some(id) = id {
                    ready(id);
                    count = count.saturating_add(1);
                }
            }
        }
        count
    }

    fn locate(&self, id: u32) -> Result<(&AtomicU64, u64), FfiError> {
        if id >= self.capacity.get() {
            return Err(FfiError::invalid(
                "completion id",
                "it is outside the batcher's capacity",
            ));
        }
        let word = usize::try_from(id.checked_div(WORD_BITS).unwrap_or(0))
            .ok()
            .and_then(|at| self.ready.get(at))
            .ok_or_else(|| FfiError::internal("a completion id's word is missing"))?;
        let bit = 1u64.wrapping_shl(id.checked_rem(WORD_BITS).unwrap_or(0));
        Ok((word, bit))
    }
}
