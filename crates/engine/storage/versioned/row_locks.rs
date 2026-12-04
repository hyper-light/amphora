//! Row locks for the transactions whose [`ContentionMode`] waits (`docs/CONCURRENCY_DESIGN.md`
//! Phase 2 Item 2.2): PostgreSQL `READ COMMITTED`, `REPEATABLE READ`, `SERIALIZABLE` and
//! `FOR UPDATE`; SQLite `BEGIN IMMEDIATE`/`EXCLUSIVE` under `busy_timeout`.
//!
//! A row's lock is one `AtomicU64` stripe word, `[reheld | waiters | holds | holder + 1]`, chosen
//! by the row key's Fibonacci hash (Knuth, TAOCP vol. 3, 6.4). Taking a free stripe is one CAS and
//! giving back one held once without waiters is one CAS; neither allocates or touches a mutex. Rows
//! whose keys share a stripe share its lock: a waiter woken for a stripe whose last holder held
//! only a different row learns its own row was free ([`Acquired::Free`]), so sharing never fails
//! a transaction that waited; a holder that took the stripe more than once may have held the
//! waiter's row among others, so its waiter is always told how it ended. Sharing does cost waits,
//! and two transactions whose different rows share two stripes, taken in opposite orders, are
//! refused as a deadlock PostgreSQL wouldn't report; the stripe count the caller sizes bounds how
//! often.
//!
//! A contended stripe queues its waiters in FIFO order under its shard's mutex, linked through
//! each worker's own pre-allocated [`WaitNode`]; a release hands the stripe straight to the head
//! waiter and rings that waiter's bell alone, with how the holder ended. A waiter parks on its
//! bell until it is handed the row, chosen as a deadlock victim, or its deadline passes.
//!
//! Before a waiter parks it publishes its wait-for edge and walks the [`WaitGraph`] from the
//! holder; a walk that comes back to it is a deadlock, and the youngest transaction on the cycle
//! is refused. Publishing before walking means of two waiters closing one cycle at once at least
//! one sees the other's edge; both pick the same victim.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::Instant;

use crate::LimboError;

use super::txn_policy::{ContentionMode, TxnPolicy};

/// A row's identity: the caller's 64-bit key for (table, row).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RowKey(pub u64);

/// The transaction asking for a lock: its worker and when its transaction began, which orders
/// deadlock victims (the youngest, the latest `begun`, is refused; ties go to the higher worker).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Locker {
    pub worker: u32,
    pub begun: u64,
}

/// How a holder ended, handed to the waiter it gives the row to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReleaseOutcome {
    /// Committed at this timestamp: the row may have changed.
    Committed(u64),
    /// Rolled back: the row is as the waiter read it.
    Aborted,
}

/// A granted lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Acquired {
    /// No other transaction held the row.
    Free,
    /// Taken after waiting for a holder of the same row, which ended this way.
    AfterHolder(ReleaseOutcome),
}

/// Why a lock wasn't granted or given back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockError {
    /// The caller's deadline passed while waiting: PostgreSQL `55P03`, SQLite `SQLITE_BUSY`.
    TimedOut,
    /// Waiting would close a cycle and this transaction is its youngest: PostgreSQL `40P01`,
    /// SQLite `SQLITE_BUSY`.
    Deadlock,
    /// The worker isn't one of the table's.
    UnknownWorker(u32),
    /// The worker gave back a lock it doesn't hold.
    NotHeld,
    /// One worker took one stripe more times than the word counts.
    HoldsExhausted,
    /// The worker would queue for a held row while it is still queued for another.
    AlreadyWaiting,
    /// The table's shared state can't be trusted: a thread panicked holding one of its mutexes,
    /// or a queue lost its shape.
    Poisoned,
}

impl LockError {
    /// The error SQLite answers with.
    pub fn sqlite_error(self) -> LimboError {
        match self {
            Self::TimedOut | Self::Deadlock => LimboError::Busy,
            other => other.internal(),
        }
    }

    /// The error PostgreSQL answers with (`src/backend/utils/errcodes.txt`).
    pub fn postgres_error(self) -> LimboError {
        match self {
            Self::TimedOut => LimboError::Postgres {
                sqlstate: "55P03",
                message: "canceling statement due to lock timeout".to_string(),
            },
            Self::Deadlock => LimboError::Postgres {
                sqlstate: "40P01",
                message: "deadlock detected".to_string(),
            },
            other => other.internal(),
        }
    }

    fn internal(self) -> LimboError {
        LimboError::InternalError(format!("row lock table: {self:?}"))
    }
}

/// What a statement does with a row it waited for (PostgreSQL's EvalPlanQual).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EpqAction {
    /// Change the row.
    Apply,
    /// Leave the row: it no longer exists or no longer matches the statement's predicate.
    SkipRow,
    /// Refuse the transaction: `40001` (`LimboError::SerializationFailure`).
    SerializationFailure,
}

/// Decides what a statement does with a row it now holds: `fresh` is the row's latest committed
/// version (`None` if deleted) and `matches` the statement's `WHERE` on it. Only a holder that
/// committed can have changed the row; under `READ COMMITTED` the statement re-evaluates its
/// predicate on what that holder left, under a waiting mode that fails on commit it refuses.
pub fn eval_plan_qual_recheck<R: ?Sized>(
    policy: TxnPolicy,
    acquired: Acquired,
    fresh: Option<&R>,
    matches: impl FnOnce(&R) -> bool,
) -> EpqAction {
    match (acquired, policy.contention) {
        (Acquired::Free | Acquired::AfterHolder(ReleaseOutcome::Aborted), _) => EpqAction::Apply,
        (Acquired::AfterHolder(ReleaseOutcome::Committed(_)), ContentionMode::WaitAndRecheck) => {
            match fresh {
                Some(row) if matches(row) => EpqAction::Apply,
                Some(_) | None => EpqAction::SkipRow,
            }
        }
        (
            Acquired::AfterHolder(ReleaseOutcome::Committed(_)),
            ContentionMode::OptimisticAbort
            | ContentionMode::WaitThenFailCommit
            | ContentionMode::BambooEarlyRetire
            | ContentionMode::DeterministicLane,
        ) => EpqAction::SerializationFailure,
    }
}

/// A value alone on its cache line: 128 bytes covers Apple Silicon's line and x86_64's
/// adjacent-line prefetch pair (`docs/CONCURRENCY_DESIGN.md` section 0).
#[repr(align(128))]
#[derive(Debug, Default)]
struct Padded<T>(T);

#[derive(Debug, Default)]
struct GraphSlot {
    /// The worker this one waits for, plus one; 0 when it isn't waiting.
    blocked_by: AtomicU32,
    /// When the waiting worker's transaction began.
    begun: AtomicU64,
}

/// Who waits for whom: one edge per worker, so a walk is at most one step per worker.
#[derive(Debug)]
pub struct WaitGraph {
    slots: Box<[Padded<GraphSlot>]>,
}

impl WaitGraph {
    fn new(workers: usize) -> Self {
        Self {
            slots: (0..workers).map(|_| Padded::default()).collect(),
        }
    }

    fn slot(&self, worker: u32) -> Option<&GraphSlot> {
        let index = usize::try_from(worker).ok()?;
        self.slots.get(index).map(|padded| &padded.0)
    }

    fn publish(&self, waiter: Locker, holder: u32) {
        if let Some(slot) = self.slot(waiter.worker) {
            slot.begun.store(waiter.begun, Ordering::SeqCst);
            slot.blocked_by
                .store(holder.saturating_add(1), Ordering::SeqCst);
        }
    }

    fn clear(&self, worker: u32) {
        if let Some(slot) = self.slot(worker) {
            slot.blocked_by.store(0, Ordering::SeqCst);
        }
    }

    /// The deadlock victim if `waiter` waiting for `holder` closes a cycle: the youngest
    /// transaction on it. A flat walk of at most one step per worker, no allocation; a walk that
    /// runs out of steps without ending found a cycle too.
    pub fn would_deadlock(&self, waiter: Locker, holder: u32) -> Option<u32> {
        let mut youngest = (waiter.begun, waiter.worker);
        let mut cur = holder;
        for _ in 0..self.slots.len() {
            if cur == waiter.worker {
                return Some(youngest.1);
            }
            let slot = self.slot(cur)?;
            let begun = slot.begun.load(Ordering::SeqCst);
            youngest = youngest.max((begun, cur));
            cur = slot.blocked_by.load(Ordering::SeqCst).checked_sub(1)?;
        }
        Some(youngest.1)
    }
}

/// What a worker's bell says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Bell {
    /// The worker isn't waiting.
    Idle,
    /// Queued for a stripe, nothing decided yet.
    Queued,
    /// Handed the stripe.
    Granted(Acquired),
    /// Chosen as a deadlock victim by another waiter's walk.
    Refused,
}

/// One worker's place in a wait queue and the bell it parks on; touched only when it waits.
#[derive(Debug)]
struct WaitNode {
    bell: Mutex<Bell>,
    rung: Condvar,
    /// The next waiter in the same stripe's queue, plus one; guarded by that stripe's shard.
    next: AtomicU32,
    /// The row this worker waits for.
    wants: AtomicU64,
}

impl Default for WaitNode {
    fn default() -> Self {
        Self {
            bell: Mutex::new(Bell::Idle),
            rung: Condvar::new(),
            next: AtomicU32::new(0),
            wants: AtomicU64::new(0),
        }
    }
}

/// A stripe's FIFO queue: head and tail worker, plus one; 0 when empty.
#[derive(Clone, Copy, Debug, Default)]
struct Queue {
    head: u32,
    tail: u32,
}

/// One shard's stripe queues, behind the mutex only waiters and their holders take.
type Shard = Padded<Mutex<Box<[Queue]>>>;

const HOLDER_MASK: u64 = 0xFFFF_FFFF;
const HOLDS_SHIFT: u32 = 32;
const HOLDS_MASK: u64 = (1 << 30) - 1;
const ONE_HOLD: u64 = 1 << HOLDS_SHIFT;
const WAITERS: u64 = 1 << 62;
/// Set when the holder takes its stripe again on top of a hold, so it may hold several rows on
/// it; cleared when the stripe changes hands.
const REHELD: u64 = 1 << 63;

/// 2^64 / golden ratio, odd: Fibonacci hashing's multiplier (Knuth, TAOCP vol. 3, 6.4).
const FIBONACCI: u64 = 0x9E37_79B9_7F4A_7C15;

fn word(worker: u32, holds: u64) -> u64 {
    (holds.wrapping_shl(HOLDS_SHIFT) & (HOLDS_MASK.wrapping_shl(HOLDS_SHIFT)))
        | u64::from(worker).saturating_add(1)
}

fn holder(word: u64) -> Option<u32> {
    u32::try_from(word & HOLDER_MASK).ok()?.checked_sub(1)
}

fn holds(word: u64) -> u64 {
    word.wrapping_shr(HOLDS_SHIFT) & HOLDS_MASK
}

/// The row locks of one database: stripes, their shards' queues, every worker's wait node and
/// the wait-for graph, all allocated once at construction.
#[derive(Debug)]
pub struct RowLockTable {
    stripes: Box<[Padded<AtomicU64>]>,
    stripe_bits: u32,
    shards: Box<[Shard]>,
    shard_bits: u32,
    nodes: Box<[Padded<WaitNode>]>,
    graph: WaitGraph,
}

/// A worker queued for a row: [`Queued::wait`] parks it. Dropped unwaited, it leaves the queue.
#[must_use = "a queued worker waits or leaves; dropping it leaves the queue"]
#[derive(Debug)]
pub struct Queued<'t> {
    table: &'t RowLockTable,
    locker: Locker,
    stripe: usize,
    settled: bool,
}

/// What [`RowLockTable::try_acquire`] did.
#[derive(Debug)]
pub enum Attempt<'t> {
    Granted(Acquired),
    Queued(Queued<'t>),
}

impl RowLockTable {
    /// A table for `workers` workers (ids `0..workers`) over `stripes` stripes (rounded up to a
    /// power of two), sharded `shards` ways (rounded up to a power of two, at most the stripes).
    /// The caller derives all three from the machine (`MachineProfile`) and its memory budget.
    pub fn new(workers: u32, stripes: usize, shards: usize) -> crate::Result<Self> {
        let refuse = |what: &str| LimboError::InvalidArgument(format!("row lock table: {what}"));
        if workers == 0 || workers == u32::MAX {
            return Err(refuse("workers must be in 1..u32::MAX"));
        }
        let stripes = stripes
            .max(1)
            .checked_next_power_of_two()
            .ok_or_else(|| refuse("too many stripes"))?;
        let shards = shards
            .max(1)
            .checked_next_power_of_two()
            .ok_or_else(|| refuse("too many shards"))?
            .min(stripes);
        let per_shard = stripes
            .checked_div(shards)
            .ok_or_else(|| refuse("no shards"))?;
        let workers = usize::try_from(workers).map_err(|_| refuse("workers exceed usize"))?;
        Ok(Self {
            stripes: (0..stripes).map(|_| Padded::default()).collect(),
            stripe_bits: stripes.trailing_zeros(),
            shards: (0..shards)
                .map(|_| {
                    Padded(Mutex::new(
                        vec![Queue::default(); per_shard].into_boxed_slice(),
                    ))
                })
                .collect(),
            shard_bits: shards.trailing_zeros(),
            nodes: (0..workers).map(|_| Padded::default()).collect(),
            graph: WaitGraph::new(workers),
        })
    }

    /// Takes `key` for `locker`, waiting until `deadline` (`None`: until granted or refused).
    pub fn acquire(
        &self,
        locker: Locker,
        key: RowKey,
        deadline: Option<Instant>,
    ) -> Result<Acquired, LockError> {
        match self.try_acquire(locker, key)? {
            Attempt::Granted(acquired) => Ok(acquired),
            Attempt::Queued(queued) => queued.wait(deadline),
        }
    }

    /// Takes `key` for `locker` if no other worker holds its stripe; otherwise queues the worker
    /// and checks for a deadlock before it parks. Taking a stripe the worker already holds counts
    /// one more hold; each hold is given back by one [`RowLockTable::release`].
    pub fn try_acquire(&self, locker: Locker, key: RowKey) -> Result<Attempt<'_>, LockError> {
        let node = self.node(locker.worker)?;
        let stripe_index = self.stripe_of(key);
        let stripe = self.stripe(stripe_index)?;
        let mine = word(locker.worker, 1);
        let seen = match stripe.compare_exchange(0, mine, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Ok(Attempt::Granted(Acquired::Free)),
            Err(seen) => seen,
        };
        if holder(seen) == Some(locker.worker) {
            if let Some(again) = self.hold_again(stripe, seen) {
                return again.map(|()| Attempt::Granted(Acquired::Free));
            }
        }
        let mut queues = self.shard(stripe_index)?;
        if *lock(&node.bell)? != Bell::Idle {
            return Err(LockError::AlreadyWaiting);
        }
        let before = stripe.fetch_or(WAITERS, Ordering::AcqRel);
        let Some(held_by) = holder(before) else {
            // Released between the failed CAS and the shard lock; the waiters bit set above keeps
            // fast takers out until this store, and no waiter is queued on a free stripe.
            stripe.store(mine, Ordering::Release);
            return Ok(Attempt::Granted(Acquired::Free));
        };
        if held_by == locker.worker {
            // The stripe's holder is this worker and every other writer of the word takes the
            // shard lock, so the word is ours to store.
            let more = (holds(before) < HOLDS_MASK)
                .then(|| (before | REHELD).checked_add(ONE_HOLD))
                .flatten();
            stripe.store(more.unwrap_or(before), Ordering::Release);
            return more
                .map(|_| Attempt::Granted(Acquired::Free))
                .ok_or(LockError::HoldsExhausted);
        }
        let queue = self.queue(&mut queues, stripe_index)?;
        node.wants.store(key.0, Ordering::Relaxed);
        node.next.store(0, Ordering::Relaxed);
        *lock(&node.bell)? = Bell::Queued;
        self.push(queue, locker.worker)?;
        self.graph.publish(locker, held_by);
        let refused = match self.graph.would_deadlock(locker, held_by) {
            None => None,
            Some(victim) if victim == locker.worker => Some(LockError::Deadlock),
            Some(victim) => self.refuse_victim(victim).err(),
        };
        if let Some(refused) = refused {
            self.leave(queue, stripe, locker.worker)?;
            *lock(&node.bell)? = Bell::Idle;
            return Err(refused);
        }
        Ok(Attempt::Queued(Queued {
            table: self,
            locker,
            stripe: stripe_index,
            settled: false,
        }))
    }

    /// Gives back one hold of `key` by `worker`; the last hold hands the stripe to the head
    /// waiter, ringing its bell with `outcome`.
    pub fn release(
        &self,
        worker: u32,
        key: RowKey,
        outcome: ReleaseOutcome,
    ) -> Result<(), LockError> {
        self.node(worker)?;
        let stripe_index = self.stripe_of(key);
        let stripe = self.stripe(stripe_index)?;
        let mine = word(worker, 1);
        let seen = match stripe.compare_exchange(mine, 0, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Ok(()),
            Err(seen) => seen,
        };
        if holder(seen) != Some(worker) {
            return Err(LockError::NotHeld);
        }
        if holds(seen) > 1 {
            stripe.fetch_sub(ONE_HOLD, Ordering::AcqRel);
            return Ok(());
        }
        let mut queues = self.shard(stripe_index)?;
        let queue = self.queue(&mut queues, stripe_index)?;
        let reheld = stripe.load(Ordering::Acquire) & REHELD != 0;
        self.hand_off(queue, stripe, key, reheld, outcome)
    }

    fn hold_again(&self, stripe: &AtomicU64, seen: u64) -> Option<Result<(), LockError>> {
        if holds(seen) >= HOLDS_MASK {
            return Some(Err(LockError::HoldsExhausted));
        }
        let more = (seen | REHELD).checked_add(ONE_HOLD)?;
        stripe
            .compare_exchange(seen, more, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| Ok(()))
    }

    /// Gives the stripe to the first queued waiter still waiting, or frees it. The waiter is told
    /// how the holder ended if it wants the row given back or the holder held the stripe more
    /// than once (`reheld`).
    fn hand_off(
        &self,
        queue: &mut Queue,
        stripe: &AtomicU64,
        key: RowKey,
        reheld: bool,
        outcome: ReleaseOutcome,
    ) -> Result<(), LockError> {
        for _ in 0..=self.nodes.len() {
            let Some(next) = self.pop(queue)? else {
                stripe.store(0, Ordering::Release);
                return Ok(());
            };
            let node = self.node(next)?;
            let mut bell = lock(&node.bell)?;
            if *bell != Bell::Queued {
                continue;
            }
            let waiting = if queue.head == 0 { 0 } else { WAITERS };
            stripe.store(word(next, 1) | waiting, Ordering::Release);
            self.graph.clear(next);
            self.redirect(queue, next)?;
            *bell = Bell::Granted(if reheld || node.wants.load(Ordering::Relaxed) == key.0 {
                Acquired::AfterHolder(outcome)
            } else {
                Acquired::Free
            });
            node.rung.notify_one();
            return Ok(());
        }
        Err(LockError::Poisoned)
    }

    /// Points every waiter still queued at the stripe's new holder.
    fn redirect(&self, queue: &Queue, holder: u32) -> Result<(), LockError> {
        let mut cur = queue.head;
        for _ in 0..self.nodes.len() {
            let Some(worker) = cur.checked_sub(1) else {
                return Ok(());
            };
            if let Some(slot) = self.graph.slot(worker) {
                slot.blocked_by
                    .store(holder.saturating_add(1), Ordering::SeqCst);
            }
            cur = self.node(worker)?.next.load(Ordering::Relaxed);
        }
        Ok(())
    }

    fn refuse_victim(&self, victim: u32) -> Result<(), LockError> {
        let node = self.node(victim)?;
        let mut bell = lock(&node.bell)?;
        if *bell == Bell::Queued {
            *bell = Bell::Refused;
            node.rung.notify_one();
        }
        Ok(())
    }

    fn push(&self, queue: &mut Queue, worker: u32) -> Result<(), LockError> {
        let link = worker.saturating_add(1);
        match queue.tail.checked_sub(1) {
            Some(tail) => self.node(tail)?.next.store(link, Ordering::Relaxed),
            None => queue.head = link,
        }
        queue.tail = link;
        Ok(())
    }

    fn pop(&self, queue: &mut Queue) -> Result<Option<u32>, LockError> {
        let Some(head) = queue.head.checked_sub(1) else {
            return Ok(None);
        };
        queue.head = self.node(head)?.next.swap(0, Ordering::Relaxed);
        if queue.head == 0 {
            queue.tail = 0;
        }
        Ok(Some(head))
    }

    /// Takes `worker` out of `queue` wherever it is, clearing the stripe's waiters bit once the
    /// queue is empty and the worker's wait-for edge.
    fn leave(&self, queue: &mut Queue, stripe: &AtomicU64, worker: u32) -> Result<(), LockError> {
        let link = worker.saturating_add(1);
        let mut before: u32 = 0;
        let mut cur = queue.head;
        for _ in 0..self.nodes.len() {
            let Some(at) = cur.checked_sub(1) else {
                break;
            };
            let next = self.node(at)?.next.load(Ordering::Relaxed);
            if cur == link {
                match before.checked_sub(1) {
                    Some(prev) => self.node(prev)?.next.store(next, Ordering::Relaxed),
                    None => queue.head = next,
                }
                if queue.tail == link {
                    queue.tail = before;
                }
                self.node(at)?.next.store(0, Ordering::Relaxed);
                break;
            }
            before = cur;
            cur = next;
        }
        if queue.head == 0 {
            stripe.fetch_and(!WAITERS, Ordering::AcqRel);
        }
        self.graph.clear(worker);
        Ok(())
    }

    fn node(&self, worker: u32) -> Result<&WaitNode, LockError> {
        usize::try_from(worker)
            .ok()
            .and_then(|index| self.nodes.get(index))
            .map(|padded| &padded.0)
            .ok_or(LockError::UnknownWorker(worker))
    }

    fn stripe_of(&self, key: RowKey) -> usize {
        let hash = key.0.wrapping_mul(FIBONACCI);
        let top = 64_u32.saturating_sub(self.stripe_bits);
        usize::try_from(hash.checked_shr(top).unwrap_or(0)).unwrap_or(0)
    }

    fn stripe(&self, index: usize) -> Result<&AtomicU64, LockError> {
        self.stripes
            .get(index)
            .map(|padded| &padded.0)
            .ok_or(LockError::Poisoned)
    }

    fn shard(&self, stripe: usize) -> Result<MutexGuard<'_, Box<[Queue]>>, LockError> {
        let mask = (1_usize.checked_shl(self.shard_bits).unwrap_or(1)).saturating_sub(1);
        let shard = self.shards.get(stripe & mask).ok_or(LockError::Poisoned)?;
        lock(&shard.0)
    }

    fn queue<'q>(
        &self,
        queues: &'q mut MutexGuard<'_, Box<[Queue]>>,
        stripe: usize,
    ) -> Result<&'q mut Queue, LockError> {
        queues
            .get_mut(stripe.checked_shr(self.shard_bits).unwrap_or(0))
            .ok_or(LockError::Poisoned)
    }
}

impl Queued<'_> {
    /// Parks until the row is handed over, this worker is chosen as a deadlock victim, or
    /// `deadline` passes; on refusal the worker has left the queue and holds nothing new.
    pub fn wait(mut self, deadline: Option<Instant>) -> Result<Acquired, LockError> {
        self.settled = true;
        let node = self.table.node(self.locker.worker)?;
        if let Bell::Granted(acquired) = park(node, deadline)? {
            *lock(&node.bell)? = Bell::Idle;
            return Ok(acquired);
        }
        self.settle()
    }

    /// Leaves the queue after a refusal or a deadline, unless the stripe was handed over first.
    fn settle(&self) -> Result<Acquired, LockError> {
        let table = self.table;
        let mut queues = table.shard(self.stripe)?;
        let stripe = table.stripe(self.stripe)?;
        let node = table.node(self.locker.worker)?;
        let mut bell = lock(&node.bell)?;
        let now = *bell;
        *bell = Bell::Idle;
        drop(bell);
        let refused = match now {
            Bell::Granted(acquired) => return Ok(acquired),
            Bell::Refused => LockError::Deadlock,
            Bell::Queued | Bell::Idle => LockError::TimedOut,
        };
        let queue = table.queue(&mut queues, self.stripe)?;
        table.leave(queue, stripe, self.locker.worker)?;
        Err(refused)
    }
}

impl Drop for Queued<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.settled = true;
            if let Ok(Acquired::Free | Acquired::AfterHolder(_)) = self.settle() {
                let key = self
                    .table
                    .node(self.locker.worker)
                    .map(|node| RowKey(node.wants.load(Ordering::Relaxed)));
                if let Ok(key) = key {
                    let _ = self
                        .table
                        .release(self.locker.worker, key, ReleaseOutcome::Aborted);
                }
            }
        }
    }
}

/// Parks on `node`'s bell until it says something other than `Queued` or `deadline` passes;
/// returns what it says then.
fn park(node: &WaitNode, deadline: Option<Instant>) -> Result<Bell, LockError> {
    let mut bell = lock(&node.bell)?;
    loop {
        if *bell != Bell::Queued {
            return Ok(*bell);
        }
        bell = match deadline {
            None => node.rung.wait(bell).map_err(|_| LockError::Poisoned)?,
            Some(deadline) => {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Ok(*bell);
                }
                node.rung
                    .wait_timeout(bell, left)
                    .map_err(|_| LockError::Poisoned)?
                    .0
            }
        };
    }
}

fn lock<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>, LockError> {
    mutex.lock().map_err(|_| LockError::Poisoned)
}
