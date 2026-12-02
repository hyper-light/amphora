//! Amphora: row versions in the versioned storage (Amphora's `docs/design/engine.md`, decision 4).
//!
//! A row's newest version is its cell in the B-link tree, changed in place by its writer under the
//! leaf's exclusive latch. While a snapshot may still need an older one, the cell is flagged
//! versioned and the row's key maps, beside the pages, to a head: who wrote the cell's version (a
//! transaction while it is open, then its commit timestamp) and the versions before it, newest
//! first, each with the timestamp of the commit that wrote it (0: before any snapshot now open).
//! A removed row keeps its cell, flagged removed, until no snapshot can see the row.
//!
//! Commits take timestamps from one clock and are published in order under one short lock, so a
//! snapshot that begins at timestamp `t` sees exactly the commits at or before `t`. A reader sees,
//! for each row, the cell's version if its writer committed at or before its snapshot (or is its
//! own transaction), else the newest older version committed at or before it. A writer that finds a
//! row's newest version written by another open transaction, or committed after its own snapshot
//! began, is refused (`WriteWriteConflict`): the first writer wins. Versions no snapshot can see go:
//! the low watermark is the oldest open snapshot's timestamp ([`Clock::low_watermark`]).
//!
//! A serializable transaction reads through [`VTree::read`] and [`VTree::read_range`], which keep
//! what it read, or through the SQL cursor (`cursor.rs`), whose every move keeps the span of keys
//! it read past ([`Versioned::keep_read`]); its commit is validated by the database's
//! [`Validation`] under the publish lock, and refused with `SerializationFailure` where
//! serializability asks (decision 5, and the prototypes G8 step 1 measures against each other).
//!
//! Memory is bounded (decision 10, G8 step 2): collection keeps, of a row's older versions, only
//! those some open snapshot sees (Steam's pruning, so a long reader holds one version a row, not
//! one an update); and every version, transaction record and commit kept for validation is charged
//! to one [`Budget`], which refuses past it with a typed `MemoryBudget`. Commits are kept for
//! validation only while a transaction begun before them is open: a read-only snapshot never
//! validates. A transaction's reads past the budget are escalated to its whole tree (PostgreSQL's
//! lock escalation), a coarser record that refuses more but never less.
//!
//! A transaction rolls back to a [`Savepoint`] (SQLite's `ROLLBACK TO`; G7 step 2, `NS.2`) from
//! the same versions: a row it first changed after the savepoint gets back the version it
//! replaced, as its abort would put it back; a row it changed before the savepoint and again after
//! gets back, in place, the value its last change before the savepoint left (the transaction's own
//! changes are its redo record, so that value is in it). Its changes after the savepoint leave its
//! redo record and its rows; what it read after it stays kept for its validation, as PostgreSQL
//! keeps a subtransaction's predicate locks after its rollback (a superset refuses more, never less).
//!
//! Locks are always taken the publish lock, then the recent commits', then a page latch, then a
//! head's shard, then a transaction's state, then the open snapshots', then the budget's, so
//! readers, writers, rollbacks, cleanups, collections and validations never wait on each other in
//! a cycle.

use super::blink::{Cell, Change, Descender, Tree};
use super::memory::{self, ReclaimGuard, Source};
use super::page::{self, Flags};
use super::pool::Pool;
use super::redo::{self, Op, OpIter, OpRef};
use crate::error::LimboError;
use crate::sync::atomic::{AtomicU64, Ordering};
use crate::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use crate::Result;
use rustc_hash::{FxHashMap, FxHashSet};
use std::cmp::Ordering as Order;
use std::collections::{BTreeMap, VecDeque};
use std::mem::size_of;
use std::task::Waker;

/// Ids at or above this name a transaction; below it, a commit timestamp.
const TX: u64 = 1 << 63;

/// Shards of a tree's heads and of the clock's states: a lock each.
const SHARDS: usize = 64;
const SHARDS_U64: u64 = 64;

/// A commit timestamp.
pub type Ts = u64;

fn shard_of(bytes: &[u8]) -> usize {
    // FNV-1a: cheap, and spreads keys that differ in their last bytes.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
    }
    usize::try_from(h % SHARDS_U64).unwrap_or(0)
}

/// A transaction's state, by id, while any version names it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    Open,
    Committed(Ts),
    Aborted,
}

/// What a version's writer is, resolved.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Writer {
    Committed(Ts),
    Open(u64),
    Aborted,
}

/// The commit clock, the transactions in flight and the snapshots open.
pub struct Clock {
    /// Every commit at or below it is published: snapshots begin here.
    visible: AtomicU64,
    /// Held to publish a commit: the last timestamp handed out.
    publish: Mutex<Ts>,
    next_tx: AtomicU64,
    states: Vec<Mutex<FxHashMap<u64, State>>>,
    open: Mutex<Open>,
    /// Each tree's count of open transactions that have changed a row of it (G7 step 2,
    /// `AC-NS.2.1`): a summary built beside one would miss its rows once it commits. Bounded by
    /// the trees, each counted once a transaction.
    writing: Mutex<Writing>,
    /// The transactions that wait for another's end (docs/design/postgres.md section 8), and how many
    /// wakers they left: none, and an end takes no lock.
    waits: Mutex<Waits>,
    waiting: AtomicU64,
    /// What versions, transactions' records and kept commits may hold.
    budget: Budget,
}

/// Which open transaction each waiting one waits for, and who is woken when one ends
/// (docs/design/postgres.md section 8): a wait is a `Waker`'s word, never a timer. Bounded by the
/// transactions that wait, each once. A ring of them is found by the one whose deadline to look for
/// it passes first ([`Clock::deadlock`]).
#[derive(Default)]
struct Waits {
    on: FxHashMap<u64, u64>,
    told: FxHashMap<u64, Vec<(Option<u64>, Waker)>>,
}

/// Each tree's open writers, and who waits for a tree to have none (G7 step 2, `AC-NS.2.1`): one
/// lock, so a waiter that found writers is told by the last one's end.
#[derive(Default)]
struct Writing {
    counts: BTreeMap<u64, u64>,
    /// The thread each open writer of a tree changed it on, one entry a writer (lane g7s2-17): a
    /// waiter on the same thread would wait on itself, so it is refused. Bounded as `counts` is.
    threads: BTreeMap<u64, Vec<std::thread::ThreadId>>,
    /// Woken, each once, when the tree's last open writer ends, by waiter: one a skipping build
    /// that waits for its table's writers (`AMPHORA_SKIP_BUILD=wait`), so bounded by the builds
    /// under way; a waiter that gives up first takes itself out ([`Clock::give_up`]).
    idle: BTreeMap<u64, Vec<(u64, std::sync::mpsc::SyncSender<()>)>>,
    /// The next waiter's number.
    next_waiter: u64,
}

/// A wait for a tree's open writers to end ([`Clock::when_unwritten`]): told once the last one
/// ends; `waiter` takes it out if it gives up first ([`Clock::give_up`]).
pub struct Unwritten {
    pub told: std::sync::mpsc::Receiver<()>,
    pub waiter: u64,
}

/// Why a wait for a tree's open writers to end is refused (G7 step 2, `AC-NS.2.1`; lane
/// g7s2-17).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum UnwrittenRefusal {
    /// An open writer of the tree changed it on the waiting thread: only that thread can end it,
    /// so the wait would never end.
    #[error("an open writer of the table is the waiting thread's own")]
    OwnThread,
    /// The waiter's deadline (its statement's) passed before the writers ended.
    #[error("the deadline passed before the table's writers ended")]
    Deadline,
}

/// Open snapshots' timestamps, each with how many are open at it: all of them, and those of
/// transactions (the only ones a commit is validated for).
#[derive(Default)]
struct Open {
    all: BTreeMap<Ts, u64>,
    txns: BTreeMap<Ts, u64>,
}

fn count_in(map: &mut BTreeMap<Ts, u64>, at: Ts) -> Result<()> {
    let n = map.entry(at).or_insert(0);
    *n = n.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
    Ok(())
}

fn count_out(map: &mut BTreeMap<Ts, u64>, at: Ts) {
    if let Some(n) = map.get_mut(&at) {
        *n = n.saturating_sub(1);
        if *n == 0 {
            map.remove(&at);
        }
    }
}

/// Returns this host's available parallelism (at least 1) as the shard count for [`Budget`].
fn budget_shard_count() -> usize {
    std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
}

/// Stable monotonic per-thread stripe index so concurrent threads map onto distinct budget shards.
fn budget_thread_stripe() -> usize {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    thread_local! {
        static STRIPE: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    }
    STRIPE.with(|slot| match slot.get() {
        Some(idx) => idx,
        None => {
            let idx = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            slot.set(Some(idx));
            idx
        }
    })
}

/// Originating-shard ownership tag for a budget charge so cross-thread releases settle in one
/// shard lock (O(1)) with exact zero-live return.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Charge {
    shard: usize,
    bytes: u64,
}

/// Cache-line-padded per-shard budget state. Aligned to 128 bytes on both `aarch64` (Apple
/// Silicon 128-byte L1/L2 cache lines) and `x86_64` (Intel 64 and IA-32 Architectures
/// Optimization Reference Manual adjacent-line spatial prefetcher; `crossbeam-utils`
/// `CachePadded`; `shared_pages.rs`).
#[repr(align(128))]
struct BudgetShard {
    state: Mutex<ShardState>,
}

impl Default for BudgetShard {
    fn default() -> Self {
        Self {
            state: Mutex::new(ShardState::default()),
        }
    }
}

/// Per-shard live bytes and pre-reserved credit (both unsigned: `0 <= held <= credit`).
#[derive(Default)]
struct ShardState {
    held: u64,
    credit: u64,
}

/// Explicit backing state for [`Budget`] (`no-implicit-states`): separates confirmed `Source`
/// grants from local-cap admission so `Budget::taken() <= source.held() <= Source::limit` holds
/// at every instant.
enum Backing {
    Local {
        limit: u64,
        reserved: AtomicU64,
    },
    Shared {
        source: Arc<dyn Source>,
        confirmed_taken: AtomicU64,
    },
}

struct BudgetInner {
    backing: Backing,
    shards: Box<[BudgetShard]>,
    /// Stays registered for the exact lifetime of `BudgetInner` (including while retained
    /// `Arc<VTree>` or `Txn` handles outlive `Versioned`/`Budget`), holding only a
    /// `Weak<BudgetInner>` in the process registry (zero `Arc` cycles).
    reclaim_guard: Option<ReclaimGuard>,
}

/// Commits `asked` live bytes and `acquired` credit to `s` iff `s.held + asked <= s.credit + acquired`
/// without `u64` overflow. When `return_surplus` is true (a process-budget waiter is parked),
/// trims `s.credit = s.held` and returns `Some(surplus)` for the caller to return to `Source::give`
/// immediately after dropping the shard lock.
fn commit_if_fits(
    s: &mut ShardState,
    asked: u64,
    acquired: u64,
    return_surplus: bool,
) -> Option<u64> {
    let new_credit = s.credit.checked_add(acquired)?;
    let slack = new_credit.checked_sub(s.held)?;
    if asked <= slack {
        s.held = s.held.checked_add(asked)?;
        if return_surplus {
            let surplus = new_credit.checked_sub(s.held)?;
            s.credit = s.held;
            Some(surplus)
        } else {
            s.credit = new_credit;
            Some(0)
        }
    } else {
        None
    }
}

fn shard_credit_underflow() -> LimboError {
    LimboError::InternalError("versioned storage: budget shard credit underflow".into())
}

impl BudgetInner {
    fn new(backing: Backing, shard_count: usize, reclaim_guard: Option<ReclaimGuard>) -> Self {
        let count = shard_count.max(1);
        let shards = (0..count)
            .map(|_| BudgetShard::default())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            backing,
            shards,
            reclaim_guard,
        }
    }

    fn current_shard(&self) -> usize {
        budget_thread_stripe()
            .checked_rem(self.shards.len())
            .unwrap_or(0)
    }

    fn shard(&self, idx: usize) -> Result<&BudgetShard> {
        self.shards.get(idx).ok_or_else(|| {
            LimboError::InternalError("versioned storage: a missing budget shard".into())
        })
    }

    /// Exact linearizable sum of live bytes across all shards, locking in canonical ascending
    /// order `0..S`.
    fn held(&self) -> u64 {
        let guards: Vec<_> = self.shards.iter().map(|s| s.state.lock()).collect();
        guards
            .iter()
            .fold(0u64, |sum, state| sum.saturating_add(state.held))
    }

    /// Strictly confirmed bytes currently held from the shared [`Source`] (0 for local budgets).
    fn taken(&self) -> u64 {
        match &self.backing {
            Backing::Local { .. } => 0,
            Backing::Shared {
                confirmed_taken, ..
            } => confirmed_taken.load(Ordering::Acquire),
        }
    }

    fn limit(&self) -> u64 {
        match &self.backing {
            Backing::Local { limit, .. } => *limit,
            Backing::Shared { .. } => u64::MAX,
        }
    }

    /// Acquires `bytes` from the global backing strictly outside all shard locks.
    /// Never modifies `confirmed_taken` before `Source::take` succeeds, and preserves every
    /// `Source` error (including `MemoryBudget { limit }` and non-capacity errors) verbatim.
    fn try_acquire_global(&self, what: &'static str, bytes: u64) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        match &self.backing {
            Backing::Local { limit, reserved } => {
                let limit = *limit;
                reserved
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                        cur.checked_add(bytes).filter(|after| *after <= limit)
                    })
                    .map(|_| ())
                    .map_err(|_| {
                        LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                            what,
                            asked: bytes,
                            held: self.held(),
                            limit,
                        }))
                    })
            }
            Backing::Shared {
                source,
                confirmed_taken,
            } => {
                source.take(what, bytes)?;
                confirmed_taken.fetch_add(bytes, Ordering::AcqRel);
                Ok(())
            }
        }
    }

    /// Tries `preferred` first, falling back to `exact` strictly on `LimboError::MemoryBudget`
    /// when `preferred > exact`. Any non-capacity error propagates immediately without fallback.
    fn try_acquire_with_fallback(
        &self,
        what: &'static str,
        preferred: u64,
        exact: u64,
    ) -> Result<u64> {
        match self.try_acquire_global(what, preferred) {
            Ok(()) => Ok(preferred),
            Err(LimboError::MemoryBudget(_)) if preferred > exact => {
                self.try_acquire_global(what, exact).map(|()| exact)
            }
            Err(err) => Err(err),
        }
    }

    /// Returns `bytes` to the global backing strictly outside all shard locks.
    /// Decrements `confirmed_taken` before `Source::give` so `taken() <= source.held()` holds at
    /// every instant.
    fn return_global(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        match &self.backing {
            Backing::Local { reserved, .. } => {
                let _ = reserved.try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                    Some(cur.saturating_sub(bytes))
                });
            }
            Backing::Shared {
                source,
                confirmed_taken,
            } => {
                confirmed_taken.fetch_sub(bytes, Ordering::AcqRel);
                source.give(bytes);
            }
        }
    }

    /// Reclaims idle slack (`credit - held`) from every shard one shard lock at a time, returning
    /// freed credit outside shard locks.
    fn reclaim_idle(&self) -> u64 {
        let mut reclaimed = 0u64;
        for shard in &self.shards {
            let freed = {
                let mut s = shard.state.lock();
                if let Some(slack) = s.credit.checked_sub(s.held) {
                    s.credit = s.held;
                    slack
                } else {
                    0
                }
            };
            if freed > 0 {
                self.return_global(freed);
                reclaimed = reclaimed.saturating_add(freed);
            }
        }
        reclaimed
    }

    fn shared_has_waiters(&self) -> bool {
        matches!(self.backing, Backing::Shared { .. }) && memory::has_waiters()
    }

    fn source_reclaims_on_refusal(&self) -> bool {
        match &self.backing {
            Backing::Local { .. } => false,
            Backing::Shared { source, .. } => source.reclaims_on_refusal(),
        }
    }

    /// Re-verifies `asked` against `shards[shard_idx]` after acquiring `held_grant` off-lock,
    /// topping up if concurrent reclaim shrunk local slack, re-sampling whenever the positive
    /// remaining deficit strictly decreases (`exact_need = asked - (local_slack + held_grant)`),
    /// trimming any leftover idle surplus immediately when a process-budget waiter is parked, and
    /// refunding the entire accumulated `held_grant` cleanly on terminal refusal (zero overshoot,
    /// zero leak).
    fn try_commit_on_shard(
        &self,
        shard_idx: usize,
        what: &'static str,
        asked: u64,
        mut held_grant: u64,
    ) -> Result<()> {
        let shard = match self.shard(shard_idx) {
            Ok(shard) => shard,
            Err(err) => {
                self.return_global(held_grant);
                return Err(err);
            }
        };

        let (mut prev_deficit, full_top_up) = {
            let mut s = shard.state.lock();
            if let Some(surplus) =
                commit_if_fits(&mut s, asked, held_grant, self.shared_has_waiters())
            {
                drop(s);
                if surplus > 0 {
                    self.return_global(surplus);
                }
                return Ok(());
            }
            let Some(after_credit) = s.credit.checked_add(held_grant) else {
                drop(s);
                self.return_global(held_grant);
                return Err(LimboError::IntegerOverflow);
            };
            let Some(avail) = after_credit.checked_sub(s.held) else {
                drop(s);
                self.return_global(held_grant);
                return Err(shard_credit_underflow());
            };
            let exact_need = asked.saturating_sub(avail);
            let full_top_up = asked.saturating_sub(held_grant);
            (exact_need, full_top_up)
        };

        if prev_deficit == 0 || full_top_up == 0 {
            self.return_global(held_grant);
            return Err(LimboError::IntegerOverflow);
        }

        let top_up_ask = if self.shared_has_waiters() {
            prev_deficit
        } else {
            full_top_up
        };
        let mut last_err = match self.try_acquire_global(what, top_up_ask) {
            Ok(()) => {
                held_grant = held_grant.saturating_add(top_up_ask);
                let mut s = shard.state.lock();
                if let Some(surplus) =
                    commit_if_fits(&mut s, asked, held_grant, self.shared_has_waiters())
                {
                    drop(s);
                    if surplus > 0 {
                        self.return_global(surplus);
                    }
                    return Ok(());
                }
                if top_up_ask == full_top_up {
                    drop(s);
                    self.return_global(held_grant);
                    return Err(LimboError::IntegerOverflow);
                }
                // `top_up_ask == prev_deficit < full_top_up` and concurrent reclaim shrunk local
                // slack: continue into the decreasing exact-deficit loop below with a fresh error
                // if needed.
                let Some(after_credit) = s.credit.checked_add(held_grant) else {
                    drop(s);
                    self.return_global(held_grant);
                    return Err(LimboError::IntegerOverflow);
                };
                let Some(avail) = after_credit.checked_sub(s.held) else {
                    drop(s);
                    self.return_global(held_grant);
                    return Err(shard_credit_underflow());
                };
                let rem = asked.saturating_sub(avail);
                drop(s);
                match self.try_acquire_global(what, rem) {
                    Ok(()) => {
                        held_grant = held_grant.saturating_add(rem);
                        let mut s = shard.state.lock();
                        if let Some(surplus) =
                            commit_if_fits(&mut s, asked, held_grant, self.shared_has_waiters())
                        {
                            drop(s);
                            if surplus > 0 {
                                self.return_global(surplus);
                            }
                            return Ok(());
                        }
                        drop(s);
                        self.return_global(held_grant);
                        return Err(LimboError::IntegerOverflow);
                    }
                    Err(LimboError::MemoryBudget(err)) => err,
                    Err(other) => {
                        self.return_global(held_grant);
                        return Err(other);
                    }
                }
            }
            Err(LimboError::MemoryBudget(e_full)) => {
                if prev_deficit < top_up_ask {
                    match self.try_acquire_global(what, prev_deficit) {
                        Ok(()) => {
                            held_grant = held_grant.saturating_add(prev_deficit);
                            e_full
                        }
                        Err(LimboError::MemoryBudget(e_exact)) => e_exact,
                        Err(other) => {
                            self.return_global(held_grant);
                            return Err(other);
                        }
                    }
                } else {
                    e_full
                }
            }
            Err(other) => {
                self.return_global(held_grant);
                return Err(other);
            }
        };

        // Strictly decreasing exact-deficit commit/re-sampling loop (bounded by initial
        // `prev_deficit`, zero picked retry constants).
        loop {
            let exact_need = {
                let mut s = shard.state.lock();
                if let Some(surplus) =
                    commit_if_fits(&mut s, asked, held_grant, self.shared_has_waiters())
                {
                    drop(s);
                    if surplus > 0 {
                        self.return_global(surplus);
                    }
                    return Ok(());
                }
                let Some(after_credit) = s.credit.checked_add(held_grant) else {
                    drop(s);
                    self.return_global(held_grant);
                    return Err(LimboError::IntegerOverflow);
                };
                let Some(avail) = after_credit.checked_sub(s.held) else {
                    drop(s);
                    self.return_global(held_grant);
                    return Err(shard_credit_underflow());
                };
                asked.saturating_sub(avail)
            };
            if exact_need == 0 || exact_need >= prev_deficit {
                self.return_global(held_grant);
                return Err(LimboError::MemoryBudget(last_err));
            }
            prev_deficit = exact_need;
            match self.try_acquire_global(what, exact_need) {
                Ok(()) => {
                    held_grant = held_grant.saturating_add(exact_need);
                }
                Err(LimboError::MemoryBudget(err)) => {
                    last_err = err;
                }
                Err(other) => {
                    self.return_global(held_grant);
                    return Err(other);
                }
            }
        }
    }

    /// Reserves `n` bytes on `shard_idx` using Cormen §17.4 per-shard doubling, Pass-2 idle
    /// credit reclaim, exact-deficit fallback, and post-refusal monotonic late-release re-sampling.
    fn reserve_on(&self, shard_idx: usize, what: &'static str, n: usize) -> Result<u64> {
        self.reserve_preferred_or_exact_on(shard_idx, what, n, n)
    }

    /// Reserves `preferred` bytes on `shard_idx`, falling back to `exact` (`<= preferred`) on
    /// `MemoryBudget` inside a single Pass-1/Pass-2 cycle so doubling callers (`RedoBuf`,
    /// `txn.changed`) never trigger double global reclaim sweeps on refusal.
    fn reserve_preferred_or_exact_on(
        &self,
        shard_idx: usize,
        what: &'static str,
        preferred: usize,
        exact: usize,
    ) -> Result<u64> {
        let exact_u64 = u64::try_from(exact).map_err(|_| LimboError::IntegerOverflow)?;
        let preferred_u64 =
            u64::try_from(preferred.max(exact)).map_err(|_| LimboError::IntegerOverflow)?;
        if exact_u64 == 0 {
            return Ok(0);
        }
        let shard = self.shard(shard_idx)?;

        let (exact_need, more, held_before, slack_before, waiting_pass1) = {
            let mut s = shard.state.lock();
            let waiting = self.shared_has_waiters();
            if let Some(surplus) = commit_if_fits(&mut s, preferred_u64, 0, waiting) {
                drop(s);
                if surplus > 0 {
                    self.return_global(surplus);
                }
                return Ok(preferred_u64);
            }
            let slack = s
                .credit
                .checked_sub(s.held)
                .ok_or_else(shard_credit_underflow)?;
            let pref_need = preferred_u64.saturating_sub(slack);
            let exact_need = exact_u64.saturating_sub(slack);
            // Cormen §17.4 doubling: max(credit + need, 2 * credit) - credit == max(need, credit).
            // When credit == 0, `more == pref_need == preferred` (seeded from caller's request).
            // While a process-budget waiter is parked, request only the exact deficit `pref_need`.
            let more = if waiting {
                pref_need
            } else {
                pref_need.max(s.credit)
            };
            (exact_need, more, s.held, slack, waiting)
        };

        // Pass 1 (pre-reclaim): try doubling grant for `preferred`, falling back directly to
        // `exact_need` for `exact` (<= 2 global sweeps total on refusal).
        let pass1_refusal = if exact_need == 0 {
            match self.try_acquire_global(what, more) {
                Ok(()) => match self.try_commit_on_shard(shard_idx, what, preferred_u64, more) {
                    Ok(()) => return Ok(preferred_u64),
                    Err(LimboError::MemoryBudget(_)) => None,
                    Err(other) => return Err(other),
                },
                Err(LimboError::MemoryBudget(_)) => {
                    let mut s = shard.state.lock();
                    if let Some(surplus) =
                        commit_if_fits(&mut s, exact_u64, 0, self.shared_has_waiters())
                    {
                        drop(s);
                        if surplus > 0 {
                            self.return_global(surplus);
                        }
                        return Ok(exact_u64);
                    }
                    None
                }
                Err(other) => return Err(other),
            }
        } else {
            match self.try_acquire_global(what, more) {
                Ok(()) => match self.try_commit_on_shard(shard_idx, what, preferred_u64, more) {
                    Ok(()) => return Ok(preferred_u64),
                    Err(LimboError::MemoryBudget(err)) => Some((err, preferred_u64, held_before)),
                    Err(other) => return Err(other),
                },
                Err(LimboError::MemoryBudget(_)) if more > exact_need => {
                    match self.try_acquire_global(what, exact_need) {
                        Ok(()) => {
                            match self.try_commit_on_shard(shard_idx, what, exact_u64, exact_need) {
                                Ok(()) => return Ok(exact_u64),
                                Err(LimboError::MemoryBudget(err)) => {
                                    Some((err, exact_u64, held_before))
                                }
                                Err(other) => return Err(other),
                            }
                        }
                        Err(LimboError::MemoryBudget(err)) => {
                            Some((err, exact_need, held_before.saturating_sub(slack_before)))
                        }
                        Err(other) => return Err(other),
                    }
                }
                Err(LimboError::MemoryBudget(err)) => {
                    Some((err, exact_need, held_before.saturating_sub(slack_before)))
                }
                Err(other) => return Err(other),
            }
        };
        let taken_after_pass1 = self.taken();
        let asked = exact_u64;

        // Pass 2: reclaim idle credits strictly outside all shard locks. When `Source::take`
        // already swept global idle credits on refusal, skip the duplicate process-wide sweep and
        // still reclaim this budget's own sibling shards.
        let reclaimed_local = self.reclaim_idle();
        let source_reclaims = self.source_reclaims_on_refusal();
        if matches!(self.backing, Backing::Shared { .. }) && !source_reclaims {
            memory::reclaim_idle_credits();
        }

        let (mut prev_need, held_after, waiting_pass2) = {
            let mut s = shard.state.lock();
            let waiting = self.shared_has_waiters();
            if let Some(surplus) = commit_if_fits(&mut s, asked, 0, waiting) {
                drop(s);
                if surplus > 0 {
                    self.return_global(surplus);
                }
                return Ok(asked);
            }
            let slack = s
                .credit
                .checked_sub(s.held)
                .ok_or_else(shard_credit_underflow)?;
            (asked.saturating_sub(slack), s.held, waiting)
        };
        // Skip Pass-2 short-circuit if a waiter was observed (redirecting releases straight to
        // `Source`), if this budget returned net bytes to `Source` after Pass 1 failed, or if
        // shard-local live bytes fell below `min_held` (so `held_after + asked` can now fit even
        // when a waiter or quarter-contraction returned the freed bytes to `Source`).
        if let Some((err, tried_need, min_held)) = pass1_refusal {
            if source_reclaims
                && reclaimed_local == 0
                && !waiting_pass1
                && !waiting_pass2
                && self.taken() >= taken_after_pass1
                && held_after >= min_held
                && prev_need >= tried_need
            {
                return Err(LimboError::MemoryBudget(err));
            }
        }

        let pass2_preferred = if self.shared_has_waiters() {
            prev_need
        } else {
            asked
        };
        let post_acquired = match self.try_acquire_with_fallback(what, pass2_preferred, prev_need) {
            Ok(acquired) => acquired,
            Err(LimboError::MemoryBudget(mut last_err)) => {
                // Strictly decreasing late-release re-sampling loop (bounded by `prev_need`).
                loop {
                    let exact_need = {
                        let mut s = shard.state.lock();
                        if let Some(surplus) =
                            commit_if_fits(&mut s, asked, 0, self.shared_has_waiters())
                        {
                            drop(s);
                            if surplus > 0 {
                                self.return_global(surplus);
                            }
                            return Ok(asked);
                        }
                        let slack = s
                            .credit
                            .checked_sub(s.held)
                            .ok_or_else(shard_credit_underflow)?;
                        asked.saturating_sub(slack)
                    };
                    if exact_need >= prev_need {
                        return Err(LimboError::MemoryBudget(last_err));
                    }
                    prev_need = exact_need;
                    match self.try_acquire_global(what, exact_need) {
                        Ok(()) => break exact_need,
                        Err(LimboError::MemoryBudget(err)) => {
                            last_err = err;
                        }
                        Err(other) => return Err(other),
                    }
                }
            }
            Err(other) => return Err(other),
        };

        self.try_commit_on_shard(shard_idx, what, asked, post_acquired)?;
        Ok(asked)
    }

    /// Releases `n` bytes directly on originating `shard_idx` in O(1) (1 shard lock), returning
    /// freed shard slack immediately to `Source` when any process-budget waiter is parked
    /// (`memory::has_waiters()`), and otherwise applying Cormen §17.4 quarter-contraction (100%
    /// return when `held == 0`).
    fn release_on(&self, shard_idx: usize, n: u64) {
        if n == 0 {
            return;
        }
        let Some(shard) = self.shards.get(shard_idx) else {
            return;
        };
        let freed = {
            let mut s = shard.state.lock();
            s.held = s.held.saturating_sub(n);
            if matches!(self.backing, Backing::Shared { .. }) && memory::has_waiters() {
                if let Some(slack) = s.credit.checked_sub(s.held) {
                    s.credit = s.held;
                    slack
                } else {
                    0
                }
            } else if s.held.saturating_mul(4) < s.credit {
                let keep = s.held.saturating_mul(2);
                if let Some(freed) = s.credit.checked_sub(keep) {
                    s.credit = keep;
                    freed
                } else {
                    0
                }
            } else {
                0
            }
        };
        if freed > 0 {
            self.return_global(freed);
        }
    }

    /// Releases pre-collected `(shard, bytes)` charges to their exact originating shards.
    fn release_charges(&self, charges: &[(usize, u64)]) {
        for &(shard_idx, bytes) in charges {
            self.release_on(shard_idx, bytes);
        }
    }
}

impl Drop for BudgetInner {
    fn drop(&mut self) {
        if let Some(guard) = self.reclaim_guard.take() {
            guard.unregister();
        }
        if let Backing::Shared {
            source,
            confirmed_taken,
        } = &self.backing
        {
            let remaining = confirmed_taken.swap(0, Ordering::AcqRel);
            if remaining > 0 {
                source.give(remaining);
            }
        }
    }
}

/// The bytes the versioned storage may hold beside its pages (decision 10, §16.4): row versions
/// and their heads, transactions' read and write records, and the commits kept for validation. A
/// reservation past `limit`, or one its memory source refuses, is refused, typed, and nothing is
/// taken.
pub struct Budget {
    inner: Arc<BudgetInner>,
}

impl Budget {
    pub fn new(limit: u64) -> Self {
        Self::new_with_shards(limit, budget_shard_count())
    }

    /// A budget whose bytes come from `source`, as much as it grants.
    pub fn shared(source: Arc<dyn Source>) -> Self {
        Self::shared_with_shards(source, budget_shard_count())
    }

    fn new_with_shards(limit: u64, shard_count: usize) -> Self {
        let inner = Arc::new(BudgetInner::new(
            Backing::Local {
                limit,
                reserved: AtomicU64::new(0),
            },
            shard_count,
            None,
        ));
        Self { inner }
    }

    fn shared_with_shards(source: Arc<dyn Source>, shard_count: usize) -> Self {
        let inner = Arc::new_cyclic(|weak: &Weak<BudgetInner>| {
            let weak = weak.clone();
            let guard = memory::register_reclaimer(Arc::new(move || {
                weak.upgrade().map_or(0, |budget| budget.reclaim_idle())
            }));
            BudgetInner::new(
                Backing::Shared {
                    source,
                    confirmed_taken: AtomicU64::new(0),
                },
                shard_count,
                Some(guard),
            )
        });
        Self { inner }
    }

    pub fn limit(&self) -> u64 {
        self.inner.limit()
    }

    /// The bytes held now.
    pub fn held(&self) -> u64 {
        self.inner.held()
    }

    /// The bytes taken from the source now (0 without one).
    pub fn taken(&self) -> u64 {
        self.inner.taken()
    }

    fn current_shard(&self) -> usize {
        self.inner.current_shard()
    }

    fn reserve_on(&self, shard: usize, what: &'static str, n: usize) -> Result<u64> {
        self.inner.reserve_on(shard, what, n)
    }

    fn reserve_preferred_or_exact_on(
        &self,
        shard: usize,
        what: &'static str,
        preferred: usize,
        exact: usize,
    ) -> Result<u64> {
        self.inner
            .reserve_preferred_or_exact_on(shard, what, preferred, exact)
    }

    fn release_on(&self, shard: usize, n: u64) {
        self.inner.release_on(shard, n);
    }

    fn release_charges(&self, charges: &[(usize, u64)]) {
        self.inner.release_charges(charges);
    }

    #[cfg(test)]
    fn reserve(&self, what: &'static str, n: usize) -> Result<Charge> {
        let shard = self.current_shard();
        let bytes = self.reserve_on(shard, what, n)?;
        Ok(Charge { shard, bytes })
    }

    fn release(&self, charge: Charge) {
        self.release_on(charge.shard, charge.bytes);
    }
}

impl Drop for Budget {
    fn drop(&mut self) {
        // Return idle shard slack immediately; any retained `Arc<VTree>` or `Txn` still holds a
        // strong `Arc<BudgetInner>`, keeping its live bytes charged to `Source` and its
        // `ReclaimGuard` active until the final `Arc<BudgetInner>` drops.
        self.inner.reclaim_idle();
    }
}

/// Fallibly contracts `vec`'s backing buffer toward `target.max(vec.len())` without ever invoking
/// infallible `Vec::shrink_to` on a non-zero target (which aborts on allocator OOM, `CLAUDE.md §1`)
/// and without exceeding `budget` during the temporary copy.
fn shrink_vec_fallible<T>(
    vec: &mut Vec<T>,
    target: usize,
    budget: &Budget,
    shard: usize,
    what: &'static str,
) -> Result<()> {
    let target = target.max(vec.len());
    let old_cap = vec.capacity();
    if target >= old_cap {
        return Ok(());
    }
    if target == 0 {
        let old = std::mem::take(vec);
        drop(old);
        return Ok(());
    }
    let elem_size = size_of::<T>();
    let temp_bytes = target
        .checked_mul(elem_size)
        .ok_or(LimboError::IntegerOverflow)?;
    let reserved_temp = match budget.reserve_on(shard, what, temp_bytes) {
        Ok(n) => n,
        Err(LimboError::MemoryBudget(_)) => return Ok(()),
        Err(e) => return Err(e),
    };
    let mut shrunk: Vec<T> = Vec::new();
    if shrunk.try_reserve_exact(target).is_err() {
        budget.release_on(shard, reserved_temp);
        return Ok(());
    }
    let new_cap = shrunk.capacity();
    if new_cap >= old_cap {
        drop(shrunk);
        budget.release_on(shard, reserved_temp);
        return Ok(());
    }
    let new_bytes = match new_cap
        .checked_mul(elem_size)
        .and_then(|b| u64::try_from(b).ok())
    {
        Some(b) => b,
        None => {
            drop(shrunk);
            budget.release_on(shard, reserved_temp);
            return Err(LimboError::IntegerOverflow);
        }
    };
    let mut total_temp = reserved_temp;
    if new_bytes > reserved_temp {
        let surplus = match new_bytes
            .checked_sub(reserved_temp)
            .and_then(|d| usize::try_from(d).ok())
        {
            Some(s) => s,
            None => {
                drop(shrunk);
                budget.release_on(shard, reserved_temp);
                return Err(LimboError::IntegerOverflow);
            }
        };
        match budget.reserve_on(shard, what, surplus) {
            Ok(extra) => {
                total_temp = match total_temp.checked_add(extra) {
                    Some(t) => t,
                    None => {
                        drop(shrunk);
                        budget.release_on(shard, total_temp);
                        budget.release_on(shard, extra);
                        return Err(LimboError::IntegerOverflow);
                    }
                };
            }
            Err(LimboError::MemoryBudget(_)) => {
                drop(shrunk);
                budget.release_on(shard, reserved_temp);
                return Ok(());
            }
            Err(e) => {
                drop(shrunk);
                budget.release_on(shard, reserved_temp);
                return Err(e);
            }
        }
    }
    shrunk.append(vec);
    let old = std::mem::replace(vec, shrunk);
    drop(old);
    budget.release_on(shard, total_temp);
    Ok(())
}

/// Ensures `vec` holds at least `needed_cap` elements using Cormen §17.4 doubling with
/// exact-deficit fallback on `MemoryBudget`, fallible `try_reserve_exact`, and exact
/// backing-capacity accounting (`u64::try_from(vec.capacity() * size_of::<T>()) == *cap_charged`).
fn grow_vec_budgeted<T>(
    vec: &mut Vec<T>,
    needed_cap: usize,
    cap_charged: &mut u64,
    txn_charged: &mut u64,
    budget: &Budget,
    shard: usize,
    what: &'static str,
) -> Result<bool> {
    let old_cap = vec.capacity();
    if needed_cap <= old_cap {
        return Ok(false);
    }
    let elem_size = size_of::<T>();
    let exact_bytes = needed_cap
        .checked_sub(old_cap)
        .and_then(|d| d.checked_mul(elem_size))
        .ok_or(LimboError::IntegerOverflow)?;
    let target_cap = needed_cap.max(old_cap.saturating_mul(2));
    let preferred_bytes = target_cap
        .checked_sub(old_cap)
        .and_then(|d| d.checked_mul(elem_size))
        .unwrap_or(exact_bytes);
    let preferred_cap = if preferred_bytes == exact_bytes {
        needed_cap
    } else {
        target_cap
    };
    let reserved_delta =
        budget.reserve_preferred_or_exact_on(shard, what, preferred_bytes, exact_bytes)?;
    let granted_cap = if usize::try_from(reserved_delta).ok() == Some(preferred_bytes) {
        preferred_cap
    } else {
        needed_cap
    };
    let additional = granted_cap
        .checked_sub(vec.len())
        .ok_or(LimboError::IntegerOverflow)?;
    if vec.try_reserve_exact(additional).is_err() {
        budget.release_on(shard, reserved_delta);
        return Err(LimboError::OutOfMemory);
    }
    let actual_cap = vec.capacity();
    let actual_bytes = actual_cap
        .checked_mul(elem_size)
        .and_then(|b| u64::try_from(b).ok())
        .ok_or(LimboError::IntegerOverflow)?;
    let expected_bytes = cap_charged
        .checked_add(reserved_delta)
        .ok_or(LimboError::IntegerOverflow)?;
    if actual_bytes > expected_bytes {
        let surplus = actual_bytes
            .checked_sub(expected_bytes)
            .and_then(|d| usize::try_from(d).ok())
            .ok_or(LimboError::IntegerOverflow)?;
        if let Err(e) = budget.reserve_on(shard, what, surplus) {
            let _ = shrink_vec_fallible(vec, old_cap, budget, shard, what);
            let after_cap = vec.capacity();
            let after_bytes = after_cap
                .checked_mul(elem_size)
                .and_then(|b| u64::try_from(b).ok())
                .unwrap_or(actual_bytes);
            let kept_delta = after_bytes.saturating_sub(*cap_charged);
            if kept_delta <= reserved_delta {
                let refund = reserved_delta.saturating_sub(kept_delta);
                if refund > 0 {
                    budget.release_on(shard, refund);
                }
                *cap_charged = after_bytes;
                *txn_charged = txn_charged
                    .checked_add(kept_delta)
                    .ok_or(LimboError::IntegerOverflow)?;
            } else {
                budget.release_on(shard, reserved_delta);
            }
            return Err(e);
        }
    } else if expected_bytes > actual_bytes {
        let excess = expected_bytes
            .checked_sub(actual_bytes)
            .ok_or(LimboError::IntegerOverflow)?;
        if excess > 0 {
            budget.release_on(shard, excess);
        }
    }
    let realized_delta = actual_bytes
        .checked_sub(*cap_charged)
        .ok_or(LimboError::IntegerOverflow)?;
    *txn_charged = txn_charged
        .checked_add(realized_delta)
        .ok_or(LimboError::IntegerOverflow)?;
    *cap_charged = actual_bytes;
    Ok(true)
}

/// Fallibly contracts `vec` toward `target` (clamped to `vec.len()`) BEFORE refunding the exact
/// realized byte decrease from `*cap_charged`, `*txn_charged`, and `budget`.
fn shrink_vec_budgeted<T>(
    vec: &mut Vec<T>,
    target: usize,
    cap_charged: &mut u64,
    txn_charged: &mut u64,
    budget: &Budget,
    shard: usize,
    what: &'static str,
) -> Result<()> {
    let elem_size = size_of::<T>();
    let old_bytes = *cap_charged;
    shrink_vec_fallible(vec, target, budget, shard, what)?;
    let new_bytes = vec
        .capacity()
        .checked_mul(elem_size)
        .and_then(|b| u64::try_from(b).ok())
        .ok_or(LimboError::IntegerOverflow)?;
    let freed = old_bytes.checked_sub(new_bytes).ok_or_else(|| {
        LimboError::InternalError("versioned storage: vec capacity grew during shrink".into())
    })?;
    let new_txn_charged = txn_charged.checked_sub(freed).ok_or_else(|| {
        LimboError::InternalError("versioned storage: transaction charge underflow".into())
    })?;
    *cap_charged = new_bytes;
    *txn_charged = new_txn_charged;
    if freed > 0 {
        budget.release_on(shard, freed);
    }
    Ok(())
}

/// Contiguous per-transaction buffer of pure encoded [`Op`]s starting at byte `0`
/// (`docs/design/engine.md §16.1`).
///
/// Hard invariant: `u64::try_from(self.bytes.capacity()) == Ok(self.charged)`.
pub struct RedoBuf {
    bytes: Vec<u8>,
    op_count: u32,
    charged: u64,
}

impl RedoBuf {
    fn new() -> Self {
        Self {
            bytes: Vec::new(),
            op_count: 0,
            charged: 0,
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn capacity(&self) -> usize {
        self.bytes.capacity()
    }

    pub fn op_count(&self) -> u32 {
        self.op_count
    }

    pub fn charged(&self) -> u64 {
        self.charged
    }

    pub fn is_empty(&self) -> bool {
        self.op_count == 0 && self.bytes.is_empty()
    }

    fn prepare_grow(
        &mut self,
        add: usize,
        budget: &Budget,
        shard: usize,
        txn_charged: &mut u64,
    ) -> Result<bool> {
        let _ = self.op_count.checked_add(1).ok_or(LimboError::TooBig)?;
        let needed = self
            .bytes
            .len()
            .checked_add(add)
            .ok_or(LimboError::IntegerOverflow)?;
        let _ = u32::try_from(needed).map_err(|_| LimboError::TooBig)?;
        grow_vec_budgeted(
            &mut self.bytes,
            needed,
            &mut self.charged,
            txn_charged,
            budget,
            shard,
            "a transaction's changes",
        )
    }

    fn shrink_to_budgeted(
        &mut self,
        target: usize,
        budget: &Budget,
        shard: usize,
        txn_charged: &mut u64,
    ) -> Result<()> {
        shrink_vec_budgeted(
            &mut self.bytes,
            target,
            &mut self.charged,
            txn_charged,
            budget,
            shard,
            "a transaction's changes",
        )
    }

    fn push_put_unchecked_cap(&mut self, tree: u64, key: &[u8], value: &[u8]) -> Result<()> {
        let next = self.op_count.checked_add(1).ok_or(LimboError::TooBig)?;
        redo::encode_put_into(&mut self.bytes, tree, key, value)?;
        self.op_count = next;
        Ok(())
    }

    fn push_remove_unchecked_cap(&mut self, tree: u64, key: &[u8]) -> Result<()> {
        let next = self.op_count.checked_add(1).ok_or(LimboError::TooBig)?;
        redo::encode_remove_into(&mut self.bytes, tree, key)?;
        self.op_count = next;
        Ok(())
    }
}

/// A read's view: the commits at or before `start`, and its own transaction's changes.
#[derive(Clone, Copy, Debug)]
pub struct Snapshot {
    pub start: Ts,
    own: Option<u64>,
}

/// A transaction: its id, its snapshot, and the rows it changed, each once, in order. It ends by
/// [`Versioned::commit`] or [`Versioned::abort`]; after any error of a change, by `abort`.
pub struct Txn {
    pub id: u64,
    pub start: Ts,
    /// The newest commit the schema its statements were checked against can hold (lane
    /// g7s2-19, `AC-NS.2.1`): its start, or earlier, the newest commit published before its
    /// connection's pager began the read whose header its schema checks read
    /// ([`Txn::schema_seen_by`]). A commit that changed the catalog after it refuses its writes.
    schema_seen: Ts,
    changed: Vec<(u64, Vec<u8>)>,
    /// Exact backing-array byte capacity currently charged for `changed` (subtotal of `charged`).
    changed_cap_charged: u64,
    /// The trees it has changed a row of, each once, counted in [`Clock`]'s `writing` until it
    /// ends (G7 step 2, `AC-NS.2.1`). A rollback to a savepoint keeps them: counted a little
    /// longer, a summary is only built again.
    trees: Vec<u64>,
    /// The thread it first changed a row on, counted with it among each tree's writers (lane
    /// g7s2-17): a wait on that thread for the tree's writers is refused.
    writer: Option<std::thread::ThreadId>,
    /// Pure encoded `Op` stream in write order, capacity-charged inside `charged`
    /// (`docs/design/engine.md §16.1`).
    redo: RedoBuf,
    /// What it read through [`VTree::read`], [`VTree::read_range`] and [`Versioned::keep_read`]: its
    /// commit's validation.
    reads: Reads,
    /// Strong handle to the originating budget so a `Txn` outliving `Versioned::drop` keeps its
    /// live charges accounted in `Source` and drops free buffers before refunding.
    budget: Arc<BudgetInner>,
    /// Canonical transaction ledger (`docs/design/engine.md §16.1, §16.4`), attributed to
    /// `budget_shard`: `charged == redo.charged + changed_cap_charged + sum(changed[i].1.capacity())`.
    budget_shard: usize,
    charged: u64,
    read_bytes: u64,
    rules: Rules,
    /// Where its running statement reads, kept open while the statement's changes are made against
    /// later commits ([`Clock::follow`]): `start` is then the newest it follows.
    reading: Option<Ts>,
    /// The rows it locked at a version its statement's snapshot doesn't see ([`VTree::lock`]): one
    /// that its statement then left as it was is put back as it was, unchanged, at its commit.
    locked: Vec<(u64, Vec<u8>)>,
}

/// How a transaction is isolated where it is not the database's default (docs/design/postgres.md
/// section 8): the validation its commit is checked by, and whether a row another open
/// transaction has changed refuses it or makes it wait. A session of the PostgreSQL dialect
/// chooses them by its isolation level ([`super::switch::Level`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Rules {
    /// The validation of its commit: the database's when none.
    pub validation: Option<Validation>,
    /// Whether a row of another's keeps its statement waiting (`RowTaken`) rather than refusing
    /// its transaction (`WriteWriteConflict`).
    pub waits: bool,
    /// Whether its statement goes on with the newest version of a row that a commit since the
    /// statement's snapshot changed (READ COMMITTED's, rechecked: [`VTree::lock`]), rather than
    /// being refused it.
    pub follows: bool,
}

/// What [`VTree::lock`] took: the version its statement's snapshot saw, or a later one, which may
/// have removed the row.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Locked {
    Held,
    Moved { removed: bool },
}

/// How a database validates a commit (decision 5). Each one is the floor, snapshot isolation with
/// the first writer winning, and what it adds; G8 step 1 measures the three that make it
/// serializable against each other on the same commit path, and keeps one.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum Validation {
    /// Nothing: snapshot isolation, which allows write skew. The Elle checks' control, set by
    /// [`Versioned::with_validation`], which the Elle checks, this file's tests and the validations'
    /// bench (`amphora-bench --cc`) call on a storage of their own; and a transaction's own, from a
    /// session's level (`Rules`, docs/design/postgres.md section 8). SQL's storage
    /// (`durable::Database`, through the switch) is never opened with it. Its gap (lane g7s2-18,
    /// `AC-NS.2.1`): a `CREATE INDEX` that read its table while a writer of the table committed
    /// beside it is not refused here, and its index lacks that writer's rows; every other
    /// validation refuses it, and a session's transaction that changes the catalog takes the
    /// database's validation ([`Txn::validate_fully`]).
    Snapshot,
    /// Precision locking as HyPer adapts it (Neumann, Mühlbauer, Kemper, SIGMOD 2015): a
    /// transaction that wrote checks the rows and spans it read against the rows written by the
    /// commits since its snapshot; any match refuses it. One that only read commits as of its
    /// snapshot, unchecked.
    #[default]
    Precision,
    /// Serializable snapshot isolation as PostgreSQL makes it (Cahill, Röhm, Fekete, SIGMOD 2008;
    /// Ports, Grittner, PVLDB 5(12), 2012): read-write antidependencies among concurrent
    /// transactions, refusing one only where it would complete a dangerous structure
    /// `in -> pivot -> out` whose `out` committed first. Every commit's reads are kept while a
    /// concurrent transaction is open.
    Ssi,
    /// Optimistic validation as Silo makes it (Tu, Zheng, Kohler, Liskov, Madden, SOSP 2013): each
    /// row read is checked in its tree, by the version its head names, for a commit since the
    /// snapshot; each span is read again for one (Silo's node set, at row grain: an open writer's
    /// in-place change moves a leaf's version, which would refuse its own readers). Nothing is
    /// kept between commits.
    Occ,
}

/// What a transaction read: rows by key, and spans of keys, each in its tree.
#[derive(Default)]
struct Reads {
    points: Vec<(u64, Vec<u8>)>,
    spans: Vec<Span>,
    /// Whether a read went unkept: the budget refused even the whole-tree span after the
    /// narrower reads were let go ([`Reads::keep`]), so these reads no longer stand for what the
    /// transaction read, and a commit that validates by them refuses (decision 5).
    lost: bool,
}

/// The keys of a tree from `from` to `to`, both included (none: from the least, to the greatest).
struct Span {
    tree: u64,
    from: Option<Vec<u8>>,
    to: Option<Vec<u8>>,
}

impl Reads {
    /// Whether the whole of tree `tree` is read: no narrower read of it needs keeping.
    fn whole(&self, tree: u64) -> bool {
        self.spans
            .iter()
            .any(|s| s.tree == tree && s.from.is_none() && s.to.is_none())
    }

    /// Keeps a read the budget lets it keep; past it, every read of `tree` becomes the whole tree
    /// (PostgreSQL's escalation of predicate locks to the relation: a superset of what was read,
    /// so a validation refuses at least what it would have). `bytes` charged to `budget`.
    fn keep(
        &mut self,
        budget: &Budget,
        shard: usize,
        bytes: &mut u64,
        tree: u64,
        size: usize,
        add: impl FnOnce(&mut Self),
    ) -> Result<()> {
        if self.lost || self.whole(tree) {
            return Ok(());
        }
        match budget.reserve_on(shard, "a transaction's reads", size) {
            Ok(n) => {
                add(self);
                *bytes = bytes.saturating_add(n);
                Ok(())
            }
            Err(LimboError::MemoryBudget(_)) => {
                let mut freed = 0u64;
                self.points.retain(|(t, k)| {
                    if *t == tree {
                        freed = freed.saturating_add(point_bytes(k));
                    }
                    *t != tree
                });
                self.spans.retain(|s| {
                    if s.tree == tree {
                        freed = freed.saturating_add(s.bytes());
                    }
                    s.tree != tree
                });
                budget.release_on(shard, freed);
                *bytes = bytes.saturating_sub(freed);
                let whole = Span {
                    tree,
                    from: None,
                    to: None,
                };
                let n = match budget.reserve_on(shard, "a transaction's reads", size_of::<Span>()) {
                    Ok(n) => n,
                    Err(e) => {
                        self.lost = true;
                        return Err(e);
                    }
                };
                self.spans.push(whole);
                *bytes = bytes.saturating_add(n);
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    fn is_empty(&self) -> bool {
        self.points.is_empty() && self.spans.is_empty()
    }

    /// Whether these reads saw `key` of tree `tree`: a row read under it, or a span holding it.
    fn covers(&self, v: &Versioned, tree: u64, key: &[u8]) -> Result<bool> {
        let mut points = self.points.iter().filter(|(t, _)| *t == tree).peekable();
        let mut spans = self.spans.iter().filter(|s| s.tree == tree).peekable();
        if points.peek().is_none() && spans.peek().is_none() {
            return Ok(false);
        }
        let t = v.tree(tree)?;
        let cmp = t.tree.compare();
        if points.any(|(_, k)| cmp(k, key) == Order::Equal) {
            return Ok(true);
        }
        Ok(spans.any(|s| {
            s.from
                .as_deref()
                .is_none_or(|f| cmp(f, key) != Order::Greater)
                && s.to
                    .as_deref()
                    .is_none_or(|t| cmp(key, t) != Order::Greater)
        }))
    }
}

/// The bytes a row read keeps (its key and its entry).
fn point_bytes(key: &[u8]) -> u64 {
    u64::try_from(size_of::<(u64, Vec<u8>)>().saturating_add(key.len())).unwrap_or(u64::MAX)
}

impl Span {
    /// The bytes a span read keeps.
    fn bytes(&self) -> u64 {
        let ends = self
            .from
            .as_ref()
            .map_or(0, Vec::len)
            .saturating_add(self.to.as_ref().map_or(0, Vec::len));
        u64::try_from(size_of::<Span>().saturating_add(ends)).unwrap_or(u64::MAX)
    }
}

/// A commit precision locking or SSI keeps while a transaction concurrent with it is open: its
/// timestamp, the rows it wrote, and for SSI what it read and the earliest commit it read past
/// that came before its own (its `out` edge to a transaction that committed first).
struct Committed {
    ts: Ts,
    writes: Vec<(u64, Vec<u8>)>,
    reads: Reads,
    out_first: Option<Ts>,
    /// Originating-shard budget charge for this kept commit.
    charge: Charge,
}

impl Txn {
    /// Whether it has changed a row: a read of a column copy, fed by commits alone, would miss it
    /// (G11 step 5, CS.5).
    pub fn wrote(&self) -> bool {
        !self.changed.is_empty()
    }

    /// Whether it has changed a row of tree `tree` (G7 step 2, `AC-NS.2.1`).
    pub fn wrote_tree(&self, tree: u64) -> bool {
        self.trees.contains(&tree)
    }

    /// Its statements checked the schema against a header read in a pager snapshot begun when
    /// `ts` was the newest commit published ([`Clock::published`], read before that snapshot
    /// began), so a catalog change after `ts` may be missing from what they were compiled
    /// against, though its snapshot, begun later, holds it (lane g7s2-19, `AC-NS.2.1`).
    pub fn schema_seen_by(&mut self, ts: Ts) {
        self.schema_seen = self.schema_seen.min(ts);
    }

    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            start: self.reading.unwrap_or(self.start),
            own: Some(self.id),
        }
    }

    /// What its changes are made against: its snapshot, or the commits its statement followed
    /// ([`Clock::follow`]).
    pub fn newest(&self) -> Snapshot {
        Snapshot {
            start: self.start,
            own: Some(self.id),
        }
    }

    /// Its isolation, chosen before it changes or reads a row.
    pub fn isolate(&mut self, rules: Rules) {
        self.rules = rules;
    }

    /// Its commit is validated by the database's validation from here on, what it reads kept for it:
    /// a transaction that changes the catalog, so that an index it builds beside a commit that adds
    /// rows is refused ([`Validation::Snapshot`] alone would let it stand).
    pub fn validate_fully(&mut self) {
        self.rules.validation = None;
    }

    /// Why it can't change a row another's newest version is of: `holder` the open transaction's id,
    /// none for one that committed since its snapshot.
    fn taken(&self, holder: Option<u64>) -> LimboError {
        if self.rules.waits {
            LimboError::RowTaken(holder)
        } else {
            LimboError::WriteWriteConflict
        }
    }

    /// A savepoint here: [`Versioned::rollback_to`] puts the transaction's rows back as they are
    /// now.
    pub fn savepoint(&self) -> Savepoint {
        Savepoint {
            txn: self.id,
            ops_bytes: self.redo.len(),
            ops_count: self.redo.op_count(),
            changed: self.changed.len(),
        }
    }

    pub fn redo_bytes(&self) -> &[u8] {
        self.redo.as_bytes()
    }

    pub fn redo_capacity(&self) -> usize {
        self.redo.capacity()
    }

    pub fn redo_op_count(&self) -> u32 {
        self.redo.op_count()
    }

    pub fn redo_charged(&self) -> u64 {
        self.redo.charged()
    }

    pub fn changed_cap_charged(&self) -> u64 {
        self.changed_cap_charged
    }

    pub fn changed_capacity(&self) -> usize {
        self.changed.capacity()
    }

    pub fn changed_keys_capacity(&self) -> u64 {
        self.changed.iter().fold(0u64, |acc, (_, k)| {
            acc.saturating_add(u64::try_from(k.capacity()).unwrap_or(u64::MAX))
        })
    }

    pub fn charged(&self) -> u64 {
        self.charged
    }

    fn check_budget(&self, budget: &Budget) -> Result<()> {
        if Arc::ptr_eq(&self.budget, &budget.inner) {
            Ok(())
        } else {
            Err(LimboError::InvalidArgument(
                "versioned storage: transaction belongs to a different memory budget".into(),
            ))
        }
    }

    /// Reserves and allocates `noted_key` via `try_reserve_exact(key.len())` and grows
    /// `self.changed` backing capacity via [`grow_vec_budgeted`] so the subsequent
    /// `self.changed.push((tree, noted_key))` is infallible and preserves the exact `Txn` ledger.
    fn prepare_changed_push(&mut self, budget: &Budget, key: &[u8]) -> Result<Vec<u8>> {
        let key_len = key.len();
        let mut key_reserved = if key_len > 0 {
            budget.reserve_on(self.budget_shard, "a transaction's changes", key_len)?
        } else {
            0
        };
        let mut noted_key = Vec::new();
        if key_len > 0 {
            if noted_key.try_reserve_exact(key_len).is_err() {
                budget.release_on(self.budget_shard, key_reserved);
                return Err(LimboError::OutOfMemory);
            }
            noted_key.extend_from_slice(key);
            let actual_key_cap = match u64::try_from(noted_key.capacity()) {
                Ok(c) => c,
                Err(_) => {
                    drop(noted_key);
                    budget.release_on(self.budget_shard, key_reserved);
                    return Err(LimboError::IntegerOverflow);
                }
            };
            if actual_key_cap > key_reserved {
                let surplus = match actual_key_cap
                    .checked_sub(key_reserved)
                    .and_then(|d| usize::try_from(d).ok())
                {
                    Some(s) => s,
                    None => {
                        drop(noted_key);
                        budget.release_on(self.budget_shard, key_reserved);
                        return Err(LimboError::IntegerOverflow);
                    }
                };
                if let Err(e) =
                    budget.reserve_on(self.budget_shard, "a transaction's changes", surplus)
                {
                    drop(noted_key);
                    budget.release_on(self.budget_shard, key_reserved);
                    return Err(e);
                }
                key_reserved = actual_key_cap;
            }
        }
        let needed_cap = match self.changed.len().checked_add(1) {
            Some(n) => n,
            None => {
                drop(noted_key);
                budget.release_on(self.budget_shard, key_reserved);
                return Err(LimboError::IntegerOverflow);
            }
        };
        if let Err(e) = grow_vec_budgeted(
            &mut self.changed,
            needed_cap,
            &mut self.changed_cap_charged,
            &mut self.charged,
            budget,
            self.budget_shard,
            "a transaction's changes",
        ) {
            drop(noted_key);
            budget.release_on(self.budget_shard, key_reserved);
            return Err(e);
        }
        match self.charged.checked_add(key_reserved) {
            Some(total) => {
                self.charged = total;
                Ok(noted_key)
            }
            None => {
                drop(noted_key);
                budget.release_on(self.budget_shard, key_reserved);
                Err(LimboError::IntegerOverflow)
            }
        }
    }

    /// Frees every heap buffer owned by this transaction FIRST, then releases its remaining
    /// charged bytes to its originating `BudgetInner` shard (idempotent on subsequent `Drop`).
    fn release_buffers_and_charge(&mut self) {
        let changed = std::mem::take(&mut self.changed);
        self.changed_cap_charged = 0;
        let redo_bytes = std::mem::take(&mut self.redo.bytes);
        self.redo.op_count = 0;
        self.redo.charged = 0;
        let reads = std::mem::take(&mut self.reads);
        let locked = std::mem::take(&mut self.locked);
        let trees = std::mem::take(&mut self.trees);
        drop(changed);
        drop(redo_bytes);
        drop(reads);
        drop(locked);
        drop(trees);
        let charged = std::mem::take(&mut self.charged);
        let read_bytes = std::mem::take(&mut self.read_bytes);
        if let Some(refund) = charged.checked_add(read_bytes) {
            if refund > 0 {
                self.budget.release_on(self.budget_shard, refund);
            }
        } else {
            if charged > 0 {
                self.budget.release_on(self.budget_shard, charged);
            }
            if read_bytes > 0 {
                self.budget.release_on(self.budget_shard, read_bytes);
            }
        }
    }
}

impl Drop for Txn {
    fn drop(&mut self) {
        self.release_buffers_and_charge();
    }
}

/// A place in a transaction to roll back to: byte offset and op count in [`RedoBuf`], and changed
/// row count when it was taken. Good until the transaction rolls back to one taken before it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Savepoint {
    txn: u64,
    ops_bytes: usize,
    ops_count: u32,
    changed: usize,
}

fn no_tree(id: u64) -> LimboError {
    LimboError::InternalError(format!("versioned storage: no tree {id}"))
}

/// A row: its tree and its key.
type Row<'a> = (u64, &'a [u8]);

impl Clock {
    /// A clock whose versions and records may hold `budget` bytes.
    pub fn new(budget: u64) -> Self {
        Self::within(Budget::new(budget))
    }

    /// A clock whose versions and records are held to `budget`.
    pub fn within(budget: Budget) -> Self {
        Self {
            visible: AtomicU64::new(0),
            publish: Mutex::new(0),
            next_tx: AtomicU64::new(0),
            states: (0..SHARDS)
                .map(|_| Mutex::new(FxHashMap::default()))
                .collect(),
            open: Mutex::new(Open::default()),
            writing: Mutex::new(Writing::default()),
            waits: Mutex::new(Waits::default()),
            waiting: AtomicU64::new(0),
            budget,
        }
    }

    /// What versions, transactions' records and kept commits hold, and may.
    pub fn budget(&self) -> &Budget {
        &self.budget
    }

    fn states(&self, id: u64) -> Result<&Mutex<FxHashMap<u64, State>>> {
        let at = usize::try_from(id % SHARDS_U64).map_err(|_| LimboError::IntegerOverflow)?;
        self.states.get(at).ok_or_else(|| {
            LimboError::InternalError("versioned storage: a missing state shard".into())
        })
    }

    /// A snapshot of every commit published now, open: read under the open snapshots' lock, so
    /// a low watermark taken at once either counts it or is at most its timestamp (read before
    /// the lock, a commit and a collection between the read and the count could drop versions it
    /// sees, and the commits a validation needs for it).
    /// A transaction's is counted among them too, in the same lock.
    fn open_now(&self, txn: bool) -> Result<Ts> {
        let mut open = self.open.lock();
        let start = self.visible.load(Ordering::Acquire);
        count_in(&mut open.all, start)?;
        if txn {
            if let Err(e) = count_in(&mut open.txns, start) {
                count_out(&mut open.all, start);
                return Err(e);
            }
        }
        Ok(start)
    }

    /// The newest commit published now (lane g7s2-19, `AC-NS.2.1`). A commit's work under the
    /// publish lock (the pager's header among it, `durable::Database::commit_with`) happens
    /// before its timestamp is published, so whatever begins after this read sees the work of
    /// every commit up to it.
    pub fn published(&self) -> Ts {
        self.visible.load(Ordering::Acquire)
    }

    /// Ends a read-only snapshot that began at `start` ([`Clock::snapshot`]).
    pub fn close(&self, start: Ts) {
        count_out(&mut self.open.lock().all, start);
    }

    /// A read-only snapshot of every commit published now; [`Clock::close`] it.
    pub fn snapshot(&self) -> Result<Snapshot> {
        let start = self.open_now(false)?;
        Ok(Snapshot { start, own: None })
    }

    /// A transaction on a snapshot of every commit published now.
    pub fn begin(&self) -> Result<Txn> {
        let n = self.next_tx.fetch_add(1, Ordering::AcqRel);
        if n >= TX {
            return Err(LimboError::IntegerOverflow);
        }
        let id = TX | n;
        let start = self.open_now(true)?;
        self.states(id)?.lock().insert(id, State::Open);
        Ok(Txn {
            id,
            start,
            schema_seen: start,
            changed: Vec::new(),
            changed_cap_charged: 0,
            trees: Vec::new(),
            writer: None,
            redo: RedoBuf::new(),
            reads: Reads::default(),
            budget: Arc::clone(&self.budget.inner),
            budget_shard: self.budget.current_shard(),
            charged: 0,
            read_bytes: 0,
            rules: Rules::default(),
            reading: None,
            locked: Vec::new(),
        })
    }

    /// `txn`'s snapshot moved to every commit published now: a READ COMMITTED transaction's, at the
    /// start of each statement (docs/design/postgres.md section 8). Moved under the open
    /// snapshots' lock, so a collection sees the old one or the new, never neither.
    pub fn renew(&self, txn: &mut Txn) -> Result<()> {
        let mut open = self.open.lock();
        if let Some(reading) = txn.reading.take() {
            count_out(&mut open.all, reading);
            count_out(&mut open.txns, reading);
        }
        self.start_now(&mut open, txn).map(|_| ())
    }

    /// `txn.start` moved to every commit published now, `open` locked: the start it moved from, its
    /// counts given back.
    fn start_now(&self, open: &mut Open, txn: &mut Txn) -> Result<Ts> {
        let start = self.visible.load(Ordering::Acquire);
        let was = txn.start;
        if start == was {
            return Ok(was);
        }
        count_in(&mut open.all, start)?;
        if let Err(e) = count_in(&mut open.txns, start) {
            count_out(&mut open.all, start);
            return Err(e);
        }
        count_out(&mut open.all, was);
        count_out(&mut open.txns, was);
        txn.start = start;
        Ok(was)
    }

    /// `txn`'s changes made against every commit published now, its running statement still reading
    /// where it began: 19's EvalPlanQual changes the newest version of a row and scans the rest at
    /// the statement's snapshot (docs/design/postgres.md section 8). The snapshot stays open, so no
    /// version it sees is collected, until the next statement's ([`Clock::renew`]) or the end.
    fn follow(&self, txn: &mut Txn) -> Result<()> {
        // A commit is seen by its state before its timestamp is published, both under this lock:
        // once it is free, what `take` found is published.
        drop(self.publish.lock());
        let mut open = self.open.lock();
        if txn.reading.is_none() {
            let reading = txn.start;
            count_in(&mut open.all, reading)?;
            if let Err(e) = count_in(&mut open.txns, reading) {
                count_out(&mut open.all, reading);
                return Err(e);
            }
            txn.reading = Some(reading);
        }
        self.start_now(&mut open, txn).map(|_| ())
    }

    /// Registers `wake` to be called once transaction `holder` ends, for `waiter` (its transaction,
    /// none when its statement ran in one of its own, already ended): `false` when `holder` has
    /// ended, and nothing is registered. Registered under the waits' lock while `holder`'s state is
    /// read, and `holder`'s end removes its state before it takes that lock ([`Clock::forget`]), so
    /// no end is missed.
    pub fn wait_for(&self, waiter: Option<u64>, holder: u64, wake: &Waker) -> Result<bool> {
        let states = self.states(holder)?;
        let mut waits = self.waits.lock();
        // Counted before the holder's state is read, under the lock its end takes to change it: an end
        // after that read finds the count, and takes the waits' lock.
        self.waiting.fetch_add(1, Ordering::SeqCst);
        let held = || self.waiting.fetch_sub(1, Ordering::SeqCst);
        if !matches!(states.lock().get(&holder), Some(State::Open)) {
            held();
            return Ok(false);
        }
        if let Some(waiter) = waiter {
            waits.on.insert(waiter, holder);
        }
        let told = waits.told.entry(holder).or_default();
        if told.iter().any(|(_, other)| other.will_wake(wake)) {
            // A task that polls again is told once.
            held();
        } else {
            told.push((waiter, wake.clone()));
        }
        Ok(true)
    }

    /// The ring of waits `waiter`'s wait closes, each with the transaction it waits for, `waiter`
    /// first; none when it closes none. 19's `DeadLockCheck` (deadlock.c), which the session whose
    /// `deadlock_timeout` passed runs: it is the one refused.
    pub fn deadlock(&self, waiter: u64) -> Vec<(u64, u64)> {
        let waits = self.waits.lock();
        // Each transaction waits for one other, so a ring is a path back to the first.
        let mut ring = Vec::new();
        let mut at = waiter;
        for _ in 0..waits.on.len() {
            let Some(&next) = waits.on.get(&at) else {
                return Vec::new();
            };
            ring.push((at, next));
            if next == waiter {
                return ring;
            }
            at = next;
        }
        Vec::new()
    }

    /// `waiter` waits no more, its holder not ended: its wait was refused or given up.
    pub fn stop_waiting(&self, waiter: u64) {
        let mut waits = self.waits.lock();
        let Some(holder) = waits.on.remove(&waiter) else {
            return;
        };
        if let Some(told) = waits.told.get_mut(&holder) {
            let before = told.len();
            told.retain(|(by, _)| *by != Some(waiter));
            let gone = before.saturating_sub(told.len());
            if told.is_empty() {
                waits.told.remove(&holder);
            }
            self.waiting
                .fetch_sub(u64::try_from(gone).unwrap_or(0), Ordering::SeqCst);
        }
    }

    fn resolve(&self, writer: u64) -> Result<Writer> {
        if writer < TX {
            return Ok(Writer::Committed(writer));
        }
        match self.states(writer)?.lock().get(&writer) {
            Some(State::Open) => Ok(Writer::Open(writer)),
            Some(State::Committed(ts)) => Ok(Writer::Committed(*ts)),
            Some(State::Aborted) => Ok(Writer::Aborted),
            None => Err(LimboError::InternalError(format!(
                "versioned storage: a version written by transaction {} the clock no longer knows",
                writer ^ TX
            ))),
        }
    }

    /// Publishes `txn`'s commit: its timestamp, after every commit before it; `log` given the
    /// timestamp and encoded redo buffer first, under the same lock (so commits are logged in
    /// timestamp order), and a failure of it leaves the transaction open, for its caller to roll
    /// back.
    fn commit(&self, txn: &Txn, log: impl FnOnce(Ts, &RedoBuf) -> Result<()>) -> Result<Ts> {
        let mut last = self.publish.lock();
        let ts = last.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        if ts >= TX {
            return Err(LimboError::IntegerOverflow);
        }
        log(ts, &txn.redo)?;
        self.states(txn.id)?
            .lock()
            .insert(txn.id, State::Committed(ts));
        *last = ts;
        self.visible.store(ts, Ordering::Release);
        Ok(ts)
    }

    /// `f` with the last commit's timestamp, while no commit can be published: a checkpoint's
    /// timestamp and the redo log's switch at it (decisions 6 and 7).
    pub fn at_publish<R>(&self, f: impl FnOnce(Ts) -> R) -> R {
        let last = self.publish.lock();
        f(*last)
    }

    /// After recovery: commits up to `ts` are in, published, and the next is after it.
    pub fn recovered(&self, ts: Ts) {
        let mut last = self.publish.lock();
        *last = (*last).max(ts);
        self.visible.store(*last, Ordering::Release);
    }

    fn set_aborted(&self, txn: &Txn) -> Result<()> {
        self.states(txn.id)?.lock().insert(txn.id, State::Aborted);
        Ok(())
    }

    /// Ends `txn`: its state, its snapshot, and its records' charge (its reads' already moved to
    /// a kept commit when it committed). Frees owned transaction buffers before releasing charges.
    fn forget(&self, txn: &mut Txn) -> Result<()> {
        self.states(txn.id)?.lock().remove(&txn.id);
        {
            let mut open = self.open.lock();
            for start in std::iter::once(txn.start).chain(txn.reading) {
                count_out(&mut open.all, start);
                count_out(&mut open.txns, start);
            }
        }
        // After its commit is published: one who finds it no longer writing finds its commit.
        let mut woken = Vec::new();
        {
            let mut writing = self.writing.lock();
            for tree in &txn.trees {
                count_out(&mut writing.counts, *tree);
                if let Some(thread) = txn.writer {
                    let emptied = writing.threads.get_mut(tree).is_some_and(|threads| {
                        if let Some(at) = threads.iter().position(|t| *t == thread) {
                            threads.swap_remove(at);
                        }
                        threads.is_empty()
                    });
                    if emptied {
                        writing.threads.remove(tree);
                    }
                }
                if !writing.counts.contains_key(tree) {
                    woken.extend(
                        writing
                            .idle
                            .remove(tree)
                            .unwrap_or_default()
                            .into_iter()
                            .map(|(_, tell)| tell),
                    );
                }
            }
        }
        // A waiter that went away dropped its end: nothing to tell it.
        for waiter in woken {
            let _ = waiter.try_send(());
        }
        if self.waiting.load(Ordering::SeqCst) > 0 {
            let told = {
                let mut waits = self.waits.lock();
                let told = waits.told.remove(&txn.id).unwrap_or_default();
                for (waiter, _) in &told {
                    if let Some(waiter) = waiter {
                        waits.on.remove(waiter);
                    }
                }
                told
            };
            for (_, waker) in told {
                self.waiting.fetch_sub(1, Ordering::SeqCst);
                waker.wake();
            }
        }
        txn.release_buffers_and_charge();
        Ok(())
    }

    /// `txn` changes a row of tree `tree`: counted among the tree's writers once, before the
    /// change is made, until it ends (G7 step 2, `AC-NS.2.1`).
    fn writes_to(&self, txn: &mut Txn, tree: u64) -> Result<()> {
        if txn.trees.contains(&tree) {
            return Ok(());
        }
        let thread = *txn
            .writer
            .get_or_insert_with(|| std::thread::current().id());
        let mut writing = self.writing.lock();
        count_in(&mut writing.counts, tree)?;
        writing.threads.entry(tree).or_default().push(thread);
        txn.trees.push(tree);
        Ok(())
    }

    /// How many open transactions have changed a row of tree `tree` (G7 step 2, `AC-NS.2.1`): a
    /// skipping summary built while one is open misses its rows when it commits. One that ended
    /// is no longer counted only after its commit was published ([`Clock::forget`]), so a caller
    /// that reads this first, then the newest commit, sees either the writer or its commit.
    pub fn writers_of(&self, tree: u64) -> u64 {
        self.writing.lock().counts.get(&tree).copied().unwrap_or(0)
    }

    /// Tree `tree`'s end of writing (G7 step 2, `AC-NS.2.1`), waited for on thread `thread`:
    /// `None` when no open transaction has changed a row of it, else a receiver told once its last
    /// open writer ends (after that writer's commit is published, [`Clock::forget`]). Read and
    /// registered under one lock, so no end is missed between. Refused at once, registering
    /// nothing, when an open writer of the tree is `thread`'s own (lane g7s2-17): `thread` would
    /// wait on itself for good.
    pub fn when_unwritten(
        &self,
        tree: u64,
        thread: std::thread::ThreadId,
    ) -> std::result::Result<Option<Unwritten>, UnwrittenRefusal> {
        let mut writing = self.writing.lock();
        if !writing.counts.contains_key(&tree) {
            return Ok(None);
        }
        if writing
            .threads
            .get(&tree)
            .is_some_and(|threads| threads.contains(&thread))
        {
            return Err(UnwrittenRefusal::OwnThread);
        }
        let waiter = writing.next_waiter;
        writing.next_waiter = waiter.wrapping_add(1);
        let (tell, told) = std::sync::mpsc::sync_channel(1);
        writing.idle.entry(tree).or_default().push((waiter, tell));
        Ok(Some(Unwritten { told, waiter }))
    }

    /// Takes waiter `waiter` of tree `tree` out, one that gave up before the tree's writers ended
    /// (lane g7s2-17), so waiters that give up hold nothing while writers keep the tree open.
    pub fn give_up(&self, tree: u64, waiter: u64) {
        let mut writing = self.writing.lock();
        if let Some(waiters) = writing.idle.get_mut(&tree) {
            waiters.retain(|(w, _)| *w != waiter);
            if waiters.is_empty() {
                writing.idle.remove(&tree);
            }
        }
    }

    /// How many wait for tree `tree`'s last open writer to end ([`Clock::when_unwritten`]).
    pub fn waiting_on(&self, tree: u64) -> usize {
        self.writing.lock().idle.get(&tree).map_or(0, Vec::len)
    }

    /// The oldest open snapshot's timestamp, or the last commit's with none open: versions older
    /// than the newest one committed at or before it no snapshot can see.
    pub fn low_watermark(&self) -> Ts {
        let open = self.open.lock();
        let visible = self.visible.load(Ordering::Acquire);
        open.all
            .keys()
            .next()
            .copied()
            .map_or(visible, |oldest| oldest.min(visible))
    }

    /// The oldest open transaction's start, or the last commit's with none open: no commit at or
    /// before it is concurrent with a transaction that may still commit.
    fn oldest_txn(&self) -> Ts {
        let open = self.open.lock();
        let visible = self.visible.load(Ordering::Acquire);
        open.txns
            .keys()
            .next()
            .copied()
            .map_or(visible, |oldest| oldest.min(visible))
    }

    /// Every open snapshot's start, oldest first, and the last commit's, read at once: a snapshot
    /// opened after begins at or after that commit (collection's pruning).
    fn open_starts(&self) -> (Vec<Ts>, Ts) {
        let open = self.open.lock();
        let visible = self.visible.load(Ordering::Acquire);
        (open.all.keys().copied().collect(), visible)
    }
}

/// A row's versions before its cell's: who wrote the cell's version, its originating budget shard,
/// and the ones before it.
struct Head {
    writer: u64,
    shard: usize,
    older: Vec<Older>,
}

/// A version a snapshot may still need: the commit that wrote it, its originating budget shard,
/// and the row (None: absent).
struct Older {
    written: Ts,
    shard: usize,
    value: Option<Vec<u8>>,
}

impl Older {
    fn bytes(&self) -> usize {
        size_of::<Older>().saturating_add(self.value.as_ref().map_or(0, Vec::len))
    }
}

/// The bytes a head under a key of `key_len` bytes holds, with no older versions: its map entry
/// and its key.
fn head_entry_bytes(key_len: usize) -> usize {
    size_of::<(Vec<u8>, Head)>().saturating_add(key_len)
}

impl Head {
    /// Appends this head entry's charge and every remaining `Older` version's charge into `out`
    /// so the caller can drop `self` FIRST and then release charges outside head-shard locks.
    fn push_charges(&self, key_len: usize, out: &mut Vec<(usize, u64)>) {
        out.push((
            self.shard,
            u64::try_from(head_entry_bytes(key_len)).unwrap_or(u64::MAX),
        ));
        for older in &self.older {
            out.push((
                older.shard,
                u64::try_from(older.bytes()).unwrap_or(u64::MAX),
            ));
        }
    }

    /// Drops the older versions no snapshot needs (Steam's pruning: Böttcher, Leis, Neumann,
    /// Kemper, PVLDB 12(6), 2019; interval collection, Lee et al., SIGMOD 2016) and appends each
    /// dropped [`Older`]'s `(shard, bytes)` to `freed` so the caller releases them strictly AFTER
    /// the pruned payloads are dropped and the head-shard lock is released.
    fn prune(&mut self, cell: Option<Ts>, open: &[Ts], visible: Ts, freed: &mut Vec<(usize, u64)>) {
        let mut keep: Vec<bool> = self.older.iter().map(|o| o.written > visible).collect();
        let mut mark = |at: Ts| {
            if cell.is_some_and(|c| c <= at) {
                return;
            }
            if let Some(slot) = self
                .older
                .iter()
                .position(|o| o.written <= at)
                .and_then(|i| keep.get_mut(i))
            {
                *slot = true;
            }
        };
        for &at in open {
            mark(at);
        }
        mark(visible);
        if cell.is_none() {
            if let Some(first) = keep.first_mut() {
                *first = true;
            }
        }
        let mut kept = keep.into_iter();
        self.older.retain(|older| {
            let stay = kept.next().unwrap_or(true);
            if !stay {
                let bytes = u64::try_from(older.bytes()).unwrap_or(u64::MAX);
                freed.push((older.shard, bytes));
            }
            stay
        });
    }
}

/// A B-link tree whose rows have versions.
pub struct VTree {
    pub id: u64,
    tree: Tree,
    heads: Vec<Mutex<FxHashMap<Vec<u8>, Head>>>,
    /// Granting budget captured lazily on first version reservation so retained `Arc<VTree>`
    /// handles keep live charges accounted in `Source` past `Versioned::drop` and handles obtained
    /// before `Versioned::with_budget` always bind to the replacement budget (zero `Arc` cycles).
    budget: OnceLock<Arc<BudgetInner>>,
}

/// The row a cell holds (None: removed, or no cell).
fn row_of(cell: Option<Cell<'_>>) -> Option<Vec<u8>> {
    cell.filter(|c| !c.flags.removed).map(|c| c.value.to_vec())
}

impl VTree {
    pub fn new(id: u64, tree: Tree) -> Self {
        Self {
            id,
            tree,
            heads: (0..SHARDS)
                .map(|_| Mutex::new(FxHashMap::default()))
                .collect(),
            budget: OnceLock::new(),
        }
    }

    fn heads(&self, key: &[u8]) -> Result<&Mutex<FxHashMap<Vec<u8>, Head>>> {
        self.heads.get(shard_of(key)).ok_or_else(|| {
            LimboError::InternalError("versioned storage: a missing head shard".into())
        })
    }

    fn check_budget(&self, budget: &Budget) -> Result<()> {
        if let Some(bound) = self.budget.get() {
            if !Arc::ptr_eq(bound, &budget.inner) {
                return Err(LimboError::InvalidArgument(
                    "versioned storage: tree is bound to a different memory budget".into(),
                ));
            }
        }
        Ok(())
    }

    fn bind_budget(&self, budget: &Budget) -> Result<()> {
        let bound = self.budget.get_or_init(|| Arc::clone(&budget.inner));
        if Arc::ptr_eq(bound, &budget.inner) {
            Ok(())
        } else {
            Err(LimboError::InvalidArgument(
                "versioned storage: tree is bound to a different memory budget".into(),
            ))
        }
    }

    /// The version of a row `snap` sees, its cell and head given (the leaf latched).
    fn visible(
        clock: &Clock,
        snap: &Snapshot,
        cell: Option<Cell<'_>>,
        head: Option<&Head>,
    ) -> Result<Option<Vec<u8>>> {
        let Some(c) = cell else {
            return Ok(None);
        };
        if !c.flags.versioned {
            return Ok(row_of(Some(c)));
        }
        // Heads come and go under the leaf's exclusive latch with their cells' flags, and
        // recovery clears the flags it reads back: a versioned cell has a head.
        let Some(head) = head else {
            return Err(LimboError::InternalError(
                "versioned storage: a versioned cell with no versions beside it".into(),
            ));
        };
        let cell_seen = match clock.resolve(head.writer)? {
            Writer::Open(id) => snap.own == Some(id),
            Writer::Committed(ts) => ts <= snap.start,
            Writer::Aborted => false,
        };
        if cell_seen {
            return Ok(row_of(Some(c)));
        }
        Ok(head
            .older
            .iter()
            .find(|o| o.written <= snap.start)
            .and_then(|o| o.value.clone()))
    }

    /// The row under `key` as `snap` sees it.
    pub fn get(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        snap: &Snapshot,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        self.tree.read_with(pool, d, key, |cell| {
            let heads = self.heads(key)?.lock();
            Self::visible(clock, snap, cell, heads.get(key))
        })
    }

    /// `f` on each row from `from` on as `snap` sees it, in key order, while it returns true.
    fn rows_while(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        snap: &Snapshot,
        from: Option<&[u8]>,
        mut f: impl FnMut(&[u8], Vec<u8>) -> bool,
    ) -> Result<()> {
        self.tree.scan_with(pool, d, from, |key, cell| {
            let row = if cell.flags.versioned {
                let heads = self.heads(key)?.lock();
                Self::visible(clock, snap, Some(cell), heads.get(key))?
            } else {
                row_of(Some(cell))
            };
            Ok(row.is_none_or(|row| f(key, row)))
        })
    }

    /// Up to `most` rows from `from` on as `snap` sees them, in key order.
    pub fn scan(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        snap: &Snapshot,
        from: Option<&[u8]>,
        most: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        if most == 0 {
            return Ok(out);
        }
        self.rows_while(pool, d, clock, snap, from, |key, row| {
            out.push((key.to_vec(), row));
            out.len() < most
        })?;
        Ok(out)
    }

    /// The rows after `after` (from the least with none) as `snap` sees them, in key order, up to
    /// the first whose keys' and rows' bytes with the ones before reach `bytes`: at least one row
    /// unless none is left.
    pub fn page(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        snap: &Snapshot,
        after: Option<&[u8]>,
        bytes: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        let mut held = 0usize;
        self.rows_while(pool, d, clock, snap, after, |key, row| {
            if after == Some(key) {
                return true;
            }
            held = held.saturating_add(key.len()).saturating_add(row.len());
            out.push((key.to_vec(), row));
            held < bytes
        })?;
        Ok(out)
    }

    /// The row under `key` as `txn` sees it, the read kept for its commit's validation: a
    /// serializable read (decision 5). `get` with `txn`'s snapshot reads without keeping it.
    pub fn read(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        txn.check_budget(&clock.budget)?;
        let row = self.get(pool, d, clock, &txn.snapshot(), key)?;
        if txn.rules.validation == Some(Validation::Snapshot) {
            return Ok(row);
        }
        let size = size_of::<(u64, Vec<u8>)>().saturating_add(key.len());
        let tree = self.id;
        txn.reads.keep(
            &clock.budget,
            txn.budget_shard,
            &mut txn.read_bytes,
            tree,
            size,
            |r| {
                r.points.push((tree, key.to_vec()));
            },
        )?;
        Ok(row)
    }

    /// Up to `most` rows from `from` on as `txn` sees them, in key order, the span read kept for
    /// its commit's validation: up to the last row given when there are `most`, else to the end.
    pub fn read_range(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        from: Option<&[u8]>,
        most: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        txn.check_budget(&clock.budget)?;
        if most == 0 {
            return Ok(Vec::new());
        }
        let rows = self.scan(pool, d, clock, &txn.snapshot(), from, most)?;
        if txn.rules.validation == Some(Validation::Snapshot) {
            return Ok(rows);
        }
        let to = if rows.len() < most {
            None
        } else {
            rows.last().map(|(k, _)| k.clone())
        };
        let span = Span {
            tree: self.id,
            from: from.map(<[u8]>::to_vec),
            to,
        };
        let size = usize::try_from(span.bytes()).map_err(|_| LimboError::IntegerOverflow)?;
        txn.reads.keep(
            &clock.budget,
            txn.budget_shard,
            &mut txn.read_bytes,
            self.id,
            size,
            |r| {
                r.spans.push(span);
            },
        )?;
        Ok(rows)
    }

    /// `txn` takes the row under `key` (its leaf latched, `cell` its cell): refused if another
    /// transaction's change to it is open or committed after `txn`'s snapshot; the version `txn`
    /// replaces kept for the snapshots that see it. The row as `txn` saw it before.
    fn take(
        &self,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
        cell: Option<Cell<'_>>,
        heads: &mut FxHashMap<Vec<u8>, Head>,
    ) -> Result<Option<Vec<u8>>> {
        txn.check_budget(&clock.budget)?;
        self.bind_budget(&clock.budget)?;
        let before = row_of(cell);
        clock.writes_to(txn, self.id)?;
        // What the version kept for the snapshots that see it, and `txn`'s note of the row, take
        // from the budget: reserved before anything changes, so a refusal leaves the row as it is.
        let shard = txn.budget_shard;
        let older = Older {
            written: 0,
            shard,
            value: before.clone(),
        };
        match heads.get_mut(key) {
            Some(head) => match clock.resolve(head.writer)? {
                Writer::Open(id) if id == txn.id => {}
                Writer::Open(id) => return Err(txn.taken(Some(id))),
                Writer::Committed(ts) if ts > txn.start => return Err(txn.taken(None)),
                Writer::Committed(ts) => {
                    let older_charge =
                        clock
                            .budget
                            .reserve_on(shard, "a row's version", older.bytes())?;
                    let noted_key = match txn.prepare_changed_push(&clock.budget, key) {
                        Ok(k) => k,
                        Err(e) => {
                            clock.budget.release_on(shard, older_charge);
                            return Err(e);
                        }
                    };
                    head.older.insert(
                        0,
                        Older {
                            written: ts,
                            ..older
                        },
                    );
                    head.writer = txn.id;
                    txn.changed.push((self.id, noted_key));
                }
                Writer::Aborted => {
                    return Err(LimboError::InternalError(
                        "versioned storage: an aborted transaction's version still in place".into(),
                    ))
                }
            },
            None => {
                let head_and_older = head_entry_bytes(key.len())
                    .checked_add(older.bytes())
                    .ok_or(LimboError::IntegerOverflow)?;
                let head_and_older_charge =
                    clock
                        .budget
                        .reserve_on(shard, "a row's version", head_and_older)?;
                let noted_key = match txn.prepare_changed_push(&clock.budget, key) {
                    Ok(k) => k,
                    Err(e) => {
                        clock.budget.release_on(shard, head_and_older_charge);
                        return Err(e);
                    }
                };
                heads.insert(
                    key.to_vec(),
                    Head {
                        writer: txn.id,
                        shard,
                        older: vec![older],
                    },
                );
                txn.changed.push((self.id, noted_key));
            }
        }
        Ok(before)
    }

    /// `txn` takes the row under `key` before its statement, which found it at `seen` (its
    /// snapshot's start), changes it, so that no other transaction changes it in between: refused as
    /// [`VTree::put`]'s is, but for a commit since `seen` that the transaction follows
    /// ([`Rules::follows`]), whose version the row then is, [`Locked::Moved`], to be judged again.
    /// 19's `table_tuple_lock` of the last version (`ExecUpdate`, REL_19_0
    /// src/backend/executor/nodeModifyTable.c:2661).
    pub fn lock(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
        seen: Ts,
    ) -> Result<Locked> {
        txn.check_budget(&clock.budget)?;
        self.check_budget(&clock.budget)?;
        let mut take = |txn: &mut Txn| {
            self.tree.modify(pool, d, key, |cell| {
                let mut heads = self.heads(key)?.lock();
                let newest = match heads.get(key) {
                    Some(head) => match clock.resolve(head.writer)? {
                        Writer::Committed(ts) => ts,
                        Writer::Open(_) | Writer::Aborted => 0,
                    },
                    None => 0,
                };
                let Some(removed) = cell.map(|c| c.flags.removed) else {
                    return Err(LimboError::InternalError(
                        "versioned storage: a row locked that is in no leaf".into(),
                    ));
                };
                self.take(clock, txn, key, cell, &mut heads)?;
                let change = Change::Mark(Flags {
                    versioned: true,
                    removed,
                });
                Ok((change, (newest, removed)))
            })
        };
        let taken = match take(txn) {
            Err(LimboError::RowTaken(None)) if txn.rules.follows => {
                clock.follow(txn)?;
                take(txn)
            }
            taken => taken,
        };
        let (newest, removed) = taken?;
        if newest <= seen {
            return Ok(Locked::Held);
        }
        txn.locked.push((self.id, key.to_vec()));
        Ok(Locked::Moved { removed })
    }

    /// `txn` puts `value` under `key`: the row it saw there before, if any.
    pub fn put(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        Tree::check_row(key, value)?;
        txn.check_budget(&clock.budget)?;
        self.check_budget(&clock.budget)?;
        let op_len = redo::put_encoded_len(key.len(), value.len())?;
        self.tree.modify(pool, d, key, |cell| {
            let mut heads = self.heads(key)?.lock();
            self.bind_budget(&clock.budget)?;
            let old_len = txn.redo.len();
            let grew =
                txn.redo
                    .prepare_grow(op_len, &clock.budget, txn.budget_shard, &mut txn.charged)?;
            let before = match self.take(clock, txn, key, cell, &mut heads) {
                Ok(before) => before,
                Err(e) => {
                    if grew {
                        txn.redo.shrink_to_budgeted(
                            old_len,
                            &clock.budget,
                            txn.budget_shard,
                            &mut txn.charged,
                        )?;
                    }
                    return Err(e);
                }
            };
            txn.redo.push_put_unchecked_cap(self.id, key, value)?;
            let flags = Flags {
                versioned: true,
                removed: false,
            };
            Ok((Change::Put(value.to_vec(), flags), before))
        })
    }

    /// `txn` removes the row under `key`: the row it saw there, if any (none: nothing removed).
    pub fn remove(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        txn.check_budget(&clock.budget)?;
        self.check_budget(&clock.budget)?;
        let op_len = redo::remove_encoded_len(key.len())?;
        self.tree.modify(pool, d, key, |cell| {
            let mut heads = self.heads(key)?.lock();
            let seen = Self::visible(clock, &txn.newest(), cell, heads.get(key))?;
            if seen.is_none() {
                // Nothing to remove, unless the cell is another's change, which conflicts.
                if let Some(head) = heads.get(key) {
                    match clock.resolve(head.writer)? {
                        Writer::Open(id) if id != txn.id => return Err(txn.taken(Some(id))),
                        Writer::Committed(ts) if ts > txn.start => return Err(txn.taken(None)),
                        _ => {}
                    }
                }
                return Ok((Change::Keep, None));
            }
            self.bind_budget(&clock.budget)?;
            let old_len = txn.redo.len();
            let grew =
                txn.redo
                    .prepare_grow(op_len, &clock.budget, txn.budget_shard, &mut txn.charged)?;
            let before = match self.take(clock, txn, key, cell, &mut heads) {
                Ok(before) => before,
                Err(e) => {
                    if grew {
                        txn.redo.shrink_to_budgeted(
                            old_len,
                            &clock.budget,
                            txn.budget_shard,
                            &mut txn.charged,
                        )?;
                    }
                    return Err(e);
                }
            };
            txn.redo.push_remove_unchecked_cap(self.id, key)?;
            let flags = Flags {
                versioned: true,
                removed: true,
            };
            Ok((Change::Mark(flags), before))
        })
    }

    /// `op` made directly, with no versions: recovery's corrections and replay (decision 8).
    pub fn apply_plain(&self, pool: &Pool, d: &mut Descender, op: &Op) -> Result<()> {
        match op {
            Op::Put { key, value, .. } => {
                Tree::check_row(key, value)?;
                self.tree.modify(pool, d, key, |_| {
                    Ok((Change::Put(value.clone(), Flags::default()), ()))
                })
            }
            Op::Remove { key, .. } => self.tree.modify(pool, d, key, |_| Ok((Change::Remove, ()))),
            Op::Made { .. } | Op::Dropped { .. } | Op::Ordered { .. } => {
                Err(LimboError::InternalError(
                    "versioned storage: a tree made, dropped or ordered replayed as a row change"
                        .into(),
                ))
            }
        }
    }

    /// The rows whose cell isn't their version as of `ts` (a change of a transaction still open,
    /// or committed after `ts`), each with that version: a checkpoint's list (decision 7). Asked
    /// while no page can change.
    fn corrections(&self, clock: &Clock, ts: Ts, out: &mut Vec<Op>) -> Result<()> {
        for shard in &self.heads {
            let heads = shard.lock();
            for (key, head) in heads.iter() {
                if matches!(clock.resolve(head.writer)?, Writer::Committed(w) if w <= ts) {
                    continue;
                }
                let then = head
                    .older
                    .iter()
                    .find(|o| o.written <= ts)
                    .and_then(|o| o.value.clone());
                out.push(match then {
                    Some(value) => Op::Put {
                        tree: self.id,
                        key: key.clone(),
                        value,
                    },
                    None => Op::Remove {
                        tree: self.id,
                        key: key.clone(),
                    },
                });
            }
        }
        Ok(())
    }

    /// The tree's root page.
    pub fn root(&self) -> u64 {
        self.tree.root()
    }

    /// The B-link tree under the versions: a cursor walks its leaves ([`super::cursor`]).
    pub(super) fn tree(&self) -> &Tree {
        &self.tree
    }

    /// `f` on each of cells `cells` of `leaf` (a page under its latch) whose row `snap` sees, in
    /// key order: its key and that row.
    pub(super) fn leaf_rows(
        &self,
        clock: &Clock,
        snap: &Snapshot,
        leaf: &[u8],
        cells: std::ops::Range<usize>,
        mut f: impl FnMut(&[u8], &[u8]) -> Result<()>,
    ) -> Result<()> {
        for i in cells {
            let key = page::key(leaf, i)?;
            let cell = Cell {
                flags: page::flags(leaf, i)?,
                value: page::value(leaf, i)?,
            };
            if cell.flags.versioned {
                let row = {
                    let heads = self.heads(key)?.lock();
                    Self::visible(clock, snap, Some(cell), heads.get(key))?
                };
                if let Some(row) = row {
                    f(key, &row)?;
                }
            } else if !cell.flags.removed {
                f(key, cell.value)?;
            }
        }
        Ok(())
    }

    /// Puts `value` (none: removed) back in place as `txn`'s version of the row under `key`, which
    /// it holds: a rollback to a savepoint after which it changed the row again. With none given, the
    /// version it locked ([`VTree::lock`]) and had not changed.
    fn reset_own(
        &self,
        pool: &Pool,
        d: &mut Descender,
        txn: &Txn,
        key: &[u8],
        value: Option<Option<&[u8]>>,
    ) -> Result<()> {
        if let Some(Some(v)) = value {
            Tree::check_row(key, v)?;
        }
        self.tree.modify(pool, d, key, |cell| {
            let heads = self.heads(key)?.lock();
            let Some(head) = heads.get(key).filter(|h| h.writer == txn.id) else {
                return Err(LimboError::InternalError(
                    "versioned storage: a savepoint's row its transaction doesn't hold".into(),
                ));
            };
            let value = match value {
                Some(value) => value.map(<[u8]>::to_vec),
                None => head.older.first().and_then(|o| o.value.clone()),
            };
            let change = match (value, cell) {
                (Some(v), _) => Change::Put(
                    v,
                    Flags {
                        versioned: true,
                        removed: false,
                    },
                ),
                (None, Some(_)) => Change::Mark(Flags {
                    versioned: true,
                    removed: true,
                }),
                (None, None) => Change::Keep,
            };
            Ok((change, ()))
        })
    }

    /// Puts back the version `txn` replaced under `key` (its rollback).
    fn restore(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &Txn,
        key: &[u8],
    ) -> Result<()> {
        txn.check_budget(&clock.budget)?;
        self.check_budget(&clock.budget)?;
        let mut detached = DetachedCharges::new(&clock.budget);
        let res = self.tree.modify(pool, d, key, |cell| {
            let mut heads = self.heads(key)?.lock();
            let Some(head) = heads.get_mut(key) else {
                return Ok((Change::Keep, ()));
            };
            if head.writer != txn.id || head.older.is_empty() {
                return Ok((Change::Keep, ()));
            }
            let prior = head.older.remove(0);
            head.writer = prior.written;
            detached.charges.push((
                prior.shard,
                u64::try_from(prior.bytes()).unwrap_or(u64::MAX),
            ));
            let change = if head.older.is_empty() && prior.written == 0 {
                // No snapshot needs anything older: the row is as it was before any.
                if let Some((removed_key, removed_head)) = heads.remove_entry(key) {
                    removed_head.push_charges(removed_key.len(), &mut detached.charges);
                    detached.detached = Some((removed_key, removed_head));
                }
                match (prior.value, cell) {
                    (Some(v), _) => Change::Put(v, Flags::default()),
                    (None, Some(_)) => Change::Remove,
                    (None, None) => Change::Keep,
                }
            } else {
                match prior.value {
                    Some(v) => Change::Put(
                        v,
                        Flags {
                            versioned: true,
                            removed: false,
                        },
                    ),
                    None => Change::Mark(Flags {
                        versioned: true,
                        removed: true,
                    }),
                }
            };
            Ok((change, ()))
        });
        drop(detached);
        res
    }
}

/// Drops detached head/key payloads and settles detached `(shard, bytes)` charges strictly after
/// `Tree::modify` returns on both `Ok` and `Err` (outside head-shard locks and leaf latches).
struct DetachedCharges<'a> {
    budget: &'a Budget,
    detached: Option<(Vec<u8>, Head)>,
    charges: Vec<(usize, u64)>,
}

impl<'a> DetachedCharges<'a> {
    fn new(budget: &'a Budget) -> Self {
        Self {
            budget,
            detached: None,
            charges: Vec::new(),
        }
    }
}

impl Drop for DetachedCharges<'_> {
    fn drop(&mut self) {
        drop(self.detached.take());
        self.budget.release_charges(&self.charges);
    }
}

impl Drop for VTree {
    fn drop(&mut self) {
        let Some(budget) = self.budget.get() else {
            return;
        };
        for shard in &self.heads {
            // Drain the map and drop all keys, Heads, and Older payloads FIRST, then refund
            // charges strictly outside head-shard locks.
            let drained = std::mem::take(&mut *shard.lock());
            if drained.is_empty() {
                continue;
            }
            let mut charges = Vec::with_capacity(drained.len());
            for (key, head) in &drained {
                head.push_charges(key.len(), &mut charges);
            }
            drop(drained);
            budget.release_charges(&charges);
        }
    }
}

/// A database's versioned trees, their pool, their clock, and how its commits are validated.
pub struct Versioned {
    pub pool: Pool,
    pub clock: Clock,
    /// Each tree by id; None once dropped (`AC-NS.2.5`). Trees are made and dropped while the
    /// database runs ([`Versioned::make_tree`], [`Versioned::set_tree`]); an operation holds its
    /// tree's `Arc`, so a drop never pulls a tree from under one already in it.
    trees: RwLock<Vec<Option<Arc<VTree>>>>,
    /// Monotonic count of mutations to `trees`, bumped under `trees.write()`.
    catalog_epoch: AtomicU64,
    validation: Validation,
    /// The commits a validation may still check against, oldest first: each later than the low
    /// watermark, so bounded as the versions are (every row one of them wrote keeps its head
    /// until its newest version is at or below the watermark). Locked only under the publish
    /// lock.
    recent: Mutex<VecDeque<Committed>>,
    /// The catalog's tree and its newest change ([`Versioned::keep_catalog`]).
    catalog: Catalog,
}

/// The tree whose rows are the database's catalog (`sqlite_schema` on the switch), named once,
/// and the timestamp of the newest commit that changed a row of it, moved under the publish lock
/// (lane g7s2-17, `AC-NS.2.1`).
struct Catalog {
    tree: crate::sync::OnceLock<u64>,
    changed_at: AtomicU64,
}

impl Catalog {
    fn new() -> Self {
        Self {
            tree: crate::sync::OnceLock::new(),
            changed_at: AtomicU64::new(0),
        }
    }
}

/// The budget of a pool's versions and records (decision 10). A pool of a fixed count of frames
/// holds them to as many bytes as the pages they version, until the database is given its own
/// ([`Versioned::with_budget`]): InnoDB keeps undo in buffer-pool pages and LeanStore its version
/// records in the buffer manager (Alhomssi, Leis, PVLDB 2023), so in both the memory the database
/// was given for pages bounds its versions too.
/// A pool whose frames come from a memory source takes its versions' bytes from it too, as much
/// as it grants beside the pages (G7 step 2, `AC-NS.2.1`): no part of it is set aside for either.
fn pool_budget(pool: &Pool) -> Budget {
    match pool.source() {
        Some(source) => Budget::shared(source),
        None => Budget::new(
            u64::try_from(pool.capacity().saturating_mul(super::page::PAGE_SIZE))
                .unwrap_or(u64::MAX),
        ),
    }
}

impl Versioned {
    /// `trees` empty trees in a pool of `frames` pages, tree `i` ordered by `cmp(i)`.
    pub fn new(
        frames: usize,
        trees: usize,
        cmp: impl Fn(usize) -> super::blink::Comparator,
    ) -> Result<Self> {
        Self::new_in(Pool::new(frames), trees, cmp)
    }

    /// `trees` empty trees in `pool` (one over a disk evicts, G7 step 4), tree `i` ordered by
    /// `cmp(i)`.
    pub fn new_in(
        pool: Pool,
        trees: usize,
        cmp: impl Fn(usize) -> super::blink::Comparator,
    ) -> Result<Self> {
        let budget = pool_budget(&pool);
        let mut made = Vec::with_capacity(trees);
        for i in 0..trees {
            let id = u64::try_from(i).map_err(|_| LimboError::IntegerOverflow)?;
            made.push(Some(Arc::new(VTree::new(id, Tree::create(&pool, cmp(i))?))));
        }
        Ok(Self {
            pool,
            clock: Clock::within(budget),
            trees: RwLock::new(made),
            catalog_epoch: AtomicU64::new(0),
            validation: Validation::default(),
            recent: Mutex::new(VecDeque::new()),
            catalog: Catalog::new(),
        })
    }

    /// The same database, its versions and records held to `bytes` (decision 10): the memory the
    /// process gives it, learned where it runs. Given before any transaction begins.
    pub fn with_budget(mut self, bytes: u64) -> Self {
        self.clock.budget = Budget::new(bytes);
        self
    }

    /// The same database, its commits validated by `validation`.
    pub fn with_validation(mut self, validation: Validation) -> Self {
        self.validation = validation;
        self
    }

    pub fn validation(&self) -> Validation {
        self.validation
    }

    /// Names tree `tree` the catalog, once (lane g7s2-17, `AC-NS.2.1`): writers no longer take
    /// one lock, so a transaction that changed rows commits only if no commit changed the catalog
    /// after its snapshot. Its statements were compiled against the catalog its snapshot saw (an
    /// index, a trigger, a column it didn't know of would be left out of its rows); refused,
    /// typed (`SchemaConflict`), it rolls back and runs again against the new one. Every schema
    /// change against every writer begun before it, as PostgreSQL's DDL locks and this engine's
    /// MVCC store refuse them: a table-grain rule is a later A/B.
    pub fn keep_catalog(&self, tree: u64) {
        let _ = self.catalog.tree.set(tree);
    }

    /// Whether `txn` changed a row of the catalog.
    fn changes_catalog(&self, txn: &Txn) -> bool {
        self.catalog
            .tree
            .get()
            .is_some_and(|tree| txn.trees.contains(tree))
    }

    /// The trees whose roots are `roots`, in `pool` (recovery), tree `i` ordered by `cmp(i)`.
    pub fn open(
        pool: Pool,
        roots: &[u64],
        cmp: impl Fn(usize) -> super::blink::Comparator,
    ) -> Result<Self> {
        let budget = pool_budget(&pool);
        let mut trees = Vec::with_capacity(roots.len());
        for (i, &root) in roots.iter().enumerate() {
            let id = u64::try_from(i).map_err(|_| LimboError::IntegerOverflow)?;
            // Root 0, the data file's header, is never a tree's: the tree was dropped.
            trees.push((root != 0).then(|| Arc::new(VTree::new(id, Tree::open(root, cmp(i))))));
        }
        Ok(Self {
            pool,
            clock: Clock::within(budget),
            trees: RwLock::new(trees),
            catalog_epoch: AtomicU64::new(0),
            validation: Validation::default(),
            recent: Mutex::new(VecDeque::new()),
            catalog: Catalog::new(),
        })
    }

    /// Root-directory slots, including dropped trees whose IDs cannot be reused.
    pub(super) fn root_slots(&self) -> usize {
        self.trees.read().len()
    }

    /// Monotonic count of tree-directory mutations (`make_tree`, `remake_tree`, `drop_tree`).
    pub fn catalog_epoch(&self) -> u64 {
        self.catalog_epoch.load(Ordering::Acquire)
    }

    /// Each tree's root page and matching [`Versioned::catalog_epoch`], sampled together under
    /// `trees`.
    pub(super) fn roots_with_epoch(&self) -> (Vec<u64>, u64) {
        let trees = self.trees.read();
        let epoch = self.catalog_epoch.load(Ordering::Acquire);
        let roots = trees
            .iter()
            .map(|t| t.as_ref().map_or(0, |t| t.root()))
            .collect();
        (roots, epoch)
    }

    /// Each tree's root page, by tree; 0 for a tree dropped (`AC-NS.2.5`).
    pub fn roots(&self) -> Vec<u64> {
        self.roots_with_epoch().0
    }

    /// The trees not dropped.
    fn live(&self) -> Vec<Arc<VTree>> {
        self.trees.read().iter().flatten().cloned().collect()
    }

    /// Makes an empty tree ordered by `cmp` under the next id, which it returns (`AC-NS.2.5`).
    pub fn make_tree(&self, cmp: super::blink::Comparator) -> Result<u64> {
        let mut trees = self.trees.write();
        let id = u64::try_from(trees.len()).map_err(|_| LimboError::IntegerOverflow)?;
        trees.push(Some(Arc::new(VTree::new(
            id,
            Tree::create(&self.pool, cmp)?,
        ))));
        self.catalog_epoch.fetch_add(1, Ordering::AcqRel);
        Ok(id)
    }

    /// Recovery's replay of a tree made: an empty tree ordered by `cmp` under `id`, at or past the
    /// next (`AC-NS.2.5`). Ids between are of trees whose making failed before its record was
    /// durable: none of them is a tree.
    pub fn remake_tree(&self, id: u64, cmp: super::blink::Comparator) -> Result<()> {
        let mut trees = self.trees.write();
        let at = usize::try_from(id).map_err(|_| LimboError::IntegerOverflow)?;
        if at < trees.len() {
            return Err(LimboError::Corrupt(format!(
                "versioned storage: tree {id} made twice"
            )));
        }
        // Each id between was handed out by a making that took a page for its root, and a
        // making that fails stops the database's durability (the redo log's poison), so a gap
        // wider than the pool's frames is damage, refused.
        if at.saturating_sub(trees.len()) > self.pool.capacity() {
            return Err(LimboError::Corrupt(format!(
                "versioned storage: tree {id} made past every tree the pages could hold"
            )));
        }
        let tree = Tree::create(&self.pool, cmp)?;
        trees.resize(at, None);
        trees.push(Some(Arc::new(VTree::new(id, tree))));
        self.catalog_epoch.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Drops tree `id` (`AC-NS.2.5`): later operations naming it are refused; its pages stay where
    /// they are, unreferenced.
    pub fn drop_tree(&self, id: u64) -> Result<()> {
        let dropped = {
            let mut trees = self.trees.write();
            let slot = usize::try_from(id)
                .ok()
                .and_then(|i| trees.get_mut(i))
                .filter(|t| t.is_some())
                .ok_or_else(|| no_tree(id))?;
            let dropped = slot.take();
            self.catalog_epoch.fetch_add(1, Ordering::AcqRel);
            dropped
        };
        // Drop the `Arc<VTree>` strictly outside `self.trees.write()` so `VTree::drop` never nests
        // head-shard / budget locks inside the tree-directory write lock.
        drop(dropped);
        Ok(())
    }

    /// Whether a transaction still open has changed a row of tree `id`: a drop then waits for it
    /// (`AC-NS.2.5`).
    pub fn open_changes(&self, id: u64) -> Result<bool> {
        let t = self.tree(id)?;
        for shard in &t.heads {
            for head in shard.lock().values() {
                if matches!(self.clock.resolve(head.writer)?, Writer::Open(_)) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Clears the versions on every tree's cells, dropping removed rows' (recovery, which starts
    /// with no heads: each cell is every snapshot's).
    pub fn clear_versions(&self, d: &mut Descender) -> Result<()> {
        for t in &self.live() {
            t.tree.clear_versions(&self.pool, d)?;
        }
        Ok(())
    }

    /// Every tree's rows whose cell isn't their version as of `ts`, with that version (decision 7).
    pub fn corrections(&self, ts: Ts) -> Result<Vec<Op>> {
        let mut out = Vec::new();
        for t in &self.live() {
            t.corrections(&self.clock, ts, &mut out)?;
        }
        Ok(out)
    }

    pub fn tree(&self, id: u64) -> Result<Arc<VTree>> {
        usize::try_from(id)
            .ok()
            .and_then(|i| self.trees.read().get(i).cloned().flatten())
            .ok_or_else(|| no_tree(id))
    }

    /// Commits `txn`: its changes visible to every snapshot from its timestamp on, which it
    /// returns; its versions then name the timestamp, not the transaction. A commit that fails is
    /// rolled back.
    pub fn commit(&self, txn: Txn, d: &mut Descender) -> Result<Ts> {
        self.commit_logged(txn, d, |_| Ok(()), |_, _, ()| Ok(()))
    }

    /// [`Versioned::commit`], running `prepare` off-lock BEFORE acquiring `Clock::publish` (after
    /// `put_back_unwritten`), then passing the timestamp, encoded [`RedoBuf`], and prepared state
    /// to `log` under the publish lock (`docs/design/engine.md §16.1`). A failure in `prepare`,
    /// validation, or `log` rolls `txn` back.
    pub fn commit_logged<P>(
        &self,
        mut txn: Txn,
        d: &mut Descender,
        prepare: impl FnOnce(&RedoBuf) -> Result<P>,
        log: impl FnOnce(Ts, &RedoBuf, P) -> Result<()>,
    ) -> Result<Ts> {
        txn.check_budget(&self.clock.budget)?;
        if let Err(e) = self.put_back_unwritten(&mut txn, d) {
            self.abort(txn, d)?;
            return Err(e);
        }
        let prepared = match prepare(&txn.redo) {
            Ok(p) => p,
            Err(e) => {
                self.abort(txn, d)?;
                return Err(e);
            }
        };
        let reads = std::mem::take(&mut txn.reads);
        // The reads' charge moves to the kept commit, or is released here after dropping `reads`.
        let read_bytes = std::mem::take(&mut txn.read_bytes);
        let mut reached = false;
        let published = self.clock.commit(&txn, |ts, redo| {
            reached = true;
            // A writer whose schema checks came before the catalog's newest change wrote against
            // an older one (lane g7s2-17; its limit, lane g7s2-19, `Txn::schema_seen_by`):
            // checked and moved under this lock, so none slips between.
            if !txn.changed.is_empty()
                && self.catalog.changed_at.load(Ordering::Acquire) > txn.schema_seen
            {
                drop(reads);
                self.clock.budget.release_on(txn.budget_shard, read_bytes);
                return Err(LimboError::SchemaConflict);
            }
            let mut recent = self.recent.lock();
            let out_first = match self.validate(&txn, &reads, &recent, d) {
                Ok(out_first) => out_first,
                Err(e) => {
                    drop(reads);
                    self.clock.budget.release_on(txn.budget_shard, read_bytes);
                    return Err(e);
                }
            };
            self.let_go(&mut recent);
            let kept = self.kept(&txn, reads, read_bytes, ts, out_first)?;
            if let Err(e) = log(ts, redo, prepared) {
                if let Some(c) = kept {
                    let charge = c.charge;
                    drop(c);
                    self.clock.budget.release(charge);
                }
                return Err(e);
            }
            if let Some(c) = kept {
                recent.push_back(c);
            }
            // Moved only here, under the publish lock, where timestamps rise.
            if self.changes_catalog(&txn) {
                self.catalog.changed_at.store(ts, Ordering::Release);
            }
            Ok(())
        });
        let ts = match published {
            Ok(ts) => ts,
            Err(e) => {
                if !reached {
                    self.clock.budget.release_on(txn.budget_shard, read_bytes);
                }
                self.abort(txn, d)?;
                return Err(e);
            }
        };
        for (tree, key) in &txn.changed {
            let t = self.tree(*tree)?;
            let mut heads = t.heads(key)?.lock();
            if let Some(head) = heads.get_mut(key) {
                if head.writer == txn.id {
                    head.writer = ts;
                }
            }
        }
        self.clock.forget(&mut txn)?;
        Ok(ts)
    }

    /// The rows `txn` locked and left as they were ([`VTree::lock`]) are no change of its: put back,
    /// so that no snapshot older than its commit takes one for changed (19's row locks are none).
    fn put_back_unwritten(&self, txn: &mut Txn, d: &mut Descender) -> Result<()> {
        if txn.locked.is_empty() {
            return Ok(());
        }
        let locked = std::mem::take(&mut txn.locked);
        let back: FxHashSet<(u64, Vec<u8>)> = {
            let mut written: FxHashSet<Row<'_>> = FxHashSet::default();
            for op in OpIter::new(txn.redo.as_bytes()) {
                match op? {
                    OpRef::Put { tree, key, .. } | OpRef::Remove { tree, key } => {
                        written.insert((tree, key));
                    }
                    OpRef::Made { .. } | OpRef::Dropped { .. } | OpRef::Ordered { .. } => {}
                }
            }
            let mut back = FxHashSet::default();
            for (tree, key) in locked {
                if !written.contains(&(tree, key.as_slice())) {
                    back.insert((tree, key));
                }
            }
            back
        };
        if back.is_empty() {
            return Ok(());
        }
        for (tree, key) in &back {
            self.tree(*tree)?
                .restore(&self.pool, d, &self.clock, txn, key)?;
        }
        let mut removed_keys = 0u64;
        let mut overflow = false;
        txn.changed.retain(|row| {
            if back.contains(row) {
                match u64::try_from(row.1.capacity())
                    .ok()
                    .and_then(|c| removed_keys.checked_add(c))
                {
                    Some(sum) => removed_keys = sum,
                    None => overflow = true,
                }
                false
            } else {
                true
            }
        });
        if overflow {
            return Err(LimboError::IntegerOverflow);
        }
        let after_keys = txn.charged.checked_sub(removed_keys).ok_or_else(|| {
            LimboError::InternalError("versioned storage: transaction charge underflow".into())
        })?;
        txn.charged = after_keys;
        if removed_keys > 0 {
            self.clock.budget.release_on(txn.budget_shard, removed_keys);
        }
        let target_len = txn.changed.len();
        shrink_vec_budgeted(
            &mut txn.changed,
            target_len,
            &mut txn.changed_cap_charged,
            &mut txn.charged,
            &self.clock.budget,
            txn.budget_shard,
            "a transaction's changes",
        )
    }

    /// Finishes an unchanged transaction at its snapshot when validation needs no read history
    /// (AUDIT 2.4, `AC-NS.2.1`). SSI must retain tracked reads and reject a transaction that
    /// lost its read evidence (`T-G8.4.3`). Returns the transaction intact when it needs the
    /// full commit path. Otherwise it releases the snapshot, transaction state and read charge.
    pub fn end_unwritten(&self, mut txn: Txn) -> Result<Option<Txn>> {
        txn.check_budget(&self.clock.budget)?;
        let validate_reads =
            self.validation == Validation::Ssi && (txn.reads.lost || !txn.reads.is_empty());
        if !txn.redo.is_empty() || !txn.changed.is_empty() || validate_reads {
            return Ok(Some(txn));
        }
        self.clock.forget(&mut txn)?;
        Ok(None)
    }

    /// Keeps, for `txn`'s commit's validation, that it read tree `tree`'s keys from `from` to `to`,
    /// both included (none: from the least, to the greatest), as its snapshot sees them: the rows
    /// there and the gaps between them, as [`VTree::read_range`] keeps a scan. The SQL cursor's
    /// reads (`cursor.rs`, T-G8.4.1): without them SQL on this storage was snapshot isolation, and
    /// Elle's histories through SQL showed G2. A span that continues the last one kept (a cursor's
    /// walk from row to row, either way) joins it, so a walk keeps one span.
    pub(super) fn keep_read(
        &self,
        txn: &mut Txn,
        tree: u64,
        from: Option<&[u8]>,
        to: Option<&[u8]>,
    ) -> Result<()> {
        txn.check_budget(&self.clock.budget)?;
        if txn.rules.validation == Some(Validation::Snapshot) {
            return Ok(());
        }
        let len = |k: Option<&[u8]>| k.map_or(0, <[u8]>::len);
        let joined = txn
            .reads
            .spans
            .last()
            .filter(|s| s.tree == tree)
            .and_then(|last| {
                if from.is_some() && last.to.as_deref() == from {
                    Some((true, len(to).saturating_sub(len(last.to.as_deref()))))
                } else if to.is_some() && last.from.as_deref() == to {
                    Some((false, len(from).saturating_sub(len(last.from.as_deref()))))
                } else {
                    None
                }
            });
        if let Some((ahead, grown)) = joined {
            return txn.reads.keep(
                &self.clock.budget,
                txn.budget_shard,
                &mut txn.read_bytes,
                tree,
                grown,
                |r| {
                    if let Some(last) = r.spans.last_mut() {
                        if ahead {
                            last.to = to.map(<[u8]>::to_vec);
                        } else {
                            last.from = from.map(<[u8]>::to_vec);
                        }
                    }
                },
            );
        }
        let span = Span {
            tree,
            from: from.map(<[u8]>::to_vec),
            to: to.map(<[u8]>::to_vec),
        };
        let size = usize::try_from(span.bytes()).map_err(|_| LimboError::IntegerOverflow)?;
        txn.reads.keep(
            &self.clock.budget,
            txn.budget_shard,
            &mut txn.read_bytes,
            tree,
            size,
            |r| {
                r.spans.push(span);
            },
        )
    }

    /// Whether `txn`'s commit may go ahead (decision 5), for SSI with the earliest commit it read
    /// past; refused with `SerializationFailure`. Under the publish lock, `recent` locked.
    fn validate(
        &self,
        txn: &Txn,
        reads: &Reads,
        recent: &VecDeque<Committed>,
        d: &mut Descender,
    ) -> Result<Option<Ts>> {
        // Since the snapshot, newest first.
        let since = || recent.iter().rev().take_while(|c| c.ts > txn.start);
        match txn.rules.validation.unwrap_or(self.validation) {
            Validation::Snapshot => Ok(None),
            // One that only read is serialized at its snapshot, a prefix of the commit order.
            Validation::Precision | Validation::Occ if txn.changed.is_empty() => Ok(None),
            // Reads lost to a refused escalation (`Reads::keep`) can't show what it read.
            _ if reads.lost => Err(LimboError::SerializationFailure),
            Validation::Precision => {
                if reads.is_empty() {
                    return Ok(None);
                }
                for c in since() {
                    for (tree, key) in &c.writes {
                        if reads.covers(self, *tree, key)? {
                            return Err(LimboError::SerializationFailure);
                        }
                    }
                }
                Ok(None)
            }
            Validation::Occ => {
                self.occ(txn, reads, d)?;
                Ok(None)
            }
            Validation::Ssi => {
                // `txn -> c` where it read past a row `c` wrote; `c -> txn` where `c` read past
                // one `txn` wrote. Each pair is seen at the later commit of the two, so only
                // committed transactions need checking (Fekete et al.'s theorem: every cycle
                // has a dangerous structure whose `out` commits first).
                let mut out_first: Option<Ts> = None;
                let mut in_last: Option<Ts> = None;
                for c in since() {
                    let mut out = false;
                    for (tree, key) in &c.writes {
                        if reads.covers(self, *tree, key)? {
                            out = true;
                            break;
                        }
                    }
                    if out {
                        // `txn -> c -> o` with `o` committed before `c`, and so before `txn`.
                        if c.out_first.is_some() {
                            return Err(LimboError::SerializationFailure);
                        }
                        out_first = Some(out_first.map_or(c.ts, |o| o.min(c.ts)));
                    }
                    for (tree, key) in &txn.changed {
                        if c.reads.covers(self, *tree, key)? {
                            in_last = Some(in_last.map_or(c.ts, |i| i.max(c.ts)));
                            break;
                        }
                    }
                }
                // `c -> txn -> o` with `o` committed no later than `c` (the same, a two-cycle).
                if let (Some(o), Some(i)) = (out_first, in_last) {
                    if i >= o {
                        return Err(LimboError::SerializationFailure);
                    }
                }
                Ok(out_first)
            }
        }
    }

    /// Silo's read-set check at row grain: refused if a row `txn` read, or one in a span it read
    /// (read again), has a version committed after its snapshot. A head no longer kept was last
    /// written at or below the low watermark, at or before the snapshot. The newest committed
    /// version is the head's own when its writer committed, else the newest older one: an open
    /// writer's change (another's, or `txn`'s own) stands over a commit made since the snapshot
    /// that `txn` read past, and must not hide it.
    fn occ(&self, txn: &Txn, reads: &Reads, d: &mut Descender) -> Result<()> {
        let moved = |head: &Head| -> Result<bool> {
            let newest = match self.clock.resolve(head.writer)? {
                Writer::Committed(ts) => ts,
                Writer::Open(_) | Writer::Aborted => head.older.first().map_or(0, |o| o.written),
            };
            Ok(newest > txn.start)
        };
        for (tree, key) in &reads.points {
            let t = self.tree(*tree)?;
            let heads = t.heads(key)?.lock();
            if let Some(head) = heads.get(key.as_slice()) {
                if moved(head)? {
                    return Err(LimboError::SerializationFailure);
                }
            }
        }
        for s in &reads.spans {
            let t = self.tree(s.tree)?;
            let cmp = t.tree.compare();
            let mut refused = false;
            t.tree
                .scan_with(&self.pool, d, s.from.as_deref(), |key, cell| {
                    if s.to
                        .as_deref()
                        .is_some_and(|to| cmp(key, to) == Order::Greater)
                    {
                        return Ok(false);
                    }
                    if cell.flags.versioned {
                        let heads = t.heads(key)?.lock();
                        if let Some(head) = heads.get(key) {
                            refused = moved(head)?;
                        }
                    }
                    Ok(!refused)
                })?;
            if refused {
                return Err(LimboError::SerializationFailure);
            }
        }
        Ok(())
    }

    /// Lets go of the kept commits no open transaction began before: none that may still commit
    /// is concurrent with them (a read-only snapshot never validates, so it keeps none).
    fn let_go(&self, recent: &mut VecDeque<Committed>) {
        let oldest = self.clock.oldest_txn();
        while recent.front().is_some_and(|c| c.ts <= oldest) {
            if let Some(c) = recent.pop_front() {
                let charge = c.charge;
                drop(c);
                self.clock.budget.release(charge);
            }
        }
    }

    /// `txn`'s commit at `ts` as kept for the validations of transactions concurrent with it, if
    /// its validation keeps it: its writes' copy charged to the budget, its reads' charge
    /// (`read_bytes`) moved to it when kept and released when not. Refused past the budget, every
    /// charge released.
    fn kept(
        &self,
        txn: &Txn,
        reads: Reads,
        read_bytes: u64,
        ts: Ts,
        out_first: Option<Ts>,
    ) -> Result<Option<Committed>> {
        let (keep, reads) = match self.validation {
            Validation::Precision => {
                drop(reads);
                (!txn.changed.is_empty(), Reads::default())
            }
            Validation::Ssi => (!txn.changed.is_empty() || !reads.is_empty(), reads),
            Validation::Snapshot | Validation::Occ => {
                drop(reads);
                (false, Reads::default())
            }
        };
        let read_bytes = if keep && !reads.is_empty() {
            read_bytes
        } else {
            self.clock.budget.release_on(txn.budget_shard, read_bytes);
            0
        };
        if !keep {
            return Ok(None);
        }
        let size = txn
            .changed
            .iter()
            .fold(size_of::<Committed>(), |n, (_, k)| {
                n.saturating_add(size_of::<(u64, Vec<u8>)>())
                    .saturating_add(k.len())
            });
        let writes = match self.clock.budget.reserve_on(
            txn.budget_shard,
            "a commit kept for validation",
            size,
        ) {
            Ok(n) => n,
            Err(e) => {
                drop(reads);
                self.clock.budget.release_on(txn.budget_shard, read_bytes);
                return Err(e);
            }
        };
        Ok(Some(Committed {
            ts,
            writes: txn.changed.clone(),
            reads,
            out_first,
            charge: Charge {
                shard: txn.budget_shard,
                bytes: writes.saturating_add(read_bytes),
            },
        }))
    }

    /// Commits kept for validations: a measure of [`Versioned`]'s `recent`.
    pub fn recent_commits(&self) -> usize {
        self.recent.lock().len()
    }

    /// Rolls `txn` back: each row it changed as it was before, last change first.
    pub fn abort(&self, mut txn: Txn, d: &mut Descender) -> Result<()> {
        txn.check_budget(&self.clock.budget)?;
        for (tree, key) in txn.changed.iter().rev() {
            self.tree(*tree)?
                .restore(&self.pool, d, &self.clock, &txn, key)?;
        }
        self.clock.set_aborted(&txn)?;
        self.clock.forget(&mut txn)
    }

    /// Rolls `txn` back to `sp`, which stays good (SQLite's `ROLLBACK TO` keeps its savepoint):
    /// each row it first changed after `sp` as it was before `txn` (as [`Versioned::abort`] puts
    /// it), each row it changed before and after as `sp` found it, its later changes dropped from
    /// its redo record. A failure leaves `txn` to [`Versioned::abort`], which still finds every
    /// row it changed.
    pub fn rollback_to(&self, txn: &mut Txn, sp: Savepoint, d: &mut Descender) -> Result<()> {
        txn.check_budget(&self.clock.budget)?;
        if sp.txn != txn.id
            || sp.ops_bytes > txn.redo.len()
            || sp.ops_count > txn.redo.op_count()
            || sp.changed > txn.changed.len()
        {
            return Err(LimboError::InternalError(
                "versioned storage: a savepoint not of this transaction, or rolled back past"
                    .into(),
            ));
        }
        {
            let kept_bytes = txn.redo.as_bytes().get(..sp.ops_bytes).ok_or_else(|| {
                LimboError::InternalError(
                    "versioned storage: savepoint ops offset out of range".into(),
                )
            })?;
            let later_bytes = txn.redo.as_bytes().get(sp.ops_bytes..).ok_or_else(|| {
                LimboError::InternalError(
                    "versioned storage: savepoint ops offset out of range".into(),
                )
            })?;
            let fresh = txn.changed.get(sp.changed..).ok_or_else(|| {
                LimboError::InternalError(
                    "versioned storage: savepoint changed index out of range".into(),
                )
            })?;
            let fresh_rows: FxHashSet<Row<'_>> =
                fresh.iter().map(|(t, k)| (*t, k.as_slice())).collect();
            let mut then: FxHashMap<Row<'_>, Option<&[u8]>> = FxHashMap::default();
            let mut kept_count = 0u32;
            for op in OpIter::new(kept_bytes) {
                kept_count = kept_count
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                match op? {
                    OpRef::Put { tree, key, value } => {
                        then.insert((tree, key), Some(value));
                    }
                    OpRef::Remove { tree, key } => {
                        then.insert((tree, key), None);
                    }
                    OpRef::Made { .. } | OpRef::Dropped { .. } | OpRef::Ordered { .. } => continue,
                }
            }
            if kept_count != sp.ops_count {
                return Err(LimboError::InternalError(
                    "versioned storage: savepoint op count mismatch".into(),
                ));
            }
            let mut again: Vec<(Row<'_>, Option<Option<&[u8]>>)> = Vec::new();
            let mut seen: FxHashSet<Row<'_>> = FxHashSet::default();
            let mut later_count = 0u32;
            for op in OpIter::new(later_bytes) {
                later_count = later_count
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                let row = match op? {
                    OpRef::Put { tree, key, .. } | OpRef::Remove { tree, key } => (tree, key),
                    OpRef::Made { .. } | OpRef::Dropped { .. } | OpRef::Ordered { .. } => continue,
                };
                if fresh_rows.contains(&row) || !seen.insert(row) {
                    continue;
                }
                let value = then.get(&row).copied();
                let locked = || txn.locked.iter().any(|(t, k)| (*t, k.as_slice()) == row);
                if value.is_none() && !locked() {
                    return Err(LimboError::InternalError(
                        "versioned storage: a row changed before a savepoint with no change of it"
                            .into(),
                    ));
                }
                again.push((row, value));
            }
            if sp.ops_count.checked_add(later_count) != Some(txn.redo.op_count()) {
                return Err(LimboError::InternalError(
                    "versioned storage: redo buffer op count mismatch on rollback".into(),
                ));
            }
            for ((tree, key), then) in &again {
                self.tree(*tree)?
                    .reset_own(&self.pool, d, txn, key, *then)?;
            }
            for (tree, key) in fresh.iter().rev() {
                self.tree(*tree)?
                    .restore(&self.pool, d, &self.clock, txn, key)?;
            }
        }

        let removed_keys = txn
            .changed
            .get(sp.changed..)
            .ok_or_else(|| {
                LimboError::InternalError(
                    "versioned storage: savepoint changed index out of range".into(),
                )
            })?
            .iter()
            .try_fold(0u64, |acc, (_, k)| {
                u64::try_from(k.capacity())
                    .ok()
                    .and_then(|c| acc.checked_add(c))
                    .ok_or(LimboError::IntegerOverflow)
            })?;
        txn.redo.bytes.truncate(sp.ops_bytes);
        txn.redo.op_count = sp.ops_count;
        txn.changed.truncate(sp.changed);

        let after_keys = txn.charged.checked_sub(removed_keys).ok_or_else(|| {
            LimboError::InternalError("versioned storage: transaction charge underflow".into())
        })?;
        txn.charged = after_keys;
        if removed_keys > 0 {
            self.clock.budget.release_on(txn.budget_shard, removed_keys);
        }

        shrink_vec_budgeted(
            &mut txn.changed,
            sp.changed,
            &mut txn.changed_cap_charged,
            &mut txn.charged,
            &self.clock.budget,
            txn.budget_shard,
            "a transaction's changes",
        )?;
        txn.redo.shrink_to_budgeted(
            sp.ops_bytes,
            &self.clock.budget,
            txn.budget_shard,
            &mut txn.charged,
        )
    }

    /// Drops the versions no open snapshot can see: rows whose cell's version every snapshot sees
    /// lose their heads (and their cells, if removed); others keep only the older versions still
    /// visible to some snapshot. How many rows lost their heads.
    pub fn collect(&self, d: &mut Descender) -> Result<usize> {
        let (open, visible) = self.clock.open_starts();
        let lwm = open.first().map_or(visible, |&oldest| oldest.min(visible));
        let mut collected = 0usize;
        for t in &self.live() {
            let mut ripe = Vec::new();
            for shard in &t.heads {
                let mut pruned_charges = Vec::new();
                {
                    let mut heads = shard.lock();
                    for (key, head) in heads.iter_mut() {
                        let cell = match self.clock.resolve(head.writer)? {
                            Writer::Committed(ts) if ts <= lwm => {
                                ripe.push(key.clone());
                                continue;
                            }
                            Writer::Committed(ts) => Some(ts),
                            Writer::Open(_) | Writer::Aborted => None,
                        };
                        head.prune(cell, &open, visible, &mut pruned_charges);
                    }
                }
                self.clock.budget.release_charges(&pruned_charges);
            }
            for key in ripe {
                let mut detached = DetachedCharges::new(&self.clock.budget);
                let res = t.tree.modify(&self.pool, d, &key, |cell| {
                    let mut heads = t.heads(&key)?.lock();
                    let ripe = match heads.get(&key) {
                        Some(head) => {
                            matches!(self.clock.resolve(head.writer)?, Writer::Committed(ts) if ts <= lwm)
                        }
                        None => false,
                    };
                    if !ripe {
                        return Ok((Change::Keep, false));
                    }
                    if let Some((removed_key, removed_head)) = heads.remove_entry(&key) {
                        removed_head.push_charges(removed_key.len(), &mut detached.charges);
                        detached.detached = Some((removed_key, removed_head));
                    }
                    let change = match cell {
                        Some(c) if c.flags.removed => Change::Remove,
                        Some(_) => Change::Mark(Flags::default()),
                        None => Change::Keep,
                    };
                    Ok((change, true))
                });
                drop(detached);
                if res? {
                    collected = collected.saturating_add(1);
                }
            }
            // A shard left under a quarter full gives back all but twice its heads' room: the
            // dynamic table's contraction (Cormen et al., *Introduction to Algorithms*, 3rd ed.,
            // §17.4.2), so the room a load grew it to goes with the load's versions.
            for shard in &t.heads {
                let mut heads = shard.lock();
                let len = heads.len();
                if len.saturating_mul(4) < heads.capacity() {
                    heads.shrink_to(len.saturating_mul(2));
                }
            }
        }
        Ok(collected)
    }

    /// The bytes its [`Budget`] holds now: versions, transactions' records and kept commits.
    pub fn budget_held(&self) -> u64 {
        self.clock.budget.held()
    }

    /// The heads' shards of every tree not dropped: what a collection visits besides its rows.
    pub fn head_shards(&self) -> usize {
        self.trees
            .read()
            .iter()
            .flatten()
            .count()
            .saturating_mul(SHARDS)
    }

    /// Rows with versions kept beside the pages, in every tree.
    pub fn versioned_rows(&self) -> usize {
        self.live()
            .iter()
            .map(|t| t.heads.iter().map(|s| s.lock().len()).sum::<usize>())
            .sum()
    }
}

impl Drop for Versioned {
    fn drop(&mut self) {
        // Free kept `Committed` buffers FIRST, then release their charges, and drop non-retained
        // `VTree` handles before `Budget::drop` runs so retained `Arc<VTree>` / `Txn` handles keep
        // only their own live bytes charged to `Source`.
        let recent = std::mem::take(&mut *self.recent.lock());
        let charges: Vec<Charge> = recent.iter().map(|c| c.charge).collect();
        drop(recent);
        for charge in charges {
            self.clock.budget.release(charge);
        }
        let trees = std::mem::take(&mut *self.trees.write());
        drop(trees);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::{Arc, Weak};

    fn db() -> Versioned {
        Versioned::new(20_000, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b))).unwrap()
    }

    /// Do: a transaction changes a row and adds one while another, begun before, reads; then it
    /// commits. Expect: the earlier reader sees the rows as they were before and after the commit;
    /// a reader begun after sees the changes; the writer sees its own changes before it commits.
    #[test]
    fn a_snapshot_sees_the_commits_before_it_and_its_own_changes() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut setup, b"a", b"1")
            .unwrap();
        v.commit(setup, &mut d).unwrap();

        let reader = v.clock.snapshot().unwrap();
        let mut w = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, b"a", b"2")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, b"b", b"9")
            .unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &w.snapshot(), b"a")
                .unwrap(),
            Some(b"2".to_vec())
        );
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &reader, b"a").unwrap(),
            Some(b"1".to_vec())
        );
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &reader, b"b").unwrap(),
            None
        );
        v.commit(w, &mut d).unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &reader, b"a").unwrap(),
            Some(b"1".to_vec())
        );
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &reader, b"b").unwrap(),
            None
        );
        let later = v.clock.snapshot().unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &later, b"a").unwrap(),
            Some(b"2".to_vec())
        );
        assert_eq!(
            t.scan(&v.pool, &mut d, &v.clock, &later, None, 10).unwrap(),
            vec![
                (b"a".to_vec(), b"2".to_vec()),
                (b"b".to_vec(), b"9".to_vec())
            ]
        );
        assert_eq!(
            t.scan(&v.pool, &mut d, &v.clock, &reader, None, 10)
                .unwrap(),
            vec![(b"a".to_vec(), b"1".to_vec())]
        );
        v.clock.close(reader.start);
        v.clock.close(later.start);
    }

    #[derive(Default)]
    struct Told(std::sync::atomic::AtomicUsize);

    impl std::task::Wake for Told {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl Told {
        fn times(&self) -> usize {
            self.0.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    fn told() -> (std::sync::Arc<Told>, Waker) {
        let told = std::sync::Arc::new(Told::default());
        (told.clone(), Waker::from(told))
    }

    /// Do: a waiting transaction changes the row another open transaction changed, for a session that
    /// waits (`Rules`); the holder commits, and then one rolls back. Expect: `RowTaken` naming the
    /// holder while it is open, and none once its commit passed the snapshot; the waiter told once,
    /// by the holder's end, and a wait for an ended holder not registered (T-PG.14.1).
    #[test]
    fn t_pg_14_1_a_waiting_writer_is_told_once_by_the_holders_end() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let waits = Rules {
            validation: Some(Validation::Snapshot),
            waits: true,
            follows: false,
        };
        let mut a = v.clock.begin().unwrap();
        let mut b = v.clock.begin().unwrap();
        b.isolate(waits);
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"k", b"a")
            .unwrap();
        let holder = a.id;
        assert!(matches!(
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"k", b"b"),
            Err(LimboError::RowTaken(Some(id))) if id == holder
        ));
        let (told_b, waker) = told();
        assert!(v.clock.wait_for(Some(b.id), holder, &waker).unwrap());
        assert!(v.clock.wait_for(Some(b.id), holder, &waker).unwrap());
        assert_eq!(told_b.times(), 0);
        v.commit(a, &mut d).unwrap();
        assert_eq!(told_b.times(), 1);
        assert!(!v.clock.wait_for(Some(b.id), holder, &waker).unwrap());
        assert!(matches!(
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"k", b"b"),
            Err(LimboError::RowTaken(None))
        ));
        v.clock.renew(&mut b).unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut b, b"k", b"b")
            .unwrap();
        let mut c = v.clock.begin().unwrap();
        c.isolate(waits);
        assert!(matches!(
            t.remove(&v.pool, &mut d, &v.clock, &mut c, b"k"),
            Err(LimboError::RowTaken(Some(id))) if id == b.id
        ));
        let (told_c, waker) = told();
        assert!(v.clock.wait_for(Some(c.id), b.id, &waker).unwrap());
        v.abort(b, &mut d).unwrap();
        assert_eq!(told_c.times(), 1);
        t.remove(&v.pool, &mut d, &v.clock, &mut c, b"k").unwrap();
        v.commit(c, &mut d).unwrap();
        assert_eq!(told_b.times(), 1);
    }

    /// Do: waits of `a` for `b`, of `b` for `c` and of `d` for `a`, then one of `c` for `a`, and last `c`'s given
    /// up. Expect: no ring until `c`'s wait closes one, then the same ring found from each of its three,
    /// the asker first, and from `d`, which waits for it, none; none once `c` waits no more, and `a` told by
    /// `b`'s end alone (T-PG.15.2).
    #[test]
    fn t_pg_15_2_a_ring_of_waits_is_found_from_each_of_its_own() {
        let v = db();
        let mut descender = Descender::new();
        let [a, b, c, d] = std::array::from_fn(|_| v.clock.begin().unwrap());
        let (told_a, waker_a) = told();
        let (_, waker) = told();
        assert!(v.clock.wait_for(Some(a.id), b.id, &waker_a).unwrap());
        assert!(v.clock.wait_for(Some(b.id), c.id, &waker).unwrap());
        assert!(v.clock.wait_for(Some(d.id), a.id, &waker).unwrap());
        for id in [a.id, b.id, c.id, d.id] {
            assert!(v.clock.deadlock(id).is_empty());
        }
        assert!(v.clock.wait_for(Some(c.id), a.id, &waker).unwrap());
        let ring = [(a.id, b.id), (b.id, c.id), (c.id, a.id)];
        for at in 0..3 {
            let mut from = ring;
            from.rotate_left(at);
            assert_eq!(v.clock.deadlock(from[0].0), from);
        }
        assert!(v.clock.deadlock(d.id).is_empty());
        v.clock.stop_waiting(c.id);
        assert!(v.clock.deadlock(a.id).is_empty());
        v.abort(b, &mut descender).unwrap();
        assert_eq!(told_a.times(), 1);
        for txn in [a, c, d] {
            v.abort(txn, &mut descender).unwrap();
        }
        assert_eq!(v.clock.waiting.load(Ordering::SeqCst), 0);
    }

    /// Do: `b` locks a row (`Rules::follows`) that a commit since its snapshot changed, and leaves it as it
    /// is; locks another and puts a value to it, rolls back to before the put, and commits. Expect: the
    /// lock given the newest version and held against another writer until `b` ends, the rows `b` left
    /// unchanged by its commit (a snapshot before it changes them still), and the rest of `b`'s reads at
    /// its own snapshot (T-PG.15.1).
    #[test]
    fn t_pg_15_1_a_row_locked_at_a_later_version_and_left_is_no_change() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let follows = Rules {
            validation: Some(Validation::Snapshot),
            waits: true,
            follows: true,
        };
        let mut first = v.clock.begin().unwrap();
        for key in [b"k", b"l", b"m"] {
            t.put(&v.pool, &mut d, &v.clock, &mut first, key, b"0")
                .unwrap();
        }
        v.commit(first, &mut d).unwrap();
        let mut b = v.clock.begin().unwrap();
        b.isolate(follows);
        let seen = b.snapshot().start;
        let mut a = v.clock.begin().unwrap();
        for key in [b"k", b"l", b"m"] {
            t.put(&v.pool, &mut d, &v.clock, &mut a, key, b"1").unwrap();
        }
        v.commit(a, &mut d).unwrap();
        let locked = |b: &mut Txn, d: &mut Descender, key: &[u8]| {
            t.lock(&v.pool, d, &v.clock, b, key, seen).unwrap()
        };
        assert_eq!(
            locked(&mut b, &mut d, b"k"),
            Locked::Moved { removed: false }
        );
        let read = |snap: &Snapshot, d: &mut Descender, key: &[u8]| {
            t.get(&v.pool, d, &v.clock, snap, key).unwrap()
        };
        // Its own row is its newest version; the rest of its statement reads where it began.
        assert_eq!(read(&b.newest(), &mut d, b"k").unwrap(), b"1");
        assert_eq!(read(&b.snapshot(), &mut d, b"m").unwrap(), b"0");
        let mut other = v.clock.begin().unwrap();
        other.isolate(Rules {
            validation: Some(Validation::Snapshot),
            waits: true,
            follows: false,
        });
        assert!(matches!(
            t.put(&v.pool, &mut d, &v.clock, &mut other, b"k", b"2"),
            Err(LimboError::RowTaken(Some(id))) if id == b.id
        ));
        assert_eq!(
            locked(&mut b, &mut d, b"l"),
            Locked::Moved { removed: false }
        );
        let before = b.savepoint();
        t.put(&v.pool, &mut d, &v.clock, &mut b, b"l", b"3")
            .unwrap();
        v.rollback_to(&mut b, before, &mut d).unwrap();
        assert_eq!(read(&b.newest(), &mut d, b"l").unwrap(), b"1");
        v.commit(b, &mut d).unwrap();
        for key in [b"k", b"l"] {
            assert_eq!(read(&other.snapshot(), &mut d, key).unwrap(), b"1");
            t.put(&v.pool, &mut d, &v.clock, &mut other, key, b"2")
                .unwrap();
        }
        v.commit(other, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        assert_eq!(v.versioned_rows(), 0);
    }

    /// Do: two open transactions change the same row; then one commits and a transaction begun
    /// before that commit changes the row. Expect: the second writer refused each time
    /// (`WriteWriteConflict`); a transaction begun after the commit may change it.
    #[test]
    fn the_first_writer_wins() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut a = v.clock.begin().unwrap();
        let mut b = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"k", b"a")
            .unwrap();
        assert!(matches!(
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"k", b"b"),
            Err(LimboError::WriteWriteConflict)
        ));
        assert!(matches!(
            t.remove(&v.pool, &mut d, &v.clock, &mut b, b"k"),
            Err(LimboError::WriteWriteConflict)
        ));
        v.commit(a, &mut d).unwrap();
        assert!(matches!(
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"k", b"b"),
            Err(LimboError::WriteWriteConflict)
        ));
        v.abort(b, &mut d).unwrap();
        let mut c = v.clock.begin().unwrap();
        assert_eq!(
            t.put(&v.pool, &mut d, &v.clock, &mut c, b"k", b"c")
                .unwrap(),
            Some(b"a".to_vec())
        );
        v.commit(c, &mut d).unwrap();
    }

    /// Do: a transaction changes, adds and removes rows, then rolls back. Expect: every row as it
    /// was, to readers before and after, and no versions left once collected.
    #[test]
    fn a_rollback_puts_every_row_back() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        for k in [b"a", b"b", b"c"] {
            t.put(&v.pool, &mut d, &v.clock, &mut setup, k, b"0")
                .unwrap();
        }
        v.commit(setup, &mut d).unwrap();
        let mut w = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, b"a", b"1")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, b"a", b"2")
            .unwrap();
        t.remove(&v.pool, &mut d, &v.clock, &mut w, b"b").unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, b"z", b"1")
            .unwrap();
        v.abort(w, &mut d).unwrap();
        let snap = v.clock.snapshot().unwrap();
        let want = vec![
            (b"a".to_vec(), b"0".to_vec()),
            (b"b".to_vec(), b"0".to_vec()),
            (b"c".to_vec(), b"0".to_vec()),
        ];
        assert_eq!(
            t.scan(&v.pool, &mut d, &v.clock, &snap, None, 10).unwrap(),
            want
        );
        v.clock.close(snap.start);
        v.collect(&mut d).unwrap();
        assert_eq!(v.versioned_rows(), 0);
        let snap = v.clock.snapshot().unwrap();
        assert_eq!(
            t.scan(&v.pool, &mut d, &v.clock, &snap, None, 10).unwrap(),
            want
        );
        v.clock.close(snap.start);
    }

    /// Do: change and remove rows many times with a reader holding an early snapshot, then collect,
    /// close the reader and collect again. Expect: while the reader is open it still sees its
    /// rows, and versions the oldest snapshot needs stay; after, no versions remain, removed rows'
    /// cells are gone, and every row reads as last committed.
    #[test]
    fn versions_no_snapshot_sees_are_collected() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        for k in 0..100u8 {
            t.put(&v.pool, &mut d, &v.clock, &mut setup, &[k], &[0])
                .unwrap();
        }
        v.commit(setup, &mut d).unwrap();
        let early = v.clock.snapshot().unwrap();
        for round in 1..5u8 {
            let mut w = v.clock.begin().unwrap();
            for k in 0..100u8 {
                if k.is_multiple_of(10) {
                    t.remove(&v.pool, &mut d, &v.clock, &mut w, &[k]).unwrap();
                } else {
                    t.put(&v.pool, &mut d, &v.clock, &mut w, &[k], &[round])
                        .unwrap();
                }
            }
            v.commit(w, &mut d).unwrap();
        }
        v.collect(&mut d).unwrap();
        assert_eq!(v.versioned_rows(), 100, "the early reader's versions stay");
        assert_eq!(
            t.scan(&v.pool, &mut d, &v.clock, &early, None, 1000)
                .unwrap()
                .len(),
            100
        );
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &early, &[3]).unwrap(),
            Some(vec![0])
        );
        v.clock.close(early.start);
        v.collect(&mut d).unwrap();
        assert_eq!(v.versioned_rows(), 0);
        let now = v.clock.snapshot().unwrap();
        let rows = t.scan(&v.pool, &mut d, &v.clock, &now, None, 1000).unwrap();
        assert_eq!(rows.len(), 90);
        assert!(rows.iter().all(|(_, val)| val == &vec![4]));
        let cells = t.tree.scan(&v.pool, &mut d, None, 1000).unwrap();
        assert_eq!(cells.len(), 90, "removed rows' cells are gone");
        v.clock.close(now.start);
    }

    /// The entries the heads' maps of every tree have room for now.
    fn head_room(v: &Versioned) -> usize {
        v.live()
            .iter()
            .flat_map(|t| t.heads.iter().map(|s| s.lock().capacity()))
            .sum()
    }

    /// CLAUDE.md §2, AC-G8.2.1: do commit 5,000 rows, then collect with no snapshot open. Expect:
    /// no row keeps versions, and the heads' maps keep room for none of them (the room the load
    /// grew them to goes back with its versions).
    #[test]
    fn collected_heads_give_back_the_room_they_grew_to() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut w = v.clock.begin().unwrap();
        for k in 0..5_000u32 {
            t.put(&v.pool, &mut d, &v.clock, &mut w, &k.to_be_bytes(), &[1])
                .unwrap();
        }
        v.commit(w, &mut d).unwrap();
        assert!(head_room(&v) >= 5_000);
        v.collect(&mut d).unwrap();
        assert_eq!(v.versioned_rows(), 0);
        assert_eq!(head_room(&v), 0);
    }

    /// Do: 16 threads move amounts between 50 accounts in transactions (read two, write both),
    /// retrying when refused, while 4 threads sum every account in a snapshot; collect at the end.
    /// Expect: every reader's sum is the total (a snapshot is consistent), and after all
    /// transfers the total and every account's existence hold.
    #[test]
    fn concurrent_transfers_keep_the_total_in_every_snapshot() {
        let v = Arc::new(db());
        let accounts = 50u8;
        let start = 1_000u64;
        {
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut setup = v.clock.begin().unwrap();
            for a in 0..accounts {
                t.put(
                    &v.pool,
                    &mut d,
                    &v.clock,
                    &mut setup,
                    &[a],
                    &start.to_be_bytes(),
                )
                .unwrap();
            }
            v.commit(setup, &mut d).unwrap();
        }
        let total = start * u64::from(accounts);
        let amount = |bytes: &[u8]| u64::from_be_bytes(bytes.try_into().unwrap());
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (v, done) = (v.clone(), done.clone());
                std::thread::spawn(move || {
                    let t = v.tree(0).unwrap();
                    let mut d = Descender::new();
                    let mut sums = 0;
                    while !done.load(std::sync::atomic::Ordering::Relaxed) {
                        let snap = v.clock.snapshot().unwrap();
                        let rows = t
                            .scan(&v.pool, &mut d, &v.clock, &snap, None, 1000)
                            .unwrap();
                        v.clock.close(snap.start);
                        assert_eq!(rows.len(), usize::from(accounts));
                        assert_eq!(rows.iter().map(|(_, b)| amount(b)).sum::<u64>(), total);
                        sums += 1;
                    }
                    sums
                })
            })
            .collect();
        let writers: Vec<_> = (0..16u64)
            .map(|w| {
                let v = v.clone();
                std::thread::spawn(move || {
                    let t = v.tree(0).unwrap();
                    let mut d = Descender::new();
                    let mut seed = w + 1;
                    let mut moved = 0;
                    while moved < 300 {
                        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        let from = u8::try_from((seed >> 33) % u64::from(accounts)).unwrap();
                        let to = u8::try_from((seed >> 40) % u64::from(accounts)).unwrap();
                        if from == to {
                            continue;
                        }
                        let mut txn = v.clock.begin().unwrap();
                        let snap = txn.snapshot();
                        let attempt = (|| -> Result<()> {
                            let a =
                                amount(&t.get(&v.pool, &mut d, &v.clock, &snap, &[from])?.unwrap());
                            let b =
                                amount(&t.get(&v.pool, &mut d, &v.clock, &snap, &[to])?.unwrap());
                            let x = a.min(7);
                            t.put(
                                &v.pool,
                                &mut d,
                                &v.clock,
                                &mut txn,
                                &[from],
                                &(a - x).to_be_bytes(),
                            )?;
                            t.put(
                                &v.pool,
                                &mut d,
                                &v.clock,
                                &mut txn,
                                &[to],
                                &(b + x).to_be_bytes(),
                            )?;
                            Ok(())
                        })();
                        match attempt {
                            Ok(()) => {
                                v.commit(txn, &mut d).unwrap();
                                moved += 1;
                            }
                            Err(LimboError::WriteWriteConflict) => v.abort(txn, &mut d).unwrap(),
                            Err(e) => panic!("{e}"),
                        }
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        let sums: usize = readers.into_iter().map(|r| r.join().unwrap()).sum();
        assert!(sums > 0, "the readers summed");
        let mut d = Descender::new();
        v.collect(&mut d).unwrap();
        assert_eq!(v.versioned_rows(), 0);
        let t = v.tree(0).unwrap();
        let snap = v.clock.snapshot().unwrap();
        let rows = t
            .scan(&v.pool, &mut d, &v.clock, &snap, None, 1000)
            .unwrap();
        assert_eq!(rows.iter().map(|(_, b)| amount(b)).sum::<u64>(), total);
        v.clock.close(snap.start);
    }

    const SERIALIZABLE: [Validation; 3] = [Validation::Precision, Validation::Ssi, Validation::Occ];
    const EVERY: [Validation; 4] = [
        Validation::Snapshot,
        Validation::Precision,
        Validation::Ssi,
        Validation::Occ,
    ];

    /// A database validating by `validation`, with rows `x` and `y` at 1.
    fn xy(validation: Validation) -> Versioned {
        let v = db().with_validation(validation);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        for k in [b"x", b"y"] {
            t.put(&v.pool, &mut d, &v.clock, &mut setup, k, b"1")
                .unwrap();
        }
        v.commit(setup, &mut d).unwrap();
        v
    }

    fn refused(r: Result<Ts>) -> bool {
        matches!(r, Err(LimboError::SerializationFailure))
    }

    /// G8 step 1 (T-G8.1.2): do two transactions each read `x` and `y` and write the one the
    /// other didn't, both from the same snapshot. Expect: snapshot isolation commits both (write
    /// skew, G2); each serializable validation refuses the second, its write rolled back.
    #[test]
    fn g8_1_write_skew_is_refused_by_each_serializable_validation() {
        for validation in EVERY {
            let v = xy(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut a = v.clock.begin().unwrap();
            let mut b = v.clock.begin().unwrap();
            for txn in [&mut a, &mut b] {
                for k in [b"x", b"y"] {
                    t.read(&v.pool, &mut d, &v.clock, txn, k).unwrap();
                }
            }
            t.put(&v.pool, &mut d, &v.clock, &mut a, b"x", b"0")
                .unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"y", b"0")
                .unwrap();
            v.commit(a, &mut d).unwrap();
            let second = v.commit(b, &mut d);
            if validation == Validation::Snapshot {
                assert!(second.is_ok(), "{validation:?}: {second:?}");
            } else {
                assert!(refused(second), "{validation:?}");
                let snap = v.clock.snapshot().unwrap();
                assert_eq!(
                    t.get(&v.pool, &mut d, &v.clock, &snap, b"y").unwrap(),
                    Some(b"1".to_vec()),
                    "{validation:?}: the refused write rolled back"
                );
                v.clock.close(snap.start);
            }
        }
    }

    /// T-G8.1.2: do a transaction read every row from `a` on (fewer than it asked for), another
    /// read `x`, insert `m` into that span and commit, then the first write `x` and commit.
    /// Expect: refused by each serializable validation (each read past the other's write, a
    /// cycle through a phantom), committed under snapshot isolation.
    #[test]
    fn g8_1_a_phantom_in_a_span_read_is_refused() {
        for validation in EVERY {
            let v = xy(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut a = v.clock.begin().unwrap();
            let rows = t
                .read_range(&v.pool, &mut d, &v.clock, &mut a, Some(b"a"), 10)
                .unwrap();
            assert_eq!(rows.len(), 2);
            let mut b = v.clock.begin().unwrap();
            t.read(&v.pool, &mut d, &v.clock, &mut b, b"x").unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"m", b"1")
                .unwrap();
            v.commit(b, &mut d).unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut a, b"x", b"2")
                .unwrap();
            let r = v.commit(a, &mut d);
            assert_eq!(
                refused(r),
                validation != Validation::Snapshot,
                "{validation:?}"
            );
        }
    }

    /// T-G8.1.2: do a transaction read `x`, another write `x` and commit, then the first write
    /// `y` and commit. Expect: precision locking and OCC refuse it (a row it read changed since
    /// its snapshot); SSI commits it (one antidependency, no dangerous structure): what makes
    /// SSI's aborts fewer.
    #[test]
    fn g8_1_a_lone_antidependency_commits_under_ssi_alone() {
        for validation in SERIALIZABLE {
            let v = xy(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut a = v.clock.begin().unwrap();
            t.read(&v.pool, &mut d, &v.clock, &mut a, b"x").unwrap();
            let mut b = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"x", b"2")
                .unwrap();
            v.commit(b, &mut d).unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut a, b"y", b"2")
                .unwrap();
            let r = v.commit(a, &mut d);
            assert_eq!(refused(r), validation != Validation::Ssi, "{validation:?}");
        }
    }

    /// T-G8.1.2: Fekete, O'Neil and O'Neil's read-only anomaly ("A Read-Only Transaction Anomaly
    /// Under Snapshot Isolation", SIGMOD Record 33(3), 2004). Do: `w` reads `x` and `y`; `d`
    /// writes `y` and commits; a reader begins after, reads both and commits; `w` writes `x` and
    /// commits. Expect: the reader commits under every validation; `w` is refused by each
    /// serializable one (under SSI as the pivot of `reader -> w -> d`, `d` committed first).
    #[test]
    fn g8_1_the_read_only_anomaly_is_refused() {
        for validation in EVERY {
            let v = xy(validation);
            let t = v.tree(0).unwrap();
            let mut desc = Descender::new();
            let d = &mut desc;
            let mut w = v.clock.begin().unwrap();
            t.read(&v.pool, d, &v.clock, &mut w, b"x").unwrap();
            t.read(&v.pool, d, &v.clock, &mut w, b"y").unwrap();
            let mut deposit = v.clock.begin().unwrap();
            t.read(&v.pool, d, &v.clock, &mut deposit, b"y").unwrap();
            t.put(&v.pool, d, &v.clock, &mut deposit, b"y", b"21")
                .unwrap();
            v.commit(deposit, d).unwrap();
            let mut reader = v.clock.begin().unwrap();
            t.read(&v.pool, d, &v.clock, &mut reader, b"x").unwrap();
            t.read(&v.pool, d, &v.clock, &mut reader, b"y").unwrap();
            v.commit(reader, d).unwrap();
            t.put(&v.pool, d, &v.clock, &mut w, b"x", b"-10").unwrap();
            let r = v.commit(w, d);
            assert_eq!(
                refused(r),
                validation != Validation::Snapshot,
                "{validation:?}"
            );
        }
    }

    /// T-G8.1.2: do a transaction read `x` while another changes `x` and stays open, then the
    /// first write `y` and commit. Expect: committed under each validation: the open writer
    /// commits after it, so it reads before that writer in the serial order (Silo's refusal of a
    /// read row locked by a writer is for its validation outside a publish lock, which this
    /// commit path doesn't have).
    #[test]
    fn g8_1_an_open_writer_of_a_row_read_refuses_nothing() {
        for validation in EVERY {
            let v = xy(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut a = v.clock.begin().unwrap();
            t.read(&v.pool, &mut d, &v.clock, &mut a, b"x").unwrap();
            let mut b = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"x", b"2")
                .unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut a, b"y", b"2")
                .unwrap();
            v.commit(a, &mut d).unwrap();
            v.commit(b, &mut d).unwrap();
        }
    }

    /// T-G8.1.2: do a transaction read `x`, another write `x` and commit, a third begin after and
    /// write `x` and stay open, then the first write `y` and commit. Expect: precision locking and
    /// OCC refuse it as they do with no third (the open writer's change stands over the commit it
    /// read past, and OCC finds that commit under it); SSI commits it (one antidependency).
    #[test]
    fn g8_1_an_open_writer_does_not_hide_a_commit_read_past() {
        for validation in SERIALIZABLE {
            let v = xy(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut a = v.clock.begin().unwrap();
            t.read(&v.pool, &mut d, &v.clock, &mut a, b"x").unwrap();
            let mut c = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut c, b"x", b"2")
                .unwrap();
            v.commit(c, &mut d).unwrap();
            let mut b = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"x", b"3")
                .unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut a, b"y", b"2")
                .unwrap();
            let r = v.commit(a, &mut d);
            assert_eq!(refused(r), validation != Validation::Ssi, "{validation:?}");
            v.commit(b, &mut d).unwrap();
        }
    }

    /// T-G8.1.2, T-G8.2.2: do 100 commits one after another, then 100 with a read-only snapshot
    /// held open, then 100 with a transaction held open from the first, then one after it ends.
    /// Expect: the commits kept for validation are the last one alone with nothing open and with
    /// only the read-only snapshot (it never validates), every one since the held transaction
    /// began while it is open, and the last alone again once it ends.
    #[test]
    fn g8_1_commits_are_kept_only_while_a_transaction_before_them_is_open() {
        for validation in [Validation::Precision, Validation::Ssi] {
            let v = db().with_validation(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut write = |n: u8| {
                let mut txn = v.clock.begin().unwrap();
                t.read(&v.pool, &mut d, &v.clock, &mut txn, &[n]).unwrap();
                t.put(&v.pool, &mut d, &v.clock, &mut txn, &[n], &[n])
                    .unwrap();
                v.commit(txn, &mut d).unwrap();
            };
            for n in 0..100 {
                write(n);
            }
            assert_eq!(v.recent_commits(), 1, "{validation:?}");
            let snap = v.clock.snapshot().unwrap();
            for n in 0..100 {
                write(n);
            }
            assert_eq!(v.recent_commits(), 1, "{validation:?}");
            let held = v.clock.begin().unwrap();
            for n in 0..100 {
                write(n);
            }
            assert_eq!(v.recent_commits(), 100, "{validation:?}");
            v.abort(held, &mut Descender::new()).unwrap();
            write(0);
            assert_eq!(v.recent_commits(), 1, "{validation:?}");
            v.clock.close(snap.start);
        }
    }

    /// The bytes kept commits hold: with no transaction open, all the budget should hold.
    fn kept_bytes(v: &Versioned) -> u64 {
        v.recent.lock().iter().map(|c| c.charge.bytes).sum()
    }

    /// Older versions kept beside the pages, in every tree.
    fn older_versions(v: &Versioned) -> usize {
        v.live()
            .iter()
            .flat_map(|t| t.heads.iter())
            .map(|s| s.lock().values().map(|h| h.older.len()).sum::<usize>())
            .sum()
    }

    /// T-G8.2.3: do a transaction read rows one by one under a budget too small for its reads,
    /// then a commit write one of them. Expect: no read refused (past the budget its reads become
    /// the whole tree, held to one span), and the reader's commit refused as one that read the
    /// row would be (escalation refuses at least what the finer record would).
    #[test]
    fn g8_2_reads_past_the_budget_escalate_to_the_whole_tree() {
        let span = u64::try_from(size_of::<Span>()).unwrap();
        let point = point_bytes(&[0]);
        let v = db().with_budget(64 * 1024);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        for k in 0..=255u8 {
            t.put(&v.pool, &mut d, &v.clock, &mut setup, &[k], &[0])
                .unwrap();
        }
        v.commit(setup, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        let room = v.clock.budget().limit() - v.clock.budget().held();
        let mut reader = v.clock.begin().unwrap();
        // Writes enough to stand between the reader's reads and the budget.
        let filler_rows = usize::try_from((room - 8 * point) / point).unwrap();
        let filler = v
            .clock
            .budget
            .reserve("test filler", filler_rows * usize::try_from(point).unwrap())
            .unwrap();
        for k in 0..=255u8 {
            t.read(&v.pool, &mut d, &v.clock, &mut reader, &[k])
                .unwrap();
        }
        v.clock.budget.release(filler);
        assert!(reader.reads.whole(0), "escalated");
        assert!(reader.reads.points.is_empty());
        assert_eq!(reader.read_bytes, span);
        t.put(&v.pool, &mut d, &v.clock, &mut reader, &[0], &[1])
            .unwrap();
        let mut w = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, &[200], &[1])
            .unwrap();
        v.commit(w, &mut d).unwrap();
        assert!(matches!(
            v.commit(reader, &mut d),
            Err(LimboError::SerializationFailure)
        ));
    }

    /// T-G8.4.3, CP-T1.4: do a transaction write a row, then read one while the budget has no room left
    /// even for the whole-tree span its escalation keeps. Expect the read refused `MemoryBudget`
    /// and, though no commit came since its snapshot, its commit refused `SerializationFailure`:
    /// its reads were lost, so it can't be validated (before, it committed unvalidated).
    #[test]
    fn g8_4_3_reads_lost_to_a_refused_escalation_refuse_the_commit() {
        let v = db().with_budget(64 * 1024);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        for k in 0..4u8 {
            t.put(&v.pool, &mut d, &v.clock, &mut setup, &[k], &[0])
                .unwrap();
        }
        v.commit(setup, &mut d).unwrap();
        let mut txn = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut txn, &[0], &[1])
            .unwrap();
        let room = v.clock.budget().limit() - v.clock.budget().held();
        let filler = v
            .clock
            .budget
            .reserve("test filler", usize::try_from(room).unwrap())
            .unwrap();
        assert!(matches!(
            t.read(&v.pool, &mut d, &v.clock, &mut txn, &[2]),
            Err(LimboError::MemoryBudget(_))
        ));
        v.clock.budget.release(filler);
        assert!(txn.reads.lost);
        assert!(matches!(
            v.commit(txn, &mut d),
            Err(LimboError::SerializationFailure)
        ));
    }

    /// T-G8.4.3. An SSI reader whose budget refused even a whole-tree read has an empty
    /// read set but has lost its validation evidence. A read-only finish must refuse it.
    #[test]
    fn review_unwritten_ssi_reader_keeps_a_lost_read_for_validation() {
        let v = db().with_budget(64 * 1024).with_validation(Validation::Ssi);
        let mut txn = v.clock.begin().unwrap();
        let room = v.clock.budget().limit() - v.clock.budget().held();
        let filler = v.clock.budget.reserve("test", room as usize).unwrap();
        assert!(matches!(
            v.keep_read(&mut txn, 0, Some(b"a"), Some(b"z")),
            Err(LimboError::MemoryBudget { .. })
        ));
        v.clock.budget.release(filler);
        assert!(txn.reads.lost && txn.reads.is_empty());
        let result = v.end_unwritten(txn).and_then(|remaining| match remaining {
            Some(txn) => v.commit(txn, &mut Descender::new()).map(drop),
            None => Ok(()),
        });
        assert!(
            matches!(result, Err(LimboError::SerializationFailure)),
            "{result:?}"
        );
    }

    /// T-G8.2.1, the soak (AC-G8.2.1): a reader holds one snapshot open while 32 writers change
    /// its rows (read two, write two, retry when refused) and a collector runs, for each
    /// validation that keeps commits; then one transaction changes every row. Expect: the budget
    /// never holds past its limit; each refusal is typed (a conflict, a serialization failure or
    /// `MemoryBudget`); the reader's every scan is its snapshot's rows; collected, each row keeps
    /// at most the reader's version, not one per update; the transaction changing every row is
    /// refused `MemoryBudget` and its rollback gives back every byte it took; once the reader
    /// closes, no versions stay and the budget holds only the commits kept for validation.
    /// `AMPHORA_G8_SOAK_SECONDS` runs the writers that long (the coordinator's hour-long run);
    /// unset, each writer runs 200 transactions.
    #[test]
    fn g8_2_a_long_reader_under_32_writers_keeps_memory_within_budget() {
        use std::sync::atomic::AtomicBool;
        let rows: u16 = 512;
        let width = 64usize;
        let soak = std::env::var("AMPHORA_G8_SOAK_SECONDS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .map(std::time::Duration::from_secs);
        let row = |r: u16| r.to_be_bytes().to_vec();
        let value = move |who: u16, n: u32| {
            let mut out = Vec::with_capacity(width);
            while out.len() < width {
                out.extend_from_slice(&who.to_be_bytes());
                out.extend_from_slice(&n.to_be_bytes());
            }
            out.truncate(width);
            out
        };
        // Room for the reader's version of every row, and as much again for the writers: a
        // budget the writers fill, so the refusals are exercised.
        let version = head_entry_bytes(2) + size_of::<Older>() + width;
        let budget = u64::try_from(version * usize::from(rows) * 2).unwrap();
        for validation in [Validation::Precision, Validation::Ssi] {
            let v = Arc::new(db().with_validation(validation).with_budget(budget));
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            for chunk in 0..rows / 64 {
                let mut setup = v.clock.begin().unwrap();
                for r in chunk * 64..(chunk + 1) * 64 {
                    t.put(&v.pool, &mut d, &v.clock, &mut setup, &row(r), &value(r, 0))
                        .unwrap();
                }
                v.commit(setup, &mut d).unwrap();
                v.collect(&mut d).unwrap();
            }
            let reader = v.clock.snapshot().unwrap();
            let seen = t
                .scan(
                    &v.pool,
                    &mut d,
                    &v.clock,
                    &reader,
                    None,
                    usize::from(rows) + 1,
                )
                .unwrap();
            assert_eq!(seen.len(), usize::from(rows));
            let done = Arc::new(AtomicBool::new(false));
            let refused_budget = Arc::new(AtomicU64::new(0));
            let commits = Arc::new(AtomicU64::new(0));
            let began = std::time::Instant::now();
            let writers: Vec<_> = (0..32u16)
                .map(|who| {
                    let (v, refused_budget, commits) =
                        (v.clone(), refused_budget.clone(), commits.clone());
                    std::thread::spawn(move || {
                        let t = v.tree(0).unwrap();
                        let mut d = Descender::new();
                        let mut seed = u64::from(who) * 0x9e37_79b9 + 1;
                        let mut next = || {
                            seed = seed
                                .wrapping_mul(6_364_136_223_846_793_005)
                                .wrapping_add(1_442_695_040_888_963_407);
                            u16::try_from((seed >> 33) % u64::from(rows)).unwrap()
                        };
                        let mut n = 0u32;
                        loop {
                            n += 1;
                            let more = match soak {
                                Some(limit) => began.elapsed() < limit,
                                None => n <= 200,
                            };
                            if !more {
                                break;
                            }
                            let mut txn = v.clock.begin().unwrap();
                            let (a, b) = (next(), next());
                            let step = (|| {
                                for r in [a, b] {
                                    t.read(&v.pool, &mut d, &v.clock, &mut txn, &row(r))?;
                                    t.put(
                                        &v.pool,
                                        &mut d,
                                        &v.clock,
                                        &mut txn,
                                        &row(r),
                                        &value(who, n),
                                    )?;
                                }
                                Ok::<_, LimboError>(())
                            })();
                            let end = match step {
                                Ok(()) => v.commit(txn, &mut d).map(|_| ()),
                                Err(e) => {
                                    v.abort(txn, &mut d).unwrap();
                                    Err(e)
                                }
                            };
                            match end {
                                Ok(()) => {
                                    commits.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(LimboError::MemoryBudget(_)) => {
                                    refused_budget.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(
                                    LimboError::WriteWriteConflict
                                    | LimboError::SerializationFailure,
                                ) => {}
                                Err(e) => panic!("an untyped refusal: {e}"),
                            }
                        }
                    })
                })
                .collect();
            let collector = {
                let (v, done) = (v.clone(), done.clone());
                std::thread::spawn(move || {
                    let mut d = Descender::new();
                    let mut rounds = 0u64;
                    while !done.load(Ordering::Acquire) {
                        v.collect(&mut d).unwrap();
                        assert!(v.clock.budget().held() <= v.clock.budget().limit());
                        rounds += 1;
                    }
                    rounds
                })
            };
            let reads = {
                let (v, done, seen) = (v.clone(), done.clone(), seen.clone());
                std::thread::spawn(move || {
                    let t = v.tree(0).unwrap();
                    let mut d = Descender::new();
                    let mut scans = 0u64;
                    while !done.load(Ordering::Acquire) {
                        let now = t
                            .scan(
                                &v.pool,
                                &mut d,
                                &v.clock,
                                &reader,
                                None,
                                usize::from(rows) + 1,
                            )
                            .unwrap();
                        assert!(now == seen, "the reader's rows moved");
                        scans += 1;
                    }
                    scans
                })
            };
            for w in writers {
                w.join().unwrap();
            }
            done.store(true, Ordering::Release);
            let rounds = collector.join().unwrap();
            let scans = reads.join().unwrap();
            assert!(
                commits.load(Ordering::Relaxed) > 0,
                "{validation:?}: nothing committed"
            );
            assert!(
                rounds > 0 && scans > 0,
                "{validation:?}: {rounds} collections, {scans} scans"
            );
            v.collect(&mut d).unwrap();
            assert!(
                older_versions(&v) <= usize::from(rows),
                "{validation:?}: {} older versions for {rows} rows",
                older_versions(&v)
            );

            // One transaction changing every row: past the budget, refused typed, given back.
            let held = v.clock.budget().held();
            let mut all = v.clock.begin().unwrap();
            let mut refusal = None;
            for r in 0..rows {
                if let Err(e) = t.put(&v.pool, &mut d, &v.clock, &mut all, &row(r), &value(999, 0))
                {
                    refusal = Some(e);
                    break;
                }
            }
            assert!(
                matches!(refusal, Some(LimboError::MemoryBudget(_))),
                "{validation:?}: {refusal:?}"
            );
            v.abort(all, &mut d).unwrap();
            v.collect(&mut d).unwrap();
            assert_eq!(v.clock.budget().held(), held, "{validation:?}");
            let now = t
                .scan(
                    &v.pool,
                    &mut d,
                    &v.clock,
                    &reader,
                    None,
                    usize::from(rows) + 1,
                )
                .unwrap();
            assert!(now == seen, "{validation:?}: the reader's rows moved");

            v.clock.close(reader.start);
            v.collect(&mut d).unwrap();
            assert_eq!(v.versioned_rows(), 0, "{validation:?}");
            assert_eq!(v.clock.budget().held(), kept_bytes(&v), "{validation:?}");
            eprintln!(
                "{validation:?}: {} commits, {} refused by the budget, {rounds} collections, {scans} scans, budget {budget}",
                commits.load(Ordering::Relaxed),
                refused_budget.load(Ordering::Relaxed)
            );
        }
    }

    /// T-NS.2.10: a budget over the machine's memory source reserves and releases row bytes.
    /// Expect: what it takes from the source doubles as it grows (once per doubling), halves
    /// down to twice what is held once that falls under a quarter, and is all given back when the
    /// budget drops (`AC-NS.2.1`).
    #[test]
    fn ns2_a_shared_budget_takes_from_its_source_as_a_dynamic_table() {
        let _global = memory::test_global_memory_lock();
        let machine = Arc::new(super::super::memory::Machine::new());
        let source: Arc<dyn Source> = machine.clone();
        let budget = Budget::shared(source);
        let shard = budget.current_shard();
        budget.reserve_on(shard, "a test's rows", 100).unwrap();
        assert_eq!((budget.held(), budget.taken()), (100, 100));
        budget.reserve_on(shard, "a test's rows", 10).unwrap();
        assert_eq!((budget.held(), budget.taken()), (110, 200));
        budget.reserve_on(shard, "a test's rows", 80).unwrap();
        assert_eq!((budget.held(), budget.taken()), (190, 200));
        assert_eq!(machine.held(), 200);
        budget.release_on(shard, 100);
        assert_eq!((budget.held(), budget.taken()), (90, 200));
        budget.release_on(shard, 50);
        assert_eq!((budget.held(), budget.taken()), (40, 80));
        budget.release_on(shard, 21);
        assert_eq!((budget.held(), budget.taken()), (19, 38));
        assert_eq!(machine.held(), 38);
        drop(budget);
        assert_eq!(machine.held(), 0);
    }

    /// Do: two transactions change rows of one tree, one of them twice, beside a third that only
    /// reads it; one commits, one rolls back. Expect (G7 step 2, `AC-NS.2.1`): the tree counts each
    /// writer once while it is open, the reader not at all, and none once they end; a write refused
    /// by the first writer's win still counts its transaction until it rolls back.
    #[test]
    fn t_ns_2_1_a_tree_counts_its_open_writers() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut a = v.clock.begin().unwrap();
        let mut b = v.clock.begin().unwrap();
        let reader = v.clock.begin().unwrap();
        assert_eq!(v.clock.writers_of(0), 0);
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"x", b"1")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"y", b"1")
            .unwrap();
        assert!(a.wrote_tree(0) && !b.wrote_tree(0));
        assert_eq!(v.clock.writers_of(0), 1);
        t.put(&v.pool, &mut d, &v.clock, &mut b, b"z", b"2")
            .unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &reader.snapshot(), b"x")
                .unwrap(),
            None
        );
        assert_eq!(v.clock.writers_of(0), 2);
        assert!(matches!(
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"x", b"2"),
            Err(LimboError::WriteWriteConflict)
        ));
        assert_eq!(v.clock.writers_of(0), 2);
        v.commit(a, &mut d).unwrap();
        assert_eq!(v.clock.writers_of(0), 1);
        v.abort(b, &mut d).unwrap();
        v.commit(reader, &mut d).unwrap();
        assert_eq!(v.clock.writers_of(0), 0);
    }

    /// Do: wait for a tree's writers to end while two are open; end one, then the other. Expect
    /// (G7 step 2, `AC-NS.2.1`, `AMPHORA_SKIP_BUILD=wait`): no wait with none open, the waiter
    /// untold while either is open and told once, by the last one's end.
    #[test]
    fn t_ns_2_1_a_tree_tells_its_waiters_when_its_last_writer_ends() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        // The waiter is another thread's: the writers below are this thread's own.
        let other = std::thread::spawn(|| std::thread::current().id())
            .join()
            .unwrap();
        assert!(v.clock.when_unwritten(0, other).unwrap().is_none());
        let mut a = v.clock.begin().unwrap();
        let mut b = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"x", b"1")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut b, b"y", b"2")
            .unwrap();
        let wait = v.clock.when_unwritten(0, other).unwrap().unwrap();
        assert_eq!(v.clock.waiting_on(0), 1);
        v.commit(a, &mut d).unwrap();
        assert!(wait.told.try_recv().is_err(), "told while a writer is open");
        v.commit(b, &mut d).unwrap();
        assert!(
            wait.told.try_recv().is_ok(),
            "untold after the last writer ended"
        );
        assert_eq!(v.clock.waiting_on(0), 0);
        assert!(v.clock.when_unwritten(0, other).unwrap().is_none());
    }

    /// Do (lane g7s2-17, `AC-NS.2.1`): this thread opens a writer of a tree, then waits for the
    /// tree's writers to end on this thread and on another; the other's waiter gives up. Expect:
    /// this thread's wait is refused at once as its own (nothing registered: it would wait on
    /// itself for good); the other's is registered, and taken out when it gives up, so nothing is
    /// held for it while the writer stays open; once the writer ends, none is refused.
    #[test]
    fn t_ns_2_1_a_wait_on_its_own_threads_writer_is_refused() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let here = std::thread::current().id();
        let other = std::thread::spawn(|| std::thread::current().id())
            .join()
            .unwrap();
        let mut a = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"x", b"1")
            .unwrap();
        assert_eq!(
            v.clock.when_unwritten(0, here).err(),
            Some(UnwrittenRefusal::OwnThread)
        );
        assert_eq!(v.clock.waiting_on(0), 0);
        let wait = v.clock.when_unwritten(0, other).unwrap().unwrap();
        assert_eq!(v.clock.waiting_on(0), 1);
        v.clock.give_up(0, wait.waiter);
        assert_eq!(v.clock.waiting_on(0), 0);
        v.commit(a, &mut d).unwrap();
        assert!(v.clock.when_unwritten(0, here).unwrap().is_none());
        // A writer on another thread: this thread may wait for it.
        let (begun, mut b) = (std::sync::mpsc::channel(), None);
        std::thread::scope(|s| {
            s.spawn(|| {
                let mut txn = v.clock.begin().unwrap();
                let mut d = Descender::new();
                t.put(&v.pool, &mut d, &v.clock, &mut txn, b"y", b"2")
                    .unwrap();
                begun.0.send(txn).unwrap();
            });
            b = begun.1.recv().ok();
        });
        assert!(v.clock.when_unwritten(0, here).unwrap().is_some());
        v.commit(b.unwrap(), &mut d).unwrap();
        assert_eq!(v.clock.waiting_on(0), 0);
    }

    /// W4-C3 (§16.4): Budget shards are 128-byte aligned and derived from `available_parallelism()`.
    #[test]
    fn w4_c3_budget_shard_alignment_and_parallelism_count() {
        let _global = memory::test_global_memory_lock();
        assert_eq!(std::mem::align_of::<BudgetShard>(), 128);
        assert!(std::mem::size_of::<BudgetShard>() >= 128);
        let expected = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        assert_eq!(Budget::new(4096).inner.shards.len(), expected);
        let src = super::super::memory::capped(4096);
        assert_eq!(Budget::shared(src).inner.shards.len(), expected);
    }

    /// W4-C3 (§16.4): confirmed-only `Budget::taken()` never overshoots `source.held()` or
    /// `Source::limit` (including mid-acquire during refused doubling `6 -> 12` against `10`), and
    /// `limit = 10, held = 6, credit = 8, ask = 5` recomputes a fresh post-reclaim deficit `5` and
    /// refuses cleanly with `source`'s exact `limit == 10`.
    #[test]
    fn w4_c3_zero_overshoot_refused_doubling_and_fresh_post_reclaim_deficit() {
        let _global = memory::test_global_memory_lock();
        struct ObservingSource {
            inner: super::super::memory::Capped,
            budget: Mutex<Option<Weak<BudgetInner>>>,
            observations: AtomicU64,
        }
        impl ObservingSource {
            fn check(&self) {
                if let Some(b) = self.budget.lock().as_ref().and_then(Weak::upgrade) {
                    let taken = b.taken();
                    let held = self.inner.held();
                    assert!(
                        taken <= held,
                        "taken ({taken}) exceeded source.held ({held})"
                    );
                    assert!(held <= 10, "source.held ({held}) exceeded limit 10");
                    self.observations.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        impl Source for ObservingSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                self.check();
                let res = self.inner.take(what, bytes);
                self.check();
                res
            }
            fn give(&self, bytes: u64) {
                self.check();
                self.inner.give(bytes);
                self.check();
            }
            fn room(&self) -> Result<u64> {
                self.inner.room()
            }
        }

        let obs = Arc::new(ObservingSource {
            inner: super::super::memory::Capped::new(10),
            budget: Mutex::new(None),
            observations: AtomicU64::new(0),
        });
        let src: Arc<dyn Source> = obs.clone();
        let budget = Budget::shared_with_shards(src, 2);
        *obs.budget.lock() = Some(Arc::downgrade(&budget.inner));

        // Seed shard 0 with 6 (`held=6, credit=6, taken=6`).
        assert_eq!(budget.reserve_on(0, "rows", 6).unwrap(), 6);
        assert_eq!((budget.held(), budget.taken(), obs.inner.held()), (6, 6, 6));

        // Ask 2: doubling tries +6 (`6 -> 12`, refused against 10 without touching `taken()`),
        // falls back to exact +2 (`held=8, credit=8, taken=8`).
        assert_eq!(budget.reserve_on(0, "rows", 2).unwrap(), 2);
        assert_eq!((budget.held(), budget.taken(), obs.inner.held()), (8, 8, 8));

        // Release 2 -> `held=6, credit=8, taken=8` (above 1/4 threshold).
        budget.release_on(0, 2);
        assert_eq!((budget.held(), budget.taken(), obs.inner.held()), (6, 8, 8));

        // Ask 5: Pass 1 fails, Pass 2 reclaims `credit: 8 -> 6`, computes FRESH `prev_need = 5`,
        // refuses cleanly against `4` free bytes with exact `limit == 10` (never `u64::MAX`).
        let err = budget.reserve_on(0, "rows", 5).unwrap_err();
        match err {
            LimboError::MemoryBudget(full) => {
                assert_eq!(full.limit, 10);
                assert_eq!(full.asked, 5);
            }
            other => panic!("expected MemoryBudget(limit=10), got {other:?}"),
        }
        assert_eq!((budget.held(), budget.taken(), obs.inner.held()), (6, 6, 6));
        assert!(obs.observations.load(Ordering::Relaxed) >= 4);

        budget.release_on(0, 6);
        assert_eq!((budget.held(), budget.taken(), obs.inner.held()), (0, 0, 0));
    }

    /// W4-C3 (§16.4): Pass-2 exact-deficit fallback (`pass-two`), post-refusal monotonic
    /// late-release re-sampling (`late-release`), and `exact_need == 0` direct commit inside the
    /// re-sampling loop.
    #[test]
    fn w4_c3_pass_two_exact_deficit_fallback_and_late_release_resampling() {
        let _global = memory::test_global_memory_lock();
        type TakeHook = Box<dyn Fn(u64) + Send + Sync>;

        struct HookSource {
            inner: super::super::memory::Capped,
            on_take: Mutex<Option<TakeHook>>,
        }
        impl Source for HookSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                let hook = self.on_take.lock().take();
                if let Some(f) = hook {
                    f(bytes);
                }
                self.inner.take(what, bytes)
            }
            fn give(&self, bytes: u64) {
                self.inner.give(bytes);
            }
            fn room(&self) -> Result<u64> {
                self.inner.room()
            }
        }

        // Case 1 (`late-release`): limit=10, A=(4,4), B=(1,4), ask(A, 5).
        // Pass 1 fails (source=8, 8+5>10). Pass 2 reclaims B -> B=(1,1), source=5, samples
        // `prev_need = 5`, unlocks A, and calls `source.take(5)`. Right inside that hook, another
        // thread releases 2 on A (`A=(2,4)`) and reserves 2 on B (`B=(3,3)`, source=7, free=3).
        // `source.take(5)` fails (`7+5>10`); post-refusal re-sampling computes `exact_need = 3 < 5`,
        // acquires 3 (`source=10`), and commits cleanly -> `A=(7,7), B=(3,3)`.
        {
            let hook_src = Arc::new(HookSource {
                inner: super::super::memory::Capped::new(10),
                on_take: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let budget = Budget::shared_with_shards(src, 2);

            assert_eq!(budget.reserve_on(0, "a", 4).unwrap(), 4);
            assert_eq!(budget.reserve_on(1, "b", 2).unwrap(), 2);
            assert_eq!(budget.reserve_on(1, "b", 1).unwrap(), 1); // B credit doubles 2 -> 4
            budget.release_on(1, 2); // B=(1,4)
            assert_eq!(hook_src.inner.held(), 8);

            // Install a two-stage hook: pass 1's `take(5)` fires nothing (re-arms for Pass 2),
            // Pass 2's `take(5)` runs `release_on(0, 2)` + `reserve_on(1, 2)`.
            let inner_for_hook = Arc::clone(&budget.inner);
            let hook_src_for_rearm = Arc::clone(&hook_src);
            *hook_src.on_take.lock() = Some(Box::new(move |bytes| {
                assert_eq!(bytes, 5);
                let inner2 = Arc::clone(&inner_for_hook);
                *hook_src_for_rearm.on_take.lock() = Some(Box::new(move |bytes2| {
                    assert_eq!(bytes2, 5);
                    inner2.release_on(0, 2);
                    assert_eq!(inner2.reserve_on(1, "b-late", 2).unwrap(), 2);
                }));
            }));

            assert_eq!(budget.reserve_on(0, "a-ask5", 5).unwrap(), 5);
            let s0 = budget.inner.shards[0].state.lock();
            let s1 = budget.inner.shards[1].state.lock();
            assert_eq!((s0.held, s0.credit), (7, 7));
            assert_eq!((s1.held, s1.credit), (3, 3));
            assert_eq!((budget.taken(), hook_src.inner.held()), (10, 10));
            drop(s0);
            drop(s1);
            budget.release_on(0, 7);
            budget.release_on(1, 3);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );
        }

        // Case 2 (`exact_need == 0` in re-sampling loop): concurrent release frees >= `asked`
        // right before Pass 2's `source.take(5)` fails -> commits directly under shard lock!
        {
            let hook_src = Arc::new(HookSource {
                inner: super::super::memory::Capped::new(10),
                on_take: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let budget = Budget::shared_with_shards(src, 2);

            assert_eq!(budget.reserve_on(0, "a", 6).unwrap(), 6);
            assert_eq!(budget.reserve_on(1, "b", 4).unwrap(), 4);
            // Source is full (10/10). Ask 4 on shard 0; Pass 1 fails, Pass 2 reclaims (0), tries
            // `take(4)`: hook releases 4 on shard 0 (making `slack = 4`, keeping credit 6 because
            // `2 * 4 = 8 >= 6`), then `take(4)` still fails because `source.held() == 10`!
            // Re-sampling loop sees `asked (4) <= slack (4)` -> commits directly with `held = 6`!
            let inner_for_hook = Arc::clone(&budget.inner);
            let hook_src_for_rearm = Arc::clone(&hook_src);
            *hook_src.on_take.lock() = Some(Box::new(move |_| {
                let inner2 = Arc::clone(&inner_for_hook);
                *hook_src_for_rearm.on_take.lock() = Some(Box::new(move |_| {
                    inner2.release_on(0, 4);
                }));
            }));

            assert_eq!(budget.reserve_on(0, "a-zero-need", 4).unwrap(), 4);
            let s0 = budget.inner.shards[0].state.lock();
            assert_eq!((s0.held, s0.credit), (6, 6));
            drop(s0);
            budget.release_on(0, 6);
            budget.release_on(1, 4);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );
        }

        // Case 3 (`pass-two` exact-deficit fallback): Pass 1's `try_commit_on_shard` fails due to
        // a concurrent reclaim shrinking shard A (`4 -> 2`), then Pass 2 sees `A=(2, 4), B=(3, 3),
        // source free = 3` (`prev_need = 3 < asked = 5`), tries `asked = 5` (refused), falls back
        // to exact `prev_need = 3` (succeeds), and commits cleanly `A=(7, 7), B=(3, 3)`.
        {
            let hook_src = Arc::new(HookSource {
                inner: super::super::memory::Capped::new(10),
                on_take: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let budget = Budget::shared_with_shards(src, 2);

            // Set up A=(4,4), B=(1,4), source=8 -> Pass 1 asks `more=5, need=5` -> refused (`8+5>10`).
            // Right after Pass 2's reclaim runs (shrinking B to (1,1), source=5) and before Pass 2
            // locks A, simulate concurrent activity via a registered reclaimer? Better: start with
            // A=(2,4), B=(3,3), source=7, ask(A, 5):
            //   Pass 1 computes `need=3, more=4`.
            //   Hook on `take(4)` (which will fail: `7+4>10`) re-arms for `take(3)`.
            //   Hook on `take(3)` (which succeeds: `source=10`) runs `reclaim_idle()` BEFORE
            //   `take(3)` completes, shrinking A `4 -> 2` (`source: 7 -> 5`), then reserves 2 on B
            //   (`source: 5 -> 7`), then `take(3)` runs (`source=10`), so Pass 1's
            //   `try_commit_on_shard` sees `A=(2,2) + acquired(3) = 5 < 2+5 = 7` -> needs `extra=2`,
            //   fails (`10+2>10`), returns `acquired=3`, enters Pass 2!
            //   Meanwhile a reclaimer callback releases 2 on A (`A=(2,4)` from `A=(4,4)` -> wait:
            //   set `A=(4,4)` right before Pass 2 reclaims, or simpler: test `try_acquire_with_fallback(5, 3)`
            //   by registering a reclaimer that releases 2 on A after `reclaim_idle()`!)
            assert_eq!(budget.reserve_on(0, "a0", 2).unwrap(), 2);
            assert_eq!(budget.reserve_on(0, "a1", 2).unwrap(), 2); // A=(4,4)
            assert_eq!(budget.reserve_on(1, "b0", 3).unwrap(), 3); // B=(3,3)
                                                                   // Pin 2 bytes externally so Pass 1 fails (`9 + 5 > 10`)!
            hook_src.inner.take("pin", 2).unwrap(); // source=9
                                                    // Register a temporary reclaimer: when Pass 2 calls `reclaim_idle_credits()`, unpin
                                                    // 2 bytes (`source=7`) AND release 2 on A (`A=(2,4)`, slack=2, so Pass 2 computes
                                                    // `prev_need = 5 - 2 = 3 < asked = 5`, tries `5` -> refused `7+5>10`, falls back to
                                                    // exact `3` -> succeeds `7+3=10`!).
            let inner_cb = Arc::clone(&budget.inner);
            let src_cb = Arc::clone(&hook_src);
            let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let fired_cb = Arc::clone(&fired);
            let _guard = memory::register_reclaimer(Arc::new(move || {
                if !fired_cb.swap(true, std::sync::atomic::Ordering::AcqRel) {
                    src_cb.inner.give(2);
                    inner_cb.release_on(0, 2);
                    2
                } else {
                    0
                }
            }));

            assert_eq!(budget.reserve_on(0, "a-pass-two", 5).unwrap(), 5);
            assert!(fired.load(std::sync::atomic::Ordering::Acquire));
            drop(_guard);
            let s0 = budget.inner.shards[0].state.lock();
            let s1 = budget.inner.shards[1].state.lock();
            assert_eq!((s0.held, s0.credit), (7, 7));
            assert_eq!((s1.held, s1.credit), (3, 3));
            assert_eq!((budget.taken(), hook_src.inner.held()), (10, 10));
            drop(s0);
            drop(s1);
            budget.release_on(0, 7);
            budget.release_on(1, 3);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );
        }
    }

    /// W4-C3 (§16.4): exact cross-thread zero-live return (`A` reserves 1 & 99, `B` releases 1,
    /// `A` releases 99 -> `[0, ..., 0]`, `taken == 0`, `source == 0`) and deterministic O(1)
    /// single-lock proof across `S = 2, 8, 32, 128` shards.
    #[test]
    fn w4_c3_cross_thread_zero_live_return_and_o1_single_lock_scaling() {
        let _global = memory::test_global_memory_lock();
        for shard_count in [2usize, 8, 32, 128] {
            let capped = Arc::new(super::super::memory::Capped::new(1024));
            let src: Arc<dyn Source> = capped.clone();
            let budget = Budget::shared_with_shards(src, shard_count);

            assert_eq!(budget.reserve_on(0, "one", 1).unwrap(), 1);
            assert_eq!(budget.reserve_on(0, "rest", 99).unwrap(), 99);
            assert_eq!(budget.held(), 100);

            // Hold locks on EVERY shard `1..S` simultaneously while releasing on shard `0`:
            // if `release_on(0, ...)` ever touched any shard other than `0`, this would deadlock.
            {
                let _other_shards: Vec<_> = budget.inner.shards[1..]
                    .iter()
                    .map(|s| s.state.lock())
                    .collect();
                budget.release_on(0, 1);
                budget.release_on(0, 99);
            }

            assert_eq!(budget.held(), 0);
            assert_eq!(budget.taken(), 0);
            assert_eq!(capped.held(), 0);
            for (idx, shard) in budget.inner.shards.iter().enumerate() {
                let s = shard.state.lock();
                assert_eq!(
                    (s.held, s.credit),
                    (0, 0),
                    "shard {idx}/{shard_count} stranded credit"
                );
            }
        }
    }

    /// W4-C3 (§16.4): `Backing::Local` enforces `sum_s credit <= reserved <= limit` with zero
    /// overshoot under concurrent threads, returns `taken() == 0`, and reclaims peer shard idle
    /// credit cleanly on Pass 2.
    #[test]
    fn w4_c3_local_budget_cas_zero_overshoot_and_self_reclaim() {
        // Deterministic self-reclaim across shards on a local budget.
        let local = Budget::new_with_shards(60, 4);
        assert_eq!(local.taken(), 0);
        assert_eq!(local.limit(), 60);
        assert_eq!(local.reserve_on(0, "a", 20).unwrap(), 20);
        assert_eq!(local.reserve_on(0, "a", 1).unwrap(), 1); // credit 20 -> 40
        local.release_on(0, 1); // shard 0 now holds (20, 40)
                                // Shard 1 asks 40: Pass 1 sees `reserved = 40`, `40 + 40 > 60`; Pass 2 reclaims shard 0's
                                // 20 idle credit (`reserved: 40 -> 20`), then grants shard 1's 40 cleanly!
        assert_eq!(local.reserve_on(1, "b", 40).unwrap(), 40);
        assert_eq!(local.held(), 60);
        assert_eq!(local.taken(), 0);
        assert!(matches!(
            local.reserve_on(2, "c", 1),
            Err(LimboError::MemoryBudget(full)) if full.limit == 60
        ));
        local.release_on(0, 20);
        local.release_on(1, 40);
        assert_eq!(local.held(), 0);
        if let Backing::Local { reserved, .. } = &local.inner.backing {
            assert_eq!(reserved.load(Ordering::Acquire), 0);
        }

        // Concurrent stress across 8 threads on a tight local cap.
        let stress = Arc::new(Budget::new_with_shards(1024, 8));
        std::thread::scope(|s| {
            for tid in 0..8usize {
                let b = Arc::clone(&stress);
                s.spawn(move || {
                    for iter in 0..200u64 {
                        let ask = usize::try_from((iter % 97) + 1).unwrap();
                        if let Ok(n) = b.reserve_on(tid, "stress", ask) {
                            assert!(b.held() <= 1024);
                            assert_eq!(b.taken(), 0);
                            b.release_on(tid, n);
                        }
                    }
                });
            }
        });
        assert_eq!(stress.held(), 0);
        if let Backing::Local { reserved, .. } = &stress.inner.backing {
            assert_eq!(reserved.load(Ordering::Acquire), 0);
        }
    }

    /// W4-C3 (§16.4, `partial-top-up`): in Pass 2's `try_commit_on_shard`, a 6-byte request
    /// holding an unpublished 3-byte partial grant whose top-up of 3 fails while a concurrent
    /// release leaves 2 bytes of local shard slack + 1 byte free at `Source` must recompute
    /// `exact_need = 6 - (2 + 3) = 1 < 3`, acquire that 1 byte, and commit cleanly; on terminal
    /// refusal it must refund the entire accumulated `held_grant` exactly once.
    #[test]
    fn w4_c3_pass_two_partial_top_up_resamples_shrinking_deficit() {
        let _global = memory::test_global_memory_lock();
        type TakeHook = Box<dyn Fn(u64) + Send + Sync>;

        struct HookSource {
            inner: super::super::memory::Capped,
            on_take: Mutex<Option<TakeHook>>,
        }
        impl Source for HookSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                let hook = self.on_take.lock().take();
                if let Some(f) = hook {
                    f(bytes);
                }
                self.inner.take(what, bytes)
            }
            fn give(&self, bytes: u64) {
                self.inner.give(bytes);
            }
            fn room(&self) -> Result<u64> {
                self.inner.room()
            }
        }

        // Case 1: 6-byte request, 3-byte partial grant already held, 2-byte local shard slack
        // arrives concurrently + 1 byte free at Source -> acquires 1 byte and commits cleanly!
        {
            let hook_src = Arc::new(HookSource {
                inner: super::super::memory::Capped::new(10),
                on_take: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let budget = Budget::shared_with_shards(src, 2);

            // Shard 0: (3, 3), Shard 1: (3, 3), plus an unpublished 3-byte partial grant held from
            // Source (total Source held = 9, leaving exactly 1 byte free at Source).
            assert_eq!(budget.reserve_on(0, "a", 3).unwrap(), 3);
            assert_eq!(budget.reserve_on(1, "b", 3).unwrap(), 3);
            budget.inner.try_acquire_global("partial", 3).unwrap();
            assert_eq!((budget.taken(), hook_src.inner.held()), (9, 9));

            // When `try_commit_on_shard(0, "req6", 6, 3)` tries to top up by 3, concurrently
            // release 2 bytes on shard 0 -> shard 0 becomes (1, 3) (`local_slack = 2`, credit stays
            // 3 because `1 * 4 = 4 >= 3`), leaving `exact_need = 6 - (2 + 3) = 1`, which fits in
            // the 1 free byte at Source!
            let inner_cb = Arc::clone(&budget.inner);
            *hook_src.on_take.lock() = Some(Box::new(move |bytes| {
                assert_eq!(bytes, 3);
                inner_cb.release_on(0, 2);
            }));

            budget.inner.try_commit_on_shard(0, "req6", 6, 3).expect(
                "shrinking remaining deficit (3 -> 1) with 1 free byte at Source must commit",
            );

            let s0 = budget.inner.shards[0].state.lock();
            let s1 = budget.inner.shards[1].state.lock();
            assert_eq!((s0.held, s0.credit), (7, 7));
            assert_eq!((s1.held, s1.credit), (3, 3));
            assert_eq!((budget.taken(), hook_src.inner.held()), (10, 10));
            drop(s0);
            drop(s1);
            budget.release_on(0, 7);
            budget.release_on(1, 3);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );
        }

        // Case 2: terminal refusal with 0 bytes free at Source even after deficit shrinks (3 -> 1)
        // must refund the entire accumulated `held_grant = 3` exactly once and preserve limit=10.
        {
            let hook_src = Arc::new(HookSource {
                inner: super::super::memory::Capped::new(10),
                on_take: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let budget = Budget::shared_with_shards(src, 2);

            assert_eq!(budget.reserve_on(0, "a", 3).unwrap(), 3);
            assert_eq!(budget.reserve_on(1, "b", 4).unwrap(), 4);
            budget.inner.try_acquire_global("partial", 3).unwrap();
            assert_eq!((budget.taken(), hook_src.inner.held()), (10, 10));

            let inner_cb = Arc::clone(&budget.inner);
            *hook_src.on_take.lock() = Some(Box::new(move |bytes| {
                assert_eq!(bytes, 3);
                inner_cb.release_on(0, 2);
            }));

            let err = budget
                .inner
                .try_commit_on_shard(0, "req6-full", 6, 3)
                .unwrap_err();
            assert!(
                matches!(err, LimboError::MemoryBudget(ref full) if full.limit == 10 && full.asked == 1),
                "{err:?}"
            );
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (5, 7, 7)
            );
            budget.release_on(0, 1);
            budget.release_on(1, 4);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );
        }
    }

    /// W4-C3 (§16.4, `rebound-handle` with shared `Source`): a `VTree` handle acquired before the
    /// database's budget is replaced binds lazily on first reservation to the replacement `Source`
    /// and refunds 100% of its charges to that replacement `Source` on `VTree::drop`.
    #[test]
    fn w4_c3_rebound_handle_refunds_replacement_shared_source() {
        let _global = memory::test_global_memory_lock();
        let initial = Arc::new(super::super::memory::Capped::new(1 << 20));
        let replacement = Arc::new(super::super::memory::Capped::new(1 << 20));
        let mut v = Versioned::new_in(Pool::shared(initial.clone()), 1, |_| {
            Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
        })
        .unwrap();
        let handle = v.tree(0).unwrap();
        v.clock.budget = Budget::shared(replacement.clone());

        let mut d = Descender::new();
        let mut txn = v.clock.begin().unwrap();
        handle
            .put(&v.pool, &mut d, &v.clock, &mut txn, b"k", &[b'x'; 256])
            .unwrap();
        v.commit(txn, &mut d).unwrap();
        assert!(replacement.held() > 0);

        v.drop_tree(0).unwrap();
        drop(handle);
        drop(v);
        assert_eq!(replacement.held(), 0);
        assert_eq!(initial.held(), 0);
    }

    /// W4-C3 R2 (`parked-waiter` refill): while a memory waiter is active (`enter_waiter()`),
    /// `reserve_on` requests only the exact deficit (no speculative 2x doubling) AND an already
    /// in-flight 2x refill whose waiter parks before shard commit immediately trims and returns
    /// its leftover idle surplus to `Source::give` (zero hoarded credit!).
    #[test]
    fn w4_c3_r2_refill_never_hoards_surplus_while_waiter_is_parked() {
        let _global = memory::test_global_memory_lock();
        type OnceTakeHook = Box<dyn FnOnce(u64) + Send + Sync>;

        struct HookSource {
            inner: super::super::memory::Capped,
            on_take: Mutex<Option<OnceTakeHook>>,
        }
        impl Source for HookSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                let res = self.inner.take(what, bytes);
                if res.is_ok() {
                    if let Some(hook) = self.on_take.lock().take() {
                        hook(bytes);
                    }
                }
                res
            }
            fn give(&self, bytes: u64) {
                self.inner.give(bytes);
            }
            fn room(&self) -> Result<u64> {
                self.inner.room()
            }
        }

        // Case 1: waiter enters DURING an in-flight 2x refill (`ask=1` acquires `more=4` when
        // `credit=4, held=4`, cap=8). Upon shard commit, the 3 B surplus MUST be trimmed and
        // returned immediately to `Source` so a parked waiter needing 3 B sees 3 B free!
        let hook_src = Arc::new(HookSource {
            inner: super::super::memory::Capped::new(8),
            on_take: Mutex::new(None),
        });
        let src: Arc<dyn Source> = hook_src.clone();
        let budget = Budget::shared_with_shards(src, 1);

        assert_eq!(budget.reserve_on(0, "seed", 4).unwrap(), 4);
        assert_eq!(
            (budget.held(), budget.taken(), hook_src.inner.held()),
            (4, 4, 4)
        );

        let parked_guard: Arc<Mutex<Option<memory::WaiterGuard>>> = Arc::new(Mutex::new(None));
        let parked_slot = Arc::clone(&parked_guard);
        *hook_src.on_take.lock() = Some(Box::new(move |bytes| {
            // Confirm speculative 2x refill of 4 B was in flight before the waiter parked.
            assert_eq!(bytes, 4);
            *parked_slot.lock() = Some(memory::enter_waiter());
        }));

        assert_eq!(budget.reserve_on(0, "ask1", 1).unwrap(), 1);
        assert_eq!(
            (budget.held(), budget.taken(), hook_src.inner.held()),
            (5, 5, 5),
            "in-flight 2x refill must trim and return its 3 B surplus once waiter is active"
        );
        assert_eq!(hook_src.inner.room().unwrap(), 3);

        // Case 2: subsequent `reserve_on` while waiter is STILL active requests exact deficit (1 B).
        assert_eq!(budget.reserve_on(0, "ask1-while-waiting", 1).unwrap(), 1);
        assert_eq!(
            (budget.held(), budget.taken(), hook_src.inner.held()),
            (6, 6, 6),
            "reserve_on while waiter is active must not speculatively double"
        );

        drop(parked_guard.lock().take());
        budget.release_on(0, 6);
        assert_eq!(
            (budget.held(), budget.taken(), hook_src.inner.held()),
            (0, 0, 0)
        );
    }

    /// W4-C3 R3 (`restore_leak`, P2): when `VTree::restore` detaches `prior` and `Head` inside
    /// `Tree::modify` and `modify` fails with `DatabaseFull` on a refused leaf split, detached
    /// charges are released unconditionally after payloads drop so `BudgetInner::held()`,
    /// `BudgetInner::taken()`, and `Source::held()` all reach exact 0 after teardown (even while
    /// `BudgetInner` itself is still retained).
    #[test]
    fn w4_c3_r3_restore_refused_split_releases_detached_charges_exact_held_and_taken() {
        let _global = memory::test_global_memory_lock();
        const BIG: usize = 900;

        let source = Arc::new(super::super::memory::Capped::new(16 << 20));
        let mut v = Versioned::new(1, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b))).unwrap();
        v.clock = Clock::within(Budget::shared(source.clone()));
        let budget_inner = Arc::clone(&v.clock.budget.inner);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();

        let mut t0 = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut t0, b"k", &vec![7u8; BIG])
            .unwrap();
        v.commit(t0, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        v.commit(v.clock.begin().unwrap(), &mut d).unwrap();
        assert_eq!(
            (budget_inner.held(), budget_inner.taken(), source.held()),
            (0, 0, 0)
        );

        let mut t1 = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut t1, b"k", b"s")
            .unwrap();

        let mut i = u32::MAX;
        let mut filled = 0u32;
        loop {
            let mut tn = v.clock.begin().unwrap();
            let mut key = b"k".to_vec();
            key.extend_from_slice(&i.to_be_bytes());
            match t.put(&v.pool, &mut d, &v.clock, &mut tn, &key, &[1u8; 64]) {
                Ok(_) => {
                    v.commit(tn, &mut d).unwrap();
                    filled += 1;
                    i -= 1;
                }
                Err(LimboError::DatabaseFull) => {
                    v.abort(tn, &mut d).unwrap();
                    break;
                }
                Err(other) => panic!("unexpected fill error: {other:?}"),
            }
            assert!(filled <= 10_000);
        }
        assert!(filled > 0);

        let abort_res = v.abort(t1, &mut d);
        assert!(
            matches!(abort_res, Err(LimboError::DatabaseFull)),
            "expected DatabaseFull on refused restore split, got {abort_res:?}"
        );

        // Drop `t` and `v` while keeping `budget_inner` alive so any leaked charge would remain
        // visible in `held()`, `taken()`, and `source.held()`.
        drop(t);
        drop(v);
        assert_eq!(
            budget_inner.held(),
            0,
            "BudgetInner::held() must be exact 0 after teardown"
        );
        assert_eq!(
            budget_inner.taken(),
            0,
            "BudgetInner::taken() must be exact 0 after teardown"
        );
        assert_eq!(
            source.held(),
            0,
            "Source::held() must be exact 0 after teardown even before BudgetInner drops"
        );
        drop(budget_inner);
        assert_eq!(source.held(), 0);
    }

    /// W4-C3 R4 (P4): with a `Source` where `reclaims_on_refusal() == true`, Pass 2's
    /// short-circuit (`source_reclaims && reclaimed_local == 0 && prev_need >= tried_need`)
    /// fires when a shard-local late release frees at most the starting slack (`L <= S0`,
    /// returning `Err(MemoryBudget)` with zero Pass-2 `Source::take` / sweep calls) and lets
    /// Pass 2 run and return `Ok(asked)` when the late release frees strictly more (`L > S0`,
    /// reducing `prev_need < tried_need`).
    #[test]
    fn w4_c3_r4_pass_two_short_circuit_reclaims_on_refusal_late_release() {
        use std::sync::atomic::AtomicUsize;

        let _global = memory::test_global_memory_lock();

        type AfterLocalReclaimHook = Box<dyn FnOnce() + Send + Sync>;

        struct ReclaimingHookSource {
            inner: super::super::memory::Capped,
            budget: Mutex<Option<Weak<BudgetInner>>>,
            take_calls: AtomicUsize,
            refusal_sweeps: AtomicUsize,
            on_after_local_reclaim: Mutex<Option<AfterLocalReclaimHook>>,
        }

        impl Source for ReclaimingHookSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                self.take_calls.fetch_add(1, Ordering::AcqRel);
                match self.inner.take(what, bytes) {
                    Ok(()) => Ok(()),
                    Err(LimboError::MemoryBudget(_)) => {
                        self.refusal_sweeps.fetch_add(1, Ordering::AcqRel);
                        if let Some(b) = self.budget.lock().as_ref().and_then(Weak::upgrade) {
                            let _ = b.reclaim_idle();
                        }
                        self.inner.take(what, bytes)
                    }
                    Err(other) => Err(other),
                }
            }

            fn give(&self, bytes: u64) {
                self.inner.give(bytes);
            }

            fn room(&self) -> Result<u64> {
                self.inner.room()
            }

            fn reclaims_on_refusal(&self) -> bool {
                if let Some(hook) = self.on_after_local_reclaim.lock().take() {
                    hook();
                }
                true
            }
        }

        // Identical pre-Pass-1 state across all cases: `limit = 10`, external `pin = 1`,
        // shard 0 = `(held = 6, credit = 8)` (`S0 = 2`), and `asked = 6` (`tried_need = 4`).
        // Pass 1 fails `take(8)` (which sweeps `S0 = 2` -> shard 0 = `(6, 6)`, `Source.held = 7`,
        // `room = 3`) and fails `take(4)` (`7 + 4 > 10`). Pass 2 then runs `reclaim_idle()`
        // (`reclaimed_local == 0`) followed by `source.reclaims_on_refusal()`, where the hook
        // lands a shard-local late release of `late_release` bytes on shard 0.
        let run_case = |late_release: u64| {
            let hook_src = Arc::new(ReclaimingHookSource {
                inner: super::super::memory::Capped::new(10),
                budget: Mutex::new(None),
                take_calls: AtomicUsize::new(0),
                refusal_sweeps: AtomicUsize::new(0),
                on_after_local_reclaim: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let inner = Arc::new(BudgetInner::new(
                Backing::Shared {
                    source: src,
                    confirmed_taken: AtomicU64::new(0),
                },
                1,
                None,
            ));
            *hook_src.budget.lock() = Some(Arc::downgrade(&inner));
            let budget = Budget { inner };

            assert_eq!(budget.reserve_on(0, "seed", 8).unwrap(), 8);
            budget.release_on(0, 2);
            hook_src.inner.take("pin", 1).unwrap();
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (6, 8, 9)
            );

            hook_src.take_calls.store(0, Ordering::Release);
            hook_src.refusal_sweeps.store(0, Ordering::Release);

            let inner_cb = Arc::clone(&budget.inner);
            let src_cb = Arc::clone(&hook_src);
            let hook_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let hook_ran_cb = Arc::clone(&hook_ran);
            let takes_at_pass2_entry = Arc::new(AtomicUsize::new(0));
            let takes_at_pass2_entry_cb = Arc::clone(&takes_at_pass2_entry);
            let sweeps_at_pass2_entry = Arc::new(AtomicUsize::new(0));
            let sweeps_at_pass2_entry_cb = Arc::clone(&sweeps_at_pass2_entry);
            *hook_src.on_after_local_reclaim.lock() = Some(Box::new(move || {
                hook_ran_cb.store(true, Ordering::Release);
                takes_at_pass2_entry_cb
                    .store(src_cb.take_calls.load(Ordering::Acquire), Ordering::Release);
                sweeps_at_pass2_entry_cb.store(
                    src_cb.refusal_sweeps.load(Ordering::Acquire),
                    Ordering::Release,
                );
                inner_cb.release_on(0, late_release);
            }));

            let res = budget.reserve_on(0, "ask6", 6);
            assert!(
                hook_ran.load(Ordering::Acquire),
                "expected reserve_on to reach Pass 2's reclaims_on_refusal check"
            );
            let pass1_takes = takes_at_pass2_entry.load(Ordering::Acquire);
            let pass1_sweeps = sweeps_at_pass2_entry.load(Ordering::Acquire);
            assert_eq!(
                pass1_takes, 2,
                "Pass 1 should try doubling (8) then exact deficit (4)"
            );
            assert_eq!(pass1_sweeps, 2, "Pass 1 should sweep once per refused take");
            let total_takes = hook_src.take_calls.load(Ordering::Acquire);
            let total_sweeps = hook_src.refusal_sweeps.load(Ordering::Acquire);
            let final_held = budget.held();
            let final_taken = budget.taken();
            let final_src_held = hook_src.inner.held();

            budget.release_on(0, final_held);
            hook_src.inner.give(1);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );

            (
                res,
                total_takes - pass1_takes,
                total_sweeps - pass1_sweeps,
                final_held,
                final_taken,
                final_src_held,
            )
        };

        // Case 1 (`L = 3 > S0 = 2`): `prev_need = 6 - 3 = 3 < tried_need (4)` -> short-circuit
        // does NOT fire; Pass 2 runs and returns `Ok(6)` with exact accounting `(9, 9, 10)`.
        let (res_gt, pass2_takes_gt, pass2_sweeps_gt, held_gt, taken_gt, src_gt) = run_case(3);
        assert_eq!(
            res_gt.expect("L > S0 must bypass Pass-2 short-circuit and succeed"),
            6
        );
        assert!(
            pass2_takes_gt >= 1,
            "Pass 2 must issue a Source::take once prev_need < tried_need"
        );
        assert_eq!(pass2_sweeps_gt, 1);
        assert_eq!((held_gt, taken_gt, src_gt), (9, 9, 10));

        // Case 2 (`L = 2 == S0 = 2`): `prev_need = 6 - 2 = 4 == tried_need (4)` -> short-circuit
        // fires on equality and returns `Err(MemoryBudget)` with ZERO Pass-2 Source::take / sweeps.
        let (res_eq, pass2_takes_eq, pass2_sweeps_eq, held_eq, taken_eq, src_eq) = run_case(2);
        assert!(
            matches!(res_eq, Err(LimboError::MemoryBudget(ref full)) if full.limit == 10 && full.asked == 4),
            "L == S0 must short-circuit with Pass 1's MemoryBudget(limit=10, asked=4), got {res_eq:?}"
        );
        assert_eq!(
            pass2_takes_eq, 0,
            "L == S0 short-circuit must not issue any Pass-2 Source::take"
        );
        assert_eq!(
            pass2_sweeps_eq, 0,
            "L == S0 short-circuit must not issue any Pass-2 refusal sweep"
        );
        assert_eq!((held_eq, taken_eq, src_eq), (4, 6, 7));

        // Case 3 (`L = 1 < S0 = 2`): `prev_need = 6 - 1 = 5 > tried_need (4)` -> short-circuit
        // fires and returns `Err(MemoryBudget)` with ZERO Pass-2 Source::take / sweeps.
        let (res_lt, pass2_takes_lt, pass2_sweeps_lt, held_lt, taken_lt, src_lt) = run_case(1);
        assert!(
            matches!(res_lt, Err(LimboError::MemoryBudget(ref full)) if full.limit == 10 && full.asked == 4),
            "L < S0 must short-circuit with Pass 1's MemoryBudget(limit=10, asked=4), got {res_lt:?}"
        );
        assert_eq!(
            pass2_takes_lt, 0,
            "L < S0 short-circuit must not issue any Pass-2 Source::take"
        );
        assert_eq!(
            pass2_sweeps_lt, 0,
            "L < S0 short-circuit must not issue any Pass-2 refusal sweep"
        );
        assert_eq!((held_lt, taken_lt, src_lt), (5, 6, 7));
    }

    /// W4-C3 R5 (P4): when a late release between Pass 1 and Pass 2 returns freed bytes directly
    /// to `Source` (via a parked `WaiterGuard`, a transient waiter that leaves before Pass 2
    /// re-locks the shard, or waiter-free Cormen quarter-contraction), Pass 2's short-circuit MUST
    /// NOT fire with stale Pass-1 `held` numbers even though shard slack stays 0 (`prev_need >=
    /// tried_need`).
    #[test]
    fn w4_c3_r5_pass_two_short_circuit_respects_waiter_and_source_returns() {
        use std::sync::atomic::AtomicUsize;

        let _global = memory::test_global_memory_lock();
        assert!(!memory::has_waiters());

        type Hook = Box<dyn FnOnce() + Send + Sync>;

        struct WaiterHookSource {
            inner: super::super::memory::Capped,
            budget: Mutex<Option<Weak<BudgetInner>>>,
            take_calls: AtomicUsize,
            refusal_sweeps: AtomicUsize,
            on_after_local_reclaim: Mutex<Option<Hook>>,
        }

        impl Source for WaiterHookSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                self.take_calls.fetch_add(1, Ordering::AcqRel);
                match self.inner.take(what, bytes) {
                    Ok(()) => Ok(()),
                    Err(LimboError::MemoryBudget(_)) => {
                        self.refusal_sweeps.fetch_add(1, Ordering::AcqRel);
                        if let Some(b) = self.budget.lock().as_ref().and_then(Weak::upgrade) {
                            let _ = b.reclaim_idle();
                        }
                        self.inner.take(what, bytes)
                    }
                    Err(other) => Err(other),
                }
            }

            fn give(&self, bytes: u64) {
                self.inner.give(bytes);
            }

            fn room(&self) -> Result<u64> {
                self.inner.room()
            }

            fn reclaims_on_refusal(&self) -> bool {
                if let Some(hook) = self.on_after_local_reclaim.lock().take() {
                    hook();
                }
                true
            }
        }

        #[derive(Clone, Copy)]
        enum Mode {
            ParkedWaiter,
            TransientWaiter,
            QuarterContraction,
        }

        let run_case = |mode: Mode, late_release: u64| {
            let hook_src = Arc::new(WaiterHookSource {
                inner: super::super::memory::Capped::new(10),
                budget: Mutex::new(None),
                take_calls: AtomicUsize::new(0),
                refusal_sweeps: AtomicUsize::new(0),
                on_after_local_reclaim: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let inner = Arc::new(BudgetInner::new(
                Backing::Shared {
                    source: src,
                    confirmed_taken: AtomicU64::new(0),
                },
                1,
                None,
            ));
            *hook_src.budget.lock() = Some(Arc::downgrade(&inner));
            let budget = Budget { inner };

            // Pre-Pass-1 state: limit=10, pin=1, shard 0=(6, 8) (S0=2), asked=6 (tried_need=4).
            // Pass 1 fails take(8) (sweeps S0=2 -> shard 0=(6, 6), Source.held=7) and take(4).
            assert_eq!(budget.reserve_on(0, "seed", 8).unwrap(), 8);
            budget.release_on(0, 2);
            hook_src.inner.take("pin", 1).unwrap();
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (6, 8, 9)
            );

            hook_src.take_calls.store(0, Ordering::Release);
            hook_src.refusal_sweeps.store(0, Ordering::Release);

            let parked_guard: Arc<Mutex<Option<memory::WaiterGuard>>> = Arc::new(Mutex::new(None));
            let parked_slot = Arc::clone(&parked_guard);
            let inner_cb = Arc::clone(&budget.inner);
            let src_cb = Arc::clone(&hook_src);
            let takes_at_pass2_entry = Arc::new(AtomicUsize::new(0));
            let takes_cb = Arc::clone(&takes_at_pass2_entry);
            let sweeps_at_pass2_entry = Arc::new(AtomicUsize::new(0));
            let sweeps_cb = Arc::clone(&sweeps_at_pass2_entry);

            *hook_src.on_after_local_reclaim.lock() = Some(Box::new(move || {
                takes_cb.store(src_cb.take_calls.load(Ordering::Acquire), Ordering::Release);
                sweeps_cb.store(
                    src_cb.refusal_sweeps.load(Ordering::Acquire),
                    Ordering::Release,
                );
                match mode {
                    Mode::ParkedWaiter => {
                        *parked_slot.lock() = Some(memory::enter_waiter());
                        inner_cb.release_on(0, late_release);
                    }
                    Mode::TransientWaiter => {
                        let _transient = memory::enter_waiter();
                        inner_cb.release_on(0, late_release);
                    }
                    Mode::QuarterContraction => {
                        inner_cb.release_on(0, late_release);
                    }
                }
            }));

            let res = budget.reserve_on(0, "ask6", 6);
            drop(parked_guard.lock().take());
            assert!(!memory::has_waiters());

            let pass1_takes = takes_at_pass2_entry.load(Ordering::Acquire);
            let pass1_sweeps = sweeps_at_pass2_entry.load(Ordering::Acquire);
            assert_eq!(pass1_takes, 2);
            assert_eq!(pass1_sweeps, 2);
            let pass2_takes = hook_src.take_calls.load(Ordering::Acquire) - pass1_takes;
            let pass2_sweeps = hook_src.refusal_sweeps.load(Ordering::Acquire) - pass1_sweeps;
            let final_triple = (budget.held(), budget.taken(), hook_src.inner.held());

            budget.release_on(0, final_triple.0);
            hook_src.inner.give(1);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );
            (res, pass2_takes, pass2_sweeps, final_triple)
        };

        // Case 1: parked waiter redirects L=3 straight to Source -> shard slack=0 (prev_need=6 >=
        // tried_need=4), Source.held=4, room=6 -> Pass 2 MUST run and return Ok(6).
        let (res1, p2_takes1, p2_sweeps1, triple1) = run_case(Mode::ParkedWaiter, 3);
        assert_eq!(
            res1.expect("parked-waiter late release L=3 to Source must bypass short-circuit"),
            6
        );
        assert_eq!(p2_takes1, 1);
        assert_eq!(p2_sweeps1, 0);
        assert_eq!(triple1, (9, 9, 10));

        // Case 2: parked waiter redirects L=2 straight to Source -> shard=(4, 4), Source.held=5,
        // room=5 < prev_need=6 -> Pass 2 MUST run and return FRESH held=5 (not stale Pass-1 held=7).
        let (res2, p2_takes2, p2_sweeps2, triple2) = run_case(Mode::ParkedWaiter, 2);
        assert!(
            matches!(
                res2,
                Err(LimboError::MemoryBudget(ref full))
                    if full.limit == 10 && full.asked == 6 && full.held == 5
            ),
            "expected fresh MemoryBudget(asked=6, held=5, limit=10), got {res2:?}"
        );
        assert_eq!(p2_takes2, 1);
        assert_eq!(p2_sweeps2, 1);
        assert_eq!(triple2, (4, 4, 5));

        // Case 3: transient waiter parks, redirects L=3 to Source, and drops BEFORE Pass 2
        // re-locks shard 0 -> Pass 2 MUST still run and return Ok(6).
        let (res3, p2_takes3, p2_sweeps3, triple3) = run_case(Mode::TransientWaiter, 3);
        assert_eq!(
            res3.expect("transient-waiter late release L=3 to Source must bypass short-circuit"),
            6
        );
        assert_eq!(p2_takes3, 1);
        assert_eq!(p2_sweeps3, 0);
        assert_eq!(triple3, (9, 9, 10));

        // Case 4: waiter-free Cormen quarter-contraction (L=5 on (6, 6) -> (1, 2), freeing 4 to
        // Source) leaves prev_need=5 >= tried_need=4 with Source.held=3 -> Pass 2 MUST run and
        // return Ok(6) with exact (held=7, taken=8, source=9).
        let (res4, p2_takes4, p2_sweeps4, triple4) = run_case(Mode::QuarterContraction, 5);
        assert_eq!(
            res4.expect("quarter-contraction late release L=5 to Source must bypass short-circuit"),
            6
        );
        assert_eq!(p2_takes4, 1);
        assert_eq!(p2_sweeps4, 0);
        assert_eq!(triple4, (7, 8, 9));
    }
}
