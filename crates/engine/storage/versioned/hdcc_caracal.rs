//! HDCC's two lanes (`docs/CONCURRENCY_DESIGN.md`, Phase 4 Items 4.1 and 4.2): a transaction's
//! shape and the measured contention on its keys choose optimistic execution (Lane A) or Caracal
//! hot-key micro-batching (Lane B), and both lanes commit on one timeline.
//!
//! - [`HotKeyController`] is HDCC's classifier (Hong et al., "HDCC: Hybrid Deterministic and
//!   Non-Deterministic Concurrency Control", PVLDB 2025): a key is in Lane B while the measured
//!   waste of optimistic aborts on it exceeds the measured cost of batching it. Costs live in a
//!   fixed-size Count-Min sketch (Cormode & Muthukrishnan, "An Improved Data Stream Summary: The
//!   Count-Min Sketch and its Applications", J. Algorithms 55(1), 2005), so its memory does not
//!   grow with the number of distinct keys.
//! - [`Timeline`] holds the committed cells and the commit clock. Lane A ([`OptimisticTxn`])
//!   commits by Silo's protocol (Tu et al., "Speedy Transactions in Multicore In-Memory
//!   Databases", SOSP 2013): take the write set's cell locks without waiting, draw the timestamp,
//!   validate the reads, install. Lane B ([`Timeline::submit`], [`Timeline::submit_split`]) queues
//!   one-shot pieces on a key's bounded ring; a submitter that finds no wave running executes every
//!   ready piece in order on its own core under one timestamp (Qin et al., "Caracal: Contention
//!   Management with Deterministic Concurrency Control", SOSP 2021). A wave starts on the event of
//!   the previous one ending, never on a timer.
//! - Split-on-demand: a transaction touching one promoted key and others queues its hot piece,
//!   runs its cold piece on its own thread meanwhile, then votes; the wave commits both halves
//!   under one timestamp or neither.
//!
//! Deadlock freedom: the only blocking cell-lock acquisition is a wave taking its hot cell, and
//! it holds no other cell then. Every other acquisition (Lane A's write set, a wave's cold pieces)
//! is a `try_lock` that refuses with [`HdccError::Conflict`], and a submitter waiting on its
//! piece holds no cell lock, so no holder ever waits on another.

use crate::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use parking_lot::{Condvar, Mutex, MutexGuard};
use std::collections::VecDeque;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::OnceLock;
use std::time::Instant;

/// A transaction's shape, known from its compiled plan or `Records` call before it runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxShape {
    /// Spans client round trips, or reads data that decides its keys.
    Interactive,
    /// Every key is known from bound parameters before it runs.
    OneShotKnownKeys { multi_region: bool },
    /// Only commutative deltas: the escrow path (Phase 2 Item 2.3).
    CommutativeEscrow,
}

/// Where a transaction runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LaneDecision {
    LaneAOptimistic,
    LaneBEscrow,
    /// Every key is the promoted key: the whole transaction is one piece of its wave.
    LaneBCaracal {
        hot_key_hash: u64,
    },
    /// The promoted key's piece joins its wave; the other keys run beside it ([`SplitTicket`]).
    LaneBCaracalSplit {
        hot_key_hash: u64,
    },
}

/// Promotes a key to batching iff the measured optimistic abort waste exceeds the measured
/// batching cost; both arguments must be on the same scale.
#[inline]
pub fn should_promote_hot_key(ewma_abort_cost_ns: u64, ewma_batch_cost_ns: u64) -> bool {
    ewma_abort_cost_ns > ewma_batch_cost_ns
}

/// Why a timeline operation did not happen. Nothing of a refused transaction is visible.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HdccError {
    /// Another transaction changed or holds `key`.
    Conflict { key: u64 },
    /// `key` is not a cell of this timeline.
    UnknownKey { key: u64 },
    /// `key` was given twice when the timeline was built.
    DuplicateKey { key: u64 },
    /// `key`'s ring holds `capacity` pieces whose submitters have not collected them.
    RingFull { key: u64, capacity: usize },
    /// The commit clock or a sketch size would leave its integer type.
    Overflow,
}

/// The low bits of [`CostCell::abort`] hold the abort cost, saturating at [`COST_MAX`] ns
/// (2^48 - 1 ns, over 78 hours); the high bits hold the owner's fingerprint.
const OWNER_SHIFT: u32 = 48;
const COST_MAX: u64 = u64::MAX.wrapping_shr(u64::BITS.wrapping_sub(OWNER_SHIFT));

#[derive(Debug, Default)]
struct CostCell {
    /// The abort cost's EWMA and the fingerprint of the key that last raised it: only that key
    /// lowers it, so a colliding key's lower samples never pull another key's estimate down.
    abort: AtomicU64,
    batch_ns: AtomicU64,
}

impl CostCell {
    fn abort_ns(&self) -> u64 {
        self.abort.load(Ordering::Acquire) & COST_MAX
    }

    /// One abort sample of the key fingerprinted `owner`, whose estimate before it is
    /// `estimate`: its own cell steps toward the sample; another's only rises, to the key's
    /// stepped estimate, and passes to it.
    fn observe_abort(&self, owner: u64, estimate: u64, sample: u64, weight: NonZeroU64) {
        let sample = sample.min(COST_MAX);
        let raised = ewma_step(estimate, sample, weight);
        let mut current = self.abort.load(Ordering::Acquire);
        loop {
            let (held_by, cost) = (current.wrapping_shr(OWNER_SHIFT), current & COST_MAX);
            let next = if held_by == owner {
                ewma_step(cost, sample, weight)
            } else if raised > cost {
                raised
            } else {
                return;
            };
            let packed = owner.wrapping_shl(OWNER_SHIFT) | next;
            match self.abort.compare_exchange_weak(
                current,
                packed,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(seen) => current = seen,
            }
        }
    }
}

/// Per-key abort and batching costs in `depth` rows of `width` cells, fixed at construction.
#[derive(Debug)]
pub struct HotKeySketch {
    width: NonZeroUsize,
    cells: Box<[CostCell]>,
}

impl HotKeySketch {
    pub fn new(width: NonZeroUsize, depth: NonZeroUsize) -> Result<Self, HdccError> {
        let len = width
            .get()
            .checked_mul(depth.get())
            .ok_or(HdccError::Overflow)?;
        Ok(Self {
            width,
            cells: (0..len).map(|_| CostCell::default()).collect(),
        })
    }

    /// Bytes the sketch holds; fixed for its life whatever the number of keys observed.
    pub fn bytes(&self) -> usize {
        std::mem::size_of_val(&*self.cells)
    }

    /// The key's cell in each row, with the key's fingerprint in that row: the row hash's high
    /// bits, which the slot (its remainder by the width) leaves free.
    fn cells_of(&self, key: u64) -> impl Iterator<Item = (&CostCell, u64)> {
        let width = self.width.get();
        self.cells
            .chunks_exact(width)
            .zip(0u64..)
            .filter_map(move |(row, seed)| {
                let width = u64::try_from(width).ok()?;
                let hash = mix(key, seed);
                let slot = usize::try_from(hash.checked_rem(width)?).ok()?;
                Some((row.get(slot)?, hash.wrapping_shr(OWNER_SHIFT)))
            })
    }
}

/// SplitMix64's finalizer, seeded per row (Steele, Lea & Flood, "Fast Splittable Pseudorandom
/// Number Generators", OOPSLA 2014): one independent-looking hash per Count-Min row.
fn mix(key: u64, row: u64) -> u64 {
    let mut z = key ^ row.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    z = (z ^ z.wrapping_shr(30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ z.wrapping_shr(27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ z.wrapping_shr(31)
}

/// One EWMA step of weight `1/weight` toward `sample`, rounded away from the current value so a
/// constant sample is reached exactly.
fn ewma_step(current: u64, sample: u64, weight: NonZeroU64) -> u64 {
    let step = current.abs_diff(sample).div_ceil(weight.get());
    if sample >= current {
        current.saturating_add(step)
    } else {
        current.saturating_sub(step)
    }
}

fn ewma_toward(cell: &AtomicU64, sample: u64, weight: NonZeroU64) {
    let mut current = cell.load(Ordering::Acquire);
    loop {
        let next = ewma_step(current, sample, weight);
        match cell.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return,
            Err(seen) => current = seen,
        }
    }
}

/// A key's estimated costs, in nanoseconds per transaction touching it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HotKeyCosts {
    pub ewma_abort_cost_ns: u64,
    pub ewma_batch_cost_ns: u64,
}

/// HDCC's lane classifier. Each EWMA weighs a sample `1/submitters`: one sample from each
/// concurrent submitter replaces the estimate's history, so its memory spans one round of the
/// workers that can contend, derived from the worker count instead of picked.
#[derive(Debug)]
pub struct HotKeyController {
    sketch: HotKeySketch,
    weight: NonZeroU64,
}

impl HotKeyController {
    pub fn new(
        width: NonZeroUsize,
        depth: NonZeroUsize,
        submitters: NonZeroUsize,
    ) -> Result<Self, HdccError> {
        let weight = u64::try_from(submitters.get())
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or(HdccError::Overflow)?;
        Ok(Self {
            sketch: HotKeySketch::new(width, depth)?,
            weight,
        })
    }

    pub fn sketch(&self) -> &HotKeySketch {
        &self.sketch
    }

    /// The costs in the key's row whose abort cost is least: Count-Min's conservative estimate.
    /// A key lowers only the abort cells it last raised, so a colliding key's abort samples can
    /// only raise another key's estimate.
    pub fn costs(&self, key: u64) -> HotKeyCosts {
        self.sketch
            .cells_of(key)
            .map(|(cell, _)| HotKeyCosts {
                ewma_abort_cost_ns: cell.abort_ns(),
                ewma_batch_cost_ns: cell.batch_ns.load(Ordering::Acquire),
            })
            .min_by_key(|costs| costs.ewma_abort_cost_ns)
            .unwrap_or(HotKeyCosts {
                ewma_abort_cost_ns: 0,
                ewma_batch_cost_ns: 0,
            })
    }

    pub fn is_hot(&self, key: u64) -> bool {
        let costs = self.costs(key);
        should_promote_hot_key(costs.ewma_abort_cost_ns, costs.ewma_batch_cost_ns)
    }

    /// Chooses a lane from the shape and the keys' current costs. A one-shot touching two
    /// promoted keys runs in Lane A: one wave owns one key. A multi-region one-shot runs in Lane A
    /// until Detock's lane (Item 4.3) exists.
    pub fn route(&self, shape: TxShape, keys: &[u64]) -> LaneDecision {
        match shape {
            TxShape::Interactive | TxShape::OneShotKnownKeys { multi_region: true } => {
                LaneDecision::LaneAOptimistic
            }
            TxShape::CommutativeEscrow => LaneDecision::LaneBEscrow,
            TxShape::OneShotKnownKeys {
                multi_region: false,
            } => {
                let mut hot = None;
                for &key in keys {
                    if hot == Some(key) || !self.is_hot(key) {
                        continue;
                    }
                    if hot.is_some() {
                        return LaneDecision::LaneAOptimistic;
                    }
                    hot = Some(key);
                }
                match hot {
                    None => LaneDecision::LaneAOptimistic,
                    Some(hot_key_hash) if keys.iter().all(|&key| key == hot_key_hash) => {
                        LaneDecision::LaneBCaracal { hot_key_hash }
                    }
                    Some(hot_key_hash) => LaneDecision::LaneBCaracalSplit { hot_key_hash },
                }
            }
        }
    }

    /// A Lane A attempt on `key` ended: `wasted_ns` is the aborted attempt's time, 0 if it
    /// committed.
    pub fn observe_attempt(&self, key: u64, wasted_ns: u64) {
        let estimate = self.costs(key).ewma_abort_cost_ns;
        for (cell, owner) in self.sketch.cells_of(key) {
            cell.observe_abort(owner, estimate, wasted_ns, self.weight);
        }
    }

    /// A Lane B piece on `key` waited `wait_ns` from submission to its result in a wave of
    /// `wave_len` pieces that executed in `wave_exec_ns`. Run optimistically, each of the other
    /// `wave_len - 1` pieces could have invalidated it once, so the abort cost it stands in for is
    /// that many piece executions.
    pub fn observe_batched(&self, key: u64, wait_ns: u64, wave_len: usize, wave_exec_ns: u64) {
        let pieces = u64::try_from(wave_len).unwrap_or(u64::MAX).max(1);
        let others = pieces.saturating_sub(1);
        let abort_ns = wave_exec_ns.div_ceil(pieces).saturating_mul(others);
        let estimate = self.costs(key).ewma_abort_cost_ns;
        for (cell, owner) in self.sketch.cells_of(key) {
            cell.observe_abort(owner, estimate, abort_ns, self.weight);
            ewma_toward(&cell.batch_ns, wait_ns, self.weight);
        }
    }
}

/// One committed row, isolated on its own 128-byte line: both 64-byte `x86_64` adjacent-line
/// prefetch pairs and 128-byte Apple Silicon lines.
#[repr(align(128))]
#[derive(Debug)]
struct Cell {
    key: u64,
    /// Twice the commit timestamp that installed `value`; odd while a lock holder installs.
    stamp: AtomicU64,
    value: AtomicI64,
    lock: Mutex<()>,
    batch: OnceLock<Box<HotKeyBatch>>,
}

/// The committed cells both lanes serialize on, and the clock that orders their commits.
#[derive(Debug)]
pub struct Timeline {
    cells: Box<[Cell]>,
    clock: AtomicU64,
    ring: NonZeroUsize,
}

fn stamp_of(commit_ts: u64) -> Result<u64, HdccError> {
    commit_ts.checked_mul(2).ok_or(HdccError::Overflow)
}

/// A seqlock read: the value and the stamp it was installed under, refused while a writer installs.
fn snapshot(cell: &Cell) -> Result<(i64, u64), HdccError> {
    let before = cell.stamp.load(Ordering::SeqCst);
    let value = cell.value.load(Ordering::SeqCst);
    let after = cell.stamp.load(Ordering::SeqCst);
    if before & 1 == 1 || before != after {
        return Err(HdccError::Conflict { key: cell.key });
    }
    Ok((value, before))
}

impl Timeline {
    /// Builds the cells from `(key, value)` rows. `submitters` bounds each hot key's ring: one
    /// uncollected piece per worker that can be waiting on it.
    pub fn new(rows: &[(u64, i64)], submitters: NonZeroUsize) -> Result<Self, HdccError> {
        let mut sorted = rows.to_vec();
        sorted.sort_unstable_by_key(|&(key, _)| key);
        for pair in sorted.windows(2) {
            if let [(a, _), (b, _)] = pair {
                if a == b {
                    return Err(HdccError::DuplicateKey { key: *a });
                }
            }
        }
        Ok(Self {
            cells: sorted
                .into_iter()
                .map(|(key, value)| Cell {
                    key,
                    stamp: AtomicU64::new(0),
                    value: AtomicI64::new(value),
                    lock: Mutex::new(()),
                    batch: OnceLock::new(),
                })
                .collect(),
            clock: AtomicU64::new(0),
            ring: submitters,
        })
    }

    fn cell(&self, key: u64) -> Result<(usize, &Cell), HdccError> {
        let idx = self
            .cells
            .binary_search_by_key(&key, |cell| cell.key)
            .map_err(|_| HdccError::UnknownKey { key })?;
        let cell = self.cells.get(idx).ok_or(HdccError::UnknownKey { key })?;
        Ok((idx, cell))
    }

    /// The committed value of `key` and the timestamp that installed it (0: the initial value).
    pub fn read_committed(&self, key: u64) -> Result<(i64, u64), HdccError> {
        let (_, cell) = self.cell(key)?;
        let (value, stamp) = snapshot(cell)?;
        Ok((value, stamp.wrapping_shr(1)))
    }

    pub fn begin(&self) -> OptimisticTxn<'_> {
        OptimisticTxn {
            timeline: self,
            reads: Vec::new(),
            writes: Vec::new(),
        }
    }

    /// Queues a one-shot piece touching only `key` ([`LaneDecision::LaneBCaracal`]).
    pub fn submit(&self, key: u64, op: HotOp) -> Result<Ticket<'_>, HdccError> {
        let (_, cell) = self.cell(key)?;
        let (batch, ticket) = self.enqueue(cell, op, Cold::Solo)?;
        Ok(Ticket {
            timeline: self,
            cell,
            batch,
            ticket,
            collected: false,
        })
    }

    /// Queues the hot piece of a split transaction ([`LaneDecision::LaneBCaracalSplit`]); its wave
    /// waits for the [`SplitTicket`]'s vote before deciding it.
    pub fn submit_split(&self, key: u64, op: HotOp) -> Result<SplitTicket<'_>, HdccError> {
        let (_, cell) = self.cell(key)?;
        let (batch, ticket) = self.enqueue(cell, op, Cold::Awaiting)?;
        Ok(SplitTicket {
            cold: self.begin(),
            cell,
            batch,
            ticket,
            voted: false,
        })
    }

    fn next_ts(&self) -> Result<u64, HdccError> {
        let mut current = self.clock.load(Ordering::SeqCst);
        loop {
            let next = current.checked_add(1).ok_or(HdccError::Overflow)?;
            match self.clock.compare_exchange_weak(
                current,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return Ok(next),
                Err(seen) => current = seen,
            }
        }
    }

    fn enqueue<'t>(
        &'t self,
        cell: &'t Cell,
        op: HotOp,
        cold: Cold,
    ) -> Result<(&'t HotKeyBatch, usize), HdccError> {
        let batch = cell
            .batch
            .get_or_init(|| Box::new(HotKeyBatch::new(self.ring)));
        let mut ring = batch.ring.lock();
        let capacity = ring.slots.len();
        let full = HdccError::RingFull {
            key: cell.key,
            capacity,
        };
        let ticket = ring.free.pop().ok_or(full)?;
        let slot = ring.slots.get_mut(ticket).ok_or(HdccError::Overflow)?;
        *slot = Slot::Queued {
            op,
            cold,
            abandoned: false,
        };
        ring.order.push_back(ticket);
        Ok((batch, ticket))
    }

    /// Waits for `ticket`'s result, running a wave whenever none runs and the ring's oldest
    /// piece is decided. Wakes only on a wave ending or a vote.
    fn collect(
        &self,
        cell: &Cell,
        batch: &HotKeyBatch,
        ticket: usize,
    ) -> Result<Batched, HdccError> {
        let mut ring = batch.ring.lock();
        loop {
            let slot = ring.slots.get_mut(ticket).ok_or(HdccError::Overflow)?;
            if matches!(slot, Slot::Done(_)) {
                if let Slot::Done(result) = std::mem::replace(slot, Slot::Free) {
                    ring.free.push(ticket);
                    return result;
                }
            }
            if !ring.draining && ring.runnable() {
                let wave = ring.take_wave();
                ring.draining = true;
                let results = MutexGuard::unlocked(&mut ring, || self.execute_wave(cell, wave));
                for (done, result) in results {
                    ring.settle(done, result);
                }
                ring.draining = false;
                batch.done.notify_all();
                continue;
            }
            batch.done.wait(&mut ring);
        }
    }

    /// Runs one wave on the hot cell, every piece in ticket order under one timestamp drawn once
    /// the hot cell and every applied split's cold cells are held.
    fn execute_wave(&self, cell: &Cell, wave: Vec<(usize, HotOp, Piece)>) -> Vec<WaveResult> {
        let wave_len = wave.len();
        let hot = cell.lock.lock();
        let started = Instant::now();
        let prior = cell.stamp.load(Ordering::SeqCst);
        cell.stamp.store(prior | 1, Ordering::SeqCst);
        let mut value = cell.value.load(Ordering::SeqCst);
        let mut held: Vec<HeldCell<'_>> = Vec::new();
        let mut decided: Vec<(usize, HotOutcome)> = Vec::new();
        let mut applied: Vec<Applied> = Vec::new();
        for (ticket, op, piece) in wave {
            let mark = held.len();
            let writes = match piece {
                Piece::Withdrawn => {
                    decided.push((ticket, HotOutcome::Withdrawn));
                    continue;
                }
                Piece::Solo => Vec::new(),
                Piece::Split { reads, writes } => {
                    if let Err(key) = self.hold_cold(&mut held, &reads, &writes) {
                        decided.push((ticket, HotOutcome::Conflict { key }));
                        continue;
                    }
                    writes
                }
            };
            match op.apply(value) {
                Some(after) => applied.push(Applied {
                    ticket,
                    before: std::mem::replace(&mut value, after),
                    after,
                    writes,
                }),
                None => {
                    held.truncate(mark);
                    decided.push((ticket, HotOutcome::Refused { value }));
                }
            }
        }
        let commit = if applied.is_empty() {
            Ok(None)
        } else {
            self.next_ts()
                .and_then(|commit_ts| Ok(Some((commit_ts, stamp_of(commit_ts)?))))
        };
        let wave_exec_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let batched = |outcome| {
            Ok(Batched {
                outcome,
                wave_len,
                wave_exec_ns,
            })
        };
        let mut results: Vec<WaveResult> = decided
            .into_iter()
            .map(|(ticket, outcome)| (ticket, batched(outcome)))
            .collect();
        match commit {
            Ok(Some((commit_ts, stamp))) => {
                for (position, piece) in applied.into_iter().enumerate() {
                    install(&mut held, &piece.writes, stamp);
                    results.push((
                        piece.ticket,
                        batched(HotOutcome::Applied {
                            before: piece.before,
                            after: piece.after,
                            commit_ts,
                            position,
                        }),
                    ));
                }
                cell.value.store(value, Ordering::SeqCst);
                cell.stamp.store(stamp, Ordering::SeqCst);
            }
            Ok(None) => cell.stamp.store(prior, Ordering::SeqCst),
            Err(err) => {
                results.extend(
                    applied
                        .into_iter()
                        .map(|piece| (piece.ticket, Err(err.clone()))),
                );
                cell.stamp.store(prior, Ordering::SeqCst);
            }
        }
        drop(held);
        drop(hot);
        results
    }

    /// Takes a split's cold cells without waiting (written ones marked as installing) and checks
    /// every read still sees the stamp it read; `Err` names the first key that failed, and
    /// whatever this call took is released.
    fn hold_cold<'t>(
        &'t self,
        held: &mut Vec<HeldCell<'t>>,
        reads: &[Read],
        writes: &[Write],
    ) -> Result<(), u64> {
        let mark = held.len();
        let result = self.take_cold(held, reads, writes);
        if result.is_err() {
            held.truncate(mark);
        }
        result
    }

    fn take_cold<'t>(
        &'t self,
        held: &mut Vec<HeldCell<'t>>,
        reads: &[Read],
        writes: &[Write],
    ) -> Result<(), u64> {
        let marked = writes.iter().map(|write| (write.idx, true));
        let unmarked = reads
            .iter()
            .filter(|read| !writes.iter().any(|write| write.idx == read.idx))
            .map(|read| (read.idx, false));
        for (idx, mark_installing) in marked.chain(unmarked) {
            let cell = self.cells.get(idx).ok_or(u64::MAX)?;
            held.push(HeldCell::try_take(cell, idx, mark_installing).map_err(|_| cell.key)?);
        }
        for read in reads {
            let seen = held
                .iter()
                .rev()
                .find(|entry| entry.idx == read.idx)
                .map(|entry| entry.prior);
            if seen != Some(read.stamp) {
                return Err(self.cells.get(read.idx).map_or(u64::MAX, |cell| cell.key));
            }
        }
        Ok(())
    }
}

struct Applied {
    ticket: usize,
    before: i64,
    after: i64,
    writes: Vec<Write>,
}

/// Installs `writes` under `stamp` on cells already held.
fn install(held: &mut [HeldCell<'_>], writes: &[Write], stamp: u64) {
    for write in writes {
        if let Some(entry) = held
            .iter_mut()
            .find(|entry| entry.idx == write.idx && entry.marked)
        {
            entry.cell.value.store(write.value, Ordering::SeqCst);
            entry.cell.stamp.store(stamp, Ordering::SeqCst);
            entry.installed = true;
        }
    }
}

/// A cell lock held during a commit or a wave. Dropped uninstalled, it restores the stamp it
/// found, then unlocks.
#[derive(Debug)]
struct HeldCell<'t> {
    cell: &'t Cell,
    idx: usize,
    prior: u64,
    marked: bool,
    installed: bool,
    _guard: MutexGuard<'t, ()>,
}

impl<'t> HeldCell<'t> {
    fn try_take(cell: &'t Cell, idx: usize, marked: bool) -> Result<Self, HdccError> {
        let guard = cell
            .lock
            .try_lock()
            .ok_or(HdccError::Conflict { key: cell.key })?;
        let prior = cell.stamp.load(Ordering::SeqCst);
        if marked {
            cell.stamp.store(prior | 1, Ordering::SeqCst);
        }
        Ok(Self {
            cell,
            idx,
            prior,
            marked,
            installed: false,
            _guard: guard,
        })
    }
}

impl Drop for HeldCell<'_> {
    fn drop(&mut self) {
        if self.marked && !self.installed {
            self.cell.stamp.store(self.prior, Ordering::SeqCst);
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Read {
    idx: usize,
    stamp: u64,
}

#[derive(Clone, Copy, Debug)]
struct Write {
    idx: usize,
    value: i64,
}

/// A Lane A transaction: reads validated at commit, writes buffered until then.
#[derive(Debug)]
pub struct OptimisticTxn<'t> {
    timeline: &'t Timeline,
    reads: Vec<Read>,
    writes: Vec<Write>,
}

impl<'t> OptimisticTxn<'t> {
    /// The value this transaction sees: its own write, else the committed value. A re-read must
    /// see the stamp the first read saw.
    pub fn read(&mut self, key: u64) -> Result<i64, HdccError> {
        let (idx, cell) = self.timeline.cell(key)?;
        if let Some(write) = self.writes.iter().find(|write| write.idx == idx) {
            return Ok(write.value);
        }
        let (value, stamp) = snapshot(cell)?;
        match self.reads.iter().find(|read| read.idx == idx) {
            Some(read) if read.stamp != stamp => Err(HdccError::Conflict { key }),
            Some(_) => Ok(value),
            None => {
                self.reads.push(Read { idx, stamp });
                Ok(value)
            }
        }
    }

    pub fn write(&mut self, key: u64, value: i64) -> Result<(), HdccError> {
        let (idx, _) = self.timeline.cell(key)?;
        match self.writes.iter_mut().find(|write| write.idx == idx) {
            Some(write) => write.value = value,
            None => self.writes.push(Write { idx, value }),
        }
        Ok(())
    }

    /// Commits and returns the commit timestamp: write locks taken without waiting, then the
    /// timestamp drawn, then the reads validated, so timestamp order is a serial order.
    pub fn commit(self) -> Result<u64, HdccError> {
        let timeline = self.timeline;
        let mut held = Vec::with_capacity(self.writes.len());
        for write in &self.writes {
            let cell = timeline.cells.get(write.idx).ok_or(HdccError::Overflow)?;
            held.push(HeldCell::try_take(cell, write.idx, true)?);
        }
        let commit_ts = timeline.next_ts()?;
        for read in &self.reads {
            let cell = timeline.cells.get(read.idx).ok_or(HdccError::Overflow)?;
            let seen = match held.iter().find(|entry| entry.idx == read.idx) {
                Some(entry) => entry.prior,
                None => cell.stamp.load(Ordering::SeqCst),
            };
            if seen != read.stamp {
                return Err(HdccError::Conflict { key: cell.key });
            }
        }
        install(&mut held, &self.writes, stamp_of(commit_ts)?);
        Ok(commit_ts)
    }
}

/// A Lane B piece: add `delta` to the hot value, refused when the result would leave
/// `[min, max]` or `i64`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HotOp {
    pub delta: i64,
    pub min: Option<i64>,
    pub max: Option<i64>,
}

impl HotOp {
    fn apply(self, value: i64) -> Option<i64> {
        let after = value.checked_add(self.delta)?;
        let above_min = self.min.is_none_or(|min| after >= min);
        let below_max = self.max.is_none_or(|max| after <= max);
        if above_min && below_max {
            Some(after)
        } else {
            None
        }
    }
}

/// What a wave decided for one piece. Only `Applied` committed anything.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HotOutcome {
    /// Both halves committed at `commit_ts`, `position`-th among the wave's committed pieces.
    Applied {
        before: i64,
        after: i64,
        commit_ts: u64,
        position: usize,
    },
    /// The hot piece would leave its bounds from `value`; neither half committed.
    Refused { value: i64 },
    /// The cold half withdrew; neither half committed.
    Withdrawn,
    /// A cold key changed after it was read, or was held; neither half committed.
    Conflict { key: u64 },
}

/// A piece's outcome and the wave it ran in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Batched {
    pub outcome: HotOutcome,
    pub wave_len: usize,
    pub wave_exec_ns: u64,
}

type WaveResult = (usize, Result<Batched, HdccError>);

#[derive(Debug)]
enum Cold {
    Solo,
    Awaiting,
    Ready {
        reads: Vec<Read>,
        writes: Vec<Write>,
    },
    Withdrawn,
}

/// A decided piece, as a wave takes it.
#[derive(Debug)]
enum Piece {
    Solo,
    Split {
        reads: Vec<Read>,
        writes: Vec<Write>,
    },
    Withdrawn,
}

#[derive(Debug)]
enum Slot {
    Free,
    Queued {
        op: HotOp,
        cold: Cold,
        abandoned: bool,
    },
    Running {
        abandoned: bool,
    },
    Done(Result<Batched, HdccError>),
}

/// A hot key's ring: `slots` fixed at the number of submitters, `free` the unused ones, `order`
/// the queued ones in arrival order. Both lists hold at most `slots.len()` indexes, allocated once.
#[derive(Debug)]
struct Ring {
    slots: Box<[Slot]>,
    free: Vec<usize>,
    order: VecDeque<usize>,
    draining: bool,
}

impl Ring {
    /// The oldest queued piece is decided: solo, voted, or withdrawn.
    fn runnable(&self) -> bool {
        self.order.front().is_some_and(|&ticket| {
            matches!(
                self.slots.get(ticket),
                Some(Slot::Queued { cold, .. }) if !matches!(cold, Cold::Awaiting)
            )
        })
    }

    /// Takes every decided piece from the oldest up to the first undecided one.
    fn take_wave(&mut self) -> Vec<(usize, HotOp, Piece)> {
        let mut wave = Vec::new();
        while let Some(&ticket) = self.order.front() {
            let Some(Slot::Queued {
                op,
                cold,
                abandoned,
            }) = self.slots.get_mut(ticket)
            else {
                break;
            };
            let piece = match cold {
                Cold::Awaiting => break,
                Cold::Solo => Piece::Solo,
                Cold::Withdrawn => Piece::Withdrawn,
                Cold::Ready { reads, writes } => Piece::Split {
                    reads: std::mem::take(reads),
                    writes: std::mem::take(writes),
                },
            };
            let op = *op;
            let abandoned = *abandoned;
            if let Some(slot) = self.slots.get_mut(ticket) {
                *slot = Slot::Running { abandoned };
            }
            self.order.pop_front();
            wave.push((ticket, op, piece));
        }
        wave
    }

    /// Stores a decided piece's result, or frees its slot if its ticket was dropped.
    fn settle(&mut self, ticket: usize, result: Result<Batched, HdccError>) {
        if let Some(slot) = self.slots.get_mut(ticket) {
            if matches!(slot, Slot::Running { abandoned: true }) {
                *slot = Slot::Free;
                self.free.push(ticket);
            } else {
                *slot = Slot::Done(result);
            }
        }
    }
}

/// One hot key's Lane B state: its ring and the bell rung when a wave ends or a split votes.
#[derive(Debug)]
struct HotKeyBatch {
    ring: Mutex<Ring>,
    done: Condvar,
}

impl HotKeyBatch {
    fn new(capacity: NonZeroUsize) -> Self {
        Self {
            ring: Mutex::new(Ring {
                slots: (0..capacity.get()).map(|_| Slot::Free).collect(),
                free: (0..capacity.get()).rev().collect(),
                order: VecDeque::with_capacity(capacity.get()),
                draining: false,
            }),
            done: Condvar::new(),
        }
    }

    /// Records a split's vote and wakes the waiters, one of which may now run the wave.
    fn vote(&self, ticket: usize, piece: Cold) {
        let mut ring = self.ring.lock();
        if let Some(Slot::Queued { cold, .. }) = ring.slots.get_mut(ticket) {
            *cold = piece;
        }
        self.done.notify_all();
    }

    /// A ticket dropped without collecting: a piece no wave has taken is withdrawn, a running
    /// one completes unseen; either way its slot frees once decided.
    fn abandon(&self, ticket: usize) {
        let mut ring = self.ring.lock();
        if let Some(slot) = ring.slots.get_mut(ticket) {
            match slot {
                Slot::Done(_) => {
                    *slot = Slot::Free;
                    ring.free.push(ticket);
                }
                Slot::Queued {
                    cold, abandoned, ..
                } => {
                    *cold = Cold::Withdrawn;
                    *abandoned = true;
                }
                Slot::Running { abandoned } => *abandoned = true,
                Slot::Free => {}
            }
        }
        self.done.notify_all();
    }
}

/// A queued one-shot piece. Dropped uncollected, it is withdrawn unless a wave already took it.
#[derive(Debug)]
pub struct Ticket<'t> {
    timeline: &'t Timeline,
    cell: &'t Cell,
    batch: &'t HotKeyBatch,
    ticket: usize,
    collected: bool,
}

impl Ticket<'_> {
    pub fn wait(mut self) -> Result<Batched, HdccError> {
        self.collected = true;
        self.timeline.collect(self.cell, self.batch, self.ticket)
    }
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        if !self.collected {
            self.batch.abandon(self.ticket);
        }
    }
}

/// A split transaction: its hot piece is queued; its cold piece runs on [`Self::cold`] here,
/// then [`Self::commit`] or [`Self::withdraw`] votes. Dropped unvoted, it withdraws.
#[derive(Debug)]
pub struct SplitTicket<'t> {
    cold: OptimisticTxn<'t>,
    cell: &'t Cell,
    batch: &'t HotKeyBatch,
    ticket: usize,
    voted: bool,
}

impl<'t> SplitTicket<'t> {
    pub fn cold(&mut self) -> &mut OptimisticTxn<'t> {
        &mut self.cold
    }

    /// Votes to commit: the wave commits the hot piece and the cold writes under one timestamp,
    /// or neither.
    pub fn commit(mut self) -> Result<Batched, HdccError> {
        let piece = Cold::Ready {
            reads: std::mem::take(&mut self.cold.reads),
            writes: std::mem::take(&mut self.cold.writes),
        };
        self.vote_and_collect(piece)
    }

    /// Votes to abort (a cold constraint failed): the hot piece never applies.
    pub fn withdraw(mut self) -> Result<Batched, HdccError> {
        self.vote_and_collect(Cold::Withdrawn)
    }

    fn vote_and_collect(&mut self, piece: Cold) -> Result<Batched, HdccError> {
        self.batch.vote(self.ticket, piece);
        self.voted = true;
        self.cold
            .timeline
            .collect(self.cell, self.batch, self.ticket)
    }
}

impl Drop for SplitTicket<'_> {
    fn drop(&mut self) {
        if !self.voted {
            self.batch.abandon(self.ticket);
        }
    }
}
