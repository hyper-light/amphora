//! `docs/CONCURRENCY_DESIGN_PT2.md` Phase 7 Items 7.2 and 7.3: Oze's MVSG commits long updaters
//! beside a storm of short writers with a serial replay as oracle (S7.2.1), refuses true cycles
//! (S7.2.2) and refuses past its degree bound in fixed memory (S7.2.3); the online cost selector,
//! observing only the action it chose, follows a 4-phase regime shift and a hotspot cooling back
//! inside each mode's legal actions (S7.3.1); DelayPart dispatches the conflict-free subset at
//! once and defers no transaction twice (S7.3.2).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss
)]

use amphora_engine::storage::versioned::adaptive_cc::{
    ActionMask, Arrival, BatchTxn, CcAction, CostSample, DelayPart, PolicyCostTelemetry, WavePlan,
};
use amphora_engine::storage::versioned::hdcc_caracal::TxShape;
use amphora_engine::storage::versioned::oze_mvsg::{
    ConflictHorizon, LongUpdaters, MvsgConfig, MvsgGraph, MvsgHandle, MvsgRefusal, SerialOrder,
};
use amphora_engine::storage::versioned::txn_policy::{ContentionMode, TxnPolicy};
use amphora_engine::LimboError;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

/// A hang guard, not a speed claim: a broken wake fails the test instead of hanging it.
const HANG_GUARD: Duration = Duration::from_secs(120);

fn serialization_failure(refusal: MvsgRefusal) -> bool {
    matches!(LimboError::from(refusal), LimboError::SerializationFailure)
}

// ---------------------------------------------------------------- S7.2.1

const SHORT_KEYS: usize = 10_000;
const LONG_WRITES: usize = 500;
const SHORT_WRITERS: usize = 32;
const LONG_THREADS: usize = 2;
const LONGS_PER_THREAD: usize = 10;
const SCAN_CHUNK: usize = 100;
const INITIAL: i64 = 1_000;

#[derive(Clone, Copy)]
struct Version {
    order: SerialOrder,
    value: i64,
}

struct Key {
    versions: Vec<Version>,
    /// The latest serial position of a committed transaction that read this key.
    read_order: SerialOrder,
}

impl Key {
    fn latest(&self) -> Version {
        *self.versions.last().unwrap()
    }

    /// The version a snapshot taken before serial position `bound` reads.
    fn as_of(&self, bound: SerialOrder) -> Version {
        *self
            .versions
            .iter()
            .rev()
            .find(|v| v.order < bound)
            .unwrap()
    }

    /// The first version installed after the one at `order`.
    fn after(&self, order: SerialOrder) -> Option<Version> {
        self.versions.iter().copied().find(|v| v.order > order)
    }
}

struct Committed {
    order: SerialOrder,
    reads: Vec<(usize, i64)>,
    writes: Vec<(usize, i64)>,
}

struct Store {
    keys: Vec<Key>,
    clock: u64,
    history: Vec<Committed>,
}

struct Shared {
    store: Mutex<Store>,
    committed: Condvar,
}

/// Long updater outcomes, counted by the test.
#[derive(Default)]
struct LongTally {
    committed: AtomicUsize,
    refused: AtomicUsize,
    /// Committed long updaters that OCC or precision locking would have refused: a short
    /// transaction overwrote something they had read.
    overwritten: AtomicUsize,
    promoted: AtomicUsize,
}

fn short_writer(
    shared: &Shared,
    gate: &LongUpdaters,
    done: &AtomicBool,
    seed: u64,
    beside: &AtomicUsize,
) {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    while !done.load(Ordering::Acquire) {
        let a = rng.random_range(0..SHORT_KEYS);
        let mut b = rng.random_range(0..SHORT_KEYS);
        if b == a {
            b = (a + 1) % SHORT_KEYS;
        }
        let amount = rng.random_range(1..=5);
        let read = |k: usize| shared.store.lock().unwrap().keys[k].latest();
        let (va, vb) = (read(a), read(b));
        let mut store = shared.store.lock().unwrap();
        if store.keys[a].latest().order != va.order || store.keys[b].latest().order != vb.order {
            continue;
        }
        if gate.active() > 0 {
            beside.fetch_add(1, Ordering::Relaxed);
        }
        store.clock += 1;
        let order = SerialOrder::at_commit(store.clock);
        let writes = vec![(a, va.value - amount), (b, vb.value + amount)];
        for &(k, value) in &writes {
            store.keys[k].versions.push(Version { order, value });
            store.keys[k].read_order = store.keys[k].read_order.max(order);
        }
        store.history.push(Committed {
            order,
            reads: vec![(a, va.value), (b, vb.value)],
            writes,
        });
        drop(store);
        shared.committed.notify_all();
    }
}

fn long_updater(
    shared: &Shared,
    graph: &Mutex<MvsgGraph<'_>>,
    horizon: ConflictHorizon,
    region: usize,
    tally: &LongTally,
) {
    let start = shared.store.lock().unwrap().clock;
    let snapshot = SerialOrder::at_commit(start + 1);
    let mut node: Option<MvsgHandle> = None;
    let mut reads: Vec<(usize, SerialOrder, i64)> = Vec::with_capacity(SHORT_KEYS + LONG_WRITES);
    for chunk in (0..SHORT_KEYS).collect::<Vec<_>>().chunks(SCAN_CHUNK) {
        let now = {
            let store = shared.store.lock().unwrap();
            for &k in chunk {
                let v = store.keys[k].as_of(snapshot);
                reads.push((k, v.order, v.value));
            }
            store.clock
        };
        if node.is_none() && horizon.crossed(start, now) {
            let mut graph = graph.lock().unwrap();
            let promoted = graph.promote().unwrap();
            // Strict serializability: every commit up to the updater's start precedes it in real
            // time, so it precedes it in the serial order too.
            graph
                .follows(promoted, SerialOrder::at_commit(start))
                .unwrap();
            node = Some(promoted);
            tally.promoted.fetch_add(1, Ordering::Relaxed);
        }
        if chunk[0] == SHORT_KEYS / 2 {
            // Wait (on commits, not time) for more than a round of writers past the start, so
            // the scan has crossed the horizon and shorts have overwritten keys it already read.
            let target = start + 2 * (SHORT_WRITERS + LONG_THREADS) as u64;
            let store = shared.store.lock().unwrap();
            let (store, timeout) = shared
                .committed
                .wait_timeout_while(store, HANG_GUARD, |s| s.clock < target)
                .unwrap();
            assert!(!timeout.timed_out(), "short writers stopped committing");
            drop(store);
        }
    }
    let node = node.expect("a scan past the horizon promotes its updater");
    let base = SHORT_KEYS + region * LONG_WRITES;
    let mut store = shared.store.lock().unwrap();
    for k in base..base + LONG_WRITES {
        let v = store.keys[k].latest();
        reads.push((k, v.order, v.value));
    }
    let writes: Vec<(usize, i64)> = (0..LONG_WRITES)
        .map(|i| {
            let k = base + i;
            let seen = reads[SHORT_KEYS + i].2;
            (k, if i % 2 == 0 { seen - 1 } else { seen + 1 })
        })
        .collect();
    let mut graph = graph.lock().unwrap();
    let mut placeable = true;
    let mut overwritten = false;
    for &(k, order, _) in &reads {
        placeable &= graph.follows(node, order).is_ok();
        if let Some(next) = store.keys[k].after(order) {
            overwritten = true;
            placeable &= graph.precedes(node, next.order).is_ok();
        }
    }
    for &(k, _) in &writes {
        let latest = store.keys[k].latest().order;
        let read_by = store.keys[k].read_order;
        placeable &= graph.follows(node, latest).is_ok();
        placeable &= graph.follows(node, read_by).is_ok();
    }
    let ceiling = SerialOrder::at_commit(store.clock + 1);
    match graph.commit(node, ceiling) {
        Ok(order) => {
            assert!(placeable, "a node whose interval emptied must not commit");
            assert!(
                order > SerialOrder::at_commit(start),
                "a long updater follows every commit before its start"
            );
            for &(k, value) in &writes {
                store.keys[k].versions.push(Version { order, value });
            }
            for &(k, _, _) in &reads {
                store.keys[k].read_order = store.keys[k].read_order.max(order);
            }
            store.history.push(Committed {
                order,
                reads: reads.iter().map(|&(k, _, v)| (k, v)).collect(),
                writes,
            });
            tally.committed.fetch_add(1, Ordering::Relaxed);
            if overwritten {
                tally.overwritten.fetch_add(1, Ordering::Relaxed);
            }
        }
        Err(refusal) => {
            assert!(serialization_failure(refusal));
            graph.abort(node).unwrap();
            tally.refused.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// S7.2.1: long updaters scanning 10,000 keys and updating 500 keys of their own, beside 32 short
/// writers moving balances among the scanned keys, commit on their first try at least 95% of the
/// time, though every one of them had a read overwritten (OCC's refusal); a serial replay in the
/// graph's order sees every read each transaction saw and ends in the store's state, and both
/// regions' balances are conserved.
#[test]
fn s7_2_1_acyclic_long_updaters_commit_beside_an_oltp_storm() {
    let keys: Vec<Key> = (0..SHORT_KEYS + LONG_THREADS * LONGS_PER_THREAD * LONG_WRITES)
        .map(|_| Key {
            versions: vec![Version {
                order: SerialOrder::ORIGIN,
                value: INITIAL,
            }],
            read_order: SerialOrder::ORIGIN,
        })
        .collect();
    let total_keys = keys.len();
    let shared = Shared {
        store: Mutex::new(Store {
            keys,
            clock: 0,
            history: Vec::new(),
        }),
        committed: Condvar::new(),
    };
    let gate = LongUpdaters::new();
    let graph =
        Mutex::new(MvsgGraph::new(MvsgConfig::for_budget(1 << 20).unwrap(), &gate).unwrap());
    let horizon =
        ConflictHorizon::new(NonZeroUsize::new(SHORT_WRITERS + LONG_THREADS).unwrap()).unwrap();
    let done = AtomicBool::new(false);
    let tally = LongTally::default();
    let beside = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for seed in 0..SHORT_WRITERS as u64 {
            let (shared, gate, done, beside) = (&shared, &gate, &done, &beside);
            scope.spawn(move || short_writer(shared, gate, done, seed, beside));
        }
        let longs: Vec<_> = (0..LONG_THREADS)
            .map(|thread| {
                let (shared, graph, tally) = (&shared, &graph, &tally);
                scope.spawn(move || {
                    for n in 0..LONGS_PER_THREAD {
                        let region = thread * LONGS_PER_THREAD + n;
                        long_updater(shared, graph, horizon, region, tally);
                    }
                })
            })
            .collect();
        for long in longs {
            long.join().unwrap();
        }
        done.store(true, Ordering::Release);
    });

    let attempts = LONG_THREADS * LONGS_PER_THREAD;
    let committed = tally.committed.load(Ordering::Relaxed);
    assert_eq!(committed + tally.refused.load(Ordering::Relaxed), attempts);
    assert!(
        committed * 100 >= attempts * 95,
        "first-try commits {committed}/{attempts}"
    );
    assert_eq!(tally.promoted.load(Ordering::Relaxed), attempts);
    assert_eq!(
        tally.overwritten.load(Ordering::Relaxed),
        committed,
        "every committed long updater had a read overwritten, so OCC would have refused it"
    );
    assert!(
        beside.load(Ordering::Relaxed) > 0,
        "short commits ran beside open long updaters"
    );
    assert_eq!(gate.active(), 0);

    let store = shared.store.into_inner().unwrap();
    let mut history = store.history;
    history.sort_by_key(|c| c.order);
    let mut state = vec![INITIAL; total_keys];
    let mut anomalies = 0usize;
    for txn in &history {
        for &(k, seen) in &txn.reads {
            if state[k] != seen {
                anomalies += 1;
            }
        }
        for &(k, value) in &txn.writes {
            state[k] = value;
        }
    }
    assert_eq!(
        anomalies, 0,
        "reads that no serial replay in the graph's order gives"
    );
    for (k, key) in store.keys.iter().enumerate() {
        assert_eq!(
            state[k],
            key.latest().value,
            "key {k} ends where the replay ends"
        );
    }
    let short_sum: i64 = state[..SHORT_KEYS].iter().sum();
    let long_sum: i64 = state[SHORT_KEYS..].iter().sum();
    assert_eq!(short_sum, INITIAL * SHORT_KEYS as i64);
    assert_eq!(long_sum, INITIAL * (total_keys - SHORT_KEYS) as i64);
}

/// S7.2.1's promotion trigger: a writer that has seen one commit per concurrent writer since its
/// snapshot is still short; one commit more and it is a long updater; a clock behind its snapshot
/// is an age of zero.
#[test]
fn s7_2_1_horizon_is_one_round_of_every_writer() {
    let horizon = ConflictHorizon::new(NonZeroUsize::new(32).unwrap()).unwrap();
    assert!(!horizon.crossed(100, 100));
    assert!(!horizon.crossed(100, 132));
    assert!(horizon.crossed(100, 133));
    assert!(!horizon.crossed(100, 7));
    let gate = LongUpdaters::new();
    assert_eq!(gate.active(), 0);
    let mut graph = graph_of(&gate, 64 * 1024);
    let long = graph.promote().unwrap();
    assert_eq!(gate.active(), 1);
    graph.abort(long).unwrap();
    assert_eq!(gate.active(), 0);
}

// ---------------------------------------------------------------- S7.2.2

fn graph_of(gate: &LongUpdaters, budget: usize) -> MvsgGraph<'_> {
    MvsgGraph::new(MvsgConfig::for_budget(budget).unwrap(), gate).unwrap()
}

/// S7.2.2: `T_long -> T_short -> T_long`, `T_long -> T1 -> T2 -> T_long` among open transactions,
/// the same 3-hop cycle through two committed short transactions, and a ring through every node
/// of the pool are each refused with `SerializationFailure`; the acyclic controls commit.
#[test]
fn s7_2_2_true_cycles_are_refused() {
    let gate = LongUpdaters::new();
    let mut graph = graph_of(&gate, 64 * 1024);

    let long = graph.promote().unwrap();
    let short = graph.promote().unwrap();
    graph.add_edge(long, short).unwrap();
    graph.add_edge(short, long).unwrap();
    let refusal = graph.commit(long, SerialOrder::END).unwrap_err();
    assert_eq!(refusal, MvsgRefusal::Cycle);
    assert!(serialization_failure(refusal));
    graph.abort(long).unwrap();
    graph.abort(short).unwrap();

    let long = graph.promote().unwrap();
    let t1 = graph.promote().unwrap();
    let t2 = graph.promote().unwrap();
    graph.add_edge(long, t1).unwrap();
    graph.add_edge(t1, t2).unwrap();
    graph.add_edge(t2, long).unwrap();
    let refusal = graph.commit(long, SerialOrder::END).unwrap_err();
    assert_eq!(refusal, MvsgRefusal::Cycle);
    assert!(serialization_failure(refusal));
    for node in [long, t1, t2] {
        graph.abort(node).unwrap();
    }

    // T1 committed at 5 overwrote what T_long read; T2 committed at 7 read T1's write and wrote
    // what T_long reads: T_long -> T1 -> T2 -> T_long through the commit order.
    let long = graph.promote().unwrap();
    graph.precedes(long, SerialOrder::at_commit(5)).unwrap();
    let narrowed = graph.follows(long, SerialOrder::at_commit(7)).unwrap_err();
    assert!(matches!(narrowed, MvsgRefusal::NoPlacement { .. }));
    let refusal = graph.commit(long, SerialOrder::END).unwrap_err();
    assert!(matches!(refusal, MvsgRefusal::NoPlacement { .. }));
    assert!(serialization_failure(refusal));
    graph.abort(long).unwrap();

    // Acyclic control: T_long -> T_short commits, and T_short must now follow T_long's position.
    let long = graph.promote().unwrap();
    let short = graph.promote().unwrap();
    graph.follows(long, SerialOrder::at_commit(3)).unwrap();
    graph.add_edge(long, short).unwrap();
    let ceiling = SerialOrder::at_commit(10);
    let placed = graph.commit(long, ceiling).unwrap();
    assert!(placed > SerialOrder::at_commit(3) && placed < ceiling);
    let (min, max) = graph.interval(short).unwrap();
    assert_eq!((min, max), (placed, SerialOrder::END));
    assert!(graph.commit(short, SerialOrder::at_commit(11)).unwrap() > placed);

    // A ring through every node of the pool: the walk is as deep as the pool and never recurses.
    let ring: Vec<_> = (0..graph.node_capacity())
        .map(|_| graph.promote().unwrap())
        .collect();
    assert!(matches!(graph.promote(), Err(MvsgRefusal::PoolFull { .. })));
    for pair in ring.windows(2) {
        graph.add_edge(pair[0], pair[1]).unwrap();
    }
    let chain_end = *ring.last().unwrap();
    assert!(
        graph.commit(chain_end, SerialOrder::END).is_ok(),
        "an open chain is acyclic"
    );
    graph.add_edge(ring[ring.len() - 2], ring[0]).unwrap();
    assert_eq!(
        graph.commit(ring[0], SerialOrder::END),
        Err(MvsgRefusal::Cycle)
    );
    for &node in &ring[..ring.len() - 1] {
        graph.abort(node).unwrap();
    }
    assert_eq!(gate.active(), 0);
    assert_eq!(graph.abort(long), Err(MvsgRefusal::Stale));
}

/// S7.2.2's acyclic controls along open chains whose far end a committed transaction bounds: the
/// committing node takes a position its open neighbours can still be ordered around, so every
/// member commits whichever commits first. `C(999) -> A -> B` with B first, `A -> B -> C(10)`
/// with A first, and the 3-hop `X(999) -> A -> B -> C` with C first and `A -> B -> C -> X(10)`
/// with A first; each order checked against the chain's own constraints. A chain no serial order
/// fits still commits the node whose neighbours leave it no room, within its own interval.
#[test]
fn s7_2_2_open_chains_commit_in_any_order_within_committed_bounds() {
    let gate = LongUpdaters::new();
    let mut graph = graph_of(&gate, 64 * 1024);
    let ceiling = SerialOrder::at_commit(1_000);
    let late = SerialOrder::at_commit(999);
    let early = SerialOrder::at_commit(10);

    let (a, b) = (graph.promote().unwrap(), graph.promote().unwrap());
    graph.follows(a, late).unwrap();
    graph.add_edge(a, b).unwrap();
    let pb = graph.commit(b, ceiling).unwrap();
    let pa = graph.commit(a, ceiling).unwrap();
    assert!(late < pa && pa < pb && pb < ceiling, "C(999) -> A -> B");

    let (a, b) = (graph.promote().unwrap(), graph.promote().unwrap());
    graph.precedes(b, early).unwrap();
    graph.add_edge(a, b).unwrap();
    let pa = graph.commit(a, ceiling).unwrap();
    let pb = graph.commit(b, ceiling).unwrap();
    assert!(pa < pb && pb < early, "A -> B -> C(10)");

    let chain: Vec<_> = (0..3).map(|_| graph.promote().unwrap()).collect();
    graph.follows(chain[0], late).unwrap();
    graph.add_edge(chain[0], chain[1]).unwrap();
    graph.add_edge(chain[1], chain[2]).unwrap();
    let pc = graph.commit(chain[2], ceiling).unwrap();
    let pb = graph.commit(chain[1], ceiling).unwrap();
    let pa = graph.commit(chain[0], ceiling).unwrap();
    assert!(
        late < pa && pa < pb && pb < pc && pc < ceiling,
        "X(999) -> A -> B -> C"
    );

    let chain: Vec<_> = (0..3).map(|_| graph.promote().unwrap()).collect();
    graph.precedes(chain[2], early).unwrap();
    graph.add_edge(chain[0], chain[1]).unwrap();
    graph.add_edge(chain[1], chain[2]).unwrap();
    let pa = graph.commit(chain[0], ceiling).unwrap();
    let pb = graph.commit(chain[1], ceiling).unwrap();
    let pc = graph.commit(chain[2], ceiling).unwrap();
    assert!(pa < pb && pb < pc && pc < early, "A -> B -> C -> X(10)");

    // X(999) -> A -> N -> B -> Y(10) has no serial order. N's neighbours leave it no room, so it
    // commits inside its own interval, as it would with no neighbours; A and B cannot both commit.
    let chain: Vec<_> = (0..3).map(|_| graph.promote().unwrap()).collect();
    graph.follows(chain[0], late).unwrap();
    graph.precedes(chain[2], early).unwrap();
    graph.add_edge(chain[0], chain[1]).unwrap();
    graph.add_edge(chain[1], chain[2]).unwrap();
    let pn = graph.commit(chain[1], ceiling).unwrap();
    assert!(SerialOrder::ORIGIN < pn && pn < ceiling);
    let outcomes = [chain[0], chain[2]].map(|node| (node, graph.commit(node, ceiling)));
    assert!(
        outcomes
            .iter()
            .any(|(_, outcome)| matches!(outcome, Err(MvsgRefusal::NoPlacement { .. }))),
        "an unorderable chain is refused"
    );
    for (node, outcome) in outcomes {
        if outcome.is_err() {
            graph.abort(node).unwrap();
        }
    }
    assert_eq!(gate.active(), 0);
}

/// S7.2.1: a long updater never takes a short commit's own position. L1 commits between commits
/// 1 and 3 beside short T_2 (commit 2), which it never touched; L2 had a read overwritten by T_2
/// (L2 -> T_2) and then overwrites what L1 read (L1 -> L2). L1 -> L2 -> T_2 is a serial order, and
/// L2 commits in it: no spurious `NoPlacement`. Across spans of 2 to 64 commits, no placement
/// lands on a commit's position.
#[test]
fn s7_2_1_long_updaters_never_share_a_short_commits_position() {
    let gate = LongUpdaters::new();
    let mut graph = graph_of(&gate, 64 * 1024);
    let t2 = SerialOrder::at_commit(2);
    let ceiling = SerialOrder::at_commit(3);
    let (l1, l2) = (graph.promote().unwrap(), graph.promote().unwrap());
    graph.follows(l1, SerialOrder::at_commit(1)).unwrap();
    graph.precedes(l2, t2).unwrap();
    let p1 = graph.commit(l1, ceiling).unwrap();
    assert_ne!(p1, t2, "L1 is ordered against T_2, not tied with it");
    graph.follows(l2, p1).unwrap();
    let p2 = graph.commit(l2, ceiling).unwrap();
    assert!(SerialOrder::at_commit(1) < p1 && p1 < p2 && p2 < t2);

    for span in 2..=64u64 {
        let node = graph.promote().unwrap();
        graph.follows(node, SerialOrder::at_commit(span)).unwrap();
        let placed = graph
            .commit(node, SerialOrder::at_commit(2 * span))
            .unwrap();
        assert_ne!(
            placed,
            SerialOrder::at_commit(placed.commit_ts()),
            "span {span}: placed on commit {}",
            placed.commit_ts()
        );
        assert!(placed > SerialOrder::at_commit(span) && placed < SerialOrder::at_commit(2 * span));
    }
    assert_eq!(gate.active(), 0);
}

/// A graph dropped with nodes still open hands their count back to the gate it shares, so short
/// transactions stop paying for long updaters no graph holds; another graph's count stays.
#[test]
fn s7_2_1_dropping_a_graph_releases_its_open_long_updaters() {
    let gate = LongUpdaters::new();
    let mut graph = graph_of(&gate, 64 * 1024);
    let mut other = graph_of(&gate, 64 * 1024);
    let aborted = graph.promote().unwrap();
    graph.promote().unwrap();
    graph.abort(aborted).unwrap();
    graph.promote().unwrap();
    other.promote().unwrap();
    assert_eq!(gate.active(), 3);
    drop(graph);
    assert_eq!(gate.active(), 1);
    drop(other);
    assert_eq!(gate.active(), 0);
}

// ---------------------------------------------------------------- S7.2.3

/// S7.2.3: one long updater takes edges up to its derived capacity, which fits one cache line per
/// direction; the next distinct neighbour, in either direction, is refused with `40001` and
/// nothing recorded; the graph's bytes never move; the updater then falls back by aborting and
/// leaves its neighbours' lists free.
#[test]
fn s7_2_3_degree_bound_refuses_in_fixed_memory() {
    let gate = LongUpdaters::new();
    let mut graph = graph_of(&gate, 256 * 1024);
    let capacity = graph.edge_capacity();
    let line = std::mem::align_of::<crossbeam_utils::CachePadded<u8>>();
    assert!(capacity >= 1);
    assert!(capacity * std::mem::size_of::<(u32, u32)>() <= line);
    assert!(graph.node_capacity() > 2 * capacity + 2);
    let bytes = graph.bytes();

    let long = graph.promote().unwrap();
    let outs: Vec<_> = (0..=capacity).map(|_| graph.promote().unwrap()).collect();
    let ins: Vec<_> = (0..=capacity).map(|_| graph.promote().unwrap()).collect();
    for &other in &outs[..capacity] {
        graph.add_edge(long, other).unwrap();
        graph.add_edge(long, other).unwrap();
    }
    for &other in &ins[..capacity] {
        graph.add_edge(other, long).unwrap();
    }
    let over = graph.add_edge(long, outs[capacity]).unwrap_err();
    assert_eq!(over, MvsgRefusal::DegreeBound { capacity });
    assert!(serialization_failure(over));
    let under = graph.add_edge(ins[capacity], long).unwrap_err();
    assert_eq!(under, MvsgRefusal::DegreeBound { capacity });
    assert_eq!(graph.bytes(), bytes);

    graph.abort(long).unwrap();
    let fresh = graph.promote().unwrap();
    for &other in &outs[..capacity] {
        graph.add_edge(fresh, other).unwrap();
    }
    for &other in &outs[..capacity] {
        let (min, max) = graph.interval(other).unwrap();
        assert_eq!((min, max), (SerialOrder::ORIGIN, SerialOrder::END));
    }
    assert_eq!(graph.bytes(), bytes);
    assert_eq!(gate.active(), 2 * (capacity + 1) + 1);
}

// ---------------------------------------------------------------- S7.3.1

const SUBMITTERS: usize = 32;
const PHASE_STEPS: usize = 2_000;

/// Mean effective ns per committed transaction for each action, in `CcAction::ALL` order:
/// uniform read-heavy, uniform write-heavy, Zipf hotspot, mixed TPC-C.
const PHASES: [[u64; 5]; 4] = [
    [1_000, 1_150, 1_300, 2_600, 1_900],
    [4_800, 2_300, 1_700, 2_900, 1_950],
    [21_000, 9_500, 6_400, 2_200, 3_100],
    [7_500, 5_200, 4_500, 3_600, 1_400],
];

fn index(action: CcAction) -> usize {
    CcAction::ALL.iter().position(|a| *a == action).unwrap()
}

/// Each dialect mode's own action, written out by hand from `txn_policy`'s mode table.
fn own_action(policy: &str) -> CcAction {
    use CcAction::*;
    match policy {
        "pg_read_committed" | "pg_repeatable_read" | "pg_serializable" | "sqlite_immediate"
        | "sqlite_exclusive" => RowWait,
        "sqlite_deferred" | "sqlite_concurrent" | "records" | "read_only" => OptimisticAbort,
        other => panic!("no policy {other}"),
    }
}

/// The legal actions, written out by hand from the dialects' rules rather than computed. An
/// interactive transaction keeps its mode's own action: its client sees every refusal and every
/// wait.
fn expected_legal(policy: &str, shape: TxShape) -> Vec<CcAction> {
    use CcAction::*;
    if policy == "read_only" || matches!(shape, TxShape::Interactive) {
        return vec![own_action(policy)];
    }
    let lane = matches!(
        shape,
        TxShape::OneShotKnownKeys {
            multi_region: false
        } | TxShape::CommutativeEscrow
    );
    let escrow = matches!(shape, TxShape::CommutativeEscrow);
    let mut legal = match policy {
        "pg_read_committed" => vec![RowWait],
        "pg_repeatable_read" | "pg_serializable" => vec![OptimisticAbort, RowWait],
        "sqlite_deferred" | "sqlite_immediate" | "sqlite_exclusive" | "sqlite_concurrent"
        | "records" => vec![OptimisticAbort, RowWait, BambooEarlyRetire],
        other => panic!("no policy {other}"),
    };
    if lane {
        legal.push(DeterministicLane);
    }
    if escrow {
        legal.push(Escrow);
    }
    legal
}

fn policies() -> [(&'static str, TxnPolicy); 9] {
    [
        ("pg_read_committed", TxnPolicy::pg_read_committed()),
        ("pg_repeatable_read", TxnPolicy::pg_repeatable_read()),
        ("pg_serializable", TxnPolicy::pg_serializable()),
        ("sqlite_deferred", TxnPolicy::sqlite_deferred()),
        ("sqlite_immediate", TxnPolicy::sqlite_immediate()),
        ("sqlite_exclusive", TxnPolicy::sqlite_exclusive()),
        ("sqlite_concurrent", TxnPolicy::sqlite_concurrent()),
        ("records", TxnPolicy::records_serializable()),
        ("read_only", TxnPolicy::read_only_snapshot()),
    ]
}

/// What the selector did over one phase of [`drive`].
struct PhaseRun {
    best: CcAction,
    spent: u64,
    oracle: u64,
    /// How often each action was chosen in the phase's last quarter, by `CcAction::ALL` index.
    settled: [usize; 5],
}

impl PhaseRun {
    fn most_chosen(&self) -> CcAction {
        CcAction::ALL[(0..5).max_by_key(|&i| self.settled[i]).unwrap()]
    }
}

/// Drives `telemetry` through `phases` with online bandit feedback: at each step it chooses, the
/// chosen action runs, and only its cost is observed, a seeded sample within 25% of the phase's
/// mean for that action.
fn drive(
    telemetry: &mut PolicyCostTelemetry,
    mask: ActionMask,
    phases: &[[u64; 5]],
    rng: &mut ChaCha8Rng,
) -> Vec<PhaseRun> {
    let legal: Vec<CcAction> = CcAction::ALL
        .into_iter()
        .filter(|a| mask.contains(*a))
        .collect();
    phases
        .iter()
        .map(|costs| {
            let mean = |action: CcAction| costs[index(action)];
            let best = *legal.iter().min_by_key(|a| mean(**a)).unwrap();
            let mut run = PhaseRun {
                best,
                spent: 0,
                oracle: 0,
                settled: [0; 5],
            };
            for step in 0..PHASE_STEPS {
                let chosen = telemetry.choose_lowest_cost(mask);
                assert!(mask.contains(chosen), "chose illegal {chosen:?}");
                if step >= PHASE_STEPS * 3 / 4 {
                    run.settled[index(chosen)] += 1;
                }
                let m = mean(chosen);
                run.spent += m;
                run.oracle += mean(best);
                let noise = rng.random_range(0..=m / 2);
                telemetry.observe(
                    chosen,
                    CostSample {
                        exec_ns: m - m / 4 + noise,
                        ..CostSample::default()
                    },
                );
            }
            run
        })
        .collect()
}

const SHAPES: [TxShape; 4] = [
    TxShape::Interactive,
    TxShape::OneShotKnownKeys {
        multi_region: false,
    },
    TxShape::OneShotKnownKeys { multi_region: true },
    TxShape::CommutativeEscrow,
];

/// S7.3.1: for every PostgreSQL, SQLite, Records and read-only mode and every transaction shape,
/// the legal actions are exactly the hand-derived ones, a `REPEATABLE READ`/`SERIALIZABLE` row
/// wait never becomes an EvalPlanQual recheck, and `READ COMMITTED` never refuses at once or reads
/// an early-retired write. Driven through four cost regimes with only the chosen action's seeded
/// noisy cost observed, the selector picks only legal actions, settles on the cheapest legal one
/// in each phase (its most chosen action in the phase's last quarter), and spends at most 1/0.92
/// of what an oracle knowing each phase's best static action spends.
#[test]
fn s7_3_1_selector_follows_regime_shifts_within_legal_actions() {
    for (name, policy) in policies() {
        for shape in SHAPES {
            let mask = ActionMask::legal_for(policy, shape);
            let legal: Vec<CcAction> = CcAction::ALL
                .into_iter()
                .filter(|a| mask.contains(*a))
                .collect();
            assert_eq!(legal, expected_legal(name, shape), "{name} {shape:?}");
            for &action in &legal {
                let mode = action.contention(policy);
                if name == "pg_read_committed" {
                    assert!(!matches!(
                        mode,
                        ContentionMode::OptimisticAbort | ContentionMode::BambooEarlyRetire
                    ));
                }
                if matches!(name, "pg_repeatable_read" | "pg_serializable") {
                    assert_ne!(mode, ContentionMode::WaitAndRecheck, "{name} {action:?}");
                }
            }

            let mut telemetry =
                PolicyCostTelemetry::new(NonZeroUsize::new(SUBMITTERS).unwrap()).unwrap();
            let mut rng = ChaCha8Rng::seed_from_u64(0x7_3_1);
            let runs = drive(&mut telemetry, mask, &PHASES, &mut rng);
            for (phase, run) in runs.iter().enumerate() {
                assert_eq!(
                    run.most_chosen(),
                    run.best,
                    "{name} {shape:?} phase {phase}: {:?}",
                    run.settled
                );
            }
            let spent: u64 = runs.iter().map(|r| r.spent).sum();
            let oracle: u64 = runs.iter().map(|r| r.oracle).sum();
            let efficiency = oracle as f64 / spent as f64;
            assert!(efficiency >= 0.92, "{name} {shape:?}: {efficiency:.4}");
        }
    }
}

/// S7.3.1 with the regime cooling back: uniform, then a Zipf hotspot, then uniform again, with
/// only the chosen action observed. An action the hotspot made expensive is measured again once
/// its estimate ages out, so in every mode with a choice the selector returns to the uniform
/// phase's cheapest legal action rather than staying on the hotspot's.
#[test]
fn s7_3_1_cooldown_returns_to_the_low_contention_winner() {
    for (name, policy) in policies() {
        for shape in SHAPES {
            let mask = ActionMask::legal_for(policy, shape);
            if CcAction::ALL.iter().filter(|a| mask.contains(**a)).count() < 2 {
                continue;
            }
            let mut telemetry =
                PolicyCostTelemetry::new(NonZeroUsize::new(SUBMITTERS).unwrap()).unwrap();
            let mut rng = ChaCha8Rng::seed_from_u64(0xC001);
            let runs = drive(
                &mut telemetry,
                mask,
                &[PHASES[0], PHASES[2], PHASES[0]],
                &mut rng,
            );
            for (phase, run) in runs.iter().enumerate() {
                assert_eq!(
                    run.most_chosen(),
                    run.best,
                    "{name} {shape:?} phase {phase}: {:?}",
                    run.settled
                );
            }
        }
    }
}

/// S7.3.1: the best action's first sample is a cold-start spike 50 times its cost. The selector
/// moves to the runner-up, measures the best again once the spiked estimate ages out (after
/// `submitters` times the spike in observed cost), and from then on runs the best, measuring the
/// runner-up again at most once per `submitters` times its own cost.
#[test]
fn s7_3_1_a_cold_start_spike_on_the_best_action_is_outlived() {
    use CcAction::*;
    const SPIKE: u64 = 50_000;
    let cost = |action: CcAction| match action {
        OptimisticAbort => 1_000u64,
        RowWait => 1_150,
        other => panic!("{other:?} is not legal here"),
    };
    let mask = ActionMask::legal_for(
        TxnPolicy::pg_repeatable_read(),
        TxShape::OneShotKnownKeys { multi_region: true },
    );
    let mut telemetry = PolicyCostTelemetry::new(NonZeroUsize::new(SUBMITTERS).unwrap()).unwrap();
    let recovery = SUBMITTERS * SPIKE as usize / cost(OptimisticAbort) as usize;
    let mut spiked = false;
    let mut settled = [0usize; 5];
    for step in 0..2 * recovery {
        let chosen = telemetry.choose_lowest_cost(mask);
        let exec_ns = if chosen == OptimisticAbort && !spiked {
            spiked = true;
            SPIKE
        } else {
            cost(chosen)
        };
        telemetry.observe(
            chosen,
            CostSample {
                exec_ns,
                ..CostSample::default()
            },
        );
        if step >= recovery {
            settled[index(chosen)] += 1;
        }
    }
    assert!(spiked);
    assert_eq!(telemetry.estimate_ns(OptimisticAbort), Some(1_000));
    let probes = settled[index(RowWait)];
    assert_eq!(settled[index(OptimisticAbort)] + probes, recovery);
    assert!(
        probes <= recovery.div_ceil(SUBMITTERS) + 1,
        "runner-up measured {probes} times in {recovery} steps"
    );
}

/// The legal actions of an interactive transaction are its own mode's alone: refusing at once
/// would raise a `40001` where a `REPEATABLE READ`, `SERIALIZABLE` or SQLite `IMMEDIATE`/`EXCLUSIVE`
/// wait commits once the holder rolls back (S2.2.1, `busy_timeout`), and a row wait would hold a
/// SQLite `DEFERRED`/`CONCURRENT` client its mode answers at once. In every shape the mode's own
/// action is tried first and wins an exact tie.
#[test]
fn s7_3_1_each_mode_starts_on_and_breaks_ties_toward_its_own_action() {
    for (name, policy) in policies() {
        let own = own_action(name);
        let mask = ActionMask::legal_for(policy, TxShape::Interactive);
        let legal: Vec<CcAction> = CcAction::ALL
            .into_iter()
            .filter(|a| mask.contains(*a))
            .collect();
        assert_eq!(legal, vec![own], "{name}");
        assert_eq!(mask.native(), own, "{name}");
        for shape in SHAPES {
            let mask = ActionMask::legal_for(policy, shape);
            let mut telemetry =
                PolicyCostTelemetry::new(NonZeroUsize::new(SUBMITTERS).unwrap()).unwrap();
            assert_eq!(telemetry.choose_lowest_cost(mask), own, "{name} {shape:?}");
            for action in CcAction::ALL.into_iter().filter(|a| mask.contains(*a)) {
                telemetry.observe(
                    action,
                    CostSample {
                        exec_ns: 100,
                        ..CostSample::default()
                    },
                );
            }
            assert_eq!(
                telemetry.choose_lowest_cost(mask),
                own,
                "{name} {shape:?} tie"
            );
        }
    }
}

/// An action never measured is tried before a measured one, and an empty history picks only
/// within the mask.
#[test]
fn s7_3_1_unmeasured_legal_actions_are_tried_first() {
    let mask = ActionMask::legal_for(TxnPolicy::pg_read_committed(), TxShape::CommutativeEscrow);
    let mut telemetry = PolicyCostTelemetry::new(NonZeroUsize::new(1).unwrap()).unwrap();
    assert_eq!(telemetry.choose_lowest_cost(mask), CcAction::RowWait);
    telemetry.observe(
        CcAction::RowWait,
        CostSample {
            exec_ns: 10,
            ..CostSample::default()
        },
    );
    assert_eq!(
        telemetry.choose_lowest_cost(mask),
        CcAction::DeterministicLane
    );
    telemetry.observe(
        CcAction::DeterministicLane,
        CostSample {
            exec_ns: 30,
            ..CostSample::default()
        },
    );
    assert_eq!(telemetry.choose_lowest_cost(mask), CcAction::Escrow);
    telemetry.observe(
        CcAction::Escrow,
        CostSample {
            exec_ns: 20,
            ..CostSample::default()
        },
    );
    telemetry.observe(CcAction::OptimisticAbort, CostSample::default());
    assert_eq!(telemetry.choose_lowest_cost(mask), CcAction::RowWait);
    assert_eq!(telemetry.estimate_ns(CcAction::OptimisticAbort), Some(0));
    assert_eq!(telemetry.estimate_ns(CcAction::BambooEarlyRetire), None);
}

// ---------------------------------------------------------------- S7.3.2

#[derive(Clone)]
struct Txn {
    id: u64,
    reads: Vec<u64>,
    writes: Vec<u64>,
    amount: i64,
}

fn conflict(a: &Txn, b: &Txn) -> bool {
    a.writes
        .iter()
        .any(|k| b.writes.contains(k) || b.reads.contains(k))
        || a.reads.iter().any(|k| b.writes.contains(k))
}

/// The longest chain of conflicting transactions in `wave`'s serial order: its makespan with a
/// core per transaction.
fn makespan(wave: &[&Txn]) -> usize {
    let mut depth = vec![1usize; wave.len()];
    for i in 0..wave.len() {
        for j in 0..i {
            if conflict(wave[i], wave[j]) {
                depth[i] = depth[i].max(depth[j] + 1);
            }
        }
    }
    depth.into_iter().max().unwrap_or(0)
}

const HOT: u64 = u64::MAX;
const VICTIM: u64 = u64::MAX;

/// How a conflicting transaction collides with an earlier one in its batch.
#[derive(Clone, Copy, Debug)]
enum Collision {
    /// It shares that transaction's own fresh key: it collides with that one transaction.
    Pairwise,
    /// It shares either of that transaction's keys, so keys already shared gather writers: a hot
    /// key whose writers serialize however the batch is partitioned.
    Accumulating,
}

fn batches(
    conflict_pct: u64,
    collision: Collision,
    count: usize,
    size: usize,
    seed: u64,
) -> Vec<Vec<Txn>> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut next_key = 0u64;
    let mut next_id = 0u64;
    let mut fresh_key = || {
        next_key += 1;
        next_key
    };
    (0..count)
        .map(|b| {
            let mut batch: Vec<Txn> = Vec::with_capacity(size + 1);
            for i in 0..size {
                next_id += 1;
                let (a, c) = if i == 0 {
                    (HOT, fresh_key())
                } else if rng.random_range(0..100) < conflict_pct {
                    let earlier = &batch[rng.random_range(0..batch.len())];
                    let shared = match collision {
                        Collision::Pairwise => earlier.writes[1],
                        Collision::Accumulating => earlier.writes[rng.random_range(0..2)],
                    };
                    (shared, fresh_key())
                } else {
                    (fresh_key(), fresh_key())
                };
                batch.push(Txn {
                    id: next_id,
                    reads: vec![a, c],
                    writes: vec![a, c],
                    amount: rng.random_range(1..=9),
                });
            }
            if b == 0 {
                batch.push(Txn {
                    id: VICTIM,
                    reads: vec![HOT],
                    writes: vec![HOT, fresh_key()],
                    amount: 1,
                });
            }
            batch
        })
        .collect()
}

/// Applies `txn`: its first key becomes `3 a + amount` and its second `c + a`, which no two
/// transactions sharing a key commute through.
fn apply(state: &mut HashMap<u64, i64>, txn: &Txn) {
    let a = state.get(&txn.writes[0]).copied().unwrap_or(0);
    let c = state.get(&txn.writes[1]).copied().unwrap_or(0);
    state.insert(txn.writes[0], a.wrapping_mul(3).wrapping_add(txn.amount));
    state.insert(txn.writes[1], c.wrapping_add(a));
}

/// S7.3.2: across batches at 10%, 20% and 30% contextual conflict plus a victim that conflicts
/// with every wave's hot-key writer, each wave's fresh dispatch conflicts with nothing before it
/// (so it runs in parallel, in any order, to the same state as the wave's serial order, though
/// conflicting transactions do not commute), every deferred transaction did conflict, every
/// transaction runs exactly once, none waits more than one wave, the victim waits exactly one and
/// then runs in the pinned head of the next wave. Where each conflicting transaction collides with
/// one earlier one, the waves' summed makespan is at most 1/1.4 of running each batch whole as one
/// wave; where collisions gather on hot keys, whose writers serialize under any partition, it is
/// never more.
#[test]
fn s7_3_2_delaypart_dispatches_conflict_free_and_defers_at_most_once() {
    let cases = [10u64, 20, 30].into_iter().flat_map(|pct| {
        [(Collision::Pairwise, 1.4), (Collision::Accumulating, 1.0)]
            .map(|(collision, floor)| (pct, collision, floor))
    });
    for (conflict_pct, collision, floor) in cases {
        let stream = batches(conflict_pct, collision, 50, 100, conflict_pct);
        let baseline: usize = stream
            .iter()
            .map(|batch| makespan(&batch.iter().collect::<Vec<_>>()))
            .sum();

        let mut partitioner = DelayPart::new();
        let mut plan = WavePlan::new();
        let mut pinned: Vec<Txn> = Vec::new();
        let mut deferrals: HashMap<u64, usize> = HashMap::new();
        let mut runs: HashMap<u64, usize> = HashMap::new();
        let mut state: HashMap<u64, i64> = HashMap::new();
        let mut waves = 0usize;
        let mut total = 0usize;
        let mut victim_led = false;
        for fresh in stream.iter().map(Some).chain([None]) {
            let wave: Vec<(Txn, Arrival)> = pinned
                .drain(..)
                .map(|t| (t, Arrival::Pinned))
                .chain(
                    fresh
                        .into_iter()
                        .flatten()
                        .cloned()
                        .map(|t| (t, Arrival::Fresh)),
                )
                .collect();
            if wave.is_empty() {
                continue;
            }
            let batch: Vec<BatchTxn<'_>> = wave
                .iter()
                .map(|(t, arrival)| BatchTxn {
                    reads: &t.reads,
                    writes: &t.writes,
                    arrival: *arrival,
                })
                .collect();
            partitioner.partition(&batch, &mut plan).unwrap();
            let dispatched: Vec<&Txn> = plan.dispatch().iter().map(|&i| &wave[i].0).collect();
            let heads = wave.iter().filter(|(_, a)| *a == Arrival::Pinned).count();
            assert_eq!(
                plan.pinned().len(),
                heads,
                "every pinned txn leads the wave"
            );
            assert!(plan.pinned().iter().all(|&i| wave[i].1 == Arrival::Pinned));
            assert!(plan.parallel().iter().all(|&i| wave[i].1 == Arrival::Fresh));
            assert_eq!([plan.pinned(), plan.parallel()].concat(), plan.dispatch());
            for (n, txn) in dispatched.iter().enumerate().skip(heads) {
                assert!(
                    dispatched[..n].iter().all(|before| !conflict(txn, before)),
                    "fresh txn {} dispatched beside a conflict",
                    txn.id
                );
            }
            for &i in plan.deferred() {
                let (txn, arrival) = &wave[i];
                assert_eq!(*arrival, Arrival::Fresh, "a pinned txn was deferred again");
                assert!(
                    dispatched.iter().any(|d| conflict(txn, d)),
                    "txn {} deferred without a conflict",
                    txn.id
                );
                *deferrals.entry(txn.id).or_insert(0) += 1;
                pinned.push(txn.clone());
            }
            if dispatched[..heads].iter().any(|t| t.id == VICTIM) {
                victim_led = true;
            }
            let mut forward = state.clone();
            for txn in &dispatched {
                apply(&mut forward, txn);
                *runs.entry(txn.id).or_insert(0) += 1;
            }
            let mut reversed = state.clone();
            for txn in dispatched[..heads]
                .iter()
                .chain(dispatched[heads..].iter().rev())
            {
                apply(&mut reversed, txn);
            }
            assert_eq!(forward, reversed, "the fresh dispatch commutes");
            state = forward;
            total += makespan(&dispatched);
            waves += 1;
        }
        assert!(pinned.is_empty());
        let submitted: usize = stream.iter().map(Vec::len).sum();
        assert_eq!(runs.len(), submitted, "every transaction ran");
        assert!(runs.values().all(|&n| n == 1), "no transaction ran twice");
        assert!(
            deferrals.values().all(|&n| n <= 1),
            "no transaction waited two waves"
        );
        assert_eq!(deferrals.get(&VICTIM), Some(&1));
        assert!(victim_led, "the victim led the wave after its deferral");
        assert!(waves <= stream.len() + 1);
        let gain = baseline as f64 / total as f64;
        assert!(
            gain >= floor,
            "{conflict_pct}% {collision:?}: gain {gain:.3} ({baseline} vs {total})"
        );
    }
}
