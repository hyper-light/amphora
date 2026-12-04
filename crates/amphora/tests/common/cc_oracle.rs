//! Item 0.3's behavioral oracle (docs/CONCURRENCY_DESIGN.md, Phase 0): one black-box contract,
//! [`BehavioralTarget`], that every concurrency phase's store answers identically, and the checks
//! run over what it answered.
//!
//! The isolation check is Elle's (Kingsbury and Alvaro, "Elle: Inferring Isolation Anomalies from
//! Experimental Observations", PVLDB 14(3), 2020) on read-write-register histories, its anomalies
//! named as Adya's ("Weak Consistency", MIT PhD thesis, 1999): the engine's own checker
//! (`crates/engine/storage/versioned/elle.rs`, `check_registers`) is `#[cfg(test)]` inside the
//! engine crate, so its inference is carried over here and extended with the real-time edges strict
//! serializability adds (Herlihy and Wing, "Linearizability", TOPLAS 12(3), 1990): a transaction
//! acknowledged before another began precedes it. Every graph walk is a loop over an explicit
//! queue (CLAUDE.md §11).
//!
//! A register is a row `reg(k, v)`; every write writes a value no other write writes, so each value
//! read names its writer. Each key's versions are ordered by a tick each transaction takes just
//! before its `COMMIT`, as the engine's `elle_sql` orders them: a later writer of the key either
//! began after this one was visible or was refused. A writer commits somewhere between that tick
//! and its acknowledgement, so of writers whose spans overlap, either may have committed last:
//! the final read's writer goes last when no other writer's span began after its own ended.

use amphora_engine::{
    ConnectOpts, Connection, Database, Dialect, IO, LimboError, Numeric, PostgresDialect,
    SqliteDialect, Value,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// Which client a target answers as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DialectKind {
    Sqlite,
    Postgres,
    /// The in-memory reference store the mutants weaken: not a dialect of the engine.
    Reference,
}

/// One step of a planned transaction. Every write's value is unique in its history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    Read(u64),
    Write { key: u64, value: u64 },
}

/// How a planned transaction ends when the target does not refuse it first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Finish {
    Commit,
    Rollback,
}

/// One transaction of a planned history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryOp {
    pub steps: Vec<Step>,
    pub finish: Finish,
}

/// What one step observed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seen {
    Read { key: u64, value: Option<u64> },
    Wrote { key: u64, value: u64 },
}

/// How a transaction ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// `version`: the tick taken just before `COMMIT`, ordering each key's versions; `acked`: the
    /// tick taken once `COMMIT` returned.
    Committed { version: u64, acked: u64 },
    /// Refused by the target or rolled back as planned: none of its writes may ever be read.
    Aborted,
}

/// A transaction as it ran. `start` is the tick taken before its first statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnRecord {
    pub seen: Vec<Seen>,
    pub start: u64,
    pub outcome: Outcome,
}

/// A history as it ran, and each register as read once every transaction had ended.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HistoryTranscript {
    pub txns: Vec<TxnRecord>,
    pub finals: BTreeMap<u64, Option<u64>>,
}

impl HistoryTranscript {
    pub fn committed(&self) -> usize {
        self.txns
            .iter()
            .filter(|t| matches!(t.outcome, Outcome::Committed { .. }))
            .count()
    }

    /// Committed transactions that began before an earlier-begun committed one was acknowledged:
    /// the history's concurrency, without which an isolation check is vacuous.
    pub fn overlapping(&self) -> usize {
        let mut spans: Vec<(u64, u64)> = self
            .txns
            .iter()
            .filter_map(|t| match t.outcome {
                Outcome::Committed { acked, .. } => Some((t.start, acked)),
                Outcome::Aborted => None,
            })
            .collect();
        spans.sort_unstable();
        let mut latest: Option<u64> = None;
        let mut overlapping = 0usize;
        for (start, acked) in spans {
            if latest.is_some_and(|l| start < l) {
                overlapping = overlapping.saturating_add(1);
            }
            latest = Some(latest.map_or(acked, |l| l.max(acked)));
        }
        overlapping
    }
}

/// When the power is cut, relative to a victim transaction that writes `writes`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PowerCutPoint {
    pub writes: Vec<(u64, u64)>,
    pub at: CutAt,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CutAt {
    /// After this many of the victim's writes, before its `COMMIT`.
    MidTransaction(usize),
    /// Once the victim's `COMMIT` returned.
    AfterCommit,
    /// Once the victim's `ROLLBACK` returned.
    AfterRollback,
}

/// Why a target could not run what it was asked.
#[derive(Debug)]
pub enum Refusal {
    Engine {
        during: &'static str,
        error: LimboError,
    },
    /// A row that is not a register of two integers.
    Shape { during: &'static str },
    /// A client thread ended without handing back its transactions.
    Client,
}

/// What recovery broke: the state read back is not the state acknowledged before the cut.
#[derive(Debug)]
pub enum InvariantViolation {
    LostCommit {
        key: u64,
        acknowledged: Option<u64>,
        recovered: Option<u64>,
    },
    UncommittedVisible {
        key: u64,
        value: u64,
    },
    Unreadable(Refusal),
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Engine { during, error } => write!(f, "{during}: {error}"),
            Self::Shape { during } => write!(f, "{during}: not a register of two integers"),
            Self::Client => write!(f, "a client thread ended without its transactions"),
        }
    }
}

impl std::fmt::Display for InvariantViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LostCommit {
                key,
                acknowledged,
                recovered,
            } => write!(
                f,
                "key {key}: acknowledged {acknowledged:?}, recovered {recovered:?}"
            ),
            Self::UncommittedVisible { key, value } => {
                write!(f, "key {key}: unacknowledged value {value} visible")
            }
            Self::Unreadable(r) => write!(f, "recovered state unreadable: {r}"),
        }
    }
}

/// Black-box behavioral contract every concurrency phase must satisfy identically.
pub trait BehavioralTarget {
    fn dialect(&self) -> DialectKind;
    fn run_history(&mut self, seed: u64, ops: &[HistoryOp]) -> Result<HistoryTranscript, Refusal>;
    fn crash_and_recover(&mut self, cut: PowerCutPoint) -> Result<(), Refusal>;
    fn verify_invariants(&mut self) -> Result<(), InvariantViolation>;
}

/// The anomalies a history shows: Adya's G0 (a cycle of writes), G1a (an aborted write read), G1b
/// (an intermediate write read), G1c (a cycle of writes and reads), G-single (a cycle with one
/// anti-dependency), G2-item (with more); `Realtime`, a cycle only the real-time order closes (a
/// stale read: serializable, not strictly); then Elle's own: a transaction that disagrees with
/// itself, an acknowledged write the final state lost, a value nobody wrote.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Anomaly {
    G0,
    G1a,
    G1b,
    G1c,
    GSingle,
    G2Item,
    Realtime,
    Internal,
    Lost,
    Garbage,
}

/// Each anomaly a history shows, with how many edges (or reads) show it.
pub type Anomalies = BTreeMap<Anomaly, usize>;

fn note(out: &mut Anomalies, a: Anomaly) {
    let n = out.entry(a).or_insert(0);
    *n = n.saturating_add(1);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Edge {
    Ww,
    Wr,
    Rw,
    Rt,
}

const DEPENDS: &[Edge] = &[Edge::Ww, Edge::Wr];
const SERIAL: &[Edge] = &[Edge::Ww, Edge::Wr, Edge::Rw];
const STRICT: &[Edge] = &[Edge::Ww, Edge::Wr, Edge::Rw, Edge::Rt];

/// The direct serialization graph over committed transactions, plus one node per tick of the
/// real-time order chained oldest first: a transaction points at its `acked` tick and is pointed
/// at by its `start` tick, so `a` reaches `b` along `Rt` edges exactly when `a` was acknowledged
/// before `b` began, in edges linear in the history rather than quadratic.
struct Graph {
    out: Vec<Vec<(usize, Edge)>>,
}

impl Graph {
    fn new(nodes: usize) -> Self {
        Self {
            out: vec![Vec::new(); nodes],
        }
    }

    fn add(&mut self, from: usize, to: usize, kind: Edge) {
        if let Some(edges) = self.out.get_mut(from) {
            edges.push((to, kind));
        }
    }

    fn next<'a>(&'a self, v: usize, kinds: &'a [Edge]) -> impl Iterator<Item = usize> + 'a {
        self.out
            .get(v)
            .into_iter()
            .flatten()
            .filter(move |(_, k)| kinds.contains(k))
            .map(|(to, _)| *to)
    }

    /// Whether the edges of `kinds` hold a cycle (Kahn's algorithm: what can't be sorted).
    fn cyclic(&self, kinds: &[Edge]) -> bool {
        let n = self.out.len();
        let mut incoming = vec![0usize; n];
        for v in 0..n {
            for to in self.next(v, kinds) {
                if let Some(c) = incoming.get_mut(to) {
                    *c = c.saturating_add(1);
                }
            }
        }
        let mut ready: Vec<usize> = (0..n).filter(|v| incoming.get(*v) == Some(&0)).collect();
        let mut sorted = 0usize;
        while let Some(v) = ready.pop() {
            sorted = sorted.saturating_add(1);
            for to in self.next(v, kinds) {
                if let Some(c) = incoming.get_mut(to) {
                    *c = c.saturating_sub(1);
                    if *c == 0 {
                        ready.push(to);
                    }
                }
            }
        }
        sorted != n
    }

    /// Whether `to` is reached from `from` along the edges of `kinds` (breadth first).
    fn reaches(&self, kinds: &[Edge], from: usize, to: usize) -> bool {
        let mut seen = vec![false; self.out.len()];
        let mut queue = VecDeque::from([from]);
        if let Some(s) = seen.get_mut(from) {
            *s = true;
        }
        while let Some(v) = queue.pop_front() {
            if v == to {
                return true;
            }
            for next in self.next(v, kinds) {
                if let Some(s) = seen.get_mut(next)
                    && !*s
                {
                    *s = true;
                    queue.push_back(next);
                }
            }
        }
        false
    }

    /// The edges of one kind, as `(from, to)`.
    fn of(&self, kind: Edge) -> Vec<(usize, usize)> {
        let mut edges = Vec::new();
        for (from, out) in self.out.iter().enumerate() {
            for (to, k) in out {
                if *k == kind {
                    edges.push((from, *to));
                }
            }
        }
        edges
    }

    /// Each cycle class the graph holds, counted by the edges that close one. An acyclic graph,
    /// the healthy case, costs one sort.
    fn classify(&self, out: &mut Anomalies) {
        if !self.cyclic(STRICT) {
            return;
        }
        for (u, v) in self.of(Edge::Ww) {
            if self.reaches(&[Edge::Ww], v, u) {
                note(out, Anomaly::G0);
            }
        }
        for (u, v) in self.of(Edge::Wr) {
            if self.reaches(DEPENDS, v, u) {
                note(out, Anomaly::G1c);
            }
        }
        for (u, v) in self.of(Edge::Rw) {
            if self.reaches(DEPENDS, v, u) {
                note(out, Anomaly::GSingle);
            } else if self.reaches(SERIAL, v, u) {
                note(out, Anomaly::G2Item);
            }
        }
        if self.cyclic(SERIAL) {
            return;
        }
        for kind in SERIAL {
            for (u, v) in self.of(*kind) {
                if self.reaches(STRICT, v, u) {
                    note(out, Anomaly::Realtime);
                }
            }
        }
    }
}

/// The anomalies of a register history (the module's comment).
pub fn check(t: &HistoryTranscript) -> Anomalies {
    let mut out = Anomalies::new();
    // Committed transactions' node numbers, by their index in the history.
    let mut node: BTreeMap<usize, usize> = BTreeMap::new();
    for (i, txn) in t.txns.iter().enumerate() {
        if matches!(txn.outcome, Outcome::Committed { .. }) {
            node.insert(i, node.len());
        }
    }
    // Each value's writer and key, and each transaction's last value written to a key.
    let mut written: BTreeMap<u64, (usize, u64)> = BTreeMap::new();
    let mut last: BTreeMap<(usize, u64), u64> = BTreeMap::new();
    for (i, txn) in t.txns.iter().enumerate() {
        for s in &txn.seen {
            if let Seen::Wrote { key, value } = s {
                written.insert(*value, (i, *key));
                last.insert((i, *key), *value);
            }
        }
    }
    let committed = |i: usize| {
        t.txns
            .get(i)
            .is_some_and(|x| matches!(x.outcome, Outcome::Committed { .. }))
    };
    // Each key's committed versions, oldest first, by their writers' version ticks; the final
    // read's writer last if its span let it commit after every other (the module's comment).
    let mut versions: BTreeMap<u64, Vec<(u64, u64, u64)>> = BTreeMap::new();
    for ((i, key), value) in &last {
        if let Some(Outcome::Committed { version, acked }) = t.txns.get(*i).map(|x| x.outcome) {
            versions
                .entry(*key)
                .or_default()
                .push((version, *value, acked));
        }
    }
    let mut place: BTreeMap<(u64, u64), usize> = BTreeMap::new();
    for (key, vs) in versions.iter_mut() {
        vs.sort_unstable();
        let fin = t.finals.get(key).copied().flatten();
        if let Some(at) = vs.iter().position(|&(_, value, _)| Some(value) == fin)
            && let Some(&(_, _, acked)) = vs.get(at)
            && vs.iter().all(|&(version, _, _)| version <= acked)
        {
            let observed_last = vs.remove(at);
            vs.push(observed_last);
        }
        for (p, (_, value, _)) in vs.iter().enumerate() {
            place.insert((*key, *value), p.saturating_add(1));
        }
    }
    let keys: BTreeSet<u64> = versions.keys().chain(t.finals.keys()).copied().collect();
    for k in keys {
        let newest = versions
            .get(&k)
            .and_then(|vs| vs.last())
            .map(|(_, v, _)| *v);
        let fin = t.finals.get(&k).copied().flatten();
        if fin != newest {
            note(&mut out, Anomaly::Lost);
        }
        if let Some((w, _)) = fin.and_then(|v| written.get(&v))
            && !committed(*w)
        {
            note(&mut out, Anomaly::G1a);
        }
    }
    let txn_nodes = node.len();
    let ticks: BTreeSet<u64> = t
        .txns
        .iter()
        .filter_map(|x| match x.outcome {
            Outcome::Committed { acked, .. } => Some([x.start, acked]),
            Outcome::Aborted => None,
        })
        .flatten()
        .collect();
    let tick_node: BTreeMap<u64, usize> = ticks
        .iter()
        .enumerate()
        .map(|(n, tick)| (*tick, txn_nodes.saturating_add(n)))
        .collect();
    let mut graph = Graph::new(txn_nodes.saturating_add(ticks.len()));
    let chain: Vec<usize> = tick_node.values().copied().collect();
    for pair in chain.windows(2) {
        if let [a, b] = pair {
            graph.add(*a, *b, Edge::Rt);
        }
    }
    for (i, txn) in t.txns.iter().enumerate() {
        if let (Some(&me), Outcome::Committed { acked, .. }) = (node.get(&i), txn.outcome) {
            if let Some(&s) = tick_node.get(&txn.start) {
                graph.add(s, me, Edge::Rt);
            }
            if let Some(&a) = tick_node.get(&acked) {
                graph.add(me, a, Edge::Rt);
            }
        }
    }
    let writer = |v: u64| written.get(&v).and_then(|(i, _)| node.get(i).copied());
    for vs in versions.values() {
        for pair in vs.windows(2) {
            if let [(_, a, _), (_, b, _)] = pair
                && let (Some(a), Some(b)) = (writer(*a), writer(*b))
                && a != b
            {
                graph.add(a, b, Edge::Ww);
            }
        }
    }
    for (i, txn) in t.txns.iter().enumerate() {
        let Some(&me) = node.get(&i) else {
            continue;
        };
        // Each key's value as this transaction last read or wrote it.
        let mut mine: BTreeMap<u64, Option<u64>> = BTreeMap::new();
        for s in &txn.seen {
            match s {
                Seen::Wrote { key, value } => {
                    mine.insert(*key, Some(*value));
                }
                Seen::Read { key, value } => {
                    if let Some(expected) = mine.get(key) {
                        if expected != value {
                            note(&mut out, Anomaly::Internal);
                        }
                        continue;
                    }
                    mine.insert(*key, *value);
                    let p = match value {
                        None => 0,
                        Some(v) => match written.get(v) {
                            None => {
                                note(&mut out, Anomaly::Garbage);
                                continue;
                            }
                            Some((_, k)) if k != key => {
                                note(&mut out, Anomaly::Garbage);
                                continue;
                            }
                            Some((w, _)) if *w == i => {
                                note(&mut out, Anomaly::Internal);
                                continue;
                            }
                            Some((w, _)) if !committed(*w) => {
                                note(&mut out, Anomaly::G1a);
                                continue;
                            }
                            Some((w, _)) => {
                                if last.get(&(*w, *key)) != Some(v) {
                                    note(&mut out, Anomaly::G1b);
                                    continue;
                                }
                                if let Some(from) = writer(*v) {
                                    graph.add(from, me, Edge::Wr);
                                }
                                place.get(&(*key, *v)).copied().unwrap_or(0)
                            }
                        },
                    };
                    let next = versions.get(key).and_then(|vs| vs.get(p));
                    if let Some(to) = next.and_then(|(_, v, _)| writer(*v))
                        && to != me
                    {
                        graph.add(me, to, Edge::Rw);
                    }
                }
            }
        }
    }
    graph.classify(&mut out);
    out
}

/// What a client was told was durable: each key's newest acknowledged value, and every value whose
/// transaction was never acknowledged. Built from what the clients saw, never from the store.
#[derive(Clone, Debug, Default)]
pub struct Ledger {
    acknowledged: BTreeMap<u64, u64>,
    unacknowledged: BTreeSet<u64>,
}

impl Ledger {
    /// Folds in a history: committed transactions in version order, the rest as never acknowledged.
    pub fn record(&mut self, t: &HistoryTranscript) {
        let mut commits: Vec<(u64, &TxnRecord)> = Vec::new();
        for txn in &t.txns {
            match txn.outcome {
                Outcome::Committed { version, .. } => commits.push((version, txn)),
                Outcome::Aborted => {
                    for s in &txn.seen {
                        if let Seen::Wrote { value, .. } = s {
                            self.unacknowledged.insert(*value);
                        }
                    }
                }
            }
        }
        commits.sort_unstable_by_key(|(version, _)| *version);
        for (_, txn) in commits {
            for s in &txn.seen {
                if let Seen::Wrote { key, value } = s {
                    self.acknowledged.insert(*key, *value);
                }
            }
        }
    }

    fn victim(&mut self, writes: &[(u64, u64)], acknowledged: bool) {
        for (key, value) in writes {
            if acknowledged {
                self.acknowledged.insert(*key, *value);
            } else {
                self.unacknowledged.insert(*value);
            }
        }
    }

    /// The first difference between the acknowledged state and `recovered`.
    pub fn compare(&self, recovered: &BTreeMap<u64, u64>) -> Result<(), InvariantViolation> {
        let keys: BTreeSet<u64> = self
            .acknowledged
            .keys()
            .chain(recovered.keys())
            .copied()
            .collect();
        for key in keys {
            let acknowledged = self.acknowledged.get(&key).copied();
            let found = recovered.get(&key).copied();
            if acknowledged == found {
                continue;
            }
            return Err(match found {
                Some(value) if self.unacknowledged.contains(&value) => {
                    InvariantViolation::UncommittedVisible { key, value }
                }
                recovered => InvariantViolation::LostCommit {
                    key,
                    acknowledged,
                    recovered,
                },
            });
        }
        Ok(())
    }
}

/// SplitMix64 (Steele, Lea and Flood, "Fast Splittable Pseudorandom Number Generators", OOPSLA
/// 2014): every history is replayed exactly from its seed.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A draw in `0..n` (`n` > 0).
    pub fn below(&mut self, n: u64) -> u64 {
        self.next().checked_rem(n).unwrap_or(0)
    }
}

/// The shape of a seeded history: Elle's `wr-txns` defaults (jepsen-io/elle, `src/elle/txn.clj`)
/// for its key count and transaction lengths, each step a read or a write with even odds.
#[derive(Clone, Copy, Debug)]
pub struct Shape {
    pub txns: usize,
    pub keys: u64,
    pub min_len: u64,
    pub max_len: u64,
    /// One transaction in this many is planned to end in `ROLLBACK`.
    pub rollback_one_in: u64,
}

/// The seeded history: transactions of reads and writes, every written value unique.
pub fn plan(seed: u64, shape: Shape) -> Vec<HistoryOp> {
    let mut rng = Rng::new(seed);
    let mut value = 0u64;
    let span = shape
        .max_len
        .saturating_sub(shape.min_len)
        .saturating_add(1);
    (0..shape.txns)
        .map(|_| {
            let len = shape.min_len.saturating_add(rng.below(span));
            let steps = (0..len)
                .map(|_| {
                    let key = rng.below(shape.keys);
                    if rng.below(2) == 0 {
                        Step::Read(key)
                    } else {
                        value = value.saturating_add(1);
                        Step::Write { key, value }
                    }
                })
                .collect();
            let finish = if rng.below(shape.rollback_one_in) == 0 {
                Finish::Rollback
            } else {
                Finish::Commit
            };
            HistoryOp { steps, finish }
        })
        .collect()
}

/// Whether the engine refused a transaction for a conflict (it is then rolled back and kept in the
/// history as aborted), as opposed to failing.
fn refused(e: &LimboError) -> bool {
    matches!(
        e,
        LimboError::Busy
            | LimboError::BusySnapshot
            | LimboError::WriteWriteConflict
            | LimboError::SerializationFailure
    )
}

fn engine(during: &'static str) -> impl Fn(LimboError) -> Refusal {
    move |error| Refusal::Engine { during, error }
}

fn rows(conn: &Arc<Connection>, sql: &str) -> Result<Vec<Vec<Value>>, LimboError> {
    let mut stmt = conn.prepare(sql)?;
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(row.get_values().cloned().collect());
        Ok(())
    })?;
    Ok(out)
}

fn register(v: &Value, during: &'static str) -> Result<u64, Refusal> {
    match v {
        Value::Numeric(Numeric::Integer(n)) => {
            u64::try_from(*n).map_err(|_| Refusal::Shape { during })
        }
        _ => Err(Refusal::Shape { during }),
    }
}

fn read_all(conn: &Arc<Connection>) -> Result<BTreeMap<u64, u64>, Refusal> {
    let during = "reading every register";
    let mut out = BTreeMap::new();
    for row in rows(conn, "SELECT k, v FROM reg ORDER BY k").map_err(engine(during))? {
        match row.as_slice() {
            [k, v] => {
                out.insert(register(k, during)?, register(v, during)?);
            }
            _ => return Err(Refusal::Shape { during }),
        }
    }
    Ok(out)
}

fn roll_back(conn: &Arc<Connection>) -> Result<(), Refusal> {
    if conn.get_auto_commit() {
        return Ok(());
    }
    conn.execute("ROLLBACK").map_err(engine("rolling back"))
}

/// One step on `conn`, inside its open transaction.
fn step(conn: &Arc<Connection>, s: Step) -> Result<Seen, Refusal> {
    match s {
        Step::Write { key, value } => {
            conn.execute(format!(
                "INSERT INTO reg (k, v) VALUES ({key}, {value}) ON CONFLICT (k) DO UPDATE SET v = excluded.v"
            ))
            .map_err(engine("a write"))?;
            Ok(Seen::Wrote { key, value })
        }
        Step::Read(key) => {
            let got = rows(conn, &format!("SELECT v FROM reg WHERE k = {key}"))
                .map_err(engine("a read"))?;
            let value = match got.first().and_then(|r| r.first()) {
                None => None,
                Some(v) => Some(register(v, "a read")?),
            };
            Ok(Seen::Read { key, value })
        }
    }
}

/// One planned transaction on `conn`, its ticks taken from `clock`.
fn transact(
    conn: &Arc<Connection>,
    op: &HistoryOp,
    clock: &AtomicU64,
) -> Result<TxnRecord, Refusal> {
    let start = clock.fetch_add(1, Ordering::SeqCst);
    let mut seen = Vec::with_capacity(op.steps.len());
    conn.execute("BEGIN").map_err(engine("BEGIN"))?;
    for s in &op.steps {
        match step(conn, *s) {
            Ok(x) => seen.push(x),
            Err(Refusal::Engine { error, .. }) if refused(&error) => {
                roll_back(conn)?;
                return Ok(TxnRecord {
                    seen,
                    start,
                    outcome: Outcome::Aborted,
                });
            }
            Err(other) => return Err(other),
        }
    }
    if op.finish == Finish::Rollback {
        conn.execute("ROLLBACK").map_err(engine("ROLLBACK"))?;
        return Ok(TxnRecord {
            seen,
            start,
            outcome: Outcome::Aborted,
        });
    }
    let version = clock.fetch_add(1, Ordering::SeqCst);
    match conn.execute("COMMIT") {
        Ok(()) => Ok(TxnRecord {
            seen,
            start,
            outcome: Outcome::Committed {
                version,
                acked: clock.fetch_add(1, Ordering::SeqCst),
            },
        }),
        Err(e) if refused(&e) => {
            roll_back(conn)?;
            Ok(TxnRecord {
                seen,
                start,
                outcome: Outcome::Aborted,
            })
        }
        Err(error) => Err(Refusal::Engine {
            during: "COMMIT",
            error,
        }),
    }
}

/// The live engine under one dialect, on the versioned storage, in a file on `io`: a crash drops
/// every handle on the database and a reopen recovers it from the file. `clients` connections run
/// a history at once, each on its own thread.
pub struct EngineTarget {
    kind: DialectKind,
    io: Arc<dyn IO>,
    path: String,
    clients: usize,
    db: Option<Arc<Database>>,
    ledger: Ledger,
}

impl EngineTarget {
    pub fn create(
        kind: DialectKind,
        io: Arc<dyn IO>,
        path: String,
        clients: usize,
    ) -> Result<Self, Refusal> {
        let mut target = Self {
            kind,
            io,
            path,
            clients,
            db: None,
            ledger: Ledger::default(),
        };
        let conn = target.connect()?;
        let ddl = match kind {
            DialectKind::Postgres => "CREATE TABLE reg (k int8 PRIMARY KEY, v int8 NOT NULL)",
            DialectKind::Sqlite | DialectKind::Reference => {
                "CREATE TABLE reg (k INTEGER PRIMARY KEY, v INTEGER NOT NULL)"
            }
        };
        conn.execute(ddl)
            .map_err(engine("creating the registers"))?;
        Ok(target)
    }

    fn dialect_of(kind: DialectKind) -> Arc<dyn Dialect> {
        match kind {
            DialectKind::Postgres => Arc::new(PostgresDialect::new()),
            DialectKind::Sqlite | DialectKind::Reference => Arc::new(SqliteDialect),
        }
    }

    /// Opens `path` on `io` under `kind`'s dialect: the engine fixes a database's dialect when it
    /// opens.
    pub fn open(kind: DialectKind, io: Arc<dyn IO>, path: &str) -> Result<Arc<Database>, Refusal> {
        Database::open_file(io, path, Self::dialect_of(kind)).map_err(engine("opening"))
    }

    fn database(&mut self) -> Result<Arc<Database>, Refusal> {
        if let Some(db) = &self.db {
            return Ok(db.clone());
        }
        let db = Self::open(self.kind, self.io.clone(), &self.path)?;
        self.db = Some(db.clone());
        Ok(db)
    }

    fn connect(&mut self) -> Result<Arc<Connection>, Refusal> {
        self.database()?
            .connect(ConnectOpts::new().with_versioned_storage())
            .map_err(engine("connecting"))
    }
}

impl BehavioralTarget for EngineTarget {
    fn dialect(&self) -> DialectKind {
        self.kind
    }

    fn run_history(&mut self, _seed: u64, ops: &[HistoryOp]) -> Result<HistoryTranscript, Refusal> {
        let db = self.database()?;
        let next = AtomicUsize::new(0);
        let clock = AtomicU64::new(0);
        let mut ran: Vec<(usize, TxnRecord)> = Vec::with_capacity(ops.len());
        std::thread::scope(|scope| -> Result<(), Refusal> {
            let handles: Vec<_> = (0..self.clients)
                .map(|_| {
                    let (db, next, clock) = (&db, &next, &clock);
                    scope.spawn(move || -> Result<Vec<(usize, TxnRecord)>, Refusal> {
                        let conn = db
                            .connect(ConnectOpts::new().with_versioned_storage())
                            .map_err(engine("connecting"))?;
                        let mut mine = Vec::new();
                        loop {
                            let i = next.fetch_add(1, Ordering::SeqCst);
                            let Some(op) = ops.get(i) else {
                                return Ok(mine);
                            };
                            mine.push((i, transact(&conn, op, clock)?));
                        }
                    })
                })
                .collect();
            for h in handles {
                ran.extend(h.join().map_err(|_| Refusal::Client)??);
            }
            Ok(())
        })?;
        ran.sort_unstable_by_key(|(i, _)| *i);
        let reader = self.connect()?;
        let finals = read_all(&reader)?
            .into_iter()
            .map(|(k, v)| (k, Some(v)))
            .collect();
        let transcript = HistoryTranscript {
            txns: ran.into_iter().map(|(_, t)| t).collect(),
            finals,
        };
        self.ledger.record(&transcript);
        Ok(transcript)
    }

    fn crash_and_recover(&mut self, cut: PowerCutPoint) -> Result<(), Refusal> {
        let conn = self.connect()?;
        conn.execute("BEGIN").map_err(engine("BEGIN"))?;
        let upto = match cut.at {
            CutAt::MidTransaction(n) => n.min(cut.writes.len()),
            CutAt::AfterCommit | CutAt::AfterRollback => cut.writes.len(),
        };
        for (key, value) in cut.writes.iter().take(upto) {
            step(
                &conn,
                Step::Write {
                    key: *key,
                    value: *value,
                },
            )?;
        }
        let acknowledged = match cut.at {
            CutAt::MidTransaction(_) => false,
            CutAt::AfterCommit => {
                conn.execute("COMMIT")
                    .map_err(engine("the victim's COMMIT"))?;
                true
            }
            CutAt::AfterRollback => {
                conn.execute("ROLLBACK")
                    .map_err(engine("the victim's ROLLBACK"))?;
                false
            }
        };
        self.ledger.victim(&cut.writes, acknowledged);
        drop(conn);
        self.db = None;
        self.database().map(|_| ())
    }

    fn verify_invariants(&mut self) -> Result<(), InvariantViolation> {
        let conn = self.connect().map_err(InvariantViolation::Unreadable)?;
        let recovered = read_all(&conn).map_err(InvariantViolation::Unreadable)?;
        self.ledger.compare(&recovered)
    }
}

/// How the reference store is weakened: each a mutant the oracle must catch (S0.3.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Weakness {
    /// None: transactions run one at a time, strictly serializable.
    Serial,
    /// Snapshot isolation: snapshots at begin, first committer wins, reads never validated (G2).
    SnapshotIsolation,
    /// Reads see every write at once, committed or not (G1a, G1b).
    ReadUncommitted,
    /// Reads are served from the state before the newest commit (no read-your-writes token).
    StaleRead,
    /// A crash loses the newest acknowledged commit (a dropped `fsync`).
    DroppedCommit,
}

/// The in-memory reference store: transactions interleave step by step in an order the seed
/// draws, `open` of them at once.
pub struct Reference {
    weakness: Weakness,
    open: usize,
    store: BTreeMap<u64, u64>,
    /// The store before the newest commit: what a stale read or a dropped commit sees.
    prior: BTreeMap<u64, u64>,
    /// Each key's newest commit, by commit count: first-committer-wins under snapshot isolation.
    committed_at: BTreeMap<u64, u64>,
    commits: u64,
    clock: u64,
    ledger: Ledger,
}

/// A transaction the reference store has open.
struct Running {
    index: usize,
    at: usize,
    start: u64,
    snapshot: BTreeMap<u64, u64>,
    snapshot_commits: u64,
    writes: BTreeMap<u64, u64>,
    /// Undo for `ReadUncommitted`, which writes the store in place: each key's value before.
    undo: Vec<(u64, Option<u64>)>,
    seen: Vec<Seen>,
}

impl Reference {
    pub fn new(weakness: Weakness, open: usize) -> Self {
        Self {
            weakness,
            open: if weakness == Weakness::Serial {
                1
            } else {
                open
            },
            store: BTreeMap::new(),
            prior: BTreeMap::new(),
            committed_at: BTreeMap::new(),
            commits: 0,
            clock: 0,
            ledger: Ledger::default(),
        }
    }

    fn tick(&mut self) -> u64 {
        let t = self.clock;
        self.clock = self.clock.saturating_add(1);
        t
    }

    fn begin(&mut self, index: usize) -> Running {
        Running {
            index,
            at: 0,
            start: self.tick(),
            snapshot: self.store.clone(),
            snapshot_commits: self.commits,
            writes: BTreeMap::new(),
            undo: Vec::new(),
            seen: Vec::new(),
        }
    }

    fn read(&self, r: &Running, key: u64) -> Option<u64> {
        if let Some(v) = r.writes.get(&key) {
            return Some(*v);
        }
        match self.weakness {
            Weakness::SnapshotIsolation => r.snapshot.get(&key).copied(),
            Weakness::StaleRead => self.prior.get(&key).copied(),
            Weakness::Serial | Weakness::ReadUncommitted | Weakness::DroppedCommit => {
                self.store.get(&key).copied()
            }
        }
    }

    fn apply(&mut self, r: &mut Running, s: Step) {
        match s {
            Step::Read(key) => {
                let value = self.read(r, key);
                r.seen.push(Seen::Read { key, value });
            }
            Step::Write { key, value } => {
                if self.weakness == Weakness::ReadUncommitted {
                    r.undo.push((key, self.store.insert(key, value)));
                }
                r.writes.insert(key, value);
                r.seen.push(Seen::Wrote { key, value });
            }
        }
    }

    fn end(&mut self, mut r: Running, finish: Finish) -> (usize, TxnRecord) {
        let conflict = self.weakness == Weakness::SnapshotIsolation
            && r.writes.keys().any(|k| {
                self.committed_at
                    .get(k)
                    .is_some_and(|at| *at > r.snapshot_commits)
            });
        if finish == Finish::Rollback || conflict {
            while let Some((key, before)) = r.undo.pop() {
                match before {
                    Some(v) => self.store.insert(key, v),
                    None => self.store.remove(&key),
                };
            }
            return (
                r.index,
                TxnRecord {
                    seen: r.seen,
                    start: r.start,
                    outcome: Outcome::Aborted,
                },
            );
        }
        let version = self.tick();
        self.prior = self.store.clone();
        self.commits = self.commits.saturating_add(1);
        for (key, value) in &r.writes {
            self.store.insert(*key, *value);
            self.committed_at.insert(*key, self.commits);
        }
        let acked = self.tick();
        (
            r.index,
            TxnRecord {
                seen: r.seen,
                start: r.start,
                outcome: Outcome::Committed { version, acked },
            },
        )
    }
}

impl BehavioralTarget for Reference {
    fn dialect(&self) -> DialectKind {
        DialectKind::Reference
    }

    fn run_history(&mut self, seed: u64, ops: &[HistoryOp]) -> Result<HistoryTranscript, Refusal> {
        let mut rng = Rng::new(seed);
        let mut queued = ops.iter().enumerate();
        let mut running: Vec<Running> = Vec::new();
        let mut ran: Vec<(usize, TxnRecord)> = Vec::with_capacity(ops.len());
        loop {
            while running.len() < self.open {
                let Some((i, _)) = queued.next() else {
                    break;
                };
                let r = self.begin(i);
                running.push(r);
            }
            if running.is_empty() {
                break;
            }
            let pick =
                usize::try_from(rng.below(u64::try_from(running.len()).unwrap_or(1))).unwrap_or(0);
            let mut r = running.swap_remove(pick.min(running.len().saturating_sub(1)));
            let Some(op) = ops.get(r.index) else {
                continue;
            };
            match op.steps.get(r.at) {
                Some(s) => {
                    self.apply(&mut r, *s);
                    r.at = r.at.saturating_add(1);
                    running.push(r);
                }
                None => ran.push(self.end(r, op.finish)),
            }
        }
        ran.sort_unstable_by_key(|(i, _)| *i);
        let transcript = HistoryTranscript {
            txns: ran.into_iter().map(|(_, t)| t).collect(),
            finals: self.store.iter().map(|(k, v)| (*k, Some(*v))).collect(),
        };
        self.ledger.record(&transcript);
        Ok(transcript)
    }

    fn crash_and_recover(&mut self, cut: PowerCutPoint) -> Result<(), Refusal> {
        let acknowledged = cut.at == CutAt::AfterCommit;
        if acknowledged {
            self.prior = self.store.clone();
            for (key, value) in &cut.writes {
                self.store.insert(*key, *value);
            }
        }
        self.ledger.victim(&cut.writes, acknowledged);
        if self.weakness == Weakness::DroppedCommit {
            self.store = self.prior.clone();
        }
        Ok(())
    }

    fn verify_invariants(&mut self) -> Result<(), InvariantViolation> {
        self.ledger.compare(&self.store)
    }
}
