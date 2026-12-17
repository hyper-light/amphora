//! A store in groups (CP-T1.1; docs/design/store.md, decision 10): stores on one node, each a
//! database file with a writer, a log, a flusher, a checkpointer and readers of its own, keys spread
//! over them by position (their FNV-1a hash), so writes go on in parallel on as many cores. A batch
//! is one group's: a batch with rows in more than one group is refused ([`Refused::Groups`]);
//! operations spanning groups atomically are CP-T1.10's.
//!
//! Which group holds a position is the directory's (CP-T1.9; docs/design/reshard.md): the router
//! routes by the directory it was last given ([`Groups::route`], from the directory group's
//! replicated state, [`crate::reshard::replicated`]), and each group answers only from its own
//! holding ([`Holding`]), checked on every write and read: a router with a stale directory is
//! refused ([`Refused::Away`]), never let write to a group that doesn't hold the key. The holding
//! is kept by the group's own engine with its rows ([`Engine::keep_holding`]), durable before it
//! is acted on, and a group started again answers from what it kept, whatever directory it is
//! started by: never from a router's memory.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError, RwLock, Weak};
use std::task::{Wake, Waker};
use std::thread::{self, JoinHandle, Thread};
use std::time::{Duration, Instant};

use amphora_api::replication::{Durability, QuorumPolicy, ReplicaConfig};
use amphora_api::{Consistency, Records as _, Refusal, Rev, Row, SqlResult, Statement, Tx, Write};
use amphora_engine::storage::MachineProfile;
use hyper_block::block::BlockFile;
use hyper_log::{
    Config as HyperLogConfig, Facts as HyperLogFacts, GroupLog, Log as HyperLog, LogOpener,
    LogStats, Waits as HyperLogWaits,
};

use crate::database::replicated::{RaftLog, retained_entries};
use crate::database::{AnswerMax, Database, LogDevice, WeakDatabase};
use crate::meter::Counters;
use crate::placement::copyset::{DomainKind, FailureDomain};
use crate::placement::shard_manager::{
    Capacity, Ceilings, GroupState, NodeState, Policy as PlacementPolicy, RebalanceAction, Usage,
    rebalance as rebalance_placement,
};
use crate::replication::ReplicaHandle;
use crate::reshard::directory::{Change, Directory, Proposal};
use crate::reshard::driver::{Action, Do, Failure, Reply};
use crate::reshard::holding::{Away, Fenced, Holding};
use crate::reshard::plan::{GroupLoad, NodeRoom, Weights};
use crate::reshard::{self, GroupId, NodeId, Pos, Span, position};
use crate::store::{Config, Engine, Refused, Store, Ticket};
use crate::striped::Striped;
use crate::xgroup::coordinator::Protocol as XGroupProtocol;
use crate::xgroup::sql::{
    AnswerAt as XGroupAnswerAt, Cluster as XGroupCluster, GroupMap as XGroupMap,
    Member as XGroupMember, OnRefused as XGroupOnRefused, Options as XGroupOptions,
    Route as XGroupRoute, prepare as prepare_xgroup,
};

/// A group: its store, what it holds, what the copy path's work has cost its writer, and what was
/// measured of it since [`Groups::measure`] last asked.
struct Group<E: Engine> {
    store: Store<E>,
    holding: Holding,
    costs: Arc<Mutex<Costs>>,
    window: Arc<Mutex<Window>>,
}

/// What a group's load is measured from between two [`Groups::measure`] calls: its meter's commit
/// time when last asked, and the positions written since, each weighted one a key.
#[derive(Debug, Default)]
struct Window {
    apply_us: u64,
    written: Weights,
}

impl<E: Engine> Clone for Group<E> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            holding: self.holding,
            costs: Arc::clone(&self.costs),
            window: Arc::clone(&self.window),
        }
    }
}

impl<E: Engine> Group<E> {
    fn new(store: Store<E>, holding: Holding) -> Self {
        Self {
            store,
            holding,
            costs: Arc::default(),
            window: Arc::default(),
        }
    }
}

/// The copy path's work on a group's writer (CP-T1.9): reading a span's keys, reading the keys a
/// run of the log changed, writing moved keys, sweeping.
#[derive(Debug, Clone, Copy)]
enum Work {
    Export,
    Changed,
    Import,
    Sweep,
}

/// What one kind of work has cost a group's writer, learned from every batch of it run there:
/// its units (positions read or swept, log entries replayed) and how long they held the writer;
/// the units of the last batch; and the most bytes a unit has held in memory in any batch (the
/// keys and rows it moved).
#[derive(Debug, Default, Clone, Copy)]
struct Cost {
    units: u64,
    ns: u64,
    last: u64,
    unit_bytes: u64,
}

impl Cost {
    fn ran(&mut self, units: u64, took: Duration, bytes: u64) {
        self.units = self.units.saturating_add(units);
        self.ns = self
            .ns
            .saturating_add(u64::try_from(took.as_nanos()).unwrap_or(u64::MAX));
        self.last = units;
        let per_unit = bytes.div_ceil(units.max(1));
        self.unit_bytes = self.unit_bytes.max(per_unit);
    }

    /// The units a batch takes to hold the writer about `target` ns, a commit's mean cost there
    /// (docs/design/reshard.md, decision "Batches learned where they run"): the target over the
    /// mean cost of a unit measured so far, at least one. Not yet measured, one unit, and from
    /// then on learned. No commit measured on the node (no write waits on it), the batch doubles
    /// from the last, as TCP's slow start probes (RFC 5681, section 3.1), so a batch's size is
    /// never picked. Either way no more units than `memory` bytes hold at `unit_bytes` a unit, the
    /// most a unit has held in a batch of this work here (decision "A batch bounded by the
    /// process's memory"): at least one unit, whatever a unit holds.
    fn within(&self, target: Option<u128>, memory: u64, unit_bytes: u64) -> u64 {
        let by_time = match target {
            Some(t) if self.units > 0 => {
                let n = t
                    .saturating_mul(u128::from(self.units))
                    .checked_div(u128::from(self.ns.max(1)))
                    .unwrap_or(1);
                u64::try_from(n).unwrap_or(u64::MAX).max(1)
            }
            Some(_) => 1,
            None => self.last.saturating_mul(2).max(1),
        };
        let by_memory = memory.checked_div(unit_bytes.max(1)).unwrap_or(1).max(1);
        by_time.min(by_memory)
    }
}

/// A group's [`Cost`] of each [`Work`].
#[derive(Debug, Default)]
struct Costs([Cost; 4]);

impl Costs {
    /// The most bytes a unit of any work has held here: what a sweep's position is bounded by,
    /// since the keys it sweeps are those this group's copies moved.
    fn unit_bytes(&self) -> u64 {
        self.0.iter().map(|c| c.unit_bytes).max().unwrap_or(0)
    }

    fn of(&mut self, work: Work) -> &mut Cost {
        let [export, changed, import, sweep] = &mut self.0;
        match work {
            Work::Export => export,
            Work::Changed => changed,
            Work::Import => import,
            Work::Sweep => sweep,
        }
    }
}

/// The router's directory and the groups on this node, read through [`Striped`]: a write checks and
/// hands over its batch under [`Striped::read`], and a change of a holding (a fence) is made under
/// [`Striped::change`], so every batch let in before a fence is in its group's writer's queue
/// before the fence is. A change puts a changed clone in its place, whose groups are the same ones
/// ([`Group`]'s clone).
struct Route<E: Engine> {
    directory: Directory,
    groups: BTreeMap<GroupId, Group<E>>,
    /// Groups retired here that the directory routed by doesn't yet show retired (an id it has
    /// given out, a group it no longer places): a create, release or retire asked of one again
    /// is answered as the driver's contract says, never by making an empty group. Kept in `book`
    /// ([`Book`]) with the directory routed by, before a retire is answered, so a restart keeps
    /// both; an id leaves it once a directory kept with it shows it retired, so it holds no more
    /// than the directory lags this node by.
    retired: BTreeSet<GroupId>,
    book: PathBuf,
}

impl<E: Engine> Clone for Route<E> {
    fn clone(&self) -> Self {
        Self {
            directory: self.directory.clone(),
            groups: self.groups.clone(),
            retired: self.retired.clone(),
            book: self.book.clone(),
        }
    }
}

impl<E: Engine> Route<E> {
    /// Whether `group` was retired, here or as the directory routed by shows it.
    fn was_retired(&self, group: GroupId) -> bool {
        self.retired.contains(&group) || shows_retired(&self.directory, group)
    }

    /// This route, `group` holding `holding` in it.
    fn with_holding(&self, group: GroupId, holding: Holding) -> Self {
        let mut next = self.clone();
        if let Some(held) = next.groups.get_mut(&group) {
            held.holding = holding;
        }
        next
    }
}

/// Whether `directory` shows `group` retired: its id given out and the group placed nowhere.
fn shows_retired(directory: &Directory, group: GroupId) -> bool {
    directory.given_out(group) && directory.node_of(group).is_none()
}

/// What a node keeps of the groups it retired (`Groups::on`'s `retired`): the directory routed by
/// when it was last kept, and the groups retired here that directory doesn't show retired. A
/// restart routes by the newer of it and the directory it is started by, so every group retired
/// here shows retired, by the one or by the other.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
struct Book {
    directory: Option<Directory>,
    retired: Vec<u64>,
}

/// The book kept in `book` (an empty one: no book yet, a node started now).
fn read_book(book: &Path) -> anyhow::Result<Book> {
    match std::fs::read(book) {
        Ok(bytes) => postcard::from_bytes(&bytes)
            .map_err(|_| anyhow::anyhow!("a book of retired groups that doesn't decode")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Book::default()),
        Err(e) => Err(e.into()),
    }
}

/// `directory` and the groups of `retired` it doesn't show retired, kept in `book`, replaced whole
/// and durable before it returns: those it keeps.
fn keep_book(
    book: &Path,
    directory: &Directory,
    retired: &BTreeSet<GroupId>,
) -> anyhow::Result<BTreeSet<GroupId>> {
    let left: BTreeSet<GroupId> = retired
        .iter()
        .copied()
        .filter(|g| !shows_retired(directory, *g))
        .collect();
    let kept = Book {
        directory: Some(directory.clone()),
        retired: left.iter().map(|g| g.0).collect(),
    };
    let bytes = postcard::to_allocvec(&kept)
        .map_err(|_| anyhow::anyhow!("a book of retired groups that doesn't encode"))?;
    reshard::replicated::replace(book, &bytes)?;
    Ok(left)
}

/// The old group's half of a copy or catch-up batch (CP-T1.9; docs/design/reshard.md, "Moves
/// across nodes"): what the new group's node asks of the old group's, answered by
/// [`Groups::serve`] there, at this node's own groups or through [`Peers`] at another's. Its
/// encoding is postcard's, by variant index: variants are only appended.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Pull {
    /// The next batch of a copy: at most `positions` of `rest` (none: the span is copied, only
    /// the log's head is asked). `first`: the operation's first, which holds the old group's log
    /// from the entry it is read at.
    Export {
        from: GroupId,
        rest: Option<Span>,
        first: bool,
        positions: u64,
    },
    /// The keys of `span` that `from`'s log entries after `after` changed, up to `upto`, at most
    /// `entries` of them.
    Changed {
        from: GroupId,
        after: reshard::Seq,
        upto: reshard::Seq,
        span: Span,
        entries: u64,
    },
}

impl Pull {
    /// The old group it asks.
    #[must_use]
    pub fn from(&self) -> GroupId {
        match *self {
            Self::Export { from, .. } | Self::Changed { from, .. } => from,
        }
    }
}

/// A [`Pull`]'s answer.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Pulled {
    Exported(crate::store::Exported),
    /// None: the old group's log no longer reaches back to `after`.
    Changed(Option<crate::store::Changed>),
    /// The old group isn't on the node asked.
    NoGroup,
}

/// The channel from a node's groups to the other nodes' (CP-T1.9): how a move's new group reads
/// the old one on another node.
pub trait Peers {
    /// `pull`, answered by `node`'s groups ([`Groups::serve`] there) by `until`. An error is the
    /// channel's: the driver asks the action again.
    fn pull(&self, node: NodeId, pull: &Pull, until: Instant) -> anyhow::Result<Pulled>;
}

/// The peers of a node that has none: a pull to another node finds no group there.
#[derive(Debug, Clone, Copy, Default)]
pub struct Alone;

impl Peers for Alone {
    fn pull(&self, _: NodeId, _: &Pull, _: Instant) -> anyhow::Result<Pulled> {
        Ok(Pulled::NoGroup)
    }
}

/// A store in groups: cheap to clone, usable from any thread; clones share one route.
pub struct Groups<E: Engine> {
    route: Arc<Striped<Route<E>>>,
    config: Config,
    /// The bytes a copy-path batch may hold in memory ([`batch_memory`]).
    memory: u64,
}

impl<E: Engine> Clone for Groups<E> {
    fn clone(&self) -> Self {
        Self {
            route: Arc::clone(&self.route),
            config: self.config,
            memory: self.memory,
        }
    }
}

/// A batch handed to a group's writer: [`Groups::durable`] says what became of it.
#[derive(Debug, Clone)]
pub struct GroupTicket {
    group: GroupId,
    ticket: Ticket,
}

impl GroupTicket {
    /// The group its batch went to.
    #[must_use]
    pub fn group(&self) -> GroupId {
        self.group
    }
}

/// The positions of the keys `rows` route by ([`Engine::routes`]), in bytes.
fn routes<E: Engine>(rows: &[E::Row]) -> Vec<Pos> {
    let mut positions = Vec::with_capacity(rows.len());
    for row in rows {
        E::routes(row, &mut |key| positions.push(reshard::position_of(key)));
    }
    positions
}

/// `node`'s room for groups' writers as this process measures it: the cores the operating system
/// lets it run on ([`std::thread::available_parallelism`]), one if it can't say (CP-T1.9; decision
/// "Load from the store's meter").
#[must_use]
pub fn room(node: NodeId) -> NodeRoom {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    NodeRoom {
        node,
        cores: u64::try_from(cores).unwrap_or(u64::MAX),
    }
}

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

#[inline]
fn fnv_extend(mut h: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        h = (h ^ u64::from(b)).wrapping_mul(FNV_PRIME);
    }
    h
}

/// FNV-1a: a key's position stays put from build to build and machine to machine.
pub(crate) fn fnv_bytes(key: &[u8]) -> u64 {
    fnv_extend(FNV_OFFSET, key)
}

/// Exact [`reshard::position_of`] of [`reshard::row_key(namespace, family, key)`] computed in one
/// streaming pass with zero heap allocation (`data-structures-first`).
#[inline]
pub(crate) fn position_of_row_key(namespace: &str, family: &str, key: &[u8]) -> Option<Pos> {
    let ns_len = u32::try_from(namespace.len()).ok()?;
    let fam_len = u32::try_from(family.len()).ok()?;
    let mut h = fnv_extend(FNV_OFFSET, &ns_len.to_le_bytes());
    h = fnv_extend(h, namespace.as_bytes());
    h = fnv_extend(h, &fam_len.to_le_bytes());
    h = fnv_extend(h, family.as_bytes());
    h = fnv_extend(h, key);
    h ^= h.wrapping_shr(33);
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h.wrapping_shr(33);
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    Some(h ^ h.wrapping_shr(33))
}

/// A directory of `n` groups (at least one) on `node`, the `i`th holding the `i`th of `n` equal
/// runs of positions, made by splits from the one group every database starts as: the same changes
/// the directory group's log carries, so it is a directory like any other.
pub fn even(node: NodeId, n: usize) -> Result<Directory, reshard::Refused> {
    let mut directory = Directory::new(node);
    let n = u128::try_from(n.max(1)).map_err(|_| reshard::Refused::Invalid("too many groups"))?;
    let mut last = GroupId(0);
    for i in 1..n {
        let at = i
            .checked_shl(64)
            .and_then(|i| i.checked_div(n))
            .and_then(|at| Pos::try_from(at).ok())
            .ok_or(reshard::Refused::Invalid("a cut past the last position"))?;
        let begin = directory.propose(&Proposal::Split { group: last, at })?;
        let Change::Begin { op, .. } = &begin else {
            return Err(reshard::Refused::Invalid("a proposal begins an operation"));
        };
        let (id, made) = (op.id, op.to);
        for change in [
            begin,
            Change::Cutover(id),
            Change::Flip(id),
            Change::End(id),
        ] {
            directory.apply(&change)?;
        }
        last = made;
    }
    Ok(directory)
}

/// The bytes a copy-path batch may hold in memory, given the bytes the process may use
/// ([`crate::memory::limit`], measured where it runs: its control groups' limits and its machine's
/// memory; none where the system doesn't say): the budget the process sets aside for what its
/// databases hold in memory at once, its pool of pages (docs/design/store.md, decision 26, with
/// that decision's fallback where the system doesn't say). A batch's keys and rows are such data,
/// read out of one group and written into another (docs/design/reshard.md, decision "A batch
/// bounded by the process's memory").
fn batch_memory(limit: Option<u64>) -> u64 {
    u64::try_from(crate::db::default_pages(limit))
        .unwrap_or(u64::MAX)
        .saturating_mul(crate::db::PAGE_BYTES)
}

/// The bytes `moved` holds in memory: each key and its rows.
fn moved_bytes(moved: &[crate::store::Moved]) -> u64 {
    moved
        .iter()
        .map(|m| {
            let rows = m.rows.as_ref().map_or(0, Vec::len);
            let size = std::mem::size_of::<crate::store::Moved>()
                .saturating_add(m.key.len())
                .saturating_add(rows);
            u64::try_from(size).unwrap_or(u64::MAX)
        })
        .fold(0u64, u64::saturating_add)
}

/// `holding` as an engine keeps it.
fn encode(holding: &Holding) -> anyhow::Result<Vec<u8>> {
    postcard::to_allocvec(holding).map_err(|_| anyhow::anyhow!("a holding that doesn't encode"))
}

/// The holding `engine` keeps, or, if it keeps none (a group made now), one holding `first`, kept
/// before the group takes anything.
fn kept<E: Engine>(engine: &mut E, first: Option<Span>) -> anyhow::Result<Holding> {
    if let Some(bytes) = engine.holding()? {
        return postcard::from_bytes(&bytes)
            .map_err(|_| anyhow::anyhow!("a kept holding that doesn't decode"));
    }
    let holding = Holding::owning(first);
    engine.keep_holding(&encode(&holding)?)?;
    Ok(holding)
}

impl<E: Engine> Groups<E> {
    /// `groups` stores (at least one) over equal runs of positions ([`even`]), the `i`th started
    /// on `engine(i)` with `config`, the groups retired here kept in `retired` ([`Groups::on`]).
    pub fn start(
        groups: usize,
        config: Config,
        retired: &Path,
        mut engine: impl FnMut(usize) -> anyhow::Result<E>,
    ) -> anyhow::Result<Self> {
        let directory = even(NodeId(0), groups)?;
        Self::on(NodeId(0), &directory, config, retired, |g| {
            engine(usize::try_from(g.0).map_err(|_| anyhow::anyhow!("group {g:?}"))?)
        })
    }

    /// A store for each group `directory` places on `node`, started on `engine(group)` with
    /// `config`, each holding what its engine kept, or, if it kept nothing (a group made now), its
    /// span. The groups it places on other nodes are theirs: a key of one is refused here
    /// ([`Away::Elsewhere`]), and a move pulls from one through [`Peers`].
    /// `retired` is the file this node keeps the groups retired here in (one per node; none yet:
    /// a node started now): a group retired before a restart stays retired after it.
    pub fn on(
        node: NodeId,
        directory: &Directory,
        config: Config,
        retired: &Path,
        mut engine: impl FnMut(GroupId) -> anyhow::Result<E>,
    ) -> anyhow::Result<Self> {
        directory.check()?;
        let book = retired.to_path_buf();
        let kept_book = read_book(&book)?;
        let retired: BTreeSet<GroupId> = kept_book.retired.into_iter().map(GroupId).collect();
        // The directory routed by before a restart, if it is newer than the one started by: a
        // router never goes back past what it routed by.
        let directory = match kept_book.directory {
            Some(d) if d.generation() > directory.generation() => {
                d.check()?;
                d
            }
            _ => directory.clone(),
        };
        let directory = &directory;
        let mut groups = BTreeMap::new();
        for (group, on) in directory.groups() {
            if on != node || retired.contains(&group) {
                continue;
            }
            let mut engine = engine(group)?;
            let holding = kept(&mut engine, directory.span_of(group))?;
            let store = Store::start(engine, config)?;
            groups.insert(group, Group::new(store, holding));
        }
        let route = Route {
            directory: directory.clone(),
            groups,
            retired,
            book,
        };
        Ok(Self {
            route: Arc::new(Striped::new(route)),
            config,
            memory: batch_memory(crate::memory::limit()),
        })
    }

    /// Route by `directory` from now on, if it is newer than the one routed by: the directory
    /// group's, as this member has applied it.
    pub fn route(&self, directory: &Directory) -> Result<(), reshard::Refused> {
        directory.check()?;
        let route = self.route.change();
        if directory.generation() > route.directory.generation() {
            let mut next = Route::clone(&route);
            next.directory = directory.clone();
            // The groups the directory now shows retired leave the book, kept with it. If it
            // can't be kept, the book keeps the older directory with them all, which is as true:
            // they leave at the next directory.
            let shown = next.retired.iter().any(|g| shows_retired(directory, *g));
            if shown && let Ok(left) = keep_book(&next.book, directory, &next.retired) {
                next.retired = left;
            }
            route.publish(next);
        }
        Ok(())
    }

    /// The generation of the directory routed by.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.route.read().directory.generation()
    }

    /// A new group (the driver's `Do::Create`), holding nothing until an operation hands it a
    /// span (or what its engine kept, if it is made again after a restart), its store started on
    /// `engine`. Making one that is here already does nothing, and one that was retired is refused.
    pub fn create(
        &self,
        group: GroupId,
        engine: impl FnOnce() -> anyhow::Result<E>,
    ) -> anyhow::Result<()> {
        let made = self.make(group, engine)?;
        let retired = reshard::Refused::Invalid("a retired group is never made again");
        anyhow::ensure!(made, retired);
        Ok(())
    }

    /// [`Groups::create`], answering whether `group` is here now: not where it was retired. Looked
    /// up with the route held for the change, so a retire is wholly before it or wholly after.
    fn make(
        &self,
        group: GroupId,
        engine: impl FnOnce() -> anyhow::Result<E>,
    ) -> anyhow::Result<bool> {
        let route = self.route.change();
        if route.was_retired(group) {
            return Ok(false);
        }
        if route.groups.contains_key(&group) {
            return Ok(true);
        }
        let mut engine = engine()?;
        let holding = kept(&mut engine, None)?;
        let store = Store::start(engine, self.config)?;
        let mut next = Route::clone(&route);
        next.groups.insert(group, Group::new(store, holding));
        route.publish(next);
        Ok(true)
    }

    /// `f` on `group`'s holding: how the shell carries out a driver's action at the group (its
    /// receive, copy and catch-up progress, fence, activate, release, unfence or discard). What
    /// `f` changes is kept by the group's engine, after every batch let in before it and durable
    /// with them, before the group acts on it; if it can't be kept (or not by `until`), the group
    /// holds what it held, and the driver asks again (each action is idempotent at its group).
    /// With the route held for the change, so no batch is let in between. A refusal of `f` is a
    /// [`reshard::Refused`] in the error.
    pub fn hold<T>(
        &self,
        group: GroupId,
        until: Instant,
        f: impl FnOnce(&mut Holding) -> Result<T, reshard::Refused>,
    ) -> anyhow::Result<T> {
        let route = self.route.change();
        let held = route
            .groups
            .get(&group)
            .ok_or(reshard::Refused::NoGroup(group))?;
        let mut next = held.holding;
        let out = f(&mut next)?;
        if next != held.holding {
            let bytes = encode(&next)?;
            held.store.run(until, move |e| e.keep_holding(&bytes))?;
            let next = route.with_holding(group, next);
            route.publish(next);
        }
        Ok(out)
    }

    /// The store of `group`, if it is on this node.
    fn store_of(&self, group: GroupId) -> Option<Store<E>> {
        let route = self.route.read();
        route.groups.get(&group).map(|g| g.store.clone())
    }

    /// Of `found`, the groups whose files the caller found on this node, those retired: retired
    /// here, or shown retired by the directory routed by, and not held here (CP-T1.9;
    /// docs/design/reshard.md, decision "A retired group's files"). This node never opens one of
    /// them again (a restart doesn't start it, and a create asked of it again is refused), so the
    /// caller, who knows where a group's files are, deletes theirs. A group of `found` that is
    /// held here, being made, or never given out isn't named.
    #[must_use]
    pub fn retired_of(&self, found: impl IntoIterator<Item = GroupId>) -> Vec<GroupId> {
        let route = self.route.read();
        found
            .into_iter()
            .filter(|g| !route.groups.contains_key(g) && route.was_retired(*g))
            .collect()
    }

    /// The holding `group` answers from now, if it is on this node.
    #[must_use]
    pub fn holding_of(&self, group: GroupId) -> Option<Holding> {
        let route = self.route.read();
        route.groups.get(&group).map(|g| g.holding)
    }

    /// Carries out a driver's action at this node's groups and answers it (CP-T1.9; the shell of
    /// docs/design/reshard.md, "What is left"): a group's holding through [`Groups::hold`], kept
    /// before it is acted on; a copy or catch-up batch read on the old group's writer, after every
    /// batch handed to it before, and written to the new group's in one transaction; a fence as
    /// an entry of the group's own log, numbered on its writer, so every batch let in before it
    /// is in the log before it. `engine` starts a group's engine (`Do::Create`). A copy or catch-up
    /// is carried at the new group's node and reads the old group through a [`Pull`]: answered
    /// here if the old group is here, else by the node the directory routed by places it on,
    /// through `peers` (a move). A group on no node asked is [`Failure::NoGroup`].
    ///
    /// A batch is as many positions (copy, sweep) or log entries (catch-up) as hold each writer
    /// it runs on about as long as a commit there does, learned from the batches run on it before
    /// ([`Cost::within`]), so a batch delays a write no longer than a commit of its own. An error
    /// is the group's (its engine or its writer): the driver asks again
    /// ([`reshard::driver::Driver::restarted`]).
    pub fn carry(
        &self,
        action: &Action,
        until: Instant,
        peers: &dyn Peers,
        engine: impl FnOnce(GroupId) -> anyhow::Result<E>,
    ) -> anyhow::Result<Reply> {
        let op = action.op;
        let refused = |e: anyhow::Error| match e.downcast::<reshard::Refused>() {
            Ok(reshard::Refused::NoGroup(_)) => Ok(Reply::Failed(Failure::NoGroup)),
            Ok(r) => Ok(Reply::Failed(Failure::Refused(r))),
            Err(e) => Err(e),
        };
        match action.what {
            Do::Create { group, .. } => {
                if self.make(group, || engine(group))? {
                    Ok(Reply::Created)
                } else {
                    Ok(Reply::Failed(Failure::Refused(reshard::Refused::Ended(op))))
                }
            }
            Do::Copy { from, to, span } => {
                if self.store_of(to).is_none() {
                    return Ok(Reply::Failed(Failure::NoGroup));
                }
                let progress = match self.hold(to, until, |h| h.receive(op, span)) {
                    Ok(p) => p,
                    Err(e) => return refused(e),
                };
                let rest = match progress.copied {
                    Some(p) if p >= span.hi() => None,
                    Some(p) => p.checked_add(1).and_then(|lo| Span::new(lo, span.hi())),
                    None => Some(span),
                };
                let pull = Pull::Export {
                    from,
                    rest,
                    first: progress.first_at.is_none(),
                    positions: self.batch(to, Work::Import),
                };
                let exported = match self.pull(peers, &pull, until)? {
                    Pulled::Exported(exported) => exported,
                    Pulled::NoGroup => return Ok(Reply::Failed(Failure::NoGroup)),
                    Pulled::Changed(_) => anyhow::bail!("a copy's pull answered as a catch-up's"),
                };
                let units = u64::try_from(exported.keys.len())
                    .unwrap_or(u64::MAX)
                    .max(1);
                let bytes = moved_bytes(&exported.keys);
                let dst = self.store_of(to).ok_or(reshard::Refused::NoGroup(to))?;
                let at = exported.at;
                let (last, done) = (exported.last, exported.done);
                if !exported.keys.is_empty() {
                    let keys = exported.keys;
                    let took = dst.run(until, move |e| {
                        let began = Instant::now();
                        e.import(&keys)?;
                        Ok(began.elapsed())
                    })?;
                    self.ran(to, Work::Import, units, took, bytes);
                }
                match self.hold(to, until, |h| h.copied(op, last, done, at)) {
                    Ok(progress) => Ok(Reply::Copied { progress, head: at }),
                    Err(e) => refused(e),
                }
            }
            Do::Replay {
                from,
                to,
                span,
                upto,
            } => {
                let Some(dst) = self.store_of(to) else {
                    return Ok(Reply::Failed(Failure::NoGroup));
                };
                let Some(incoming) = self
                    .holding_of(to)
                    .and_then(|h| h.incoming())
                    .filter(|i| i.op == op)
                else {
                    return Ok(Reply::Failed(Failure::Refused(reshard::Refused::Ended(op))));
                };
                let after = incoming.progress.replayed;
                let pull = Pull::Changed {
                    from,
                    after,
                    upto,
                    span,
                    entries: self.batch(to, Work::Import),
                };
                let changed = match self.pull(peers, &pull, until)? {
                    Pulled::Changed(Some(changed)) => changed,
                    Pulled::Changed(None) => return Ok(Reply::Failed(Failure::LogGone)),
                    Pulled::NoGroup => return Ok(Reply::Failed(Failure::NoGroup)),
                    Pulled::Exported(_) => anyhow::bail!("a catch-up's pull answered as a copy's"),
                };
                let (through, head) = (changed.through, changed.head);
                let units = through.saturating_sub(after).max(1);
                let bytes = moved_bytes(&changed.keys);
                if !changed.keys.is_empty() {
                    let keys = changed.keys;
                    let took = dst.run(until, move |e| {
                        let began = Instant::now();
                        e.import(&keys)?;
                        Ok(began.elapsed())
                    })?;
                    self.ran(to, Work::Import, units, took, bytes);
                }
                match self.hold(to, until, |h| h.replayed(op, through)) {
                    Ok(progress) => Ok(Reply::Replayed { progress, head }),
                    Err(e) => refused(e),
                }
            }
            Do::Fence { group, span } => match self.fence(group, op, span, until) {
                Ok(at) => Ok(Reply::Fenced { at }),
                Err(e) => refused(e),
            },
            Do::Activate { group } => match self.hold(group, until, |h| h.activate(op)) {
                Ok(()) => Ok(Reply::Activated),
                Err(e) => refused(e),
            },
            Do::Unfence { group } => {
                let Some(store) = self.store_of(group) else {
                    return Ok(Reply::Unfenced);
                };
                if let Err(e) = self.hold(group, until, |h| h.unfence(op)) {
                    return refused(e);
                }
                store.run(until, |e| e.keep_log(None))?;
                Ok(Reply::Unfenced)
            }
            Do::Release { group, span } | Do::Discard { group, span } => {
                let release = matches!(action.what, Do::Release { .. });
                let Some(store) = self.store_of(group) else {
                    // A retired group held nothing when it was retired: a release asked of it
                    // again is done. A group never made has nothing to discard.
                    let retired = {
                        let route = self.route.read();
                        route.retired.contains(&group) || route.directory.given_out(group)
                    };
                    return Ok(match (release, retired) {
                        (true, true) => Reply::Released { done: true },
                        (true, false) => Reply::Failed(Failure::NoGroup),
                        (false, _) => Reply::Discarded { done: true },
                    });
                };
                let r = if release {
                    self.hold(group, until, |h| h.release(op))
                } else {
                    self.hold(group, until, |h| h.discard(op))
                };
                if let Err(e) = r {
                    return refused(e);
                }
                let holding = self
                    .holding_of(group)
                    .ok_or(reshard::Refused::NoGroup(group))?;
                let batch = self.batch(group, Work::Sweep);
                let positions = usize::try_from(batch).unwrap_or(usize::MAX);
                let (done, took) = store.run(until, move |e| {
                    let began = Instant::now();
                    if release {
                        e.keep_log(None)?;
                    }
                    let done = e.sweep(span, positions, &|pos| holding.garbage(pos))?;
                    Ok((done, began.elapsed()))
                })?;
                self.ran(group, Work::Sweep, batch, took, 0);
                Ok(if release {
                    Reply::Released { done }
                } else {
                    Reply::Discarded { done }
                })
            }
            Do::Retire { group } => {
                let route = self.route.change();
                if let Some(held) = route.groups.get(&group) {
                    let h = held.holding;
                    if h.owned().is_some() || h.incoming().is_some() || h.fenced().is_some() {
                        return Ok(Reply::Failed(Failure::Refused(reshard::Refused::Invalid(
                            "a group retired while it holds a span",
                        ))));
                    }
                }
                // Kept before the group goes and it is answered, with the directory routed by: a
                // create asked again after a restart is refused, never made an empty group,
                // whatever directory the node is started by. If it can't be kept, the group stays
                // and the driver asks again.
                let mut next = Route::clone(&route);
                next.retired.insert(group);
                next.retired = keep_book(&next.book, &next.directory, &next.retired)?;
                next.groups.remove(&group);
                route.publish(next);
                Ok(Reply::Retired)
            }
        }
    }

    /// Answers `pull` at this node's old group (CP-T1.9): its half of a copy or catch-up batch,
    /// for a new group here or on another node. A copy's batch is read on the group's writer, and
    /// the operation's first holds the group's log from the entry it is read at, on the same turn,
    /// so no entry catch-up needs is let go between them. A batch is the fewer of the units asked
    /// and those that hold this writer about as long as a commit does ([`Cost::within`]), so the
    /// old group's writes wait no longer for it whichever node asks. A group not here is
    /// [`Pulled::NoGroup`].
    pub fn serve(&self, pull: &Pull, until: Instant) -> anyhow::Result<Pulled> {
        self.serve_within(pull, until, u64::MAX)
    }

    /// [`Groups::serve`], its batch also no more units than `bytes` hold at the most a unit of
    /// that work has held here: a channel's bound on one answer (the owner transport's frame,
    /// [`crate::transport::Node`]), so a batch the channel can't carry is never read.
    pub fn serve_within(&self, pull: &Pull, until: Instant, bytes: u64) -> anyhow::Result<Pulled> {
        let from = pull.from();
        let Some(src) = self.store_of(from) else {
            return Ok(Pulled::NoGroup);
        };
        match *pull {
            Pull::Export {
                rest,
                first,
                positions,
                ..
            } => {
                let batch = positions.min(self.batch_within(from, Work::Export, bytes));
                let positions = usize::try_from(batch).unwrap_or(usize::MAX);
                let (exported, took) = src.run(until, move |e| {
                    let began = Instant::now();
                    let head = e.head()?;
                    if first {
                        e.keep_log(Some(head))?;
                    }
                    let exported = match rest {
                        Some(rest) => e.export(rest, positions)?,
                        None => crate::store::Exported {
                            keys: Vec::new(),
                            at: head,
                            last: None,
                            done: true,
                        },
                    };
                    Ok((exported, began.elapsed()))
                })?;
                let units = u64::try_from(exported.keys.len())
                    .unwrap_or(u64::MAX)
                    .max(1);
                self.ran(from, Work::Export, units, took, moved_bytes(&exported.keys));
                Ok(Pulled::Exported(exported))
            }
            Pull::Changed {
                after,
                upto,
                span,
                entries,
                ..
            } => {
                let entries = entries.min(self.batch_within(from, Work::Changed, bytes));
                let (changed, took) = src.run(until, move |e| {
                    let began = Instant::now();
                    let changed = e.changed(after, upto, span, entries)?;
                    Ok((changed, began.elapsed()))
                })?;
                if let Some(c) = &changed {
                    let units = c.through.saturating_sub(after).max(1);
                    self.ran(from, Work::Changed, units, took, moved_bytes(&c.keys));
                }
                Ok(Pulled::Changed(changed))
            }
        }
    }

    /// `pull` answered where its old group is: here, or the node the directory routed by places
    /// it on, through `peers`; [`Pulled::NoGroup`] if it is on no node.
    fn pull(&self, peers: &dyn Peers, pull: &Pull, until: Instant) -> anyhow::Result<Pulled> {
        let from = pull.from();
        if self.store_of(from).is_some() {
            return self.serve(pull, until);
        }
        let node = self.route.read().directory.node_of(from);
        match node {
            Some(node) => peers.pull(node, pull, until),
            None => Ok(Pulled::NoGroup),
        }
    }

    /// `group` fences `span` for `op`: the fence's entry numbered on the group's writer, after
    /// every batch let in before it (with the route held for the change, so none is let in
    /// between), and the holding kept as that entry. The entry's number.
    fn fence(
        &self,
        group: GroupId,
        op: reshard::OpId,
        span: Span,
        until: Instant,
    ) -> anyhow::Result<reshard::Seq> {
        let route = self.route.change();
        let held = route
            .groups
            .get(&group)
            .ok_or(reshard::Refused::NoGroup(group))?;
        let holding = held.holding;
        let (at, kept) = held.store.run(until, move |e| {
            let mut next = holding;
            let next_entry = e
                .head()?
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("the log's entries ran out"))?;
            match next.fence(op, span, next_entry)? {
                Fenced::Already(at) => Ok((at, None)),
                Fenced::New(at) => {
                    e.keep_holding(&encode(&next)?)?;
                    Ok((at, Some(next)))
                }
            }
        })?;
        if let Some(kept) = kept {
            let next = route.with_holding(group, kept);
            route.publish(next);
        }
        Ok(at)
    }

    /// The units of `work` a batch on `group`'s writer takes ([`Cost::within`]): to hold it
    /// about as long as a commit of its own does, or, if it has committed nothing yet, a commit
    /// of this node's groups (one disk, one machine).
    fn batch(&self, group: GroupId, work: Work) -> u64 {
        self.batch_within(group, work, u64::MAX)
    }

    /// [`Groups::batch`], held to `bytes` as well as to the process's memory.
    fn batch_within(&self, group: GroupId, work: Work, bytes: u64) -> u64 {
        let route = self.route.read();
        let mean = |c: &Counters| {
            u128::from(c.apply_us)
                .saturating_mul(1000)
                .checked_div(u128::from(c.commits))
        };
        let Some(held) = route.groups.get(&group) else {
            return 1;
        };
        let target = mean(&held.store.counters()).or_else(|| {
            let (mut us, mut commits) = (0u64, 0u64);
            for g in route.groups.values() {
                let c = g.store.counters();
                us = us.saturating_add(c.apply_us);
                commits = commits.saturating_add(c.commits);
            }
            mean(&Counters {
                commits,
                apply_us: us,
                ..Counters::default()
            })
        });
        let mut costs = held.costs.lock().unwrap_or_else(PoisonError::into_inner);
        // A sweep holds the keys it deletes, which this group's copies moved: a position of it
        // holds no more than the most a moved one held here.
        let unit_bytes = match work {
            Work::Sweep => costs.unit_bytes(),
            _ => costs.of(work).unit_bytes,
        };
        costs
            .of(work)
            .within(target, self.memory.min(bytes), unit_bytes)
    }

    /// `units` of `work`, holding `bytes` in memory, held `group`'s writer for `took`.
    fn ran(&self, group: GroupId, work: Work, units: u64, took: Duration, bytes: u64) {
        let route = self.route.read();
        if let Some(held) = route.groups.get(&group) {
            let mut costs = held.costs.lock().unwrap_or_else(PoisonError::into_inner);
            costs.of(work).ran(units, took, bytes);
        }
    }

    /// How many groups are on this node.
    #[must_use]
    pub fn len(&self) -> usize {
        self.route.read().groups.len()
    }

    /// Whether no group is on this node (every group's span has moved to other nodes).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The group the directory routed by places `key` in (none only of a directory broken in
    /// memory, which [`Groups::route`] never takes).
    #[must_use]
    pub fn group(&self, key: &str) -> Option<GroupId> {
        self.group_of(key.as_bytes())
    }

    /// [`Groups::group`] of a key in bytes, as [`Engine::routes`] gives them.
    #[must_use]
    pub fn group_of(&self, key: &[u8]) -> Option<GroupId> {
        let route = self.route.read();
        route.directory.owner(reshard::position_of(key))
    }

    /// The store of the group `positions` all route to, once its holding answers every one of
    /// them: under this thread's stripe of the route, held while `then` hands the batch over.
    fn routed<T>(
        &self,
        mut positions: impl Iterator<Item = Pos>,
        then: impl FnOnce(GroupId, &Store<E>) -> Result<T, Refused>,
    ) -> Result<T, Refused> {
        let route = self.route.read();
        let first = positions.next().unwrap_or(0);
        let group = route.directory.owner(first).ok_or(Refused::Groups)?;
        // A group the directory places on another node doesn't answer here.
        let held = route
            .groups
            .get(&group)
            .ok_or(Refused::Away(Away::Elsewhere))?;
        held.holding.answers(first).map_err(Refused::Away)?;
        for pos in positions {
            if route.directory.owner(pos) != Some(group) {
                return Err(Refused::Groups);
            }
            held.holding.answers(pos).map_err(Refused::Away)?;
        }
        then(group, &held.store)
    }

    fn at<T>(&self, group: GroupId, then: impl FnOnce(&Store<E>) -> T) -> Result<T, Refused> {
        let route = self.route.read();
        let held = route.groups.get(&group).ok_or(Refused::Groups)?;
        Ok(then(&held.store))
    }

    /// `positions`, handed to `group`'s writer, kept in its window for the load's cut: at most as
    /// many entries as the process's memory for batches ([`batch_memory`]) holds, shared among
    /// this node's groups (decision "Load from the store's meter").
    fn wrote(&self, group: GroupId, positions: &[Pos]) {
        let route = self.route.read();
        let Some(held) = route.groups.get(&group) else {
            return;
        };
        let entry = u64::try_from(std::mem::size_of::<(Pos, u64)>()).unwrap_or(u64::MAX);
        let shares = u64::try_from(route.groups.len()).unwrap_or(u64::MAX).max(1);
        let most = self
            .memory
            .checked_div(entry.saturating_mul(shares))
            .unwrap_or(0);
        let most = usize::try_from(most).unwrap_or(usize::MAX);
        let mut window = held.window.lock().unwrap_or_else(PoisonError::into_inner);
        for pos in positions {
            window.written.add(*pos, 1, most);
        }
    }

    /// What each group on this node was measured doing since the last call, for
    /// [`crate::reshard::plan::plan`] (CP-T1.9; docs/design/reshard.md, decision "Load from the
    /// store's meter"): its load, the time its writer spent committing ([`Counters::apply_us`]);
    /// the load's cut, where the keys written to it fall half each side; and its size, the bytes
    /// its engine says its rows hold ([`Engine::bytes`], asked on its writer; none: 0). Each call
    /// starts the next window, so the window is the time between planner runs, and the shares the
    /// plan compares don't depend on its length. Its size cut is where its engine's rows fall about
    /// half each side ([`Engine::size_cut`], asked on its writer with its size; decision "The size
    /// cut from the B-tree's middle key").
    pub fn measure(&self, until: Instant) -> anyhow::Result<Vec<GroupLoad>> {
        type Measured<E> = (GroupId, Store<E>, Arc<Mutex<Window>>);
        let held: Vec<Measured<E>> = {
            let route = self.route.read();
            route
                .groups
                .iter()
                .map(|(g, h)| (*g, h.store.clone(), Arc::clone(&h.window)))
                .collect()
        };
        let mut out = Vec::with_capacity(held.len());
        for (group, store, window) in held {
            let (bytes, by_size) = store.run(until, |e| Ok((e.bytes()?, e.size_cut()?)))?;
            let bytes = bytes.unwrap_or(0);
            let now = store.counters().apply_us;
            let mut window = window.lock().unwrap_or_else(PoisonError::into_inner);
            let load = now.saturating_sub(window.apply_us);
            window.apply_us = now;
            let written = std::mem::take(&mut window.written);
            out.push(GroupLoad {
                group,
                bytes,
                load,
                by_size,
                by_load: written.cut(),
            });
        }
        Ok(out)
    }

    /// [`Store::put`] to the rows' group.
    pub fn put(&self, rows: Vec<E::Row>) -> Result<GroupTicket, Refused> {
        let positions = routes::<E>(&rows);
        let ticket = self.routed(positions.iter().copied(), |group, store| {
            let ticket = store.put(rows)?;
            Ok(GroupTicket { group, ticket })
        })?;
        self.wrote(ticket.group, &positions);
        Ok(ticket)
    }

    /// [`Store::put_wait`] to the rows' group. It waits for room under its stripe of the route, so
    /// a fence waits for it too, no longer than `until`.
    pub fn put_wait(&self, rows: Vec<E::Row>, until: Instant) -> Result<GroupTicket, Refused> {
        let positions = routes::<E>(&rows);
        let ticket = self.routed(positions.iter().copied(), |group, store| {
            let ticket = store.put_wait(rows, until)?;
            Ok(GroupTicket { group, ticket })
        })?;
        self.wrote(ticket.group, &positions);
        Ok(ticket)
    }

    /// [`Store::put_then`] to the rows' group.
    pub fn put_then(
        &self,
        rows: Vec<E::Row>,
        until: Instant,
        then: impl FnOnce(Result<(), Refused>) + Send + 'static,
    ) -> Result<GroupTicket, Refused> {
        let positions = routes::<E>(&rows);
        let ticket = self.routed(positions.iter().copied(), |group, store| {
            let ticket = store.put_then(rows, until, then)?;
            Ok(GroupTicket { group, ticket })
        })?;
        self.wrote(ticket.group, &positions);
        Ok(ticket)
    }

    /// [`Store::durable`] in the ticket's group.
    pub fn durable(&self, ticket: &GroupTicket, until: Instant) -> Result<(), Refused> {
        let store = self.at(ticket.group, Store::clone)?;
        store.durable(&ticket.ticket, until)
    }

    /// [`Store::sync`] in every group: everything handed over so far, settled and durable.
    pub fn sync(&self, until: Instant) -> Result<(), Refused> {
        self.stores().iter().try_for_each(|s| s.sync(until))
    }

    /// [`Store::read`] in `key`'s group, once its writes handed over before are committed. It
    /// reads under its stripe of the route, so no fence and flip can pass it and leave it reading
    /// a span its group no longer holds.
    pub fn read<T: Send + 'static>(
        &self,
        key: &str,
        until: Instant,
        f: impl FnOnce(&mut E::Reader) -> anyhow::Result<T>,
        on_writer: impl FnOnce(&mut E) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        self.read_routed(key.as_bytes(), Some(key), until, f, on_writer)
    }

    /// [`Store::read`] in the group of `route` (a key in bytes, as [`Engine::routes`] gives
    /// them), once the writes of `key` handed to it before are committed (none: every write
    /// handed to it before), under its stripe of the route as [`Groups::read`] is.
    pub fn read_routed<T: Send + 'static>(
        &self,
        route: &[u8],
        key: Option<&str>,
        until: Instant,
        f: impl FnOnce(&mut E::Reader) -> anyhow::Result<T>,
        on_writer: impl FnOnce(&mut E) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        self.routed(std::iter::once(reshard::position_of(route)), |_, store| {
            Ok(store.read(key, until, f, on_writer))
        })?
    }

    /// [`Store::read_committed`] in `key`'s group: what is committed there now.
    pub fn read_committed<T: Send + 'static>(
        &self,
        key: &str,
        until: Instant,
        f: impl FnOnce(&mut E::Reader) -> anyhow::Result<T>,
        on_writer: impl FnOnce(&mut E) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        self.routed(std::iter::once(position(key)), |_, store| {
            Ok(store.read_committed(until, f, on_writer))
        })?
    }

    /// Every group's store on this node, in group order.
    fn stores(&self) -> Vec<Store<E>> {
        let route = self.route.read();
        route.groups.values().map(|g| g.store.clone()).collect()
    }

    /// `f` on a reader of every group (or `on_writer` on a group's writer while it has none), once
    /// each group's writes handed over before are committed (`committed`: on what each has
    /// committed now, waiting for none): one answer a group, in group order.
    pub fn read_each<T: Send + 'static>(
        &self,
        until: Instant,
        committed: bool,
        f: impl Fn(&mut E::Reader) -> anyhow::Result<T>,
        on_writer: impl Fn(&mut E) -> anyhow::Result<T> + Clone + Send + 'static,
    ) -> anyhow::Result<Vec<T>> {
        let stores = self.stores();
        let mut answers = Vec::with_capacity(stores.len());
        for store in &stores {
            let w = on_writer.clone();
            let answer = if committed {
                store.read_committed(until, &f, move |e| w(e))?
            } else {
                store.read(None, until, &f, move |e| w(e))?
            };
            answers.push(answer);
        }
        Ok(answers)
    }

    /// Each group's counters, in group order.
    #[must_use]
    pub fn counters(&self) -> Vec<Counters> {
        self.stores().iter().map(Store::counters).collect()
    }
}

/// Configuration for one shared per-node [`hyper_log::Log`] (`SharedNodeLogs`): one WAL device
/// per cluster node shared by all `max_groups` Raft groups hosted on that node, so one
/// `F_FULLFSYNC` commits every group's writes together (`CP-T1.8`, `docs/design/reshard.md`).
#[derive(Debug, Clone)]
pub struct SharedLogConfig {
    /// Root storage directory (`<data_dir>/node-<id>/shared-raft.log`).
    pub data_dir: PathBuf,
    /// Unique non-zero voter node IDs (one shared `hyper_log::Log` is opened per node).
    pub voters: Vec<NodeId>,
    /// Admission bound on Raft groups hosted per node (`>= 1`).
    pub max_groups: usize,
    /// Largest single Raft entry payload in bytes (`>= 1`).
    pub largest_entry: usize,
    /// Per-node WAL disk budget in bytes (must hold at least the persist area + 3 segments).
    pub disk_bytes: u64,
    /// Per-node in-memory recent-entry cache budget shared across all groups on the node.
    pub cache_bytes: u64,
    /// Adaptive group-commit waiting mode (`Waits::Measured` or `Waits::Never`).
    pub waits: HyperLogWaits,
}

impl SharedLogConfig {
    /// Derives a bounded [`SharedLogConfig`] from the host's process memory limit
    /// (`crate::memory::limit`) and `largest_entry`, delegating all segment, retention, and queue
    /// bounds to [`hyper_log::Config::derive`] (`no-picked-constants`).
    #[must_use]
    pub fn for_nodes(
        data_dir: PathBuf,
        voters: Vec<NodeId>,
        max_groups: usize,
        largest_entry: usize,
        waits: HyperLogWaits,
    ) -> Self {
        let groups = max_groups.max(1);
        let entry = largest_entry.max(1);
        let entry_u64 = u64::try_from(entry).unwrap_or(u64::MAX);
        let node_count = u64::try_from(voters.len().max(1)).unwrap_or(1);
        let per_node_mem = batch_memory(crate::memory::limit())
            .checked_div(node_count)
            .unwrap_or(crate::db::PAGE_BYTES);
        let min_cache = u64::try_from(groups)
            .unwrap_or(1)
            .saturating_mul(crate::db::PAGE_BYTES);
        let cache_bytes = per_node_mem.max(min_cache);
        // Scale disk ring with `max_groups` so N concurrent groups sharing one WAL never hit
        // `LogError::Full` between compactions (`hyper-log` allocates segments lazily on demand).
        let groups_u64 = u64::try_from(groups).unwrap_or(1);
        let segment_est = entry_u64
            .saturating_add(crate::db::PAGE_BYTES.saturating_mul(16))
            .max(crate::db::PAGE_BYTES.saturating_mul(64));
        let per_group_ring = groups_u64.saturating_mul(entry_u64).saturating_mul(64);
        let disk_bytes = segment_est
            .saturating_mul(16)
            .max(per_group_ring)
            .max(segment_est.saturating_mul(4));
        Self {
            data_dir,
            voters,
            max_groups: groups,
            largest_entry: entry,
            disk_bytes,
            cache_bytes,
            waits,
        }
    }
}

fn sync_shared_log_parent(path: &Path) -> Result<(), Refusal> {
    #[cfg(unix)]
    {
        let folder = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        std::fs::File::open(folder)
            .and_then(|dir| dir.sync_all())
            .map_err(|e| Refusal::Unavailable(format!("syncing folder {}: {e}", folder.display())))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

fn derive_shared_log_config(
    file: &LogDevice,
    cfg: &SharedLogConfig,
) -> Result<HyperLogConfig, Refusal> {
    let align = BlockFile::layout_block(file);
    let entry_u64 = u64::try_from(cfg.largest_entry.max(1)).unwrap_or(u64::MAX);
    let groups_u64 = u64::try_from(cfg.max_groups.max(1)).unwrap_or(1);
    let cadence_bytes = cfg
        .cache_bytes
        .checked_div(groups_u64)
        .unwrap_or(entry_u64)
        .max(entry_u64);
    // A group retains two cadences and what is uncommitted past them (`HyperLogConfig::derive`):
    // three in all, which its share of the node's memory finds, as a member's own log's does.
    let cadence_entries = retained_entries(cadence_bytes)?
        .checked_div(3)
        .unwrap_or(1)
        .max(1);
    let facts = HyperLogFacts {
        align,
        sealed: false,
        largest_entry: cfg.largest_entry,
        disk_bytes: cfg.disk_bytes,
        max_groups: cfg.max_groups,
        cadence_entries,
        cadence_bytes,
        uncommitted_entries: cadence_entries,
        uncommitted_bytes: cadence_bytes,
        cache_bytes: cfg.cache_bytes,
    };
    let mut derived = HyperLogConfig::derive(&facts)
        .map_err(|e| Refusal::Unavailable(format!("deriving shared hyper-log config: {e}")))?;
    derived.waits = cfg.waits;
    Ok(derived)
}

/// Shared per-node [`hyper_log::Log`] pool: maintains exactly one `hyper_log::Log<LogDevice>`
/// per voter node (`3` logs total across a 3-node cluster regardless of group count `N`), so
/// concurrent writes across all `N` groups coalesce into one per-node flush barrier
/// (`CP-T1.8`, `docs/design/reshard.md`). Each node's log is leased by the pool, not by the
/// members on it, and closes and reopens with its node ([`ReplicatedGroups::stop_node`]).
pub struct SharedNodeLogs {
    config: SharedLogConfig,
    nodes: Mutex<BTreeMap<NodeId, NodeLog>>,
}

/// One node's shared log: its file's lease, the log, the opener its members claim through, and
/// which opening of the node's log it is.
struct NodeLog {
    opener: LogOpener<LogDevice>,
    incarnation: u64,
    log: HyperLog<LogDevice>,
    _lease: std::fs::File,
}

/// The openings of nodes' shared logs in this process, each named apart: a member's owner on an
/// opening that is not its node's current one holds a log that closed, and a newer open of the
/// member takes its place (docs/design/reshard.md, "Node stop and restart").
static INCARNATIONS: AtomicU64 = AtomicU64::new(0);

/// The shared log's group of multi-raft group `group`: hyper-log's groups are non-zero.
fn shared_log_group(group: GroupId) -> u128 {
    u128::from(group.0).saturating_add(1)
}

impl SharedNodeLogs {
    /// Opens or recovers one shared [`hyper_log::Log`] per node in `config.voters` under
    /// `<data_dir>/node-<id>/shared-raft.log`.
    pub fn open(config: SharedLogConfig) -> Result<Self, Refusal> {
        if config.voters.is_empty() {
            return Err(amphora_api::invalid(
                "shared node logs",
                "at least one voter node is required",
            ));
        }
        if config.max_groups == 0 {
            return Err(amphora_api::invalid(
                "shared node logs",
                "max_groups must be at least one",
            ));
        }
        let mut seen = BTreeSet::new();
        for &node in &config.voters {
            if node.0 == 0 || !seen.insert(node) {
                return Err(amphora_api::invalid(
                    "shared node logs",
                    "voter node IDs must be unique and non-zero",
                ));
            }
        }
        let mut nodes = BTreeMap::new();
        for &node in &config.voters {
            nodes.insert(node, Self::open_node_log(&config, node)?);
        }
        Ok(Self {
            config,
            nodes: Mutex::new(nodes),
        })
    }

    /// The file under `node`'s shared log.
    #[must_use]
    pub fn log_path(&self, node: NodeId) -> PathBuf {
        Self::node_log_path(&self.config, node)
    }

    fn node_log_path(config: &SharedLogConfig, node: NodeId) -> PathBuf {
        config
            .data_dir
            .join(format!("node-{}", node.0))
            .join("shared-raft.log")
    }

    fn open_node_log(config: &SharedLogConfig, node: NodeId) -> Result<NodeLog, Refusal> {
        let path = Self::node_log_path(config, node);
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).map_err(|e| {
                Refusal::Unavailable(format!(
                    "creating shared log directory {}: {e}",
                    dir.display()
                ))
            })?;
        }
        // Named as a member's open resolves it, so a drill's disk switch finds the node's log.
        let path = crate::database::resolved_path(&path)?;
        let lease = crate::database::exclusive_file(&path)?;
        let file = crate::database::replicated::log_device(&path, true)?;
        let log_cfg = derive_shared_log_config(&file, config)?;
        let len = BlockFile::len(&file)
            .map_err(|e| Refusal::Unavailable(format!("shared log length: {e}")))?;
        let log = if len == 0 {
            let created = HyperLog::create(file, log_cfg, u128::from(node.0))
                .map_err(|e| Refusal::Unavailable(format!("creating shared log: {e}")))?;
            sync_shared_log_parent(&path)?;
            created
        } else {
            let (reopened, recovery) = HyperLog::open(file, log_cfg, u128::from(node.0))
                .map_err(|e| Refusal::Unavailable(format!("reopening shared log: {e}")))?;
            if !recovery.damaged.is_empty() {
                return Err(Refusal::Unavailable(format!(
                    "shared log for node {} recovered with damaged groups: {:?}",
                    node.0, recovery.damaged
                )));
            }
            reopened
        };
        Ok(NodeLog {
            opener: log.opener(),
            incarnation: INCARNATIONS.fetch_add(1, Ordering::Relaxed),
            log,
            _lease: lease,
        })
    }

    fn nodes(&self) -> std::sync::MutexGuard<'_, BTreeMap<NodeId, NodeLog>> {
        self.nodes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Closes `node`'s shared log, its members gone: its file and lease let go until
    /// [`Self::reopen_node`]. False when it was not open.
    pub fn close_node(&self, node: NodeId) -> Result<bool, Refusal> {
        let Some(closing) = self.nodes().remove(&node) else {
            return Ok(false);
        };
        let NodeLog { log, _lease, .. } = closing;
        log.close().map_err(|e| {
            Refusal::Unavailable(format!("closing shared log for node {}: {e}", node.0))
        })?;
        Ok(true)
    }

    /// Opens `node`'s shared log again from its file, recovering every group's records. False
    /// when it is open already.
    pub fn reopen_node(&self, node: NodeId) -> Result<bool, Refusal> {
        if !self.config.voters.contains(&node) {
            return Err(amphora_api::invalid(
                "shared node logs",
                "unknown voter node for shared log",
            ));
        }
        let mut nodes = self.nodes();
        if nodes.contains_key(&node) {
            return Ok(false);
        }
        nodes.insert(node, Self::open_node_log(&self.config, node)?);
        Ok(true)
    }

    /// Number of per-node shared WAL devices open (`== voters.len()` regardless of `N` groups).
    #[must_use]
    pub fn node_count(&self) -> usize {
        self.nodes().len()
    }

    /// Configuration used to open this shared WAL pool.
    #[must_use]
    pub fn config(&self) -> &SharedLogConfig {
        &self.config
    }

    /// Cloneable [`LogOpener`] for `node`'s open shared log, which its members claim through.
    #[must_use]
    pub fn opener(&self, node: NodeId) -> Option<LogOpener<LogDevice>> {
        self.nodes().get(&node).map(|n| n.opener.clone())
    }

    /// [`Self::opener`] and which opening of `node`'s log it claims on, read together.
    fn opening(&self, node: NodeId) -> Option<(LogOpener<LogDevice>, u64)> {
        self.nodes()
            .get(&node)
            .map(|n| (n.opener.clone(), n.incarnation))
    }

    /// Claims an isolated [`GroupLog`] handle on `node`'s shared WAL for `group`.
    pub fn claim_group(
        &self,
        node: NodeId,
        group: GroupId,
    ) -> Result<GroupLog<LogDevice>, Refusal> {
        let opener = self.opener(node).ok_or_else(|| {
            amphora_api::invalid("shared node logs", "unknown voter node for shared log")
        })?;
        opener.group(shared_log_group(group)).map_err(|e| {
            Refusal::Unavailable(format!(
                "claiming group {} on node {} shared log: {e}",
                group.0, node.0
            ))
        })
    }

    /// Reads current [`LogStats`] from `node`'s shared WAL without blocking active I/O.
    pub fn stats(&self, node: NodeId) -> Result<Box<LogStats>, Refusal> {
        let opener = self.opener(node).ok_or_else(|| {
            amphora_api::invalid("shared node logs", "unknown voter node for shared log")
        })?;
        opener
            .stats(None)
            .map_err(|e| Refusal::Unavailable(format!("reading shared log stats: {e}")))
    }

    /// Reads [`LogStats`] across every node in the shared WAL pool.
    pub fn all_stats(&self) -> Result<BTreeMap<NodeId, Box<LogStats>>, Refusal> {
        let mut out = BTreeMap::new();
        for (&node, open) in self.nodes().iter() {
            let st = open
                .opener
                .stats(None)
                .map_err(|e| Refusal::Unavailable(format!("reading shared log stats: {e}")))?;
            out.insert(node, st);
        }
        Ok(out)
    }

    /// Sum of durable `sync_data` flushes executed across all nodes' shared logs.
    pub fn total_flushes(&self) -> Result<u64, Refusal> {
        let mut total = 0u64;
        for open in self.nodes().values() {
            let st = open
                .opener
                .stats(None)
                .map_err(|e| Refusal::Unavailable(format!("reading shared log stats: {e}")))?;
            total = total.saturating_add(st.flushes);
        }
        Ok(total)
    }

    /// Flushes pending answers and closes every node's shared [`hyper_log::Log`] cleanly.
    pub fn close(self) -> Result<(), Refusal> {
        let nodes = self
            .nodes
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        for (node, NodeLog { log, _lease, .. }) in nodes {
            log.close().map_err(|e| {
                Refusal::Unavailable(format!("closing shared log for node {}: {e}", node.0))
            })?;
        }
        Ok(())
    }
}

/// Configuration for a Multi-Raft horizontal replicated group cluster ([`ReplicatedGroups`]):
/// `group_count` independent Raft groups (`GroupId(0)..GroupId(group_count - 1)`), each backed by
/// its own `Versioned` [`Database`] and Raft log across `voters`, with leadership distributed
/// evenly across nodes via [`crate::placement::shard_manager::rebalance`].
#[derive(Debug, Clone)]
pub struct ReplicatedGroupsConfig {
    /// Root storage directory (`<data_dir>/node-<id>/group-<group>/{state.db, raft.log}`).
    pub data_dir: PathBuf,
    /// Voter node IDs shared by every Raft group (each non-zero and unique, at most `u64::BITS`).
    pub voters: Vec<NodeId>,
    /// Number of independent Raft groups (`>= 1`).
    pub group_count: usize,
    /// Commit durability policy for each Raft group (`Replicated` RAM quorum or `Persisted` disk).
    pub durability: Durability,
    /// Quorum admission policy for each Raft group.
    pub policy: QuorumPolicy,
}

/// Typed refusal returned by routed [`ReplicatedGroups`] operations.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReplicatedGroupError {
    /// Directory routing or authoritative group [`Holding`] refused the key before proposing to
    /// Raft (e.g., [`Refused::Away`] on a stale directory or fenced span, or [`Refused::Groups`]
    /// when a batch spans multiple groups).
    #[error("group routing refused: {0}")]
    Routed(#[from] Refused),
    /// The owning Raft group refused or could not complete the operation.
    #[error("replica refused: {0}")]
    Replica(#[from] Refusal),
}

struct LiveMember {
    db: Database,
    handle: ReplicaHandle,
    bit: u64,
}

struct GroupWake {
    ready_mask: AtomicU64,
    stop: AtomicBool,
    relay_thread: OnceLock<Thread>,
}

impl GroupWake {
    fn new() -> Self {
        Self {
            ready_mask: AtomicU64::new(0),
            stop: AtomicBool::new(false),
            relay_thread: OnceLock::new(),
        }
    }

    fn signal(&self, bit: u64) {
        let prev = self.ready_mask.fetch_or(bit, Ordering::AcqRel);
        if prev == 0
            && let Some(thread) = self.relay_thread.get()
        {
            thread.unpark();
        }
    }

    fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.relay_thread.get() {
            thread.unpark();
        }
    }
}

struct MemberWaker {
    bit: u64,
    wake: Arc<GroupWake>,
}

impl Wake for MemberWaker {
    fn wake(self: Arc<Self>) {
        self.wake.signal(self.bit);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wake.signal(self.bit);
    }
}

struct CoalescedReply {
    done: Mutex<Option<Result<Vec<SqlResult>, Refusal>>>,
    cv: Condvar,
}

impl CoalescedReply {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            done: Mutex::new(None),
            cv: Condvar::new(),
        })
    }

    fn complete(&self, res: Result<Vec<SqlResult>, Refusal>) {
        let mut guard = self.done.lock().unwrap_or_else(PoisonError::into_inner);
        *guard = Some(res);
        self.cv.notify_one();
    }

    fn wait_until(&self, until: Instant) -> Result<Vec<SqlResult>, Refusal> {
        let mut guard = self.done.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(res) = guard.take() {
                return res;
            }
            let now = Instant::now();
            if now >= until {
                return Err(Refusal::Timeout);
            }
            let rem = until.saturating_duration_since(now);
            let (next, _) = self
                .cv
                .wait_timeout(guard, rem)
                .unwrap_or_else(PoisonError::into_inner);
            guard = next;
        }
    }
}

struct PendingSqlItem {
    statements: Vec<Statement>,
    until: Instant,
    reply: Arc<CoalescedReply>,
    /// [`GroupWritePipeline::item_bytes`] of this item, held against the queue's bound from
    /// admission until the wave that drained it has settled.
    charge: usize,
}

struct PipelineState {
    in_flight: bool,
    queued_bytes: usize,
    pending: VecDeque<PendingSqlItem>,
}

/// Event-driven per-group flat-combining write pipeline (Hendler et al., SPAA 2010):
/// isolated per Raft group (`no-shared-writes`), zero timers or background threads, bounded by
/// memory bytes (`no-picked-constants`). The first caller runs immediately; concurrent callers
/// arriving while a Raft proposal is in flight coalesce into the next single multi-statement batch.
struct GroupWritePipeline {
    max_bytes: usize,
    state: Mutex<PipelineState>,
}

impl GroupWritePipeline {
    fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes: max_bytes.max(Self::item_bytes(&[], 0)),
            state: Mutex::new(PipelineState {
                in_flight: false,
                queued_bytes: 0,
                pending: VecDeque::new(),
            }),
        }
    }

    /// The bytes a queued caller holds in memory: its queue slot, its reply (with the strong and
    /// weak counts every `Arc` allocation carries), `slots` statement slots, each statement's SQL
    /// and parameter slots, and the heap each text and blob parameter owns. Saturates: a charge
    /// that does not fit a `usize` is over every bound.
    fn item_bytes(stmts: &[Statement], slots: usize) -> usize {
        let fixed = std::mem::size_of::<PendingSqlItem>()
            .saturating_add(std::mem::size_of::<CoalescedReply>())
            .saturating_add(std::mem::size_of::<AtomicUsize>().saturating_mul(2))
            .saturating_add(slots.saturating_mul(std::mem::size_of::<Statement>()));
        stmts.iter().fold(fixed, |acc, s| {
            let params = s.params.iter().fold(
                s.params
                    .capacity()
                    .saturating_mul(std::mem::size_of::<amphora_api::Value>()),
                |acc, value| {
                    acc.saturating_add(match value {
                        amphora_api::Value::Text(text) => text.capacity(),
                        amphora_api::Value::Blob(blob) => blob.capacity(),
                        amphora_api::Value::Null
                        | amphora_api::Value::Integer(_)
                        | amphora_api::Value::Real(_) => 0,
                    })
                },
            );
            acc.saturating_add(s.sql.capacity()).saturating_add(params)
        })
    }

    /// Takes the group's turn for a caller when no batch is in flight ([`Admitted::Run`]), or
    /// queues its statements behind the batch in flight, charged [`Self::item_bytes`] against the
    /// queue's bound (`Full` past it).
    fn admit(&self, statements: Vec<Statement>, until: Instant) -> Result<Admitted, Refusal> {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if !guard.in_flight {
            guard.in_flight = true;
            return Ok(Admitted::Run(statements));
        }
        let charge = Self::item_bytes(&statements, statements.capacity());
        let queued = guard.queued_bytes.saturating_add(charge);
        if queued > self.max_bytes {
            return Err(Refusal::Full {
                limit: self.max_bytes,
            });
        }
        guard.queued_bytes = queued;
        let reply = CoalescedReply::new();
        guard.pending.push_back(PendingSqlItem {
            statements,
            until,
            reply: Arc::clone(&reply),
            charge,
        });
        Ok(Admitted::Wait(reply))
    }

    /// Settles each wave queued behind the turn's holder with `run` ([`settle_wave`]), keeping a
    /// wave's charge against the bound until it has settled and its statements are dropped, and
    /// gives up the turn once nothing is queued.
    fn drain(&self, mut run: impl FnMut(&[Statement], Instant) -> Result<Vec<SqlResult>, Refusal>) {
        loop {
            let wave: Vec<PendingSqlItem> = {
                let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                if guard.pending.is_empty() {
                    guard.in_flight = false;
                    return;
                }
                guard.pending.drain(..).collect()
            };
            let charge = wave
                .iter()
                .fold(0usize, |acc, item| acc.saturating_add(item.charge));
            settle_wave(wave, Instant::now, &mut run);
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            guard.queued_bytes = guard.queued_bytes.saturating_sub(charge);
        }
    }
}

/// What [`GroupWritePipeline::admit`] gives a caller.
enum Admitted {
    /// The group's turn: run these statements, then [`GroupWritePipeline::drain`].
    Run(Vec<Statement>),
    /// Queued behind the batch in flight: its answer comes on this reply.
    Wait(Arc<CoalescedReply>),
}

/// Whether `refusal` proves the batch it answers wrote nothing, so running each caller's
/// statements again can't apply any of them twice: refused before it was submitted, or rolled
/// back whole by a SQL error ([`Database::execute`] is one atomic batch). A timeout, an unknown
/// outcome, a lost store or a fenced replica may follow a proposal that commits.
fn wrote_nothing(refusal: &Refusal) -> bool {
    match refusal {
        Refusal::Conflict { .. }
        | Refusal::TooLarge { .. }
        | Refusal::Invalid { .. }
        | Refusal::Serialization { .. }
        | Refusal::Full { .. }
        | Refusal::Compacted { .. }
        | Refusal::Ahead { .. }
        | Refusal::NotLeader { .. } => true,
        Refusal::Timeout
        | Refusal::Unavailable(_)
        | Refusal::UnknownOutcome
        | Refusal::Fenced(_) => false,
    }
}

/// Settles one drained wave of queued callers with `run`, which executes a batch on the group's
/// leader. A caller whose deadline passed while it was queued has already heard `Timeout`
/// ([`CoalescedReply::wait_until`]), so its statements are never submitted. A wave of one runs
/// alone. A larger wave runs as one combined batch under its earliest caller's deadline, so no
/// caller's statements are submitted past its own deadline, and each caller gets its own
/// statements' results; a combined batch refused in a way that wrote nothing ([`wrote_nothing`])
/// runs again one caller at a time, each under its own deadline, so one caller's refused SQL never
/// fails another's. A combined batch whose outcome is unknown is never run again, since it may
/// have committed: each caller gets that refusal, and an answer that does not carry one result per
/// statement is `UnknownOutcome` to each. Deadlines are judged on `now`.
fn settle_wave(
    wave: Vec<PendingSqlItem>,
    now: impl Fn() -> Instant,
    mut run: impl FnMut(&[Statement], Instant) -> Result<Vec<SqlResult>, Refusal>,
) {
    let at = now();
    let (expired, wave): (Vec<PendingSqlItem>, Vec<PendingSqlItem>) =
        wave.into_iter().partition(|item| item.until <= at);
    for item in expired {
        item.reply.complete(Err(Refusal::Timeout));
    }
    let Some(until) = wave.iter().map(|item| item.until).min() else {
        return;
    };
    if wave.len() == 1 {
        for item in wave {
            item.reply.complete(run(&item.statements, item.until));
        }
        return;
    }
    let total = wave.iter().fold(0usize, |acc, item| {
        acc.saturating_add(item.statements.len())
    });
    let mut combined = Vec::with_capacity(total);
    let mut callers = Vec::with_capacity(wave.len());
    for item in wave {
        callers.push((item.statements.len(), item.until, item.reply));
        combined.extend(item.statements);
    }
    match run(&combined, until) {
        Ok(results) if results.len() == total => {
            let mut results = results.into_iter();
            for (count, _, reply) in callers {
                reply.complete(Ok(results.by_ref().take(count).collect()));
            }
        }
        Ok(_) => {
            for (_, _, reply) in callers {
                reply.complete(Err(Refusal::UnknownOutcome));
            }
        }
        Err(refusal) if wrote_nothing(&refusal) => {
            let mut rest = combined.as_slice();
            for (count, until, reply) in callers {
                let Some((mine, tail)) = rest.split_at_checked(count) else {
                    reply.complete(Err(Refusal::UnknownOutcome));
                    continue;
                };
                rest = tail;
                if until <= now() {
                    reply.complete(Err(Refusal::Timeout));
                    continue;
                }
                reply.complete(run(mine, until));
            }
        }
        Err(refusal) => {
            for (_, _, reply) in callers {
                reply.complete(Err(refusal.clone()));
            }
        }
    }
}

struct ReplicatedGroup {
    id: GroupId,
    voters: Vec<NodeId>,
    voter_u64s: Vec<u64>,
    data_dir: PathBuf,
    durability: Durability,
    policy: QuorumPolicy,
    delivery_window: Duration,
    holding: RwLock<Holding>,
    cached_leader: AtomicU64,
    members_epoch: AtomicU64,
    members: RwLock<BTreeMap<NodeId, LiveMember>>,
    pipeline: GroupWritePipeline,
    wake: Arc<GroupWake>,
    relay: Mutex<Option<JoinHandle<()>>>,
    /// The nodes' shared logs its members' Raft logs live in, when the cluster has them. Not
    /// owned: [`ReplicatedGroups`] holds the only owning handle, so a [`GroupRouter`] kept past its
    /// cluster keeps no log or WAL lease open (REV-L125-L127 P2 #5).
    shared_logs: Option<Weak<SharedNodeLogs>>,
}

impl ReplicatedGroup {
    fn member_paths(&self, node: NodeId) -> (PathBuf, PathBuf) {
        let dir = self
            .data_dir
            .join(format!("node-{}", node.0))
            .join(format!("group-{}", self.id.0));
        (dir.join("state.db"), dir.join("raft.log"))
    }

    fn open_member(&self, node: NodeId, bit: u64, until: Instant) -> Result<LiveMember, Refusal> {
        let (db_path, log_path) = self.member_paths(node);
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                Refusal::Unavailable(format!(
                    "creating group {} node {} directory {}: {e}",
                    self.id.0,
                    node.0,
                    parent.display()
                ))
            })?;
        }
        let cfg = ReplicaConfig {
            node_id: node.0,
            voters: self.voter_u64s.clone(),
            learners: Vec::new(),
            bootstrap: None,
        };
        let db = match &self.shared_logs {
            Some(shared) => {
                let shared = shared.upgrade().ok_or_else(|| {
                    Refusal::Unavailable(format!(
                        "group {} node {}: the cluster's shared logs closed",
                        self.id.0, node.0
                    ))
                })?;
                let (opener, incarnation) = shared.opening(node).ok_or_else(|| {
                    Refusal::Unavailable(format!(
                        "group {} node {}: the node's shared log is not open",
                        self.id.0, node.0
                    ))
                })?;
                Database::open_replicated_on(
                    &db_path,
                    RaftLog::Shared {
                        path: &shared.log_path(node),
                        opener: &opener,
                        group: shared_log_group(self.id),
                        incarnation,
                    },
                    cfg,
                    self.durability.clone(),
                    self.policy,
                    until,
                )?
            }
            None => Database::open_replicated_on(
                &db_path,
                RaftLog::Own(&log_path),
                cfg,
                self.durability.clone(),
                self.policy,
                until,
            )?,
        };
        let handle = db.replica().ok_or_else(|| {
            Refusal::Unavailable(format!(
                "replicated group {} node {} opened without replica handle",
                self.id.0, node.0
            ))
        })?;
        let waker = Waker::from(Arc::new(MemberWaker {
            bit,
            wake: Arc::clone(&self.wake),
        }));
        handle.listen(waker)?;
        Ok(LiveMember { db, handle, bit })
    }

    fn start(
        id: GroupId,
        span: Span,
        config: &ReplicatedGroupsConfig,
        shared_logs: Option<&Arc<SharedNodeLogs>>,
        delivery_window: Duration,
        until: Instant,
    ) -> Result<Arc<Self>, Refusal> {
        let voter_u64s: Vec<u64> = config.voters.iter().map(|n| n.0).collect();
        let holding = Holding::owning(Some(span));
        let group_mem = batch_memory(crate::memory::limit())
            .checked_div(u64::try_from(config.group_count.max(1)).unwrap_or(1))
            .unwrap_or(crate::db::PAGE_BYTES);
        let pipeline_bytes = usize::try_from(group_mem).unwrap_or(usize::MAX);
        let group = Arc::new(Self {
            id,
            voters: config.voters.clone(),
            voter_u64s,
            data_dir: config.data_dir.clone(),
            durability: config.durability.clone(),
            policy: config.policy,
            delivery_window,
            holding: RwLock::new(holding),
            cached_leader: AtomicU64::new(0),
            members_epoch: AtomicU64::new(1),
            members: RwLock::new(BTreeMap::new()),
            pipeline: GroupWritePipeline::new(pipeline_bytes),
            wake: Arc::new(GroupWake::new()),
            relay: Mutex::new(None),
            shared_logs: shared_logs.map(Arc::downgrade),
        });

        let mut all_bits = 0u64;
        {
            let mut members = group
                .members
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            for (idx, &node) in config.voters.iter().enumerate() {
                let shift = u32::try_from(idx).map_err(|_| {
                    amphora_api::invalid("multi-raft voters", "too many voters for wake bitmask")
                })?;
                let bit = 1u64.checked_shl(shift).ok_or_else(|| {
                    amphora_api::invalid("multi-raft voters", "voter index exceeds wake bitmask")
                })?;
                let member = group.open_member(node, bit, until)?;
                members.insert(node, member);
                all_bits |= bit;
            }
        }

        let relay_group = Arc::clone(&group);
        let handle = thread::Builder::new()
            .name(format!("amphora-mraft-{}", id.0))
            .spawn(move || relay_group.run_relay())
            .map_err(|e| {
                Refusal::Unavailable(format!("spawning relay thread for group {}: {e}", id.0))
            })?;
        *group.relay.lock().unwrap_or_else(PoisonError::into_inner) = Some(handle);
        group.wake.signal(all_bits);
        Ok(group)
    }

    fn run_relay(&self) {
        let _ = self.wake.relay_thread.set(thread::current());
        std::sync::atomic::fence(Ordering::SeqCst);
        let mut cached_epoch = 0u64;
        let mut snapshot: Vec<(NodeId, u64, usize, ReplicaHandle)> = Vec::new();
        let mut targets: BTreeMap<u64, ReplicaHandle> = BTreeMap::new();

        loop {
            if self.wake.stop.load(Ordering::SeqCst) {
                break;
            }
            let epoch = self.members_epoch.load(Ordering::Acquire);
            if epoch != cached_epoch {
                snapshot.clear();
                targets.clear();
                let members = self.members.read().unwrap_or_else(PoisonError::into_inner);
                for (&node, live) in members.iter() {
                    let bound = live.handle.outgoing_bound().unwrap_or(1).max(1);
                    snapshot.push((node, live.bit, bound, live.handle.clone()));
                    targets.insert(node.0, live.handle.clone());
                }
                cached_epoch = epoch;
            }

            let mask = self.wake.ready_mask.swap(0, Ordering::AcqRel);
            if mask == 0 {
                if self.wake.stop.load(Ordering::SeqCst) {
                    break;
                }
                thread::park();
                continue;
            }

            for &(from, bit, bound, ref handle) in &snapshot {
                if mask & bit == 0 {
                    continue;
                }
                loop {
                    if self.wake.stop.load(Ordering::SeqCst) {
                        return;
                    }
                    let Ok(records) = handle.drain(bound) else {
                        break;
                    };
                    let drained = records.len();
                    if drained == 0 {
                        break;
                    }
                    let now = Instant::now();
                    let until = now.checked_add(self.delivery_window).unwrap_or(now);
                    for record in records {
                        if let Some(target) = targets.get(&record.to) {
                            let _ = target.admit_receive(from.0, record.bytes, until);
                        }
                    }
                    if drained < bound {
                        break;
                    }
                }
            }
        }
    }

    /// Answers `pos` from one whole [`Holding`], read under its lock: a holding is replaced whole,
    /// so no check ever sees one holding's low bound beside another's high bound.
    #[inline]
    fn check_holding(&self, pos: Pos) -> Result<(), Refused> {
        let holding = self.holding.read().unwrap_or_else(PoisonError::into_inner);
        holding.answers(pos).map_err(Refused::Away)
    }

    fn set_holding(&self, holding: Holding) {
        *self.holding.write().unwrap_or_else(PoisonError::into_inner) = holding;
    }

    fn wait_leader(&self, past_term: u64, until: Instant) -> Result<NodeId, Refusal> {
        let handles: Vec<ReplicaHandle> = {
            let members = self.members.read().unwrap_or_else(PoisonError::into_inner);
            members.values().map(|m| m.handle.clone()).collect()
        };
        if handles.is_empty() {
            return Err(Refusal::Unavailable(format!(
                "group {} has no running members",
                self.id.0
            )));
        }
        let mut last_err = Refusal::Unavailable(format!("group {} has no leader", self.id.0));
        for handle in &handles {
            match handle.wait_leader(past_term, until) {
                Ok(status) if status.leader != 0 => {
                    let leader = NodeId(status.leader);
                    if self.member_db(leader).is_some() {
                        self.cached_leader.store(leader.0, Ordering::Release);
                        return Ok(leader);
                    }
                    // The observed leader was stopped; wait for the next term's leader.
                    if let Ok(next) = handle.wait_leader(status.term, until)
                        && next.leader != 0
                        && self.member_db(NodeId(next.leader)).is_some()
                    {
                        self.cached_leader.store(next.leader, Ordering::Release);
                        return Ok(NodeId(next.leader));
                    }
                }
                Ok(_) => {}
                Err(err) => last_err = err,
            }
        }
        Err(last_err)
    }

    fn member_db(&self, node: NodeId) -> Option<Database> {
        let members = self.members.read().unwrap_or_else(PoisonError::into_inner);
        members.get(&node).map(|m| m.db.clone())
    }

    fn member_handle(&self, node: NodeId) -> Option<ReplicaHandle> {
        let members = self.members.read().unwrap_or_else(PoisonError::into_inner);
        members.get(&node).map(|m| m.handle.clone())
    }

    fn live_nodes(&self) -> Vec<NodeId> {
        let members = self.members.read().unwrap_or_else(PoisonError::into_inner);
        members.keys().copied().collect()
    }

    fn leader_db(&self, until: Instant) -> Result<(NodeId, Database), Refusal> {
        let hint = self.cached_leader.load(Ordering::Acquire);
        if hint != 0
            && let Some(db) = self.member_db(NodeId(hint))
        {
            return Ok((NodeId(hint), db));
        }
        let leader = self.wait_leader(0, until)?;
        let db = self.member_db(leader).ok_or_else(|| {
            Refusal::Unavailable(format!(
                "group {} leader node {} is not running",
                self.id.0, leader.0
            ))
        })?;
        Ok((leader, db))
    }

    fn refresh_leader(&self, hinted: Option<u64>, until: Instant) -> Result<NodeId, Refusal> {
        if let Some(id) = hinted
            && id != 0
            && self.member_db(NodeId(id)).is_some()
        {
            self.cached_leader.store(id, Ordering::Release);
            return Ok(NodeId(id));
        }
        let prev_term = {
            let hint = self.cached_leader.load(Ordering::Acquire);
            self.member_handle(NodeId(hint))
                .and_then(|h| h.status().ok())
                .map_or(0, |s| s.term)
        };
        self.wait_leader(prev_term, until)
            .or_else(|_| self.wait_leader(0, until))
    }

    fn transfer_leader(&self, from: NodeId, to: NodeId, until: Instant) -> Result<NodeId, Refusal> {
        if from == to {
            return Ok(to);
        }
        let Some(from_handle) = self.member_handle(from) else {
            return self.wait_leader(0, until);
        };
        let status = match from_handle.transfer(to.0, until) {
            Ok(status) => status,
            Err(Refusal::NotLeader { leader: Some(id) }) if id == to.0 => {
                self.cached_leader.store(to.0, Ordering::Release);
                return Ok(to);
            }
            Err(Refusal::NotLeader { leader }) => {
                return self.refresh_leader(leader, until);
            }
            Err(err) => return Err(err),
        };
        let observed = if status.leader != 0 {
            status.leader
        } else {
            to.0
        };
        if let Some(to_handle) = self.member_handle(NodeId(observed)) {
            let _ = to_handle.wait_leader(status.term.saturating_sub(1), until);
        }
        self.cached_leader.store(observed, Ordering::Release);
        Ok(NodeId(observed))
    }

    fn stop_node(&self, node: NodeId) -> bool {
        let removed = {
            let mut members = self.members.write().unwrap_or_else(PoisonError::into_inner);
            members.remove(&node)
        };
        if removed.is_some() {
            self.members_epoch.fetch_add(1, Ordering::AcqRel);
            if self.cached_leader.load(Ordering::Acquire) == node.0 {
                self.cached_leader.store(0, Ordering::Release);
            }
            let remaining_bits: u64 = {
                let members = self.members.read().unwrap_or_else(PoisonError::into_inner);
                members.values().fold(0u64, |acc, m| acc | m.bit)
            };
            self.wake.signal(remaining_bits);
            drop(removed);
            true
        } else {
            false
        }
    }

    fn restart_node(&self, node: NodeId, until: Instant) -> Result<bool, Refusal> {
        let Some(idx) = self.voters.iter().position(|v| *v == node) else {
            return Err(amphora_api::invalid(
                "multi-raft node",
                "node is not a voter of this group",
            ));
        };
        if self.member_db(node).is_some() {
            return Ok(false);
        }
        let shift = u32::try_from(idx).map_err(|_| {
            amphora_api::invalid("multi-raft voters", "voter index exceeds wake bitmask")
        })?;
        let bit = 1u64.checked_shl(shift).ok_or_else(|| {
            amphora_api::invalid("multi-raft voters", "voter index exceeds wake bitmask")
        })?;
        let live = self.open_member(node, bit, until)?;
        let all_bits = {
            let mut members = self.members.write().unwrap_or_else(PoisonError::into_inner);
            members.insert(node, live);
            members.values().fold(0u64, |acc, m| acc | m.bit)
        };
        self.members_epoch.fetch_add(1, Ordering::AcqRel);
        self.wake.signal(all_bits);
        Ok(true)
    }

    fn execute_with_retry_hinted(
        &self,
        hinted_db: Option<&Database>,
        statements: &[Statement],
        until: Instant,
    ) -> Result<Vec<SqlResult>, Refusal> {
        let attempts = self.voters.len().saturating_mul(2).max(1);
        for attempt in 0..attempts {
            let owned_db;
            let db: &Database = if attempt == 0
                && let Some(fast) = hinted_db
            {
                fast
            } else {
                owned_db = self.leader_db(until)?.1;
                &owned_db
            };
            match db.execute(statements.to_vec(), until) {
                Ok(results) => return Ok(results),
                Err(Refusal::NotLeader { leader }) => {
                    self.refresh_leader(leader, until)?;
                }
                Err(err) => return Err(err),
            }
        }
        Err(Refusal::Unavailable(format!(
            "group {} leadership did not stabilize before retry budget",
            self.id.0
        )))
    }

    fn execute_with_retry(
        &self,
        statements: &[Statement],
        until: Instant,
    ) -> Result<Vec<SqlResult>, Refusal> {
        self.execute_with_retry_hinted(None, statements, until)
    }

    /// Executes `statements` on this group's leader using event-driven flat combining: when no
    /// proposal is in flight on this group, runs directly on the caller thread; when a proposal is
    /// in flight, queues onto this group's byte-bounded queue and coalesces into the next single
    /// multi-statement Raft batch ([`settle_wave`]).
    fn execute_coalesced(
        &self,
        hinted_db: Option<&Database>,
        statements: Vec<Statement>,
        until: Instant,
    ) -> Result<Vec<SqlResult>, Refusal> {
        let statements = match self.pipeline.admit(statements, until)? {
            Admitted::Run(statements) => statements,
            Admitted::Wait(reply) => return reply.wait_until(until),
        };

        // Guard ensures `in_flight` resets and waiting peers are woken even on early exit.
        struct CombinerGuard<'a> {
            pipeline: &'a GroupWritePipeline,
            armed: bool,
        }
        impl Drop for CombinerGuard<'_> {
            fn drop(&mut self) {
                if !self.armed {
                    return;
                }
                let stranded: Vec<PendingSqlItem> = {
                    let mut guard = self
                        .pipeline
                        .state
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    guard.in_flight = false;
                    guard.queued_bytes = 0;
                    guard.pending.drain(..).collect()
                };
                for item in stranded {
                    item.reply.complete(Err(Refusal::Unavailable(
                        "group combiner exited".to_owned(),
                    )));
                }
            }
        }
        let mut combiner = CombinerGuard {
            pipeline: &self.pipeline,
            armed: true,
        };
        let first_res = self.execute_with_retry_hinted(hinted_db, &statements, until);
        drop(statements);

        self.pipeline
            .drain(|batch, until| self.execute_with_retry_hinted(hinted_db, batch, until));
        combiner.armed = false;
        first_res
    }

    fn put_record_with_retry_hinted(
        &self,
        hinted_db: Option<&Database>,
        namespace: &str,
        family: &str,
        key: &[u8],
        value: &[u8],
        until: Instant,
    ) -> Result<Rev, Refusal> {
        let attempts = self.voters.len().saturating_mul(2).max(1);
        for attempt in 0..attempts {
            let owned_db;
            let db: &Database = if attempt == 0
                && let Some(fast) = hinted_db
            {
                fast
            } else {
                owned_db = self.leader_db(until)?.1;
                &owned_db
            };
            let ns = db.namespace(namespace)?;
            let tx = Tx {
                conds: Vec::new(),
                writes: vec![Write::Put {
                    family: family.to_owned(),
                    key: key.to_vec(),
                    value: value.to_vec(),
                }],
            };
            match ns.commit(tx, until) {
                Ok(rev) => return Ok(rev),
                Err(Refusal::NotLeader { leader }) => {
                    self.refresh_leader(leader, until)?;
                }
                Err(err) => return Err(err),
            }
        }
        Err(Refusal::Unavailable(format!(
            "group {} leadership did not stabilize before retry budget",
            self.id.0
        )))
    }

    fn commit_tx_with_retry_hinted(
        &self,
        hinted_db: Option<&Database>,
        namespace: &str,
        tx: &Tx,
        until: Instant,
    ) -> Result<Rev, Refusal> {
        let attempts = self.voters.len().saturating_mul(2).max(1);
        for attempt in 0..attempts {
            let owned_db;
            let db: &Database = if attempt == 0
                && let Some(fast) = hinted_db
            {
                fast
            } else {
                owned_db = self.leader_db(until)?.1;
                &owned_db
            };
            let ns = db.namespace(namespace)?;
            match ns.commit(tx.clone(), until) {
                Ok(rev) => return Ok(rev),
                Err(Refusal::NotLeader { leader }) => {
                    self.refresh_leader(leader, until)?;
                }
                Err(err) => return Err(err),
            }
        }
        Err(Refusal::Unavailable(format!(
            "group {} leadership did not stabilize before retry budget",
            self.id.0
        )))
    }

    fn get_record_with_retry_hinted(
        &self,
        hinted_db: Option<&Database>,
        namespace: &str,
        family: &str,
        key: &[u8],
        until: Instant,
    ) -> Result<Option<Row>, Refusal> {
        let attempts = self.voters.len().saturating_mul(2).max(1);
        for attempt in 0..attempts {
            let owned_db;
            let db: &Database = if attempt == 0
                && let Some(fast) = hinted_db
            {
                fast
            } else {
                owned_db = self.leader_db(until)?.1;
                &owned_db
            };
            let ns = db.namespace(namespace)?;
            match ns.get(family, key, Consistency::Linearizable, until) {
                Ok(row) => return Ok(row),
                Err(Refusal::NotLeader { leader }) => {
                    self.refresh_leader(leader, until)?;
                }
                Err(err) => return Err(err),
            }
        }
        Err(Refusal::Unavailable(format!(
            "group {} leadership did not stabilize before retry budget",
            self.id.0
        )))
    }
    fn shutdown(&self) {
        self.wake.stop();
        if let Some(handle) = self
            .relay
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            let _ = handle.join();
        }
        self.members
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}

impl Drop for ReplicatedGroup {
    fn drop(&mut self) {
        self.shutdown();
    }
}

struct StartedGroups(Vec<Arc<ReplicatedGroup>>);

impl StartedGroups {
    fn into_arc(mut self) -> Arc<[Arc<ReplicatedGroup>]> {
        Arc::from(std::mem::take(&mut self.0))
    }
}

impl Drop for StartedGroups {
    fn drop(&mut self) {
        for group in &self.0 {
            group.wake.stop();
        }
        for group in &self.0 {
            group.shutdown();
        }
    }
}

/// Cached per-group leader handle captured by [`GroupRouter`] so steady-state routed calls avoid
/// `RwLock` acquisition, `BTreeMap` lookup, and `Database` refcount churn (`no-shared-writes`).
#[derive(Clone)]
struct CachedGroupLeader {
    members_epoch: u64,
    leader_id: u64,
    /// Non-owning, so a router captured before [`ReplicatedGroups::stop_node`] never keeps the
    /// stopped member's database open, nor hands its owner to the restart's reopen.
    db: Option<WeakDatabase>,
}

/// Lock-free per-caller snapshot of [`ReplicatedGroups`]'s directory and group handles so
/// concurrent writers across `N` Raft groups share zero directory or leader-table locks
/// (`no-shared-writes`).
#[derive(Clone)]
pub struct GroupRouter {
    directory: Arc<Directory>,
    groups: Arc<[Arc<ReplicatedGroup>]>,
    group_indices: Arc<BTreeMap<GroupId, usize>>,
    leaders: Arc<[CachedGroupLeader]>,
}

impl GroupRouter {
    /// Directory generation captured by this router snapshot.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.directory.generation()
    }

    /// Routes `key` through this snapshot's [`Directory`] and checks the target group's
    /// authoritative [`Holding`], returning [`Refused::Away`] if the snapshot is stale or the span
    /// is fenced.
    pub fn route_key(&self, key: &[u8]) -> Result<GroupId, Refused> {
        self.resolve_pos(reshard::position_of(key))
            .map(|(gid, _, _)| gid)
    }

    #[inline]
    fn resolve_pos(&self, pos: Pos) -> Result<(GroupId, usize, &Arc<ReplicatedGroup>), Refused> {
        let group_id = self.directory.owner(pos).ok_or(Refused::Groups)?;
        let idx = *self
            .group_indices
            .get(&group_id)
            .ok_or(Refused::Away(Away::Elsewhere))?;
        let group = self.groups.get(idx).ok_or(Refused::Away(Away::Elsewhere))?;
        group.check_holding(pos)?;
        Ok((group_id, idx, group))
    }

    #[inline]
    fn resolve_group(
        &self,
        key: &[u8],
    ) -> Result<(GroupId, usize, &Arc<ReplicatedGroup>), Refused> {
        self.resolve_pos(reshard::position_of(key))
    }

    #[inline]
    fn cached_leader_db(&self, idx: usize, group: &ReplicatedGroup) -> Option<Database> {
        let entry = self.leaders.get(idx)?;
        if entry.leader_id != 0
            && group.members_epoch.load(Ordering::Acquire) == entry.members_epoch
            && group.cached_leader.load(Ordering::Acquire) == entry.leader_id
        {
            entry.db.as_ref()?.upgrade()
        } else {
            None
        }
    }

    /// Routes a single-group Records transaction (`Tx`) directly to the owning Raft group's
    /// leader, refusing with [`Refused::Groups`] if its keys span more than one group or
    /// [`Refused::Away`] if the snapshot is stale or the span is fenced.
    pub fn commit_records(
        &self,
        namespace: &str,
        tx: &Tx,
        until: Instant,
    ) -> Result<(GroupId, Rev), ReplicatedGroupError> {
        let mut target: Option<(GroupId, usize, &Arc<ReplicatedGroup>)> = None;
        let mut check_key = |family: &str, key: &[u8]| -> Result<(), ReplicatedGroupError> {
            let pos = position_of_row_key(namespace, family, key).ok_or_else(|| {
                ReplicatedGroupError::Replica(amphora_api::invalid(
                    "routing key",
                    "namespace or family exceeds u32 length",
                ))
            })?;
            let (gid, idx, grp) = self.resolve_pos(pos)?;
            match target {
                None => target = Some((gid, idx, grp)),
                Some((prev, _, _)) if prev == gid => {}
                Some(_) => return Err(ReplicatedGroupError::Routed(Refused::Groups)),
            }
            Ok(())
        };
        for cond in &tx.conds {
            let (family, key) = match cond {
                amphora_api::Cond::At { family, key, .. }
                | amphora_api::Cond::Absent { family, key } => (family.as_str(), key.as_slice()),
            };
            check_key(family, key)?;
        }
        for write in &tx.writes {
            let (family, key) = match write {
                Write::Put { family, key, .. } | Write::Delete { family, key } => {
                    (family.as_str(), key.as_slice())
                }
            };
            check_key(family, key)?;
        }
        let (group_id, idx, group) = match target {
            Some(found) => found,
            None => self.resolve_group(&[])?,
        };
        let fast = self.cached_leader_db(idx, group);
        let rev = group.commit_tx_with_retry_hinted(fast.as_ref(), namespace, tx, until)?;
        Ok((group_id, rev))
    }

    /// Routes a single-group Records write directly to the owning Raft group's leader with zero
    /// cross-group coordination and zero routing-key heap allocation.
    pub fn put_record(
        &self,
        namespace: &str,
        family: &str,
        key: &[u8],
        value: &[u8],
        until: Instant,
    ) -> Result<(GroupId, Rev), ReplicatedGroupError> {
        let pos = position_of_row_key(namespace, family, key).ok_or_else(|| {
            ReplicatedGroupError::Replica(amphora_api::invalid(
                "routing key",
                "namespace or family exceeds u32 length",
            ))
        })?;
        let (group_id, idx, group) = self.resolve_pos(pos)?;
        let fast = self.cached_leader_db(idx, group);
        let rev = group.put_record_with_retry_hinted(
            fast.as_ref(),
            namespace,
            family,
            key,
            value,
            until,
        )?;
        Ok((group_id, rev))
    }

    /// Routes a batch of Records writes by `(namespace, family, key)` into per-group batches
    /// (validating every key against its group's authoritative [`Holding`] first), then commits
    /// each touched group in one Raft proposal (running distinct groups in parallel when `> 1`).
    pub fn put_records_batch(
        &self,
        namespace: &str,
        family: &str,
        entries: &[(&[u8], &[u8])],
        until: Instant,
    ) -> Result<BTreeMap<GroupId, Rev>, ReplicatedGroupError> {
        if entries.is_empty() {
            return Ok(BTreeMap::new());
        }
        let mut by_group: BTreeMap<usize, (GroupId, Vec<Write>)> = BTreeMap::new();
        for &(key, value) in entries {
            let pos = position_of_row_key(namespace, family, key).ok_or_else(|| {
                ReplicatedGroupError::Replica(amphora_api::invalid(
                    "routing key",
                    "namespace or family exceeds u32 length",
                ))
            })?;
            let (gid, idx, _) = self.resolve_pos(pos)?;
            let slot = by_group.entry(idx).or_insert_with(|| (gid, Vec::new()));
            slot.1.push(Write::Put {
                family: family.to_owned(),
                key: key.to_vec(),
                value: value.to_vec(),
            });
        }
        if by_group.len() == 1 {
            let mut out = BTreeMap::new();
            if let Some((idx, (gid, writes))) = by_group.into_iter().next() {
                let group = self
                    .groups
                    .get(idx)
                    .ok_or(ReplicatedGroupError::Routed(Refused::Away(Away::Elsewhere)))?;
                let fast = self.cached_leader_db(idx, group);
                let tx = Tx {
                    conds: Vec::new(),
                    writes,
                };
                let rev =
                    group.commit_tx_with_retry_hinted(fast.as_ref(), namespace, &tx, until)?;
                out.insert(gid, rev);
            }
            return Ok(out);
        }
        let results: Vec<Result<(GroupId, Rev), ReplicatedGroupError>> = thread::scope(|scope| {
            let mut handles = Vec::with_capacity(by_group.len());
            for (idx, (gid, writes)) in by_group {
                let Some(group) = self.groups.get(idx) else {
                    continue;
                };
                let fast = self.cached_leader_db(idx, group);
                let tx = Tx {
                    conds: Vec::new(),
                    writes,
                };
                handles.push(scope.spawn(move || {
                    let rev =
                        group.commit_tx_with_retry_hinted(fast.as_ref(), namespace, &tx, until)?;
                    Ok((gid, rev))
                }));
            }
            let mut gathered = Vec::with_capacity(handles.len());
            for handle in handles {
                match handle.join() {
                    Ok(res) => gathered.push(res),
                    Err(_) => gathered.push(Err(ReplicatedGroupError::Replica(
                        Refusal::Unavailable("group batch worker panicked".to_owned()),
                    ))),
                }
            }
            gathered
        });
        let mut out = BTreeMap::new();
        for res in results {
            let (gid, rev) = res?;
            out.insert(gid, rev);
        }
        Ok(out)
    }

    /// Routes a linearizable single-key Records read directly to the owning Raft group's leader.
    pub fn get_record(
        &self,
        namespace: &str,
        family: &str,
        key: &[u8],
        until: Instant,
    ) -> Result<(GroupId, Option<Row>), ReplicatedGroupError> {
        let pos = position_of_row_key(namespace, family, key).ok_or_else(|| {
            ReplicatedGroupError::Replica(amphora_api::invalid(
                "routing key",
                "namespace or family exceeds u32 length",
            ))
        })?;
        let (group_id, idx, group) = self.resolve_pos(pos)?;
        let fast = self.cached_leader_db(idx, group);
        let row =
            group.get_record_with_retry_hinted(fast.as_ref(), namespace, family, key, until)?;
        Ok((group_id, row))
    }

    /// Routes a single-group SQL statement batch directly to `routing_key`'s owning Raft group
    /// leader with zero cross-group coordination.
    pub fn execute_routed(
        &self,
        routing_key: &[u8],
        statements: Vec<Statement>,
        until: Instant,
    ) -> Result<(GroupId, Vec<SqlResult>), ReplicatedGroupError> {
        let (group_id, idx, group) = self.resolve_group(routing_key)?;
        let fast = self.cached_leader_db(idx, group);
        let results = group.execute_with_retry_hinted(fast.as_ref(), &statements, until)?;
        Ok((group_id, results))
    }

    /// Routes a single-group SQL statement batch through that group's pure event-driven
    /// flat-combining write pipeline so concurrent callers targeting the same group coalesce into
    /// one multi-statement Raft proposal while a prior proposal is in flight.
    pub fn execute_routed_coalesced(
        &self,
        routing_key: &[u8],
        statements: Vec<Statement>,
        until: Instant,
    ) -> Result<(GroupId, Vec<SqlResult>), ReplicatedGroupError> {
        let (group_id, idx, group) = self.resolve_group(routing_key)?;
        let fast = self.cached_leader_db(idx, group);
        let results = group.execute_coalesced(fast.as_ref(), statements, until)?;
        Ok((group_id, results))
    }
}

/// Multi-Raft horizontal replicated group router (`CP-T1.8`, `CP-T1.9`, `CP-T1.10`,
/// `docs/design/reshard.md`): manages `N` independent 3-node replicated Raft groups backed by
/// [`Directory`], balances group leaders evenly across cluster nodes via
/// [`crate::placement::shard_manager::rebalance`], routes single-group operations directly to each
/// group's leader with zero cross-group coordination, and joins multi-group atomic transactions
/// through [`crate::xgroup::sql::Cluster`].
pub struct ReplicatedGroups {
    config: ReplicatedGroupsConfig,
    /// Shared with every [`XGroupCluster`] this opens, so a coordinator opened before a cutover
    /// routes the transactions it begins after it by the directory then current.
    directory: Arc<RwLock<Arc<Directory>>>,
    groups: Arc<[Arc<ReplicatedGroup>]>,
    /// Physical [`GroupId`] -> slot index in `groups`, supporting sparse (`{2, 9}`) and above-`u32`
    /// (`4_294_967_297`) physical group IDs without dense indexing (`AC-T1.14.4`).
    group_indices: Arc<BTreeMap<GroupId, usize>>,
    shared_logs: Option<Arc<SharedNodeLogs>>,
}

impl ReplicatedGroups {
    /// Opens `config.group_count` independent replicated Raft groups across `config.voters`,
    /// starts pure event-driven per-group Raft relays, waits for initial elections, and balances
    /// leadership evenly across all nodes via [`crate::placement::shard_manager::rebalance`].
    pub fn open(config: ReplicatedGroupsConfig, until: Instant) -> Result<Self, Refusal> {
        Self::open_inner(config, None, until)
    }

    /// Opens a Multi-Raft cluster alongside one shared per-node [`hyper_log::Log`] per voter node
    /// (`SharedNodeLogs`), ready to attach every group's replica onto its node's shared WAL opener
    /// (`node_log_opener`) so all `N` groups on a node share one `F_FULLFSYNC` barrier. Refused
    /// before any log file is opened: a configuration [`Self::open`] refuses, shared logs whose
    /// voters are not the cluster's, or shared logs admitting fewer groups than it runs.
    pub fn open_shared_logs(
        config: ReplicatedGroupsConfig,
        shared_log_config: SharedLogConfig,
        until: Instant,
    ) -> Result<Self, Refusal> {
        Self::validate(&config)?;
        let cluster: BTreeSet<NodeId> = config.voters.iter().copied().collect();
        let logged: BTreeSet<NodeId> = shared_log_config.voters.iter().copied().collect();
        if cluster != logged {
            return Err(amphora_api::invalid(
                "multi-raft shared logs",
                "the shared logs' voters must be the cluster's voters",
            ));
        }
        if shared_log_config.max_groups < config.group_count {
            return Err(amphora_api::invalid(
                "multi-raft shared logs",
                "the shared logs admit fewer groups than the cluster runs",
            ));
        }
        let shared = Arc::new(SharedNodeLogs::open(shared_log_config)?);
        Self::open_inner(config, Some(shared), until)
    }

    /// Refuses a configuration no cluster can run: no groups, no voters, more voters than the
    /// wake mask holds, a zero or repeated voter ID.
    fn validate(config: &ReplicatedGroupsConfig) -> Result<(), Refusal> {
        if config.group_count == 0 {
            return Err(amphora_api::invalid(
                "multi-raft group count",
                "at least one Raft group is required",
            ));
        }
        if config.voters.is_empty() {
            return Err(amphora_api::invalid(
                "multi-raft voters",
                "at least one voter node is required",
            ));
        }
        let max_voters = usize::try_from(u64::BITS).unwrap_or(64);
        if config.voters.len() > max_voters {
            return Err(amphora_api::invalid(
                "multi-raft voters",
                "voter count exceeds 64-bit wake mask width",
            ));
        }
        let mut seen_voters = BTreeSet::new();
        for &voter in &config.voters {
            if voter.0 == 0 {
                return Err(amphora_api::invalid(
                    "multi-raft voter id",
                    "Raft voter node IDs must be non-zero",
                ));
            }
            if !seen_voters.insert(voter) {
                return Err(amphora_api::invalid(
                    "multi-raft voters",
                    "duplicate voter node ID",
                ));
            }
        }
        Ok(())
    }

    fn open_inner(
        config: ReplicatedGroupsConfig,
        shared_logs: Option<Arc<SharedNodeLogs>>,
        until: Instant,
    ) -> Result<Self, Refusal> {
        Self::validate(&config)?;
        let first_node = *config
            .voters
            .first()
            .ok_or_else(|| amphora_api::invalid("multi-raft voters", "missing voter"))?;
        let directory = even(first_node, config.group_count).map_err(|e| Refusal::Invalid {
            what: "multi-raft directory".to_owned(),
            why: format!("{e}"),
        })?;
        Self::open_directory(config, directory, shared_logs, until)
    }

    /// Opens independent replicated Raft groups for every physical [`GroupId`] owned in
    /// `directory` (including sparse IDs like `{2, 9}` and above-`u32` IDs like `4_294_967_297`),
    /// starts per-group Raft relays, waits for leaders, and balances leadership across voters
    /// (`AC-T1.14.4`).
    pub fn open_directory(
        mut config: ReplicatedGroupsConfig,
        directory: Directory,
        shared_logs: Option<Arc<SharedNodeLogs>>,
        until: Instant,
    ) -> Result<Self, Refusal> {
        directory.check().map_err(|e| Refusal::Invalid {
            what: "multi-raft directory".to_owned(),
            why: format!("{e}"),
        })?;
        let physical_ids: Vec<GroupId> = directory.groups().map(|(g, _)| g).collect();
        config.group_count = physical_ids.len();
        Self::validate(&config)?;
        let delivery_window = until
            .saturating_duration_since(Instant::now())
            .max(Duration::from_secs(1));

        let mut groups = StartedGroups(Vec::with_capacity(physical_ids.len()));
        let mut group_indices = BTreeMap::new();
        for (idx, group_id) in physical_ids.into_iter().enumerate() {
            let span = directory.span_of(group_id).ok_or_else(|| {
                amphora_api::invalid("multi-raft directory", "missing group span")
            })?;
            groups.0.push(ReplicatedGroup::start(
                group_id,
                span,
                &config,
                shared_logs.as_ref(),
                delivery_window,
                until,
            )?);
            group_indices.insert(group_id, idx);
        }

        let cluster = Self {
            config,
            directory: Arc::new(RwLock::new(Arc::new(directory))),
            groups: groups.into_arc(),
            group_indices: Arc::new(group_indices),
            shared_logs,
        };
        let _ = cluster.wait_all_leaders(until)?;
        let _ = cluster.rebalance_leaders(until)?;
        Ok(cluster)
    }

    fn group_by_id(&self, group: GroupId) -> Option<&Arc<ReplicatedGroup>> {
        let idx = *self.group_indices.get(&group)?;
        self.groups.get(idx)
    }

    /// Shared per-node WAL pool attached via [`Self::open_shared_logs`], if present.
    #[must_use]
    pub fn shared_logs(&self) -> Option<&Arc<SharedNodeLogs>> {
        self.shared_logs.as_ref()
    }

    /// Cloneable [`LogOpener`] for `node`'s shared per-node WAL, if opened via
    /// [`Self::open_shared_logs`].
    #[must_use]
    pub fn node_log_opener(&self, node: NodeId) -> Option<LogOpener<LogDevice>> {
        self.shared_logs.as_ref()?.opener(node)
    }

    /// Number of independent Raft groups managed by this router.
    #[must_use]
    pub fn group_count(&self) -> usize {
        self.groups.len()
    }

    /// Voter nodes shared across all Raft groups.
    #[must_use]
    pub fn voters(&self) -> &[NodeId] {
        &self.config.voters
    }

    /// Current routing [`Directory`] snapshot.
    #[must_use]
    pub fn directory(&self) -> Directory {
        (**self
            .directory
            .read()
            .unwrap_or_else(PoisonError::into_inner))
        .clone()
    }

    /// Generation of the routing [`Directory`].
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.directory
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .generation()
    }

    /// Advances this router's [`Directory`] monotonically if `directory` has a newer generation.
    pub fn route(&self, directory: &Directory) -> Result<(), reshard::Refused> {
        directory.check()?;
        let mut guard = self
            .directory
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if directory.generation() > guard.generation() {
            *guard = Arc::new(directory.clone());
        }
        Ok(())
    }

    /// Captures a lock-free per-thread [`GroupRouter`] snapshot with cached leader handles for
    /// zero-contention concurrent routed writes and reads.
    #[must_use]
    pub fn router(&self) -> GroupRouter {
        let directory = Arc::clone(
            &self
                .directory
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        );
        let leaders: Vec<CachedGroupLeader> = self
            .groups
            .iter()
            .map(|group| {
                let members_epoch = group.members_epoch.load(Ordering::Acquire);
                let leader_id = group.cached_leader.load(Ordering::Acquire);
                let db = if leader_id != 0 {
                    group.member_db(NodeId(leader_id)).map(|db| db.downgrade())
                } else {
                    None
                };
                CachedGroupLeader {
                    members_epoch,
                    leader_id,
                    db,
                }
            })
            .collect();
        GroupRouter {
            directory,
            groups: Arc::clone(&self.groups),
            group_indices: Arc::clone(&self.group_indices),
            leaders: Arc::from(leaders),
        }
    }

    /// Updates `group`'s authoritative [`Holding`] (e.g., when fencing or transferring a span).
    pub fn set_holding(&self, group: GroupId, holding: Holding) -> Result<(), reshard::Refused> {
        let target = self
            .group_by_id(group)
            .ok_or(reshard::Refused::NoGroup(group))?;
        target.set_holding(holding);
        Ok(())
    }

    /// Routes `key` through the current [`Directory`] and validates against the target group's
    /// authoritative [`Holding`].
    pub fn route_key(&self, key: &[u8]) -> Result<GroupId, Refused> {
        let directory = Arc::clone(
            &self
                .directory
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        );
        self.route_with(&directory, key)
    }

    /// Routes `key` using caller-supplied `directory` and verifies the target group's
    /// authoritative [`Holding`], returning [`Refused::Away`] when `directory` is stale or the
    /// span is fenced.
    pub fn route_with(&self, directory: &Directory, key: &[u8]) -> Result<GroupId, Refused> {
        let pos = reshard::position_of(key);
        let group_id = directory.owner(pos).ok_or(Refused::Groups)?;
        let group = self
            .group_by_id(group_id)
            .ok_or(Refused::Away(Away::Elsewhere))?;
        group.check_holding(pos)?;
        Ok(group_id)
    }

    /// Waits event-driven for every Raft group to have a live leader and returns the map of
    /// `GroupId -> leader NodeId`.
    pub fn wait_all_leaders(&self, until: Instant) -> Result<BTreeMap<GroupId, NodeId>, Refusal> {
        let mut leaders = BTreeMap::new();
        for group in self.groups.iter() {
            let leader = group.wait_leader(0, until)?;
            leaders.insert(group.id, leader);
        }
        Ok(leaders)
    }

    /// Current live leader node of `group`.
    pub fn group_leader(&self, group: GroupId, until: Instant) -> Result<NodeId, Refusal> {
        let target = self
            .group_by_id(group)
            .ok_or_else(|| amphora_api::invalid("multi-raft group", "unknown group id"))?;
        target.leader_db(until).map(|(leader, _)| leader)
    }

    /// Current leader count per cluster node across all `N` groups.
    pub fn leader_distribution(&self, until: Instant) -> Result<BTreeMap<NodeId, usize>, Refusal> {
        let mut counts: BTreeMap<NodeId, usize> = self
            .config
            .voters
            .iter()
            .copied()
            .map(|node| (node, 0usize))
            .collect();
        for group in self.groups.iter() {
            let leader = group.wait_leader(0, until)?;
            if let Some(slot) = counts.get_mut(&leader) {
                *slot = slot.saturating_add(1);
            }
        }
        Ok(counts)
    }

    /// Balances leadership across all live voter nodes using
    /// [`crate::placement::shard_manager::rebalance`], executing each planned
    /// [`RebalanceAction::TransferLeader`] via [`ReplicaHandle::transfer`]. Returns the number of
    /// leadership transfers performed.
    pub fn rebalance_leaders(&self, until: Instant) -> Result<usize, Refusal> {
        if self.config.voters.len() <= 1 || self.groups.len() <= 1 {
            return Ok(0);
        }
        let profile = MachineProfile::current()
            .map_err(|e| Refusal::Unavailable(format!("host machine profile: {e}")))?;
        let cores_u64 = u64::try_from(profile.cores).unwrap_or(1).max(1);
        let capacity = Capacity::from_profile(
            &profile,
            Ceilings {
                nvme_iops: 1,
                nvme_bytes_per_s: 1,
                net_bytes_per_s: 1,
            },
        )
        .map_err(|e| Refusal::Unavailable(format!("host placement capacity: {e}")))?;
        // Unit leader weight = 0.1% of one host's CPU capacity (1_000 ppm per leader across any
        // core count: exact unit conversion from 10^9 ns/s / 1_000, never rounds to 0 and never
        // saturates u32::MAX).
        let leader_usage = Usage {
            cpu_ns_per_s: cores_u64.saturating_mul(1_000_000),
            ..Usage::default()
        };
        let policy = PlacementPolicy {
            level: DomainKind::Host,
            window: Duration::from_secs(1),
        };

        let mut total_transfers = 0usize;
        let max_rounds = self.groups.len();
        for _ in 0..max_rounds {
            let mut live_nodes = BTreeSet::new();
            let mut group_states = Vec::with_capacity(self.groups.len());
            for group in self.groups.iter() {
                for node in group.live_nodes() {
                    live_nodes.insert(node);
                }
                let leader = group.wait_leader(0, until)?;
                group_states.push(GroupState {
                    group: group.id,
                    leader,
                    voters: self.config.voters.clone(),
                    as_leader: leader_usage,
                    as_follower: Usage::default(),
                    bytes: 0,
                    by_load: None,
                });
            }
            let node_states: Vec<NodeState> = self
                .config
                .voters
                .iter()
                .copied()
                .map(|node| NodeState {
                    node,
                    capacity,
                    domain: FailureDomain {
                        region: 0,
                        az: 0,
                        rack: 0,
                        host: node.0,
                        switch_fate_id: 0,
                    },
                    live: live_nodes.contains(&node),
                })
                .collect();
            let plan = rebalance_placement(&node_states, &group_states, policy)
                .map_err(|e| Refusal::Unavailable(format!("leader placement rebalance: {e}")))?;
            let transfers: Vec<(GroupId, NodeId, NodeId)> = plan
                .actions
                .into_iter()
                .filter_map(|action| match action {
                    RebalanceAction::TransferLeader { group, from, to } => Some((group, from, to)),
                    RebalanceAction::MoveReplica { .. } | RebalanceAction::SplitRange { .. } => {
                        None
                    }
                })
                .collect();
            if transfers.is_empty() {
                break;
            }
            for (group_id, from, to) in transfers {
                if let Some(group) = self.group_by_id(group_id) {
                    let _ = group.transfer_leader(from, to, until)?;
                    total_transfers = total_transfers.saturating_add(1);
                }
            }
        }
        Ok(total_transfers)
    }

    /// Returns the leader [`Database`] handle for `group`.
    pub fn leader_database(&self, group: GroupId, until: Instant) -> Result<Database, Refusal> {
        let target = self
            .group_by_id(group)
            .ok_or_else(|| amphora_api::invalid("multi-raft group", "unknown group id"))?;
        target.leader_db(until).map(|(_, db)| db)
    }

    /// Returns node `node`'s [`Database`] handle for `group`, if that node is currently running.
    #[must_use]
    pub fn member_database(&self, group: GroupId, node: NodeId) -> Option<Database> {
        self.group_by_id(group)?.member_db(node)
    }

    /// Runs `statements` on every Raft group's leader (useful for cluster-wide DDL schema setup).
    pub fn execute_all(&self, statements: Vec<Statement>, until: Instant) -> Result<(), Refusal> {
        for group in self.groups.iter() {
            let _ = group.execute_with_retry(&statements, until)?;
        }
        Ok(())
    }

    /// Routes a single-group Records write directly by `reshard::row_key(namespace, family, key)`
    /// to the owning group's leader with zero cross-group coordination.
    pub fn put_record(
        &self,
        namespace: &str,
        family: &str,
        key: &[u8],
        value: &[u8],
        until: Instant,
    ) -> Result<(GroupId, Rev), ReplicatedGroupError> {
        self.router()
            .put_record(namespace, family, key, value, until)
    }

    /// Routes a linearizable single-key Records read directly to the owning group's leader.
    pub fn get_record(
        &self,
        namespace: &str,
        family: &str,
        key: &[u8],
        until: Instant,
    ) -> Result<(GroupId, Option<Row>), ReplicatedGroupError> {
        self.router().get_record(namespace, family, key, until)
    }

    /// Routes a single-group SQL write/query directly to `routing_key`'s owning Raft group leader
    /// with zero cross-group coordination.
    pub fn execute_routed(
        &self,
        routing_key: &[u8],
        statements: Vec<Statement>,
        until: Instant,
    ) -> Result<(GroupId, Vec<SqlResult>), ReplicatedGroupError> {
        self.router().execute_routed(routing_key, statements, until)
    }

    /// Routes a single-group SQL write/query using caller-supplied `directory` and verifies the
    /// target group's authoritative [`Holding`], returning [`ReplicatedGroupError::Routed`] with
    /// [`Refused::Away`] when `directory` is stale or fenced.
    pub fn execute_with_directory(
        &self,
        directory: &Directory,
        routing_key: &[u8],
        statements: Vec<Statement>,
        until: Instant,
    ) -> Result<(GroupId, Vec<SqlResult>), ReplicatedGroupError> {
        let group_id = self.route_with(directory, routing_key)?;
        let group = self
            .group_by_id(group_id)
            .ok_or(Refused::Away(Away::Elsewhere))?;
        let results = group.execute_with_retry(&statements, until)?;
        Ok((group_id, results))
    }

    /// Routes a single-group linearizable [`Database::query`] directly to `routing_key`'s owning
    /// group leader.
    pub fn query_routed<R, F>(
        &self,
        routing_key: &[u8],
        until: Instant,
        answer: AnswerMax<R>,
        f: F,
    ) -> Result<(GroupId, R), ReplicatedGroupError>
    where
        R: crate::database::AnswerBytes + Send + 'static,
        F: FnOnce(&mut crate::sql::Connection<'_>) -> anyhow::Result<R> + Send + 'static,
    {
        let group_id = self.route_key(routing_key)?;
        let group = self
            .group_by_id(group_id)
            .ok_or(Refused::Away(Away::Elsewhere))?;
        let (_, db) = group.leader_db(until)?;
        let value = db.query(until, answer, f)?;
        Ok((group_id, value))
    }

    /// Opens an [`crate::xgroup::sql::Cluster`] coordinator over all real replicated Raft groups
    /// keyed by their physical 64-bit [`GroupId`]s (`AC-T1.14.4`), with [`XGroupAnswerAt::Resolved`]
    /// and [`XGroupOnRefused::Retry`] so multi-group atomic transactions commit or abort atomically
    /// across real Raft quorums — including sparse (`{2, 9}`) and above-`u32` (`4_294_967_297`)
    /// physical group IDs with zero narrowing.
    pub fn open_xgroup(
        &self,
        coordinator_id: u64,
        protocol: XGroupProtocol,
        in_flight: usize,
        until: Instant,
    ) -> Result<XGroupCluster, Refusal> {
        let mut members = BTreeMap::new();
        for group in self.groups.iter() {
            let (_, db) = group.leader_db(until)?;
            prepare_xgroup(&db, until)?;
            members.insert(group.id.0, XGroupMember::Local(db));
        }
        let registry = members.keys().next().copied().unwrap_or(0);
        let directory = Arc::clone(&self.directory);
        let route: XGroupRoute = Arc::new(move |key: &[u8]| {
            directory
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .owner(reshard::position_of(key))
                .map_or(registry, |g| g.0)
        });
        let options = XGroupOptions {
            on_refused: XGroupOnRefused::Retry,
            fault: None,
            answer_at: XGroupAnswerAt::Resolved,
        };
        XGroupCluster::open_with_map(
            XGroupMap {
                groups: members,
                registry,
            },
            route,
            coordinator_id,
            protocol,
            in_flight,
            options,
            until,
        )
    }

    /// Stops node `node` across all `N` Raft groups, dropping its local replicas so surviving
    /// quorums elect new leaders for any groups it led. Returns the count of replicas stopped.
    pub fn stop_node(&self, node: NodeId) -> Result<usize, Refusal> {
        if !self.config.voters.contains(&node) {
            return Err(amphora_api::invalid(
                "multi-raft node",
                "node is not a voter of this cluster",
            ));
        }
        let mut stopped = 0usize;
        for group in self.groups.iter() {
            if group.stop_node(node) {
                stopped = stopped.saturating_add(1);
            }
        }
        if let Some(shared) = &self.shared_logs {
            shared.close_node(node)?;
        }
        Ok(stopped)
    }

    /// Restarts node `node` across all `N` Raft groups from its durable on-disk storage and Raft
    /// logs, reattaching it to every group's event-driven relay. Returns the count of replicas
    /// reopened.
    pub fn restart_node(&self, node: NodeId, until: Instant) -> Result<usize, Refusal> {
        if !self.config.voters.contains(&node) {
            return Err(amphora_api::invalid(
                "multi-raft node",
                "node is not a voter of this cluster",
            ));
        }
        if let Some(shared) = &self.shared_logs {
            shared.reopen_node(node)?;
        }
        let mut reopened = 0usize;
        for group in self.groups.iter() {
            if group.restart_node(node, until)? {
                reopened = reopened.saturating_add(1);
            }
        }
        Ok(reopened)
    }
}

impl Drop for ReplicatedGroups {
    fn drop(&mut self) {
        for group in self.groups.iter() {
            group.wake.stop();
        }
        for group in self.groups.iter() {
            group.shutdown();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Do: open two single-voter members on groups 1 and 2 of one node's shared log, commit to
    /// both, drop group 1's member, commit to group 2, then open group 1's member again on the
    /// same open log. Expect: group 2 commits on after group 1's drop (the node's log stays open);
    /// group 1 reopens on it, its claim let go, holding its own key and not group 2's; neither
    /// member made a log file of its own (CP-T1.8; docs/design/reshard.md, "One log per node").
    #[test]
    fn one_members_drop_lets_go_of_its_group_alone_on_its_nodes_shared_log() {
        let dir = tempfile::tempdir().unwrap();
        let until = || Instant::now() + Duration::from_secs(30);
        let logs = SharedNodeLogs::open(SharedLogConfig::for_nodes(
            dir.path().join("wal"),
            vec![NodeId(1)],
            2,
            256 * 1024,
            HyperLogWaits::Never,
        ))
        .unwrap();
        let path = logs.log_path(NodeId(1));
        let (opener, incarnation) = logs.opening(NodeId(1)).unwrap();
        let open = |group: u64| {
            let db = Database::open_replicated_on(
                &dir.path().join(format!("group-{group}.db")),
                RaftLog::Shared {
                    path: &path,
                    opener: &opener,
                    group: shared_log_group(GroupId(group)),
                    incarnation,
                },
                ReplicaConfig {
                    node_id: 1,
                    voters: vec![1],
                    learners: Vec::new(),
                    bootstrap: None,
                },
                Durability::Persisted,
                QuorumPolicy::default(),
                until(),
            )
            .unwrap();
            db.replica().unwrap().wait_leader(0, until()).unwrap();
            db
        };
        let put = |db: &Database, key: &[u8]| {
            db.namespace("app")
                .unwrap()
                .commit(
                    Tx {
                        conds: Vec::new(),
                        writes: vec![Write::Put {
                            family: "kv".to_owned(),
                            key: key.to_vec(),
                            value: key.to_vec(),
                        }],
                    },
                    until(),
                )
                .unwrap();
        };
        let get = |db: &Database, key: &[u8]| {
            db.namespace("app")
                .unwrap()
                .get("kv", key, Consistency::Linearizable, until())
                .unwrap()
                .map(|row| row.value)
        };

        let first = open(1);
        let second = open(2);
        put(&first, b"one");
        put(&second, b"two");
        drop(first);
        put(&second, b"two-after");

        let first = open(1);
        assert_eq!(get(&first, b"one"), Some(b"one".to_vec()));
        assert_eq!(get(&first, b"two"), None, "group 1 holds group 2's key");
        put(&first, b"one-after");
        assert_eq!(get(&second, b"two-after"), Some(b"two-after".to_vec()));
        assert_eq!(get(&second, b"one"), None, "group 2 holds group 1's key");
        let made: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .filter(|name| name.to_string_lossy().ends_with(".log"))
            .collect();
        assert_eq!(made, Vec::<std::ffi::OsString>::new(), "a member's own log");
        assert_eq!(logs.node_count(), 1);
    }

    /// AC-T1.8.5 (REV-L131-L133 P2 #3; docs/design/reshard.md, "Node stop and restart"). Do: open
    /// a member on its node's shared log, commit, then open the same member on a log of its own at
    /// the shared log's path. Expect: that open is refused `Invalid` before it touches the live
    /// member, which goes on reading and committing through its handle.
    #[test]
    fn an_own_log_open_of_a_live_shared_log_member_is_refused_and_the_member_still_serves() {
        let dir = tempfile::tempdir().unwrap();
        let until = || Instant::now() + Duration::from_secs(30);
        let logs = SharedNodeLogs::open(SharedLogConfig::for_nodes(
            dir.path().join("wal"),
            vec![NodeId(1)],
            1,
            256 * 1024,
            HyperLogWaits::Never,
        ))
        .unwrap();
        let path = logs.log_path(NodeId(1));
        let (opener, incarnation) = logs.opening(NodeId(1)).unwrap();
        let db_path = dir.path().join("group-1.db");
        let config = ReplicaConfig {
            node_id: 1,
            voters: vec![1],
            learners: Vec::new(),
            bootstrap: None,
        };
        let live = Database::open_replicated_on(
            &db_path,
            RaftLog::Shared {
                path: &path,
                opener: &opener,
                group: shared_log_group(GroupId(1)),
                incarnation,
            },
            config.clone(),
            Durability::Persisted,
            QuorumPolicy::default(),
            until(),
        )
        .unwrap();
        live.replica().unwrap().wait_leader(0, until()).unwrap();
        let put = |db: &Database, key: &[u8]| {
            db.namespace("app").unwrap().commit(
                Tx {
                    conds: Vec::new(),
                    writes: vec![Write::Put {
                        family: "kv".to_owned(),
                        key: key.to_vec(),
                        value: key.to_vec(),
                    }],
                },
                until(),
            )
        };
        put(&live, b"before").unwrap();

        let own = Database::open_replicated_on(
            &db_path,
            RaftLog::Own(&path),
            config,
            Durability::Persisted,
            QuorumPolicy::default(),
            until(),
        );
        assert!(
            matches!(own, Err(Refusal::Invalid { .. })),
            "the own-log open: {:?}",
            own.map(|_| ())
        );

        put(&live, b"after").unwrap();
        for key in [&b"before"[..], b"after"] {
            let row = live
                .namespace("app")
                .unwrap()
                .get("kv", key, Consistency::Linearizable, until())
                .unwrap();
            assert_eq!(row.map(|row| row.value), Some(key.to_vec()));
        }
    }

    /// Do: run a node's first sixty-four batches of one work with no commit measured anywhere
    /// (so each doubles from the last), each unit holding 4 KiB, under a budget of 1 MiB. Expect:
    /// the batches grow from one unit by doubling, and never past the 256 units the budget holds,
    /// nor below one, however long they go on; with a budget a unit can't fit in, one unit a
    /// batch (T-T1.9.R8: every resource bounded, docs/design/reshard.md, decision "A batch bounded
    /// by the process's memory").
    #[test]
    fn batches_with_no_commit_double_only_as_far_as_the_memory_holds() {
        let memory = 1 << 20;
        let mut cost = Cost::default();
        let mut sizes = Vec::new();
        for _ in 0..64 {
            let units = cost.within(None, memory, cost.unit_bytes);
            sizes.push(units);
            cost.ran(units, Duration::from_micros(1), units * 4096);
        }
        assert_eq!(sizes.get(..4), Some(&[1, 2, 4, 8][..]));
        assert_eq!(sizes.iter().max(), Some(&256));
        assert_eq!(sizes.last(), Some(&256));
        assert!(sizes.iter().all(|&n| n >= 1));
        assert_eq!(cost.within(None, 100, cost.unit_bytes), 1);
        // With room for every batch, the doubling alone would have gone on past the bound.
        assert!(cost.within(None, u64::MAX, 1) > 256);
    }

    /// Do: learn a batch from the time it took (a commit's mean known) while each unit holds more
    /// bytes than the budget leaves room for. Expect: the memory's bound, not the time's
    /// (T-T1.9.R8).
    #[test]
    fn a_batch_learned_from_time_is_still_bounded_by_memory() {
        let mut cost = Cost::default();
        cost.ran(10, Duration::from_micros(10), 10 * 1000);
        // A commit of 1 ms holds 1,000 units of 1 µs: by time, 1,000.
        assert_eq!(
            cost.within(Some(1_000_000), u64::MAX, cost.unit_bytes),
            1000
        );
        assert_eq!(cost.within(Some(1_000_000), 50_000, cost.unit_bytes), 50);
    }

    /// Do: size the batches' budget from a process limit of 64 GiB, and with no limit said.
    /// Expect: decision 26's pool, a quarter of the limit; its fallback where none is said.
    #[test]
    fn a_batch_is_bounded_by_the_process_pool_of_pages() {
        assert_eq!(batch_memory(Some(64 << 30)), 16 << 30);
        assert_eq!(
            batch_memory(None),
            u64::try_from(crate::db::default_pages(None)).unwrap() * crate::db::PAGE_BYTES
        );
    }

    /// W18B (`data-structures-first`): zero-alloc streaming `position_of_row_key` must match
    /// `reshard::position_of(&reshard::row_key(...))` bit-for-bit across empty, short, and long
    /// namespaces, families, and binary keys.
    #[test]
    fn w18b_position_of_row_key_matches_allocating_row_key_exactly() {
        let namespaces = ["", "a", "app", "kiln.prod.us-east-1"];
        let families = ["", "kv", "accounts", "pgbench_history_v19"];
        for ns in namespaces {
            for fam in families {
                for len in [0usize, 1, 7, 8, 16, 63, 129] {
                    let key: Vec<u8> = (0..len)
                        .map(|i| u8::try_from((i * 31 + ns.len() + fam.len()) & 0xff).unwrap())
                        .collect();
                    let expected = reshard::position_of(&reshard::row_key(ns, fam, &key).unwrap());
                    let actual = position_of_row_key(ns, fam, &key).unwrap();
                    assert_eq!(
                        actual, expected,
                        "mismatch for ns={ns:?} fam={fam:?} len={len}"
                    );
                }
            }
        }
    }

    /// W18B (`CP-T1.8`): `SharedNodeLogs` opens exactly one `hyper_log::Log` per voter node,
    /// commits durable entries across multiple `GroupLog`s sharing one device, and recovers every
    /// group's exact log tail after close and reopen.
    #[test]
    fn w18b_shared_node_logs_commits_and_recovers_multiple_groups_on_one_wal() {
        let dir = tempfile::tempdir().unwrap();
        let voters = vec![NodeId(1), NodeId(2), NodeId(3)];
        let cfg = SharedLogConfig::for_nodes(
            dir.path().to_path_buf(),
            voters.clone(),
            6,
            64 * 1024,
            HyperLogWaits::Never,
        );
        {
            let logs = SharedNodeLogs::open(cfg.clone()).unwrap();
            assert_eq!(logs.node_count(), 3);
            for &node in &voters {
                for g in 0..6u64 {
                    let mut gl = logs.claim_group(node, GroupId(g)).unwrap();
                    let payload = format!("node-{}-group-{g}", node.0).into_bytes();
                    gl.write(hyper_log::Update {
                        entries: Some(hyper_log::Entries {
                            first: 1,
                            entries: vec![hyper_log::Entry {
                                term: 1,
                                bytes: payload,
                            }],
                        }),
                        ..hyper_log::Update::default()
                    })
                    .unwrap();
                }
            }
            assert!(logs.total_flushes().unwrap() >= 3);
            logs.close().unwrap();
        }

        // Reopen from disk and verify every group on every node recovered intact.
        let reopened = SharedNodeLogs::open(cfg).unwrap();
        for &node in &voters {
            for g in 0..6u64 {
                let gl = reopened.claim_group(node, GroupId(g)).unwrap();
                let view = gl.view().unwrap().expect("group must recover after reopen");
                assert_eq!(view.last, 1);
                let mut fetched = hyper_log::Fetched::new();
                fetched = gl
                    .fetch(1, 2, hyper_log::Page::payload(64 * 1024), fetched)
                    .unwrap();
                let (term, bytes) = fetched.get(0).expect("entry 1 must recover");
                assert_eq!(term, 1);
                assert_eq!(bytes, format!("node-{}-group-{g}", node.0).as_bytes());
            }
        }
        reopened.close().unwrap();
    }

    fn result(affected: u64) -> SqlResult {
        SqlResult {
            rows: Vec::new(),
            affected,
            last_insert_rowid: 0,
        }
    }

    fn insert(blob: usize) -> Statement {
        Statement {
            sql: "INSERT INTO t VALUES (?1)".to_owned(),
            params: vec![amphora_api::Value::Blob(vec![0; blob])],
        }
    }

    /// A wave of callers holding `counts` statements each, and the replies they wait on.
    fn wave_of(counts: &[usize]) -> (Vec<PendingSqlItem>, Vec<Arc<CoalescedReply>>) {
        let until = Instant::now() + Duration::from_secs(60);
        let mut wave = Vec::new();
        let mut replies = Vec::new();
        for &count in counts {
            let reply = CoalescedReply::new();
            wave.push(PendingSqlItem {
                statements: (0..count).map(|_| insert(1)).collect(),
                until,
                reply: Arc::clone(&reply),
                charge: 0,
            });
            replies.push(reply);
        }
        (wave, replies)
    }

    fn answer(reply: &CoalescedReply) -> Result<Vec<SqlResult>, Refusal> {
        reply.wait_until(Instant::now() + Duration::from_secs(60))
    }

    /// REV-L117-L120 P2 #1 (AC-T1.8.5): a combined wave whose outcome is unknown may have
    /// committed. Do: settle a 2-caller wave whose combined batch answers each indeterminate
    /// refusal. Expect: the batch ran once, no caller's statements ran again, and every caller
    /// hears that refusal.
    #[test]
    fn a_wave_that_may_have_committed_is_never_run_again() {
        for refusal in [
            Refusal::UnknownOutcome,
            Refusal::Timeout,
            Refusal::Unavailable("lost".to_owned()),
            Refusal::Fenced("disk".to_owned()),
        ] {
            let (wave, replies) = wave_of(&[1, 2]);
            let mut ran = Vec::new();
            settle_wave(wave, Instant::now, |batch, _| {
                ran.push(batch.len());
                Err(refusal.clone())
            });
            assert_eq!(ran, vec![3], "{refusal:?} must not be replayed");
            for reply in &replies {
                assert_eq!(answer(reply), Err(refusal.clone()));
            }
        }
    }

    /// REV-L117-L120 P2 #1 (AC-T1.8.5): an answer that does not carry one result per statement
    /// came from a batch that committed. Do: answer a 3-statement wave with 2 results. Expect: it
    /// ran once and every caller hears UnknownOutcome.
    #[test]
    fn a_wave_answered_with_the_wrong_count_is_unknown_to_every_caller() {
        let (wave, replies) = wave_of(&[1, 2]);
        let mut ran = 0;
        settle_wave(wave, Instant::now, |_, _| {
            ran += 1;
            Ok(vec![result(1), result(2)])
        });
        assert_eq!(ran, 1);
        for reply in &replies {
            assert_eq!(answer(reply), Err(Refusal::UnknownOutcome));
        }
    }

    /// REV-L117-L120 P2 #1 (AC-T1.8.5): a combined batch refused by SQL wrote nothing. Do: refuse
    /// the combined batch `Invalid`, then answer each caller alone. Expect: the batch ran, then
    /// each caller's own statements once, and each caller gets its own answer.
    #[test]
    fn a_wave_that_wrote_nothing_runs_again_one_caller_at_a_time() {
        let (wave, replies) = wave_of(&[1, 2]);
        let mut ran = Vec::new();
        settle_wave(wave, Instant::now, |batch, _| {
            ran.push(batch.len());
            match batch.len() {
                3 => Err(amphora_api::invalid("sql", "constraint")),
                1 => Err(Refusal::Conflict {
                    family: "t".to_owned(),
                    key: Vec::new(),
                    at: None,
                }),
                n => Ok((0..n).map(|i| result(u64::try_from(i).unwrap())).collect()),
            }
        });
        assert_eq!(ran, vec![3, 1, 2]);
        assert!(matches!(answer(&replies[0]), Err(Refusal::Conflict { .. })));
        assert_eq!(answer(&replies[1]), Ok(vec![result(0), result(1)]));
    }

    /// CP-T1.8: a combined wave answered in full hands each caller its own statements' results.
    #[test]
    fn a_wave_answered_in_full_hands_each_caller_its_own_results() {
        let (wave, replies) = wave_of(&[1, 2]);
        settle_wave(wave, Instant::now, |_, _| {
            Ok(vec![result(10), result(20), result(30)])
        });
        assert_eq!(answer(&replies[0]), Ok(vec![result(10)]));
        assert_eq!(answer(&replies[1]), Ok(vec![result(20), result(30)]));
    }

    /// REV-L121-L124 P2 #4 (AC-T1.8.5): a caller whose deadline passed while it was queued has
    /// heard `Timeout`, so its row must never commit. Do: settle a wave of a caller already past
    /// its deadline beside two live callers, one with a nearer deadline. Expect: only the live
    /// callers' statements run, under the nearer deadline, and the expired caller hears `Timeout`.
    #[test]
    fn a_caller_past_its_deadline_is_never_submitted_and_a_wave_keeps_its_nearest_deadline() {
        let now = Instant::now();
        let past = now.checked_sub(Duration::from_millis(1)).unwrap();
        let near = now + Duration::from_secs(60);
        let far = now + Duration::from_secs(3600);
        let expired = CoalescedReply::new();
        let soon = CoalescedReply::new();
        let late = CoalescedReply::new();
        let marked = |sql: &str| Statement {
            sql: sql.to_owned(),
            params: Vec::new(),
        };
        let wave = vec![
            PendingSqlItem {
                statements: vec![marked("INSERT INTO t VALUES ('expired')")],
                until: past,
                reply: Arc::clone(&expired),
                charge: 0,
            },
            PendingSqlItem {
                statements: vec![marked("INSERT INTO t VALUES ('far')")],
                until: far,
                reply: Arc::clone(&late),
                charge: 0,
            },
            PendingSqlItem {
                statements: vec![marked("INSERT INTO t VALUES ('near')")],
                until: near,
                reply: Arc::clone(&soon),
                charge: 0,
            },
        ];
        let mut ran: Vec<(Vec<String>, Instant)> = Vec::new();
        settle_wave(wave, Instant::now, |batch, until| {
            ran.push((batch.iter().map(|s| s.sql.clone()).collect(), until));
            Ok(batch.iter().map(|_| result(1)).collect())
        });
        assert_eq!(
            ran,
            vec![(
                vec![
                    "INSERT INTO t VALUES ('far')".to_owned(),
                    "INSERT INTO t VALUES ('near')".to_owned()
                ],
                near
            )]
        );
        assert_eq!(answer(&expired), Err(Refusal::Timeout));
        assert_eq!(answer(&late), Ok(vec![result(1)]));
        assert_eq!(answer(&soon), Ok(vec![result(1)]));
    }

    /// REV-L121-L124 P2 #4 (AC-T1.8.5): a caller that expires while its combined batch is refused
    /// is not run again alone. Do: settle a two-caller wave, on a clock the test moves, whose
    /// combined batch is refused `Invalid` after the clock passed the first caller's deadline.
    /// Expect: the combined batch of three ran, then only the live caller's two statements, and
    /// the expired caller hears `Timeout`.
    #[test]
    fn a_caller_that_expires_during_a_refused_wave_is_not_run_again() {
        let start = Instant::now();
        let clock = std::cell::Cell::new(start);
        let first_until = start + Duration::from_secs(1);
        let first = CoalescedReply::new();
        let second = CoalescedReply::new();
        let wave = vec![
            PendingSqlItem {
                statements: vec![insert(1)],
                until: first_until,
                reply: Arc::clone(&first),
                charge: 0,
            },
            PendingSqlItem {
                statements: vec![insert(2), insert(3)],
                until: start + Duration::from_secs(3600),
                reply: Arc::clone(&second),
                charge: 0,
            },
        ];
        let mut ran = Vec::new();
        settle_wave(
            wave,
            || clock.get(),
            |batch, _| {
                ran.push(batch.len());
                if batch.len() == 3 {
                    clock.set(first_until);
                    return Err(amphora_api::invalid("statement", "constraint"));
                }
                Ok(batch.iter().map(|_| result(1)).collect())
            },
        );
        assert_eq!(
            ran,
            vec![3, 2],
            "the combined batch, then the live caller alone"
        );
        assert_eq!(answer(&first), Err(Refusal::Timeout));
        assert_eq!(answer(&second), Ok(vec![result(1), result(1)]));
    }

    /// REV-L121-L124 P2 #2 (AC-T1.8.5; reshard.md, falsified by "a flat-combined SQL error
    /// poisoning a sibling waiter"): a statement the engine refuses for what its caller asked never
    /// fails an innocent caller in its wave. Do: on a real database, settle one wave of an
    /// innocent insert, an insert a trigger aborts with `RAISE(ABORT, ..)`, an insert of
    /// `abs(-9223372036854775808)` (integer overflow), a caller the engine refuses with a planning
    /// error and one it refuses with an invalid argument, and a second innocent insert. Expect:
    /// each refused caller hears `Invalid` naming the statement, both innocent callers' rows
    /// commit, and no refused caller's row does.
    #[test]
    fn a_deterministic_sql_refusal_in_a_wave_never_fails_an_innocent_sibling() {
        use amphora_engine::LimboError;
        let dir = tempfile::tempdir().unwrap();
        let until = Instant::now() + Duration::from_secs(60);
        let db = Database::open(&dir.path().join("wave.db"), until).unwrap();
        let sql = |text: &str| Statement {
            sql: text.to_owned(),
            params: Vec::new(),
        };
        db.execute(
            vec![
                sql("CREATE TABLE t(x INTEGER)"),
                sql("CREATE TRIGGER no_666 BEFORE INSERT ON t WHEN NEW.x = 666 \
                     BEGIN SELECT RAISE(ABORT, 'no 666'); END"),
            ],
            until,
        )
        .unwrap();
        // The engine raises these two only on statements no SQL text reaches portably; each
        // stands in a caller's batch as the engine's own error, classified by production code.
        let planning = "INSERT INTO t VALUES (100)";
        let argument = "INSERT INTO t VALUES (200)";
        let callers = [
            "INSERT INTO t VALUES (1)",
            "INSERT INTO t VALUES (666)",
            "INSERT INTO t VALUES (abs(-9223372036854775808))",
            planning,
            argument,
            "INSERT INTO t VALUES (2)",
        ];
        let mut wave = Vec::new();
        let mut replies = Vec::new();
        for text in callers {
            let reply = CoalescedReply::new();
            wave.push(PendingSqlItem {
                statements: vec![sql(text)],
                until,
                reply: Arc::clone(&reply),
                charge: 0,
            });
            replies.push(reply);
        }
        let mut combined_ran = 0;
        settle_wave(wave, Instant::now, |batch, until| {
            if let [only] = batch {
                let engine = if only.sql == planning {
                    Some(LimboError::PlanningError("no query solution".to_owned()))
                } else if only.sql == argument {
                    Some(LimboError::InvalidArgument(
                        "module argument list".to_owned(),
                    ))
                } else {
                    None
                };
                if let Some(engine) = engine {
                    return Err(crate::database::refused(&anyhow::Error::new(engine)));
                }
            } else {
                combined_ran += 1;
            }
            db.execute(batch.to_vec(), until)
        });
        assert_eq!(
            combined_ran, 1,
            "the wave ran once combined, on the database"
        );
        let answers: Vec<_> = replies.iter().map(|reply| answer(reply)).collect();
        for refused in [1, 2, 3, 4] {
            assert!(
                matches!(
                    answers.get(refused).unwrap(),
                    Err(Refusal::Invalid { what, .. }) if what == "statement"
                ),
                "caller {refused}: {:?}",
                answers.get(refused).unwrap()
            );
        }
        for innocent in [0, 5] {
            assert!(
                answers.get(innocent).unwrap().is_ok(),
                "innocent caller {innocent}: {:?}",
                answers.get(innocent).unwrap()
            );
        }
        let rows = db
            .execute(vec![sql("SELECT x FROM t ORDER BY x")], until)
            .unwrap();
        assert_eq!(
            rows.first().unwrap().rows,
            vec![
                vec![amphora_api::Value::Integer(1)],
                vec![amphora_api::Value::Integer(2)]
            ]
        );
    }

    /// REV-L117-L120 P2 #3 (T-T1.1.2): the queue's bound counts what it holds. Do: charge two
    /// statements that differ only in their blob's length, and an empty statement list. Expect:
    /// their charges differ by exactly the blobs' difference, and the empty list costs its slot.
    #[test]
    fn a_queued_callers_charge_counts_its_blobs_and_its_slot() {
        let small = vec![insert(16)];
        let big = vec![insert(1 << 20)];
        let small_charge = GroupWritePipeline::item_bytes(&small, small.capacity());
        let big_charge = GroupWritePipeline::item_bytes(&big, big.capacity());
        assert_eq!(big_charge - small_charge, (1 << 20) - 16);
        assert!(
            GroupWritePipeline::item_bytes(&[], 0)
                >= std::mem::size_of::<PendingSqlItem>() + std::mem::size_of::<CoalescedReply>()
        );
    }

    /// REV-L117-L120 P2 #3 (T-T1.1.2): a wave's charge is held until it has settled. Do: queue a
    /// 1 MiB blob behind the turn, fill the bound with it, and drain. Expect: a second blob is
    /// refused Full while the first is queued and while its wave runs, and admitted after.
    #[test]
    fn a_queued_blob_holds_its_charge_until_its_wave_settles() {
        let big = vec![insert(1 << 20)];
        let charge = GroupWritePipeline::item_bytes(&big, big.capacity());
        let pipeline = GroupWritePipeline::new(charge);
        let far = Instant::now() + Duration::from_secs(60);
        assert!(matches!(
            pipeline.admit(Vec::new(), far),
            Ok(Admitted::Run(_))
        ));
        let Ok(Admitted::Wait(reply)) = pipeline.admit(big.clone(), far) else {
            panic!("a caller behind the turn is queued");
        };
        assert_eq!(
            pipeline.admit(big.clone(), far).err(),
            Some(Refusal::Full { limit: charge })
        );
        let mut refused_while_running = None;
        pipeline.drain(|batch, _| {
            refused_while_running = Some(pipeline.admit(big.clone(), far).err());
            Ok(batch.iter().map(|_| result(1)).collect())
        });
        assert_eq!(
            refused_while_running,
            Some(Some(Refusal::Full { limit: charge }))
        );
        assert_eq!(answer(&reply), Ok(vec![result(1)]));
        assert!(matches!(
            pipeline.admit(Vec::new(), far),
            Ok(Admitted::Run(_))
        ));
        assert!(matches!(pipeline.admit(big, far), Ok(Admitted::Wait(_))));
    }

    /// REV-L117-L120 P3 (CP-T1.8): shared logs that can't serve the cluster are refused before
    /// any log file opens. Do: open with log voters {1, 2} for cluster voters {1, 2, 3}, with
    /// fewer admitted groups than the cluster runs, and with no groups. Expect: Invalid each
    /// time, and the data directory never made.
    #[test]
    fn shared_logs_unfit_for_the_cluster_are_refused_before_any_file_opens() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let cluster = |group_count| ReplicatedGroupsConfig {
            data_dir: data.clone(),
            voters: vec![NodeId(1), NodeId(2), NodeId(3)],
            group_count,
            durability: Durability::Persisted,
            policy: QuorumPolicy::default(),
        };
        let logs = |voters: Vec<NodeId>, max_groups| {
            SharedLogConfig::for_nodes(data.clone(), voters, max_groups, 64, HyperLogWaits::Never)
        };
        let all = vec![NodeId(1), NodeId(2), NodeId(3)];
        let until = Instant::now() + Duration::from_secs(10);
        for (config, shared) in [
            (cluster(2), logs(vec![NodeId(1), NodeId(2)], 2)),
            (cluster(3), logs(all.clone(), 2)),
            (cluster(0), logs(all, 2)),
        ] {
            assert!(matches!(
                ReplicatedGroups::open_shared_logs(config, shared, until),
                Err(Refusal::Invalid { .. })
            ));
            assert!(!data.exists(), "a refused open leaves no file behind");
        }
    }
}
