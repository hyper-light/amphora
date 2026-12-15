//! Amphora: the versioned storage's B-link tree (Amphora's `docs/design/engine.md`, decision 3).
//!
//! Lehman and Yao's tree on the buffer pool: each page bounded above and linked to its right
//! sibling, so an operation that reaches a page a split has just divided moves right until its key
//! is below the page's bound, and none holds a latch on a parent while it holds one on a child.
//! Inner pages are read from copies each descender keeps, current while their frame's version is
//! the one they were copied under ([`Descender`]); leaves are latched shared to read and exclusive
//! to write. A writer holds at most two latches, a page and the new page it splits into, and then
//! the parent alone; pages are never merged (an emptied page stays, as in Lehman and Yao's tree).
//! A split of the root makes the new root before the root's latch goes, as Lehman and Yao's
//! splitter holds the page it split until it has the level above: otherwise a writer that moved
//! right into the new page could split it in turn and find no level above it to post to.
//! Every loop over pages is bounded: by the tree's height going down, and by the pages handed out
//! moving right.

use super::coro_sched::{
    Cancelled, CoreCoroScheduler, CoroProbeBackend, FailedIo, Frame, Inspected, ProbeTicket,
};
use super::page::{self, Compare, Kind, SplitOpts, Tail};
use super::pool::{DirectErr, DirectPageWrite, Pool, PoolFrameHint};
use super::prefetch::prefetch_read;
use super::seqlock_pool::{FrameId, ReadRefused, ReadSnapshot};
use crate::error::LimboError;
use crate::storage::machine_profile::MachineProfile;
use crate::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use crate::sync::OnceLock;
use crate::Result;
use rustc_hash::FxHashMap;
use std::borrow::Cow;
use std::cmp::Ordering as Order;

/// On-page layout constants mirroring `super::page` for targeted-word optimistic seqlock reads.
const PAGE_HEADER: usize = 24;
const PAGE_SLOT: usize = 2;
const PAGE_MAX_SLOTS: usize = match page::PAGE_SIZE.checked_sub(PAGE_HEADER) {
    Some(rest) => match rest.checked_div(PAGE_SLOT) {
        Some(slots) => slots,
        None => 0,
    },
    None => 0,
};
const KEY_LEN_MASK: u16 = page::KEY_LEN;
const KIND_LEAF: u8 = 1;
const KIND_INNER: u8 = 2;

/// Levels a tree may have: past it an insert is refused (a typed error, never a stack).
pub const MAX_LEVELS: usize = 32;

/// Latches one writer holds at once at most: a page and the new page it splits into, and, while a
/// root splits, the new root (the module's comment). What a pool's frames bound the writers by.
pub const WRITER_LATCHES: usize = 3;

/// Combined inner-page entry cap one [`Descender`] keeps across raw page `copies`, parsed fast
/// non-root `pages`, and per-tree `saved` root states (plus at most one active `root_entry`);
/// past it, the descender clears the filled tier(s) so `copies.len() + pages.len() + saved.len()
/// <= COPIES` always holds.
const COPIES: usize = 1024;

/// Most slots a [`CoreCoroScheduler`] holds: one bit each in its `u64` masks.
const MAX_SCHED_SLOTS: usize = u64::BITS as usize;

/// Stack-array capacity for one staged B-link wave ([`Tree::route_batch_u64`]): the number of
/// [`WaveRoute`] descriptors fitting in one [`page::PAGE_SIZE`]
/// (`page::PAGE_SIZE / size_of::<WaveRoute>()`), bounding each route array to one database page on
/// the stack with zero heap allocations.
pub(crate) const MAX_BATCH_WAVE: usize =
    match page::PAGE_SIZE.checked_div(std::mem::size_of::<WaveRoute>()) {
        Some(n) if n > 0 => n,
        _ => 1,
    };

/// Derives the staged B-link wave width from the core's L1D cache size (when reported) or OS
/// virtual-memory page size, bounded to `1..=MAX_BATCH_WAVE` (`CLAUDE.md §5`,
/// `no-picked-constants`):
/// - With `l1d_bytes`: `l1d_bytes / (2 * page::PAGE_SIZE)` keeps one prefetched leaf page plus one
///   inner routing page per active key inside L1D (e.g., 16 on 128 KiB Apple Silicon L1D, 8 on
///   64 KiB ARM Neoverse L1D, 4–6 on 32–48 KiB x86_64 L1D).
/// - Without `l1d_bytes`: falls back to `os_page_bytes / page::PAGE_SIZE` (from `sysconf` /
///   `GetSystemInfo`), or `1` (minimum forward progress) if neither OS query is available.
#[inline]
fn derive_batch_wave_width(l1d_bytes: Option<usize>, os_page_bytes: Option<usize>) -> usize {
    let divisor = page::PAGE_SIZE.saturating_mul(2).max(1);
    let derived = match l1d_bytes {
        Some(l1d) => l1d.checked_div(divisor).unwrap_or(1),
        None => os_page_bytes
            .and_then(|os_page| os_page.checked_div(page::PAGE_SIZE))
            .unwrap_or(1),
    };
    derived.clamp(1, MAX_BATCH_WAVE)
}

/// Hardware-derived active wave width for staged B-link batch lookups, cached once per process.
#[inline]
pub(crate) fn batch_wave_width() -> usize {
    static WIDTH: OnceLock<usize> = OnceLock::new();
    *WIDTH.get_or_init(|| match MachineProfile::current() {
        Ok(profile) => derive_batch_wave_width(
            profile.l1d_bytes.map(std::num::NonZeroUsize::get),
            Some(profile.os_page_bytes),
        ),
        Err(_) => derive_batch_wave_width(None, super::memory::os_page_size()),
    })
}

/// Resolved leaf target and route metadata for one key in a staged batch wave
/// ([`Tree::route_batch_u64`]).
#[derive(Clone, Copy)]
pub(crate) struct WaveRoute {
    pub(crate) target_be: u64,
    pub(crate) leaf_page: u64,
    fences: Fences,
    pub(crate) leaf_hint: Option<FrameId>,
    hint_loc: LeafHintLoc,
    slow_descent: bool,
}

impl Default for WaveRoute {
    fn default() -> Self {
        Self {
            target_be: 0,
            leaf_page: 0,
            fences: Fences::default(),
            leaf_hint: None,
            hint_loc: LeafHintLoc::None,
            slow_descent: false,
        }
    }
}

/// Classification of one routed leaf probe in [`Tree::probe_routed_u64_with`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RoutedProbeOutcome {
    /// No visible cell at this key in the leaf (absent or committed tombstone); caller still checks
    /// `VTree::needs_graveyard(snap.start)` if any deleted history overlaps `snap.start`.
    Absent,
    /// Unversioned or committed inline-stamped (`!unstamped(w) && w <= snap_start`) live cell
    /// already handed to the caller's callback with zero pool latch held.
    FoundInline,
    /// Cell carries an open/newer inline writer or MVCC `heads` chain requiring `VTree` resolution.
    NeedsMvcc,
}

/// Orders keys: a tree's comparison.
pub type Comparator = Box<dyn Fn(&[u8], &[u8]) -> Order + Send + Sync>;

/// Shared immutable comparator handle kept inside [`Tree`] so atomic fresh-tree replacement
/// clones the comparator once at root publish without hot-path `Arc` churn.
pub(super) type SharedComparator = std::sync::Arc<dyn Fn(&[u8], &[u8]) -> Order + Send + Sync>;

static NEXT_TREE_UID: AtomicU64 = AtomicU64::new(1);

fn next_tree_uid() -> u64 {
    NEXT_TREE_UID.fetch_add(1, Ordering::Relaxed)
}

/// Location hints for O(1) commit stamping via [`Tree::stamp_inline_writer`]: the leaf and pool
/// frame last holding the cell, and (when `writer_off != 0`) the byte offset of its 8-byte
/// `INLINE_WRITER` word with the slot `slot_idx` that pointed at the cell. The fast path stamps
/// only while that slot still points at the cell, so a cell a later rewrite left dead on the page
/// is never stamped in place of the live one.
#[derive(Clone, Copy, Debug, Default)]
pub struct InlineStampHint {
    pub leaf: u64,
    pub frame: Option<PoolFrameHint>,
    pub writer_off: u16,
    pub slot_idx: u16,
}

/// A B-link tree in a pool: its root, which a split of the root replaces under the root's latch
/// (so one split at a time replaces it).
pub struct Tree {
    uid: u64,
    root: AtomicU64,
    /// Monotonic structural epoch bumped (`Ordering::Release`) after every inner-page insert,
    /// inner-page split, or root growth, allowing [`Descender`] to validate cached flat inner
    /// routing tables with a single `Acquire` load.
    inner_epoch: AtomicU64,
    cmp: SharedComparator,
    /// True once resolved as a pure lexicographical byte-order tree (e.g. rowid table trees),
    /// enabling inline seqlock binary search without dynamic comparator dispatch or per-step
    /// seqlock fences (`Pool::try_read_optimistic` validates once at the end of the probe).
    byte_order: AtomicBool,
    /// A test's pause of the next root split (`Tree::pause_next_root_split`).
    #[cfg(test)]
    pause: crate::sync::Mutex<Option<Pause>>,
}

/// Holds the next root split once the root's latch is released: `entered` says it has paused, and
/// it goes on when `release` says so (or is dropped).
#[cfg(test)]
struct Pause {
    entered: std::sync::mpsc::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

/// Sentinel marking an unpopulated route-embedded [`FrameId`] hint (valid `FrameId`s lie strictly
/// in `0..u32::MAX`).
const UNHINTED_FRAME: u32 = u32::MAX;

#[inline]
fn decode_hint(raw: u32) -> Option<FrameId> {
    if raw == UNHINTED_FRAME {
        None
    } else {
        Some(FrameId::from_index(raw))
    }
}

/// What a tree's cached inner pages are searched by, eight bytes a separator either way.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SepOrder {
    /// 8-byte keys in byte order, whole: equal separators are the same key.
    Whole,
    /// SQLite records, each by its [`FirstColumn::order_prefix`]: equal prefixes leave the whole keys to
    /// decide.
    RecordPrefix,
}

/// An inner page's separators in [`SepOrder`], stored in cache-dense Structure-of-Arrays layout
/// (`sep_keys` separate from `sep_children` and route-embedded `FrameId` hints) for zero-lock,
/// zero-fence inner routing in [`Descender`], reusing buffers in place across version refreshes.
/// Hot read-routing fields sit first so steady-state descent hits one cache line; cold refresh
/// metadata (`page_hint`, `version`, `owner_uid`, `right`) stays at the tail. Inner pages are of
/// level 1 and up: level 0 is a record tree's page that order prefixes can't route at `version`.
#[repr(C)]
struct FastInnerPage {
    validated_gen: u64,
    first: u64,
    high: Option<u64>,
    sep_keys: Vec<u64>,
    sep_children: Vec<u64>,
    sep_hints: Vec<u32>,
    first_hint: u32,
    page_hint: u32,
    level: u8,
    version: u64,
    owner_uid: u64,
    right: Option<u64>,
}

enum BoundedStep {
    /// The target is at or past this page's high key: follow the B-link right, where that high
    /// key is the sibling's exact low fence.
    MoveRight { next: Option<u64>, low_be: u64 },
    Child {
        child: u64,
        level: u8,
        low_be: Option<u64>,
        high_be: Option<u64>,
        slot_idx: Option<usize>,
        hint: Option<FrameId>,
    },
}

/// Location inside [`FastInnerCache`] of the route entry that yielded a leaf page, allowing
/// `Tree::read_cell` to populate the route-embedded [`FrameId`] hint on cold miss in O(1).
#[derive(Clone, Copy)]
enum LeafHintLoc {
    RootFirst,
    RootSep(usize),
    InnerFirst(u64),
    InnerSep(u64, usize),
    None,
}

/// Where `target` should sit among `n` strictly ascending 8-byte keys bounded by
/// `[lo_key, hi_key)`, by linear interpolation (Perl, Itai & Avni, "Interpolation search: a
/// log log N search", CACM 21(7), 1978): exact for densely packed rowids, and only a starting
/// point for [`guided_search`] otherwise. `None` when the bounds don't bracket `target`.
#[inline]
fn interpolate_index(target: u64, lo_key: u64, hi_key: u64, n: usize) -> Option<usize> {
    let span = hi_key.checked_sub(lo_key).filter(|&span| span > 0)?;
    let offset = target.checked_sub(lo_key).filter(|&offset| offset < span)?;
    let count = u64::try_from(n).ok()?;
    // A hardware 64-bit divide; 128-bit software division only when `offset * n` overflows.
    let estimate = match offset.checked_mul(count) {
        Some(product) => product.checked_div(span)?,
        None => u64::try_from(
            u128::from(offset)
                .checked_mul(u128::from(count))?
                .checked_div(u128::from(span))?,
        )
        .ok()?,
    };
    let last = n.checked_sub(1)?;
    Some(usize::try_from(estimate).ok()?.min(last))
}

/// Searches `n` strictly ascending keys, where `cmp_at(i)` orders the key at `i` against the
/// target: from `guess` outward by exponential search (Bentley & Yao, "An almost optimal
/// algorithm for unbounded searching", IPL 5(3), 1976), so a guess `e` slots off costs
/// `O(log e)` probes, then by bisection inside the bracket it found; by bisection alone without
/// a guess. Every probe narrows `[lo, hi)`, so the answer is exact whatever the guess.
/// `Ok(i)`: the key at `i` is the target; `Err(i)`: `i` keys order below it.
#[inline]
fn guided_search(
    n: usize,
    guess: Option<usize>,
    mut cmp_at: impl FnMut(usize) -> std::result::Result<Order, ReadRefused>,
) -> std::result::Result<std::result::Result<usize, usize>, ReadRefused> {
    let (mut lo, mut hi) = (0usize, n);
    if let Some(at) = guess.filter(|&at| at < n) {
        match cmp_at(at)? {
            Order::Equal => return Ok(Ok(at)),
            Order::Less => {
                lo = at.checked_add(1).ok_or(ReadRefused::OutOfFrame)?;
                let mut step = 1usize;
                while let Some(probe) = at.checked_add(step).filter(|&probe| probe < hi) {
                    match cmp_at(probe)? {
                        Order::Equal => return Ok(Ok(probe)),
                        Order::Less => lo = probe.checked_add(1).ok_or(ReadRefused::OutOfFrame)?,
                        Order::Greater => {
                            hi = probe;
                            break;
                        }
                    }
                    step = step.checked_mul(2).ok_or(ReadRefused::OutOfFrame)?;
                }
            }
            Order::Greater => {
                hi = at;
                let mut step = 1usize;
                while let Some(probe) = at.checked_sub(step).filter(|&probe| probe >= lo) {
                    match cmp_at(probe)? {
                        Order::Equal => return Ok(Ok(probe)),
                        Order::Greater => hi = probe,
                        Order::Less => {
                            lo = probe.checked_add(1).ok_or(ReadRefused::OutOfFrame)?;
                            break;
                        }
                    }
                    step = step.checked_mul(2).ok_or(ReadRefused::OutOfFrame)?;
                }
            }
        }
    }
    while lo < hi {
        let mid = hi
            .checked_sub(lo)
            .and_then(|width| lo.checked_add(width >> 1))
            .ok_or(ReadRefused::OutOfFrame)?;
        match cmp_at(mid)? {
            Order::Equal => return Ok(Ok(mid)),
            Order::Less => lo = mid.checked_add(1).ok_or(ReadRefused::OutOfFrame)?,
            Order::Greater => hi = mid,
        }
    }
    Ok(Err(lo))
}

impl FastInnerPage {
    fn heap_bytes(&self) -> usize {
        self.sep_keys
            .capacity()
            .saturating_mul(std::mem::size_of::<u64>())
            .saturating_add(
                self.sep_children
                    .capacity()
                    .saturating_mul(std::mem::size_of::<u64>()),
            )
            .saturating_add(
                self.sep_hints
                    .capacity()
                    .saturating_mul(std::mem::size_of::<u32>()),
            )
    }

    fn empty() -> Self {
        Self {
            validated_gen: 0,
            first: 0,
            high: None,
            sep_keys: Vec::new(),
            sep_children: Vec::new(),
            sep_hints: Vec::new(),
            first_hint: UNHINTED_FRAME,
            page_hint: UNHINTED_FRAME,
            level: 0,
            version: u64::MAX,
            owner_uid: 0,
            right: None,
        }
    }

    /// Holds a page its parser refused, as one nothing is routed through, when `order` is a record
    /// tree's: whether it does.
    fn hold_unrouted(&mut self, order: SepOrder) -> bool {
        self.level = 0;
        order == SepOrder::RecordPrefix
    }

    /// How many of a record tree's separators are below the keys of `prefix`, so which child holds
    /// them. `None` when only whole keys say: a separator or the page's high key has the same
    /// prefix, the high key's is lower, or the page isn't routed by prefixes.
    #[inline]
    fn route_prefix(&self, prefix: u64) -> Option<usize> {
        if self.level == 0 || self.high.is_some_and(|high| high <= prefix) {
            return None;
        }
        let below = self.sep_keys.partition_point(|&sep| sep < prefix);
        if self.sep_keys.get(below) == Some(&prefix) {
            None
        } else {
            Some(below)
        }
    }

    /// The child covering `target_be`, with its key bounds and cached [`FrameId`] hint, found by
    /// [`guided_search`] over dense 8-byte `sep_keys`.
    #[inline]
    fn route_with_bounds(
        &self,
        target_be: u64,
        parent_low: Option<u64>,
    ) -> std::result::Result<BoundedStep, ReadRefused> {
        if let Some(high) = self.high {
            if target_be >= high {
                return Ok(BoundedStep::MoveRight {
                    next: self.right,
                    low_be: high,
                });
            }
        }
        let n = self.sep_keys.len();
        let guess = if n > 1 {
            let lo_key = parent_low.or_else(|| self.sep_keys.first().copied());
            let hi_key = self
                .high
                .or_else(|| self.sep_keys.last().and_then(|&sep| sep.checked_add(1)));
            lo_key
                .zip(hi_key)
                .and_then(|(lo, hi)| interpolate_index(target_be, lo, hi, n))
        } else {
            None
        };
        let found = guided_search(n, guess, |i| {
            self.sep_keys
                .get(i)
                .map(|&sep| sep.cmp(&target_be))
                .ok_or(ReadRefused::OutOfFrame)
        })?;
        let (child, low_be, next, slot_idx, hint_raw) = match found {
            Ok(at) => {
                let &sep = self.sep_keys.get(at).ok_or(ReadRefused::OutOfFrame)?;
                let &child = self.sep_children.get(at).ok_or(ReadRefused::OutOfFrame)?;
                let hint_raw = self.sep_hints.get(at).copied().unwrap_or(UNHINTED_FRAME);
                (
                    child,
                    Some(sep),
                    at.checked_add(1).ok_or(ReadRefused::OutOfFrame)?,
                    Some(at),
                    hint_raw,
                )
            }
            Err(below) => match below.checked_sub(1) {
                Some(prev) => {
                    let &sep = self.sep_keys.get(prev).ok_or(ReadRefused::OutOfFrame)?;
                    let &child = self.sep_children.get(prev).ok_or(ReadRefused::OutOfFrame)?;
                    let hint_raw = self.sep_hints.get(prev).copied().unwrap_or(UNHINTED_FRAME);
                    (child, Some(sep), below, Some(prev), hint_raw)
                }
                None => (self.first, parent_low, 0, None, self.first_hint),
            },
        };
        Ok(BoundedStep::Child {
            child,
            level: self.level,
            low_be,
            high_be: self.sep_keys.get(next).copied().or(self.high),
            slot_idx,
            hint: decode_hint(hint_raw),
        })
    }
}

/// Lean last-visited leaf cache for read-only descents (32 bytes, zero `Path` copy).
#[derive(Clone, Copy)]
struct CachedReadLeaf {
    leaf_page: u64,
    low_be: Option<u64>,
    high_be: Option<u64>,
    frame_hint: Option<FrameId>,
}

impl CachedReadLeaf {
    #[inline]
    fn contains_bounds(&self, target_be: u64) -> bool {
        self.low_be.is_none_or(|lo| target_be >= lo) && self.high_be.is_none_or(|hi| target_be < hi)
    }
}

/// Last-visited leaf entry cached on [`FastInnerCache`] so `op_not_exists` -> `op_insert` and
/// sequential key runs hit the exact leaf (and its recorded inner [`Path`]) in O(1) without
/// descending inner pages twice (safe under Lehman & Yao B-link right-link monotonicity).
#[derive(Clone, Copy)]
struct CachedLeaf {
    leaf_page: u64,
    low_be: Option<u64>,
    high_be: Option<u64>,
    path_pages: [u64; MAX_LEVELS],
    path_len: usize,
}

impl CachedLeaf {
    #[inline]
    fn contains_bounds(&self, target_be: u64) -> bool {
        self.low_be.is_none_or(|lo| target_be >= lo) && self.high_be.is_none_or(|hi| target_be < hi)
    }

    #[inline]
    fn path(&self) -> Path {
        Path {
            pages: self.path_pages,
            len: self.path_len,
        }
    }
}

/// Result of a lean read-only [`Tree::descend_leaf_u64`] traversal.
type LeafDescent = (u64, Fences, Option<FrameId>, LeafHintLoc);

/// A leaf's key bounds as its parent's separators gave them on the way down: every key in the
/// leaf is at least `low` and below `high` (`None`: open, a tree's leftmost or rightmost leaves).
#[derive(Clone, Copy, Default)]
struct Fences {
    low: Option<u64>,
    high: Option<u64>,
}

/// Saved per-tree routing state preserved across multi-table transactions so alternating across
/// tables/indexes (`pgbench_accounts` <-> `pgbench_history`, joins, secondary indexes) never wipes
/// parsed inner pages, leaf `FrameId` hints, or `last_write_leaf` hints.
struct SavedTreeFast {
    tree_uid: u64,
    epoch: u64,
    root_page: u64,
    validation_gen: u64,
    root_entry: Option<FastInnerPage>,
    last_leaf: Option<CachedLeaf>,
    last_read_leaf: Option<CachedReadLeaf>,
    last_write_leaf: (u64, Option<PoolFrameHint>, u16),
}

impl SavedTreeFast {
    fn heap_bytes(&self) -> usize {
        self.root_entry
            .as_ref()
            .map_or(0, FastInnerPage::heap_bytes)
    }
}

/// Per-descender multi-tree flat inner-page routing cache validated lazily per page by frame
/// version so neither leaf splits nor alternating across tables drop unchanged inner entries.
/// Hot read metadata, `last_read_leaf`, `pages`, and `root_entry` sit first so single-tree
/// readers never touch write-only (`last_leaf`, `last_write_leaf`) or multi-tree (`saved`) lines.
#[repr(C)]
struct FastInnerCache {
    tree_uid: u64,
    root_page: u64,
    epoch: u64,
    validation_gen: u64,
    last_read_leaf: Option<CachedReadLeaf>,
    pages: FxHashMap<u64, FastInnerPage>,
    root_entry: Option<FastInnerPage>,
    last_leaf: Option<CachedLeaf>,
    last_write_leaf: (u64, Option<PoolFrameHint>, u16),
    next_vgen: u64,
    saved: Vec<SavedTreeFast>,
}

impl FastInnerCache {
    fn heap_bytes(&self) -> usize {
        let root = self
            .root_entry
            .as_ref()
            .map_or(0, FastInnerPage::heap_bytes);
        let pages_table = self
            .pages
            .capacity()
            .saturating_mul(std::mem::size_of::<(u64, FastInnerPage)>());
        let pages_vecs = self
            .pages
            .values()
            .fold(0usize, |n, p| n.saturating_add(p.heap_bytes()));
        let saved_table = self
            .saved
            .capacity()
            .saturating_mul(std::mem::size_of::<SavedTreeFast>());
        let saved_roots = self
            .saved
            .iter()
            .fold(0usize, |n, s| n.saturating_add(s.heap_bytes()));
        std::mem::size_of::<Self>()
            .saturating_add(root)
            .saturating_add(pages_table)
            .saturating_add(pages_vecs)
            .saturating_add(saved_table)
            .saturating_add(saved_roots)
    }

    fn new(tree_uid: u64, epoch: u64, root_page: u64) -> Self {
        Self {
            tree_uid,
            root_page,
            epoch,
            validation_gen: 1,
            last_read_leaf: None,
            pages: FxHashMap::default(),
            root_entry: None,
            last_leaf: None,
            last_write_leaf: (0, None, u16::MAX),
            next_vgen: 2,
            saved: Vec::new(),
        }
    }

    #[cold]
    #[inline(never)]
    fn init_root_entry_cold(&mut self) -> &mut FastInnerPage {
        self.root_entry.insert(FastInnerPage::empty())
    }

    #[inline]
    fn cached_inner_count(&self) -> usize {
        self.pages.len().saturating_add(self.saved.len())
    }

    #[cold]
    #[inline(never)]
    fn insert_empty_page_cold(
        &mut self,
        page: u64,
        raw_copies: &mut FxHashMap<u64, (u64, Vec<u8>)>,
    ) -> &mut FastInnerPage {
        if self.cached_inner_count().saturating_add(raw_copies.len()) >= COPIES {
            self.pages.clear();
            if self.saved.len().saturating_add(raw_copies.len()) >= COPIES {
                self.saved.clear();
                if raw_copies.len() >= COPIES {
                    raw_copies.clear();
                }
            }
        }
        self.pages.entry(page).or_insert_with(FastInnerPage::empty)
    }

    /// Issues a unique non-zero generation token across every active and saved tree in this cache
    /// so `dst.validated_gen == self.validation_gen` alone proves both tree ownership and epoch.
    #[cold]
    #[inline(never)]
    fn alloc_vgen(&mut self) -> u64 {
        if let Some(next) = self.next_vgen.checked_add(1) {
            let g = self.next_vgen;
            self.next_vgen = next;
            g
        } else {
            self.pages.clear();
            self.saved.clear();
            self.root_entry = None;
            self.next_vgen = 2;
            1
        }
    }

    #[inline(always)]
    fn sync_epoch(
        &mut self,
        tree_uid: u64,
        epoch: u64,
        root_page: u64,
        raw_copies: &mut FxHashMap<u64, (u64, Vec<u8>)>,
    ) -> bool {
        if self.tree_uid == tree_uid && self.root_page == root_page && self.epoch == epoch {
            return false;
        }
        self.sync_epoch_slow(tree_uid, epoch, root_page, raw_copies)
    }

    #[cold]
    #[inline(never)]
    fn sync_epoch_slow(
        &mut self,
        tree_uid: u64,
        epoch: u64,
        root_page: u64,
        raw_copies: &mut FxHashMap<u64, (u64, Vec<u8>)>,
    ) -> bool {
        if self.tree_uid != tree_uid {
            let outgoing = SavedTreeFast {
                tree_uid: self.tree_uid,
                epoch: self.epoch,
                root_page: self.root_page,
                validation_gen: self.validation_gen,
                root_entry: self.root_entry.take(),
                last_leaf: self.last_leaf.take(),
                last_read_leaf: self.last_read_leaf.take(),
                last_write_leaf: self.last_write_leaf,
            };
            if let Some(slot) = self.saved.iter_mut().find(|s| s.tree_uid == tree_uid) {
                let incoming = std::mem::replace(slot, outgoing);
                self.tree_uid = incoming.tree_uid;
                self.epoch = incoming.epoch;
                self.root_page = incoming.root_page;
                self.validation_gen = incoming.validation_gen;
                self.root_entry = incoming.root_entry;
                self.last_leaf = incoming.last_leaf;
                self.last_read_leaf = incoming.last_read_leaf;
                self.last_write_leaf = incoming.last_write_leaf;
            } else {
                if self.cached_inner_count().saturating_add(raw_copies.len()) >= COPIES {
                    self.saved.clear();
                    if self.pages.len().saturating_add(raw_copies.len()) >= COPIES {
                        self.pages.clear();
                        if raw_copies.len() >= COPIES {
                            raw_copies.clear();
                        }
                    }
                }
                self.saved.push(outgoing);
                self.tree_uid = tree_uid;
                self.epoch = epoch;
                self.root_page = root_page;
                self.validation_gen = self.alloc_vgen();
                self.root_entry = None;
                self.last_leaf = None;
                self.last_read_leaf = None;
                self.last_write_leaf = (0, None, u16::MAX);
                return true;
            }
        }
        if self.root_page != root_page {
            self.root_entry = None;
            self.last_leaf = None;
            self.last_read_leaf = None;
            self.root_page = root_page;
            self.epoch = epoch;
            self.validation_gen = self.alloc_vgen();
            return true;
        }
        if self.epoch != epoch {
            self.epoch = epoch;
            self.validation_gen = self.alloc_vgen();
            return true;
        }
        false
    }

    /// The child of record tree page `page` that holds the keys of `prefix`, as a descent that
    /// ends there, with `page`'s level. `None`: only whole keys say ([`FastInnerPage::route_prefix`]).
    #[inline]
    fn route_record(
        &mut self,
        pool: &Pool,
        page: u64,
        prefix: u64,
        raw_copies: &mut FxHashMap<u64, (u64, Vec<u8>)>,
    ) -> Result<Option<(LeafDescent, u8)>> {
        let (uid, vgen) = (self.tree_uid, self.validation_gen);
        let is_root = page == self.root_page;
        let entry = if is_root {
            match self.root_entry.as_mut() {
                Some(existing) => existing,
                None => self.init_root_entry_cold(),
            }
        } else {
            match self.pages.get_mut(&page) {
                Some(existing) => existing,
                None => self.insert_empty_page_cold(page, raw_copies),
            }
        };
        ensure_fast_inner_page(pool, uid, page, vgen, entry, SepOrder::RecordPrefix)?;
        let Some(below) = entry.route_prefix(prefix) else {
            return Ok(None);
        };
        let past = || corrupt_page("inner route past its separators");
        let high = entry.sep_keys.get(below).copied().or(entry.high);
        let (child, low, hint, loc) = match below.checked_sub(1) {
            Some(at) => (
                *entry.sep_children.get(at).ok_or_else(past)?,
                entry.sep_keys.get(at).copied(),
                entry.sep_hints.get(at).copied().unwrap_or(UNHINTED_FRAME),
                if is_root {
                    LeafHintLoc::RootSep(at)
                } else {
                    LeafHintLoc::InnerSep(page, at)
                },
            ),
            None => (
                entry.first,
                None,
                entry.first_hint,
                if is_root {
                    LeafHintLoc::RootFirst
                } else {
                    LeafHintLoc::InnerFirst(page)
                },
            ),
        };
        let fences = Fences { low, high };
        Ok(Some(((child, fences, decode_hint(hint), loc), entry.level)))
    }

    #[inline]
    fn update_leaf_hint(&mut self, loc: LeafHintLoc, leaf_page: u64, fid: FrameId) {
        let raw = fid.index();
        match loc {
            LeafHintLoc::RootFirst => {
                if let Some(root) = self.root_entry.as_mut() {
                    if root.first == leaf_page {
                        root.first_hint = raw;
                    }
                }
            }
            LeafHintLoc::RootSep(idx) => {
                if let Some(root) = self.root_entry.as_mut() {
                    if root.sep_children.get(idx).copied() == Some(leaf_page) {
                        if let Some(slot) = root.sep_hints.get_mut(idx) {
                            *slot = raw;
                        }
                    }
                }
            }
            LeafHintLoc::InnerFirst(parent) => {
                if let Some(inner) = self.pages.get_mut(&parent) {
                    if inner.first == leaf_page {
                        inner.first_hint = raw;
                    }
                }
            }
            LeafHintLoc::InnerSep(parent, idx) => {
                if let Some(inner) = self.pages.get_mut(&parent) {
                    if inner.sep_children.get(idx).copied() == Some(leaf_page) {
                        if let Some(slot) = inner.sep_hints.get_mut(idx) {
                            *slot = raw;
                        }
                    }
                }
            }
            LeafHintLoc::None => {}
        }
        if let Some(ref mut cached) = self.last_read_leaf {
            if cached.leaf_page == leaf_page {
                cached.frame_hint = Some(fid);
            }
        }
    }
}

/// Scratch buffer capacity: holds any cell up to `page::MAX_CELL` bytes placed at its
/// in-page 8-byte alignment offset (`rem = start & 7`) and rounded up to whole 8-byte words
/// for zero-shift [`ReadSnapshot::read_bytes_aligned`] copies.
const SCRATCH_BUF_LEN: usize = (page::MAX_CELL + 7).div_ceil(8) * 8;

/// Reusable key/value scratch buffers owned inline by [`Descender`] to avoid 1–2 KiB stack
/// zero-fills and heap allocations on every optimistic descent, leaf lookup, and direct leaf write.
struct ScratchBufs {
    key: [u8; SCRATCH_BUF_LEN],
    val: [u8; SCRATCH_BUF_LEN],
}

impl Default for ScratchBufs {
    fn default() -> Self {
        Self {
            key: [0u8; SCRATCH_BUF_LEN],
            val: [0u8; SCRATCH_BUF_LEN],
        }
    }
}

/// The copies of inner pages one reader or writer descends through, by page, each under the
/// frame version it was copied at.
pub struct Descender {
    copies: FxHashMap<u64, (u64, Vec<u8>)>,
    fast_inner: Option<Box<FastInnerCache>>,
    scratch: ScratchBufs,
    /// Last leaf written by this descender: `(tree_uid, leaf_page, frame_hint, last_ins_idx)`.
    last_write_leaf: (u64, u64, Option<PoolFrameHint>, u16),
}

impl Default for Descender {
    fn default() -> Self {
        Self {
            copies: FxHashMap::default(),
            fast_inner: None,
            scratch: ScratchBufs::default(),
            last_write_leaf: (0, 0, None, u16::MAX),
        }
    }
}

impl Descender {
    pub fn new() -> Self {
        Self::default()
    }

    /// Heap bytes owned by this descender (inner-page routing cache and copied pages).
    pub(crate) fn heap_bytes(&self) -> usize {
        let copies_table = self
            .copies
            .capacity()
            .saturating_mul(std::mem::size_of::<(u64, (u64, Vec<u8>))>());
        let copies_bufs = self
            .copies
            .values()
            .fold(0usize, |n, (_, buf)| n.saturating_add(buf.capacity()));
        let fast_inner = self
            .fast_inner
            .as_ref()
            .map_or(0, |cache| cache.heap_bytes());
        copies_table
            .saturating_add(copies_bufs)
            .saturating_add(fast_inner)
    }

    #[cold]
    #[inline(never)]
    fn init_fast_inner_slot_cold(
        slot: &mut Option<Box<FastInnerCache>>,
        tree_uid: u64,
        epoch: u64,
        root_page: u64,
    ) -> &mut FastInnerCache {
        slot.insert(Box::new(FastInnerCache::new(tree_uid, epoch, root_page)))
    }

    #[inline]
    fn scratch_mut(&mut self) -> (&mut [u8; SCRATCH_BUF_LEN], &mut [u8; SCRATCH_BUF_LEN]) {
        (&mut self.scratch.key, &mut self.scratch.val)
    }

    #[inline]
    fn last_write_leaf_for(&self, tree_uid: u64, leaf: u64) -> (Option<PoolFrameHint>, u16) {
        if self.last_write_leaf.0 == tree_uid && self.last_write_leaf.1 == leaf {
            return (self.last_write_leaf.2, self.last_write_leaf.3);
        }
        if let Some(cache) = self.fast_inner.as_ref() {
            if cache.tree_uid == tree_uid && cache.last_write_leaf.0 == leaf {
                return (cache.last_write_leaf.1, cache.last_write_leaf.2);
            }
        }
        (None, u16::MAX)
    }

    #[inline]
    fn record_write_leaf(
        &mut self,
        tree_uid: u64,
        leaf: u64,
        frame_hint: Option<PoolFrameHint>,
        ins_idx: u16,
    ) {
        self.last_write_leaf = (tree_uid, leaf, frame_hint, ins_idx);
        if let Some(cache) = self.fast_inner.as_mut() {
            if cache.tree_uid == tree_uid {
                cache.last_write_leaf = (leaf, frame_hint, ins_idx);
            }
        }
    }

    #[inline]
    fn clear_last_leaf(&mut self) {
        if let Some(cache) = self.fast_inner.as_mut() {
            cache.last_leaf = None;
            cache.last_read_leaf = None;
        }
    }

    #[inline]
    fn update_leaf_hint(&mut self, loc: LeafHintLoc, leaf_page: u64, fid: FrameId) {
        if let Some(cache) = self.fast_inner.as_mut() {
            cache.update_leaf_hint(loc, leaf_page, fid);
        }
    }

    /// Updates the route-embedded [`FrameId`] hint for a wave entry whose leaf frame was
    /// discovered during [`Tree::probe_routed_u64_with`].
    #[inline]
    pub(crate) fn apply_wave_hint(&mut self, route: &WaveRoute, fid: FrameId) {
        self.update_leaf_hint(route.hint_loc, route.leaf_page, fid);
    }

    #[inline]
    fn update_cached_path_level(&mut self, tree_uid: u64, lvl: usize, page: u64) {
        if let Some(cache) = self.fast_inner.as_mut() {
            if cache.tree_uid == tree_uid {
                if let Some(ref mut cached) = cache.last_leaf {
                    if lvl < cached.path_len {
                        if let Some(slot) = cached.path_pages.get_mut(lvl) {
                            *slot = page;
                        }
                    }
                }
            }
        }
    }

    #[inline]
    fn update_last_leaf_after_split(
        &mut self,
        tree_uid: u64,
        root_page: u64,
        left_page: u64,
        right_page: u64,
        sep_be: u64,
        target_be: u64,
    ) {
        if let Some(cache) = self.fast_inner.as_mut() {
            if cache.tree_uid == tree_uid && cache.root_page == root_page {
                if let Some(ref mut cached) = cache.last_leaf {
                    if cached.leaf_page == left_page {
                        if target_be >= sep_be {
                            cached.leaf_page = right_page;
                            cached.low_be = Some(sep_be);
                        } else {
                            cached.high_be = Some(sep_be);
                        }
                    }
                }
                if let Some(ref mut cached) = cache.last_read_leaf {
                    if cached.leaf_page == left_page {
                        if target_be >= sep_be {
                            cached.leaf_page = right_page;
                            cached.low_be = Some(sep_be);
                            cached.frame_hint = None;
                        } else {
                            cached.high_be = Some(sep_be);
                        }
                    }
                }
            }
        }
    }

    /// Cached image of `page` if its frame's current version matches, without reading the pool.
    fn cached(&self, pool: &Pool, page: u64) -> Result<Option<&[u8]>> {
        let now = pool.version(page)?;
        if now == u64::MAX {
            return Ok(None);
        }
        Ok(self
            .copies
            .get(&page)
            .filter(|(v, _)| *v == now)
            .map(|(_, image)| image.as_slice()))
    }

    /// `page`'s image as of now: the copy kept, if its frame's version hasn't moved, or a new one
    /// refreshed optimistically under the seqlock before falling back to a shared latch.
    fn image<'a>(&'a mut self, pool: &Pool, page: u64) -> Result<&'a [u8]> {
        let now = pool.version(page)?;
        let current = now != u64::MAX && self.copies.get(&page).is_some_and(|(v, _)| *v == now);
        if !current {
            let mut page_buf = [0u8; page::PAGE_SIZE];
            let version = match pool.try_read_page_optimistic(page, &mut page_buf)? {
                Some(version) => version,
                None => {
                    let read = pool.read(page)?;
                    page_buf.copy_from_slice(&read);
                    read.version()
                }
            };
            if let Some((v, existing)) = self.copies.get_mut(&page) {
                *v = version;
                if existing.len() == page::PAGE_SIZE {
                    existing.copy_from_slice(&page_buf);
                } else {
                    *existing = page_buf.to_vec();
                }
            } else {
                let fast_count = self
                    .fast_inner
                    .as_ref()
                    .map_or(0, |cache| cache.cached_inner_count());
                if self.copies.len().saturating_add(fast_count) >= COPIES {
                    self.copies.clear();
                    if let Some(cache) = self.fast_inner.as_mut() {
                        if cache.cached_inner_count() >= COPIES {
                            cache.pages.clear();
                            cache.saved.clear();
                        }
                    }
                }
                self.copies.insert(page, (version, page_buf.to_vec()));
            }
        }
        self.copies
            .get(&page)
            .map(|(_, image)| image.as_slice())
            .ok_or_else(|| LimboError::InternalError("a page copy just made is missing".into()))
    }
}

/// Stack-resident descent path (zero heap allocations; bounded by [`MAX_LEVELS`]).
struct Path {
    pages: [u64; MAX_LEVELS],
    len: usize,
}

impl Path {
    fn new() -> Self {
        Self {
            pages: [0; MAX_LEVELS],
            len: 0,
        }
    }

    fn push(&mut self, page: u64) -> Result<()> {
        let slot = self.pages.get_mut(self.len).ok_or_else(too_tall)?;
        *slot = page;
        self.len = self.len.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        Ok(())
    }

    fn as_slice(&self) -> &[u64] {
        self.pages.get(..self.len).unwrap_or(&[])
    }

    fn reverse(&mut self) {
        if let Some(slice) = self.pages.get_mut(..self.len) {
            slice.reverse();
        }
    }
}

struct PageHeader {
    kind: u8,
    level: u8,
    count: usize,
    content: usize,
    high_off: usize,
    right: Option<u64>,
    first: u64,
}

#[inline]
fn snap_u16(snap: &ReadSnapshot<'_>, at: usize) -> std::result::Result<u16, ReadRefused> {
    snap.read_u16(at)
}

#[inline]
fn snap_u64(snap: &ReadSnapshot<'_>, at: usize) -> std::result::Result<u64, ReadRefused> {
    snap.read_u64_le(at)
}

#[inline]
fn snap_header_unvalidated(
    snap: &ReadSnapshot<'_>,
) -> std::result::Result<PageHeader, ReadRefused> {
    let mut words = [0u64; 3];
    snap.read_words(0..3, &mut words)?;
    let [w0, right_raw, first] = words;
    let kind = u8::try_from(w0 & 0xff).map_err(|_| ReadRefused::OutOfFrame)?;
    let level = u8::try_from((w0 >> 8) & 0xff).map_err(|_| ReadRefused::OutOfFrame)?;
    let count = usize::try_from((w0 >> 16) & 0xffff).map_err(|_| ReadRefused::OutOfFrame)?;
    if count > PAGE_MAX_SLOTS {
        return Err(ReadRefused::Changed);
    }
    let content = usize::try_from((w0 >> 32) & 0xffff).map_err(|_| ReadRefused::OutOfFrame)?;
    let high_off = usize::try_from((w0 >> 48) & 0xffff).map_err(|_| ReadRefused::OutOfFrame)?;
    Ok(PageHeader {
        kind,
        level,
        count,
        content,
        high_off,
        right: if right_raw == 0 {
            None
        } else {
            Some(right_raw)
        },
        first,
    })
}

#[inline]
fn snap_header(snap: &ReadSnapshot<'_>) -> std::result::Result<PageHeader, ReadRefused> {
    let hdr = snap_header_unvalidated(snap)?;
    snap.validate()?;
    Ok(hdr)
}

/// The key in the cell at `at` as `order` searches it, and where the key ends. `None`: `order`
/// doesn't search such a key.
#[inline]
fn snap_separator(
    snap: &ReadSnapshot<'_>,
    at: usize,
    order: SepOrder,
) -> std::result::Result<Option<(u64, usize)>, ReadRefused> {
    let klen = usize::from(snap.read_u16(at)? & KEY_LEN_MASK);
    let start = at.checked_add(2).ok_or(ReadRefused::OutOfFrame)?;
    let end = start.checked_add(klen).ok_or(ReadRefused::OutOfFrame)?;
    let sep = match order {
        SepOrder::Whole if klen == 8 => Some(snap.read_u64_be(start)?),
        SepOrder::Whole => None,
        SepOrder::RecordPrefix => snap_order_prefix(snap, at)?,
    };
    Ok(sep.map(|sep| (sep, end)))
}

fn parse_fast_inner_snap_into(
    snap: &ReadSnapshot<'_>,
    dst: &mut FastInnerPage,
    order: SepOrder,
) -> std::result::Result<bool, ReadRefused> {
    let hdr = snap_header_unvalidated(snap)?;
    if hdr.kind != KIND_INNER || hdr.level == 0 {
        return Ok(false);
    }
    let high = if hdr.high_off != 0 {
        let Some((high, _)) = snap_separator(snap, hdr.high_off, order)? else {
            return Ok(false);
        };
        Some(high)
    } else {
        None
    };
    dst.sep_keys.clear();
    dst.sep_children.clear();
    dst.sep_hints.clear();
    if (dst.sep_keys.capacity() < hdr.count
        && dst
            .sep_keys
            .try_reserve(hdr.count.saturating_sub(dst.sep_keys.len()))
            .is_err())
        || (dst.sep_children.capacity() < hdr.count
            && dst
                .sep_children
                .try_reserve(hdr.count.saturating_sub(dst.sep_children.len()))
                .is_err())
        || (dst.sep_hints.capacity() < hdr.count
            && dst
                .sep_hints
                .try_reserve(hdr.count.saturating_sub(dst.sep_hints.len()))
                .is_err())
    {
        return Err(ReadRefused::Changed);
    }
    for i in 0..hdr.count {
        let cell_off = snap_slot_offset(snap, i)?;
        let Some((sep, key_end)) = snap_separator(snap, cell_off, order)? else {
            return Ok(false);
        };
        let child = snap.read_u64_le(key_end)?;
        dst.sep_keys.push(sep);
        dst.sep_children.push(child);
        dst.sep_hints.push(UNHINTED_FRAME);
    }
    dst.level = hdr.level;
    dst.first = hdr.first;
    dst.first_hint = UNHINTED_FRAME;
    dst.high = high;
    dst.right = hdr.right;
    Ok(true)
}

fn parse_fast_inner_slice_into(p: &[u8], dst: &mut FastInnerPage, order: SepOrder) -> Result<bool> {
    let separator = |key: &[u8]| match order {
        SepOrder::Whole => <[u8; 8]>::try_from(key).ok().map(u64::from_be_bytes),
        SepOrder::RecordPrefix => key_order_prefix(key),
    };
    if page::kind(p)? != Kind::Inner {
        return Ok(false);
    }
    let level = page::level(p)?;
    if level == 0 {
        return Ok(false);
    }
    let high = match page::high(p)? {
        Some(h) => {
            let Some(high) = separator(h) else {
                return Ok(false);
            };
            Some(high)
        }
        None => None,
    };
    let count = page::count(p)?;
    dst.sep_keys.clear();
    dst.sep_children.clear();
    dst.sep_hints.clear();
    if dst.sep_keys.capacity() < count {
        dst.sep_keys
            .try_reserve(count.saturating_sub(dst.sep_keys.len()))
            .map_err(|_| LimboError::OutOfMemory)?;
    }
    if dst.sep_children.capacity() < count {
        dst.sep_children
            .try_reserve(count.saturating_sub(dst.sep_children.len()))
            .map_err(|_| LimboError::OutOfMemory)?;
    }
    if dst.sep_hints.capacity() < count {
        dst.sep_hints
            .try_reserve(count.saturating_sub(dst.sep_hints.len()))
            .map_err(|_| LimboError::OutOfMemory)?;
    }
    for i in 0..count {
        let Some(sep) = separator(page::key(p, i)?) else {
            return Ok(false);
        };
        dst.sep_keys.push(sep);
        dst.sep_children.push(page::child(p, i)?);
        dst.sep_hints.push(UNHINTED_FRAME);
    }
    dst.level = level;
    dst.first = page::first(p)?;
    dst.first_hint = UNHINTED_FRAME;
    dst.high = high;
    dst.right = page::right(p)?;
    Ok(true)
}

/// Refreshes `dst` in place (reusing SoA buffers with zero heap allocation) only when `page`'s
/// own frame version or owning tree changed since `dst.version`. Returns `Ok(true)` if `dst` holds
/// `page` for `(tree_uid, validation_gen)`, `Ok(false)` if `page` is a leaf or an inner page
/// [`SepOrder::Whole`] can't search. One [`SepOrder::RecordPrefix`] can't search is held too, as of
/// level 0, so it is read once a version and not again at every lookup.
///
/// Fast-path invariant: [`FastInnerCache::alloc_vgen`] assigns a globally unique non-zero
/// `validation_gen` per `(tree_uid, epoch)` across all active and saved trees, so
/// `dst.validated_gen == validation_gen` alone proves both tree ownership and epoch freshness.
#[inline(always)]
fn ensure_fast_inner_page(
    pool: &Pool,
    tree_uid: u64,
    page: u64,
    validation_gen: u64,
    dst: &mut FastInnerPage,
    order: SepOrder,
) -> Result<bool> {
    if dst.validated_gen == validation_gen {
        return Ok(true);
    }
    ensure_fast_inner_page_slow(pool, tree_uid, page, validation_gen, dst, order)
}

#[cold]
#[inline(never)]
fn ensure_fast_inner_page_slow(
    pool: &Pool,
    tree_uid: u64,
    page: u64,
    validation_gen: u64,
    dst: &mut FastInnerPage,
    order: SepOrder,
) -> Result<bool> {
    if dst.owner_uid == tree_uid && dst.version != u64::MAX {
        let cur_ver = pool.version(page)?;
        if cur_ver == dst.version {
            dst.validated_gen = validation_gen;
            return Ok(true);
        }
    }
    let page_hint = if dst.owner_uid == tree_uid {
        decode_hint(dst.page_hint)
    } else {
        None
    };
    if let Some((ok, ver, fid)) = pool.try_read_optimistic_hinted(page, page_hint, |snap| {
        parse_fast_inner_snap_into(snap, dst, order)
    })? {
        if ok || dst.hold_unrouted(order) {
            dst.owner_uid = tree_uid;
            dst.page_hint = fid.index();
            dst.version = ver;
            dst.validated_gen = validation_gen;
            return Ok(true);
        }
        dst.owner_uid = 0;
        dst.page_hint = UNHINTED_FRAME;
        dst.version = u64::MAX;
        dst.validated_gen = 0;
        return Ok(false);
    }
    let r = pool.read(page)?;
    if parse_fast_inner_slice_into(&r, dst, order)? || dst.hold_unrouted(order) {
        dst.owner_uid = tree_uid;
        dst.page_hint = UNHINTED_FRAME;
        dst.version = r.version();
        dst.validated_gen = validation_gen;
        Ok(true)
    } else {
        dst.owner_uid = 0;
        dst.page_hint = UNHINTED_FRAME;
        dst.version = u64::MAX;
        dst.validated_gen = 0;
        Ok(false)
    }
}

#[inline]
fn snap_slot_offset(snap: &ReadSnapshot<'_>, i: usize) -> std::result::Result<usize, ReadRefused> {
    let pos = i
        .checked_mul(PAGE_SLOT)
        .and_then(|o| o.checked_add(PAGE_HEADER))
        .ok_or(ReadRefused::OutOfFrame)?;
    Ok(usize::from(snap.read_u16(pos)?))
}

/// Reads the key and flags of the cell at `at` into `key_buf` and validates the seqlock before
/// returning so side-effectful comparators (`KeyOrder::compare`) never observe torn bytes.
fn snap_key_at(
    snap: &ReadSnapshot<'_>,
    at: usize,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> std::result::Result<(page::Flags, usize, usize), ReadRefused> {
    let hdr = snap_u16(snap, at)?;
    let flags = page::Flags::from_bits(hdr);
    let klen = usize::from(hdr & KEY_LEN_MASK);
    if klen > page::MAX_CELL {
        return Err(ReadRefused::Changed);
    }
    let start = at.checked_add(2).ok_or(ReadRefused::OutOfFrame)?;
    let end = start.checked_add(klen).ok_or(ReadRefused::OutOfFrame)?;
    if end > page::PAGE_SIZE {
        return Err(ReadRefused::Changed);
    }
    snap.read_bytes(start..end, key_buf)?;
    snap.validate()?;
    Ok((flags, klen, end))
}

enum InnerStep {
    AtLeaf,
    MoveRight(Option<u64>),
    Child { child: u64, level: u8 },
}

/// Targeted-word optimistic routing on an inner page (or level-0 root) without copying 4 KiB.
fn optimistic_inner_step(
    snap: &ReadSnapshot<'_>,
    key: &[u8],
    cmp: Compare<'_>,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> std::result::Result<InnerStep, ReadRefused> {
    let hdr = snap_header(snap)?;
    if hdr.kind != KIND_LEAF && hdr.kind != KIND_INNER {
        return Err(ReadRefused::Changed);
    }
    if hdr.high_off != 0 {
        let (_, hlen, _) = snap_key_at(snap, hdr.high_off, key_buf)?;
        let high = key_buf.get(..hlen).ok_or(ReadRefused::OutOfFrame)?;
        if cmp(key, high) != Order::Less {
            return Ok(InnerStep::MoveRight(hdr.right));
        }
    }
    if hdr.level == 0 {
        return Ok(InnerStep::AtLeaf);
    }
    if hdr.kind != KIND_INNER {
        return Err(ReadRefused::Changed);
    }
    let (mut lo, mut hi) = (0usize, hdr.count);
    while lo < hi {
        let mid = lo
            .checked_add(
                hi.checked_sub(lo)
                    .and_then(|d| d.checked_div(2))
                    .ok_or(ReadRefused::OutOfFrame)?,
            )
            .ok_or(ReadRefused::OutOfFrame)?;
        let cell_off = snap_slot_offset(snap, mid)?;
        let (_, klen, key_end) = snap_key_at(snap, cell_off, key_buf)?;
        let cell_key = key_buf.get(..klen).ok_or(ReadRefused::OutOfFrame)?;
        match cmp(cell_key, key) {
            Order::Less => lo = mid.checked_add(1).ok_or(ReadRefused::OutOfFrame)?,
            Order::Greater => hi = mid,
            Order::Equal => {
                let child = snap_u64(snap, key_end)?;
                return Ok(InnerStep::Child {
                    child,
                    level: hdr.level,
                });
            }
        }
    }
    let child = if lo == 0 {
        hdr.first
    } else {
        let prev = lo.checked_sub(1).ok_or(ReadRefused::OutOfFrame)?;
        let cell_off = snap_slot_offset(snap, prev)?;
        let cell_hdr = snap_u16(snap, cell_off)?;
        let klen = usize::from(cell_hdr & KEY_LEN_MASK);
        let key_end = cell_off
            .checked_add(2)
            .and_then(|s| s.checked_add(klen))
            .ok_or(ReadRefused::OutOfFrame)?;
        snap_u64(snap, key_end)?
    };
    Ok(InnerStep::Child {
        child,
        level: hdr.level,
    })
}

/// One look at page `page` for `key` on the way down: its kept copy while the frame's version
/// hasn't moved, else targeted seqlock words, else a fresh copy.
fn inner_step(
    pool: &Pool,
    d: &mut Descender,
    page: u64,
    key: &[u8],
    cmp: Compare<'_>,
    byte_order: bool,
) -> Result<InnerStep> {
    if !d.copies.is_empty() {
        if let Some(image) = d.cached(pool, page)? {
            return image_step(image, key, cmp);
        }
    }
    let optimistic = {
        let (key_buf, _) = d.scratch_mut();
        if byte_order {
            pool.try_read_optimistic(page, |snap| optimistic_inner_step_bytes(snap, key, key_buf))?
        } else {
            pool.try_read_optimistic(page, |snap| optimistic_inner_step(snap, key, cmp, key_buf))?
        }
    };
    if let Some((step, _)) = optimistic {
        return Ok(step);
    }
    image_step(d.image(pool, page)?, key, cmp)
}

/// [`optimistic_inner_step`] on a page's copy.
fn image_step(image: &[u8], key: &[u8], cmp: Compare<'_>) -> Result<InnerStep> {
    if page::beyond(image, key, cmp)? {
        return Ok(InnerStep::MoveRight(page::right(image)?));
    }
    let level = page::level(image)?;
    if level == 0 {
        return Ok(InnerStep::AtLeaf);
    }
    Ok(InnerStep::Child {
        child: page::route(image, key, cmp)?,
        level,
    })
}

enum LeafProbe {
    MoveRight(Option<u64>),
    Absent,
    Cell {
        flags: page::Flags,
        inline_writer: Option<u64>,
        val_start: u16,
        val_len: u16,
    },
}

/// Targeted-word optimistic point lookup on a B-link leaf without copying 4 KiB, returning the
/// cell payload for both unversioned and versioned cells so seqlock-coupled callers avoid taking
/// the leaf's shared latch even on recently mutated rows.
fn optimistic_leaf_lookup(
    snap: &ReadSnapshot<'_>,
    key: &[u8],
    cmp: Compare<'_>,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
    val_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> std::result::Result<LeafProbe, ReadRefused> {
    let hdr = snap_header(snap)?;
    if hdr.kind != KIND_LEAF || hdr.level != 0 {
        return Err(ReadRefused::Changed);
    }
    if hdr.high_off != 0 {
        let (_, hlen, _) = snap_key_at(snap, hdr.high_off, key_buf)?;
        let high = key_buf.get(..hlen).ok_or(ReadRefused::OutOfFrame)?;
        if cmp(key, high) != Order::Less {
            return Ok(LeafProbe::MoveRight(hdr.right));
        }
    }
    let (mut lo, mut hi) = (0usize, hdr.count);
    while lo < hi {
        let mid = lo
            .checked_add(
                hi.checked_sub(lo)
                    .and_then(|d| d.checked_div(2))
                    .ok_or(ReadRefused::OutOfFrame)?,
            )
            .ok_or(ReadRefused::OutOfFrame)?;
        let cell_off = snap_slot_offset(snap, mid)?;
        let (flags, klen, key_end) = snap_key_at(snap, cell_off, key_buf)?;
        let cell_key = key_buf.get(..klen).ok_or(ReadRefused::OutOfFrame)?;
        match cmp(cell_key, key) {
            Order::Less => lo = mid.checked_add(1).ok_or(ReadRefused::OutOfFrame)?,
            Order::Greater => hi = mid,
            Order::Equal => {
                if flags.removed {
                    return Ok(LeafProbe::Cell {
                        flags,
                        inline_writer: None,
                        val_start: 0,
                        val_len: 0,
                    });
                }
                let (inline_writer, vlen_off) = if flags.inline_writer {
                    let w = snap_u64(snap, key_end)?;
                    let vo = key_end
                        .checked_add(page::INLINE_WRITER_BYTES)
                        .ok_or(ReadRefused::OutOfFrame)?;
                    (Some(w), vo)
                } else {
                    (None, key_end)
                };
                let vlen = usize::from(snap_u16(snap, vlen_off)?);
                if vlen > page::MAX_CELL {
                    return Err(ReadRefused::Changed);
                }
                let vstart = vlen_off.checked_add(2).ok_or(ReadRefused::OutOfFrame)?;
                let vend = vstart.checked_add(vlen).ok_or(ReadRefused::OutOfFrame)?;
                if vend > page::PAGE_SIZE {
                    return Err(ReadRefused::Changed);
                }
                let val_start = snap_copy_value(snap, vstart, vlen, val_buf)?;
                return Ok(LeafProbe::Cell {
                    flags,
                    inline_writer,
                    val_start: u16::try_from(val_start).map_err(|_| ReadRefused::OutOfFrame)?,
                    val_len: u16::try_from(vlen).map_err(|_| ReadRefused::OutOfFrame)?,
                });
            }
        }
    }
    Ok(LeafProbe::Absent)
}

/// Compares the cell key at `at` against `target` in pure lexicographical byte order without
/// per-step seqlock fences: safe against torn reads because `Pool::try_read_optimistic` validates
/// the frame seqlock before accepting any probe result and byte comparison has zero side effects.
#[inline]
fn snap_cmp_key_bytes(
    snap: &ReadSnapshot<'_>,
    at: usize,
    target: &[u8],
    target_u64: Option<u64>,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> std::result::Result<(page::Flags, Order, usize), ReadRefused> {
    let hdr = snap.read_u16(at)?;
    let flags = page::Flags::from_bits(hdr);
    let klen = usize::from(hdr & KEY_LEN_MASK);
    if klen > page::MAX_CELL {
        return Err(ReadRefused::Changed);
    }
    let start = at.checked_add(2).ok_or(ReadRefused::OutOfFrame)?;
    let end = start.checked_add(klen).ok_or(ReadRefused::OutOfFrame)?;
    if end > page::PAGE_SIZE {
        return Err(ReadRefused::Changed);
    }
    if klen == 8 {
        if let Some(target_be) = target_u64 {
            let cell_be = snap.read_u64_be(start)?;
            return Ok((flags, cell_be.cmp(&target_be), end));
        }
    }
    let rem = snap.read_bytes_aligned(start, klen, key_buf)?;
    let cell_key = key_buf
        .get(rem..rem.checked_add(klen).ok_or(ReadRefused::OutOfFrame)?)
        .ok_or(ReadRefused::OutOfFrame)?;
    Ok((flags, cell_key.cmp(target), end))
}

/// Byte-order fast path for [`optimistic_inner_step`]: avoids per-step seqlock barriers and
/// dynamic comparator dispatch on rowid table trees.
#[inline]
fn optimistic_inner_step_bytes(
    snap: &ReadSnapshot<'_>,
    key: &[u8],
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> std::result::Result<InnerStep, ReadRefused> {
    let hdr = snap_header(snap)?;
    if (hdr.kind != KIND_LEAF && hdr.kind != KIND_INNER) || hdr.count > PAGE_MAX_SLOTS {
        return Err(ReadRefused::Changed);
    }
    let target_u64 = <[u8; 8]>::try_from(key).ok().map(u64::from_be_bytes);
    if hdr.high_off != 0 {
        let (_, ord, _) = snap_cmp_key_bytes(snap, hdr.high_off, key, target_u64, key_buf)?;
        // `ord` is `high.cmp(key)`; move right iff `key >= high` (`high <= key`).
        if ord != Order::Greater {
            return Ok(InnerStep::MoveRight(hdr.right));
        }
    }
    if hdr.level == 0 {
        return Ok(InnerStep::AtLeaf);
    }
    if hdr.kind != KIND_INNER {
        return Err(ReadRefused::Changed);
    }
    let (mut lo, mut hi) = (0usize, hdr.count);
    while lo < hi {
        let mid = lo
            .checked_add(
                hi.checked_sub(lo)
                    .and_then(|d| d.checked_div(2))
                    .ok_or(ReadRefused::OutOfFrame)?,
            )
            .ok_or(ReadRefused::OutOfFrame)?;
        let cell_off = snap_slot_offset(snap, mid)?;
        let (_, ord, key_end) = snap_cmp_key_bytes(snap, cell_off, key, target_u64, key_buf)?;
        match ord {
            Order::Less => lo = mid.checked_add(1).ok_or(ReadRefused::OutOfFrame)?,
            Order::Greater => hi = mid,
            Order::Equal => {
                let child = snap.read_u64_le(key_end)?;
                return Ok(InnerStep::Child {
                    child,
                    level: hdr.level,
                });
            }
        }
    }
    let child = if lo == 0 {
        hdr.first
    } else {
        let prev = lo.checked_sub(1).ok_or(ReadRefused::OutOfFrame)?;
        let cell_off = snap_slot_offset(snap, prev)?;
        let cell_hdr = snap.read_u16(cell_off)?;
        let klen = usize::from(cell_hdr & KEY_LEN_MASK);
        let key_end = cell_off
            .checked_add(2)
            .and_then(|s| s.checked_add(klen))
            .ok_or(ReadRefused::OutOfFrame)?;
        snap.read_u64_le(key_end)?
    };
    Ok(InnerStep::Child {
        child,
        level: hdr.level,
    })
}

/// Byte-order fast path for [`optimistic_leaf_lookup`]: inline 8-byte integer/lexicographical
/// search without per-step seqlock fences or dynamic comparator calls.
#[inline]
fn optimistic_leaf_lookup_bytes(
    snap: &ReadSnapshot<'_>,
    key: &[u8],
    scratch: &mut ScratchBufs,
) -> std::result::Result<LeafProbe, ReadRefused> {
    if let Ok(arr) = <[u8; 8]>::try_from(key) {
        return optimistic_leaf_lookup_bytes_u64::<false>(
            snap,
            u64::from_be_bytes(arr),
            Fences::default(),
            0,
            scratch,
        );
    }
    let (key_buf, val_buf) = (&mut scratch.key, &mut scratch.val);
    let hdr = snap_header_unvalidated(snap)?;
    if hdr.kind != KIND_LEAF || hdr.level != 0 || hdr.count > PAGE_MAX_SLOTS {
        return Err(ReadRefused::Changed);
    }
    if hdr.high_off != 0 {
        let (_, ord, _) = snap_cmp_key_bytes(snap, hdr.high_off, key, None, key_buf)?;
        if ord != Order::Greater {
            return Ok(LeafProbe::MoveRight(hdr.right));
        }
    }
    let (mut lo, mut hi) = (0usize, hdr.count);
    while lo < hi {
        let mid = hi
            .checked_sub(lo)
            .and_then(|d| lo.checked_add(d >> 1))
            .ok_or(ReadRefused::OutOfFrame)?;
        let cell_off = snap_slot_offset(snap, mid)?;
        let (flags, ord, key_end) = snap_cmp_key_bytes(snap, cell_off, key, None, key_buf)?;
        match ord {
            Order::Less => lo = mid.checked_add(1).ok_or(ReadRefused::OutOfFrame)?,
            Order::Greater => hi = mid,
            Order::Equal => {
                if flags.removed {
                    return Ok(LeafProbe::Cell {
                        flags,
                        inline_writer: None,
                        val_start: 0,
                        val_len: 0,
                    });
                }
                let (inline_writer, vlen_off) = if flags.inline_writer {
                    let w = snap.read_u64_le(key_end)?;
                    let vo = key_end
                        .checked_add(page::INLINE_WRITER_BYTES)
                        .ok_or(ReadRefused::OutOfFrame)?;
                    (Some(w), vo)
                } else {
                    (None, key_end)
                };
                let vlen = usize::from(snap.read_u16(vlen_off)?);
                if vlen > page::MAX_CELL {
                    return Err(ReadRefused::Changed);
                }
                let vstart = vlen_off.checked_add(2).ok_or(ReadRefused::OutOfFrame)?;
                let vend = vstart.checked_add(vlen).ok_or(ReadRefused::OutOfFrame)?;
                if vend > page::PAGE_SIZE {
                    return Err(ReadRefused::Changed);
                }
                let val_start = snap_copy_value(snap, vstart, vlen, val_buf)?;
                return Ok(LeafProbe::Cell {
                    flags,
                    inline_writer,
                    val_start: u16::try_from(val_start).map_err(|_| ReadRefused::OutOfFrame)?,
                    val_len: u16::try_from(vlen).map_err(|_| ReadRefused::OutOfFrame)?,
                });
            }
        }
    }
    Ok(LeafProbe::Absent)
}

/// Specialized 8-byte big-endian rowid optimistic leaf lookup with zero intermediate seqlock
/// fences (`Pool::try_read_optimistic` validates once at completion): a [`guided_search`] from
/// the position interpolated between the leaf's [`Fences`] as the descent found them (its high
/// key where the descent's is open), so the first probe need not wait for the high key's read.
#[inline]
fn optimistic_leaf_lookup_bytes_u64<const PREFIX: bool>(
    snap: &ReadSnapshot<'_>,
    target_be: u64,
    fences: Fences,
    max_col_prefix: u32,
    scratch: &mut ScratchBufs,
) -> std::result::Result<LeafProbe, ReadRefused> {
    let key_buf = &mut scratch.key;
    let val_buf = &mut scratch.val;
    let hdr = snap_header_unvalidated(snap)?;
    if hdr.kind != KIND_LEAF || hdr.level != 0 || hdr.count > PAGE_MAX_SLOTS {
        return Err(ReadRefused::Changed);
    }
    let routed_guess = fences
        .low
        .zip(fences.high)
        .and_then(|(lo, hi)| interpolate_index(target_be, lo, hi, hdr.count));
    let check_high_key = |key_buf: &mut [u8; SCRATCH_BUF_LEN]| -> std::result::Result<(bool, Option<u64>), ReadRefused> {
        if hdr.high_off == 0 {
            return Ok((false, None));
        }
        let ch = snap.read_u16(hdr.high_off)?;
        let klen = usize::from(ch & KEY_LEN_MASK);
        let start = hdr.high_off.checked_add(2).ok_or(ReadRefused::OutOfFrame)?;
        let (ord, high_fence) = if klen == 8 {
            let high = snap.read_u64_be(start)?;
            (high.cmp(&target_be), Some(high))
        } else {
            let end = start.checked_add(klen).ok_or(ReadRefused::OutOfFrame)?;
            if klen > page::MAX_CELL || end > page::PAGE_SIZE {
                return Err(ReadRefused::Changed);
            }
            let rem = snap.read_bytes_aligned_cold(start, klen, key_buf)?;
            let cell_key = key_buf
                .get(rem..rem.checked_add(klen).ok_or(ReadRefused::OutOfFrame)?)
                .ok_or(ReadRefused::OutOfFrame)?;
            (cell_key.cmp(&target_be.to_be_bytes()), None)
        };
        Ok((ord != Order::Greater, high_fence))
    };
    // When parent route fences already bracket `target_be`, defer reading the in-page high key
    // (a separate cache line at the page's end): if the key is found in this leaf under a valid
    // seqlock snapshot, B-link invariants guarantee `target_be < high_key`; only on miss do we
    // check `high_off` to drive `MoveRight`.
    let (checked_high, guess) = if routed_guess.is_some() {
        (false, routed_guess)
    } else {
        let (move_right, high_fence) = check_high_key(key_buf)?;
        if move_right {
            return Ok(LeafProbe::MoveRight(hdr.right));
        }
        let guess = fences
            .low
            .zip(high_fence)
            .and_then(|(lo, hi)| interpolate_index(target_be, lo, hi, hdr.count));
        (true, guess)
    };
    let mut hit = None;
    let found = guided_search(hdr.count, guess, |i| {
        let cell_off = snap_slot_offset(snap, i)?;
        let ch = snap.read_u16(cell_off)?;
        let klen = usize::from(ch & KEY_LEN_MASK);
        let start = cell_off.checked_add(2).ok_or(ReadRefused::OutOfFrame)?;
        let end = start.checked_add(klen).ok_or(ReadRefused::OutOfFrame)?;
        if klen > page::MAX_CELL || end > page::PAGE_SIZE {
            return Err(ReadRefused::Changed);
        }
        let ord = if klen == 8 {
            snap.read_u64_be(start)?.cmp(&target_be)
        } else {
            let rem = snap.read_bytes_aligned_cold(start, klen, key_buf)?;
            let cell_key = key_buf
                .get(rem..rem.checked_add(klen).ok_or(ReadRefused::OutOfFrame)?)
                .ok_or(ReadRefused::OutOfFrame)?;
            cell_key.cmp(&target_be.to_be_bytes())
        };
        if ord == Order::Equal {
            hit = Some((ch, end));
        }
        Ok(ord)
    })?;
    if found.is_err() {
        if !checked_high {
            let (move_right, _) = check_high_key(key_buf)?;
            if move_right {
                return Ok(LeafProbe::MoveRight(hdr.right));
            }
        }
        return Ok(LeafProbe::Absent);
    }
    let (ch, key_end) = hit.ok_or(ReadRefused::Changed)?;
    let flags = page::Flags::from_bits(ch);
    if flags.removed {
        return Ok(LeafProbe::Cell {
            flags,
            inline_writer: None,
            val_start: 0,
            val_len: 0,
        });
    }
    let (inline_writer, vlen_off) = if flags.inline_writer {
        let w = snap.read_u64_le(key_end)?;
        let vo = key_end
            .checked_add(page::INLINE_WRITER_BYTES)
            .ok_or(ReadRefused::OutOfFrame)?;
        (Some(w), vo)
    } else {
        (None, key_end)
    };
    let vlen = usize::from(snap.read_u16(vlen_off)?);
    if vlen > page::MAX_CELL {
        return Err(ReadRefused::Changed);
    }
    let vstart = vlen_off.checked_add(2).ok_or(ReadRefused::OutOfFrame)?;
    let vend = vstart.checked_add(vlen).ok_or(ReadRefused::OutOfFrame)?;
    if vend > page::PAGE_SIZE {
        return Err(ReadRefused::Changed);
    }
    // Overflow detection (`overflow::continues`) relies on `cell_value.len() == inline_len(key)`.
    // Only prefix-copy cells strictly shorter than `inline_len` for an 8-byte rowid key so
    // overflow cells copy their full inline length and trigger standard VDBE reassembly.
    let (val_start, val_len) =
        if PREFIX && vlen > 0 && vlen < super::overflow::inline_len(&[0u8; 8]).unwrap_or(0) {
            snap_copy_value_prefix(snap, vstart, vlen, max_col_prefix as usize, val_buf)?
        } else {
            (snap_copy_value(snap, vstart, vlen, val_buf)?, vlen)
        };
    Ok(LeafProbe::Cell {
        flags,
        inline_writer,
        val_start: u16::try_from(val_start).map_err(|_| ReadRefused::OutOfFrame)?,
        val_len: u16::try_from(val_len).map_err(|_| ReadRefused::OutOfFrame)?,
    })
}

/// The first column of a SQLite record key: its serial type, and the key's bytes that hold it.
#[derive(Clone, Copy)]
struct FirstColumn {
    serial: usize,
    body: usize,
    width: usize,
}

impl FirstColumn {
    /// Of a key of `len` bytes that begins with `head` (eight bytes big-endian, whatever follows a
    /// shorter key). `None` for a REAL, a reserved or over-long serial type, a header over 127
    /// bytes, or a body the key doesn't hold: those keys order whole.
    #[inline(always)]
    fn of(head: u64, len: usize) -> Option<Self> {
        let [header, first, second, ..] = head.to_be_bytes();
        let serial = match (first, second) {
            (0..0x80, _) => usize::from(first),
            (_, 0..0x80) => (usize::from(first & 0x7f) << 7) | usize::from(second),
            _ => return None,
        };
        let width = match serial {
            6 => 8,
            5 => 6,
            1..=4 => serial,
            0 | 8 | 9 => 0,
            7 | 10 | 11 => return None,
            _ => serial.checked_sub(12)? >> 1,
        };
        let body = usize::from(header);
        if !(3..0x80).contains(&header) || body.checked_add(width)? > len {
            return None;
        }
        Some(Self {
            serial,
            body,
            width,
        })
    }

    /// Eight bytes that order a record key by its first column, under ascending `BINARY`: of two
    /// keys, the one with the smaller prefix is the smaller, and equal prefixes decide nothing.
    /// Storage classes keep SQLite's order ("Datatypes In SQLite", section 4.1, "Sort Order": NULL,
    /// then INTEGER and REAL by value, then TEXT, then BLOB, both by `memcmp`):
    ///
    /// - NULL is 0;
    /// - an INTEGER is its distance from `i64::MIN`, halved, so below `2^63`;
    /// - a TEXT is `2^63` and its first 63 bits, zeros past its end;
    /// - a BLOB is `u64::MAX`.
    ///
    /// `lead`: the eight bytes from the column's first on, big-endian, whatever follows a shorter one.
    #[inline(always)]
    fn order_prefix(self, lead: u64) -> Option<u64> {
        const TEXT: u64 = 1 << 63;
        let int = |v: i64| (v.cast_unsigned() ^ (1 << 63)) >> 1;
        let bits = u32::try_from(self.width).ok()?.checked_mul(8)?;
        Some(match self.serial {
            1..=6 => int(lead.cast_signed().checked_shr(64u32.checked_sub(bits)?)?),
            0 => 0,
            8 => int(0),
            9 => int(1),
            serial if serial & 1 == 0 => u64::MAX,
            _ => TEXT | ((lead & !u64::MAX.checked_shr(bits).unwrap_or(0)) >> 1),
        })
    }
}

/// [`FirstColumn::order_prefix`] of the record `key`.
#[inline]
fn key_order_prefix(key: &[u8]) -> Option<u64> {
    let eight = |at: usize| {
        let rest = key.get(at..).unwrap_or_default();
        u64::from_be_bytes(rest.first_chunk::<8>().copied().unwrap_or_else(|| {
            let mut padded = [0u8; 8];
            for (to, from) in padded.iter_mut().zip(rest) {
                *to = *from;
            }
            padded
        }))
    };
    let column = FirstColumn::of(eight(0), key.len())?;
    column.order_prefix(eight(column.body))
}

/// [`FirstColumn::order_prefix`] of the key in the cell at `at`, read from the page's words in place.
#[inline(always)]
fn snap_order_prefix(
    snap: &ReadSnapshot<'_>,
    at: usize,
) -> std::result::Result<Option<u64>, ReadRefused> {
    let klen = usize::from(snap.read_u16(at)? & KEY_LEN_MASK);
    let start = at.checked_add(2).ok_or(ReadRefused::OutOfFrame)?;
    let Some(column) = FirstColumn::of(snap_eight(snap, start)?, klen) else {
        return Ok(None);
    };
    let body = start
        .checked_add(column.body)
        .ok_or(ReadRefused::OutOfFrame)?;
    Ok(column.order_prefix(snap_eight(snap, body)?))
}

/// The eight bytes at `at`, big-endian, zeros past the page's end.
#[inline(always)]
fn snap_eight(snap: &ReadSnapshot<'_>, at: usize) -> std::result::Result<u64, ReadRefused> {
    /// Where a page's last eight bytes begin.
    const LAST: usize = page::PAGE_SIZE.saturating_sub(8);
    match at.checked_sub(LAST) {
        None | Some(0) => snap.read_u64_be(at),
        Some(past) => {
            let bits = u32::try_from(past)
                .ok()
                .and_then(|past| past.checked_mul(8))
                .ok_or(ReadRefused::OutOfFrame)?;
            Ok(snap.read_u64_be(LAST)?.checked_shl(bits).unwrap_or(0))
        }
    }
}

/// Target lookup key for a verified 2-column ascending `BINARY` SQLite secondary index
/// (`[col0, rowid]`), used to compare index keys directly without [`super::cursor::KeyOrder`].
#[derive(Clone, Copy, Debug)]
pub(crate) enum SecondaryTarget<'a> {
    Int(i64),
    Text(&'a str),
}

/// Outcome of matching one index cell key against a secondary-index point lookup predicate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PrefixMatch {
    /// Column 0 matched the target key and column 1 decoded to `rowid`.
    Match(i64),
    /// Column 0 did not match the target key.
    NoMatch,
    /// Record encoding or storage class requires VDBE fallback (e.g., REAL vs INTEGER coercion).
    Ambiguous,
}

/// Outcome of an optimistic lock-free secondary-index prefix probe on a B-link leaf.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SecondaryPrefixProbe {
    /// Proved exactly one unversioned visible row matches on this leaf, with table `rowid`.
    UniqueRowid(i64),
    /// Proved zero rows match the key in this tree.
    Absent,
    /// Multi-row duplicate, versioned/removed cell, right-sibling boundary ambiguity, or torn
    /// seqlock read: caller falls back cleanly to standard VDBE execution.
    Fallback,
}

enum SecondaryLeafStep {
    Probe(SecondaryPrefixProbe),
    MoveRight(Option<u64>),
}

/// Reads the key and flags of the cell at `at` into `key_buf[rem..rem + klen]` using zero-shift
/// aligned word loads and zero intermediate seqlock fences. Callers must either run pure,
/// side-effect-free inspection guarded by `try_read_optimistic`'s final `snap.finish()`, or call
/// `snap.validate()?` before invoking any side-effectful comparator.
#[inline]
fn snap_key_slice_unvalidated(
    snap: &ReadSnapshot<'_>,
    at: usize,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> std::result::Result<(page::Flags, usize, usize, usize), ReadRefused> {
    let hdr = snap.read_u16(at)?;
    let flags = page::Flags::from_bits(hdr);
    let klen = usize::from(hdr & KEY_LEN_MASK);
    if klen > page::MAX_CELL {
        return Err(ReadRefused::Changed);
    }
    let start = at.checked_add(2).ok_or(ReadRefused::OutOfFrame)?;
    let end = start.checked_add(klen).ok_or(ReadRefused::OutOfFrame)?;
    if end > page::PAGE_SIZE {
        return Err(ReadRefused::Changed);
    }
    let rem = snap.read_bytes_aligned(start, klen, key_buf)?;
    Ok((flags, rem, klen, end))
}

/// Decodes a SQLite big-endian signed integer column body for serial type `st` (`1..=6 | 8 | 9`).
#[inline]
fn decode_index_int_col(st: usize, body: &[u8]) -> Option<(i64, usize)> {
    match st {
        8 => Some((0, 0)),
        9 => Some((1, 0)),
        1 => {
            let b = *body.first()?;
            Some((i64::from(i8::from_be_bytes([b])), 1))
        }
        2 => {
            let arr: [u8; 2] = body.get(..2)?.try_into().ok()?;
            Some((i64::from(i16::from_be_bytes(arr)), 2))
        }
        3 => {
            let [b0, b1, b2] = <[u8; 3]>::try_from(body.get(..3)?).ok()?;
            let sign = if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
            Some((i64::from(i32::from_be_bytes([sign, b0, b1, b2])), 3))
        }
        4 => {
            let arr: [u8; 4] = body.get(..4)?.try_into().ok()?;
            Some((i64::from(i32::from_be_bytes(arr)), 4))
        }
        5 => {
            let [b0, b1, b2, b3, b4, b5] = <[u8; 6]>::try_from(body.get(..6)?).ok()?;
            let sign = if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
            Some((i64::from_be_bytes([sign, sign, b0, b1, b2, b3, b4, b5]), 6))
        }
        6 => {
            let arr: [u8; 8] = body.get(..8)?.try_into().ok()?;
            Some((i64::from_be_bytes(arr), 8))
        }
        _ => None,
    }
}

/// Pure, panic-free fast comparator computing `cell_key.cmp([target, i64::MIN])` under SQLite's
/// ascending `BINARY` record ordering (`NULL < INT/REAL < TEXT < BLOB`). Returns `None` on
/// multi-byte record headers, `REAL` vs `INTEGER` (`st0 == 7`), reserved/non-integer rowid serial
/// types, or malformed/torn bytes so callers validate the snapshot and fall back cleanly to
/// [`Compare`].
#[inline]
fn cmp_secondary_probe_fast(cell_key: &[u8], target: SecondaryTarget<'_>) -> Option<Order> {
    let &hdr_byte = cell_key.first()?;
    if !(3..0x80).contains(&hdr_byte) {
        return None;
    }
    let hdr_len = usize::from(hdr_byte);
    if hdr_len > cell_key.len() {
        return None;
    }
    let &b1 = cell_key.get(1)?;
    let (st0, pos) = if b1 < 0x80 {
        (usize::from(b1), 2usize)
    } else {
        let &b2 = cell_key.get(2)?;
        if b2 >= 0x80 {
            return None;
        }
        (((usize::from(b1 & 0x7f)) << 7) | usize::from(b2), 3usize)
    };
    if pos.checked_add(1)? != hdr_len {
        return None;
    }
    let &st1_byte = cell_key.get(pos)?;
    if !matches!(st1_byte, 1..=6 | 8 | 9) {
        return None;
    }
    let body = cell_key.get(hdr_len..)?;
    match target {
        SecondaryTarget::Int(want) => {
            if st0 == 0 {
                return Some(Order::Less);
            }
            if st0 == 7 {
                return None;
            }
            if st0 >= 12 {
                return Some(Order::Greater);
            }
            let (val, width) = decode_index_int_col(st0, body)?;
            match val.cmp(&want) {
                Order::Less => Some(Order::Less),
                Order::Greater => Some(Order::Greater),
                Order::Equal => {
                    if st1_byte != 6 {
                        Some(Order::Greater)
                    } else {
                        let arr: [u8; 8] =
                            body.get(width..width.checked_add(8)?)?.try_into().ok()?;
                        if i64::from_be_bytes(arr) == i64::MIN {
                            Some(Order::Equal)
                        } else {
                            Some(Order::Greater)
                        }
                    }
                }
            }
        }
        SecondaryTarget::Text(want) => {
            if st0 <= 9 {
                return Some(Order::Less);
            }
            if st0 < 12 {
                return None;
            }
            if (st0 & 1) == 0 {
                return Some(Order::Greater);
            }
            let text_len = st0.checked_sub(13)? >> 1;
            let cell_text = body.get(..text_len)?;
            match cell_text.cmp(want.as_bytes()) {
                Order::Less => Some(Order::Less),
                Order::Greater => Some(Order::Greater),
                Order::Equal => {
                    if st1_byte != 6 {
                        Some(Order::Greater)
                    } else {
                        let arr: [u8; 8] = body
                            .get(text_len..text_len.checked_add(8)?)?
                            .try_into()
                            .ok()?;
                        if i64::from_be_bytes(arr) == i64::MIN {
                            Some(Order::Equal)
                        } else {
                            Some(Order::Greater)
                        }
                    }
                }
            }
        }
    }
}

/// Compares `cell_key` against `[target, i64::MIN]` (`probe_min_key`), validating `snap` before
/// calling fallback `cmp` whenever `cmp_secondary_probe_fast` declines.
#[inline]
fn cmp_secondary_cell(
    snap: &ReadSnapshot<'_>,
    cell_key: &[u8],
    target: SecondaryTarget<'_>,
    probe_min_key: &[u8],
    cmp: Compare<'_>,
) -> std::result::Result<Order, ReadRefused> {
    if let Some(ord) = cmp_secondary_probe_fast(cell_key, target) {
        return Ok(ord);
    }
    snap.validate()?;
    Ok(cmp(cell_key, probe_min_key))
}

/// Where `lookup` goes from inner page `snap` (or a level-0 root), searched in place.
fn optimistic_inner_step_secondary(
    snap: &ReadSnapshot<'_>,
    lookup: SecondaryLookup<'_>,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> std::result::Result<InnerStep, ReadRefused> {
    let hdr = snap_header_unvalidated(snap)?;
    if (hdr.kind != KIND_LEAF && hdr.kind != KIND_INNER) || hdr.count > PAGE_MAX_SLOTS {
        return Err(ReadRefused::Changed);
    }
    if hdr.high_off != 0 && lookup.order(snap, hdr.high_off, key_buf)? != Order::Greater {
        return Ok(InnerStep::MoveRight(hdr.right));
    }
    if hdr.level == 0 {
        return Ok(InnerStep::AtLeaf);
    }
    if hdr.kind != KIND_INNER {
        return Err(ReadRefused::Changed);
    }
    let found = guided_search(hdr.count, None, |i| {
        lookup.order(snap, snap_slot_offset(snap, i)?, key_buf)
    })?;
    let child_of = match found {
        Ok(at) => Some(at),
        Err(below) => below.checked_sub(1),
    };
    let child = match child_of {
        Some(at) => {
            let cell_off = snap_slot_offset(snap, at)?;
            let klen = usize::from(snap.read_u16(cell_off)? & KEY_LEN_MASK);
            let key_end = cell_off
                .checked_add(2)
                .and_then(|s| s.checked_add(klen))
                .ok_or(ReadRefused::OutOfFrame)?;
            snap.read_u64_le(key_end)?
        }
        None => hdr.first,
    };
    Ok(InnerStep::Child {
        child,
        level: hdr.level,
    })
}

/// A secondary-index lookup: the key it is for, whole (`[target, i64::MIN]`, below every key of
/// `target`) and as its [`FirstColumn::order_prefix`].
#[derive(Clone, Copy)]
struct SecondaryLookup<'a> {
    target: SecondaryTarget<'a>,
    prefix: u64,
    least: &'a [u8],
    cmp: Compare<'a>,
}

impl SecondaryLookup<'_> {
    /// How the key of the cell at `at` orders against this lookup's least key: by order prefix,
    /// and whole where the prefix doesn't say.
    #[inline(never)]
    fn order(
        &self,
        snap: &ReadSnapshot<'_>,
        at: usize,
        key_buf: &mut [u8; SCRATCH_BUF_LEN],
    ) -> std::result::Result<Order, ReadRefused> {
        match snap_order_prefix(snap, at)? {
            Some(prefix) if prefix != self.prefix => Ok(prefix.cmp(&self.prefix)),
            _ => {
                let key = snap_key(snap, at, key_buf)?.1;
                cmp_secondary_cell(snap, key, self.target, self.least, self.cmp)
            }
        }
    }
}

/// The flags and key of the cell at `at`, its key copied to `key_buf` ([`snap_key_slice_unvalidated`]).
#[inline]
fn snap_key<'k>(
    snap: &ReadSnapshot<'_>,
    at: usize,
    key_buf: &'k mut [u8; SCRATCH_BUF_LEN],
) -> std::result::Result<(page::Flags, &'k [u8]), ReadRefused> {
    let (flags, rem, klen, _) = snap_key_slice_unvalidated(snap, at, key_buf)?;
    let end = rem.checked_add(klen).ok_or(ReadRefused::OutOfFrame)?;
    let key = key_buf.get(rem..end).ok_or(ReadRefused::OutOfFrame)?;
    Ok((flags, key))
}

/// The one row of `lookup`'s key in this leaf, or that there is none. The search lands on the
/// first cell whose order prefix isn't below the lookup's, so every cell before it is below: by
/// bisection, and for an integer from where it should sit between the leaf's [`Fences`] (text
/// isn't spread evenly enough to guess). Only the cell landed on is read whole. The leaf's high key
/// is read only past the last cell: a key found here is below it.
fn optimistic_secondary_prefix_probe(
    snap: &ReadSnapshot<'_>,
    lookup: SecondaryLookup<'_>,
    fences: Fences,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
    match_key: &mut impl FnMut(&[u8]) -> PrefixMatch,
) -> std::result::Result<SecondaryLeafStep, ReadRefused> {
    let hdr = snap_header_unvalidated(snap)?;
    if hdr.kind != KIND_LEAF || hdr.level != 0 || hdr.count > PAGE_MAX_SLOTS {
        return Err(ReadRefused::Changed);
    }
    let guess = match lookup.target {
        SecondaryTarget::Int(_) => fences
            .low
            .zip(fences.high)
            .and_then(|(low, high)| interpolate_index(lookup.prefix, low, high, hdr.count)),
        SecondaryTarget::Text(_) => None,
    };
    // Where a lookup's keys begin: a key equal to its least, of rowid `i64::MIN`, is one of them.
    let begins = |order: Order| match order {
        Order::Less => Order::Less,
        Order::Equal | Order::Greater => Order::Greater,
    };
    let (Ok(mut at) | Err(mut at)) = guided_search(hdr.count, guess, |i| {
        let cell = snap_slot_offset(snap, i)?;
        match snap_order_prefix(snap, cell)? {
            Some(prefix) => Ok(begins(prefix.cmp(&lookup.prefix))),
            None => Ok(begins(lookup.order(snap, cell, key_buf)?)),
        }
    })?;
    let (flags, rowid) = loop {
        if at >= hdr.count {
            return optimistic_secondary_past_leaf(snap, &hdr, lookup, key_buf, match_key);
        }
        let cell = snap_slot_offset(snap, at)?;
        let (flags, key) = snap_key(snap, cell, key_buf)?;
        match match_key(key) {
            PrefixMatch::Match(rowid) => break (flags, rowid),
            PrefixMatch::Ambiguous => {
                return Ok(SecondaryLeafStep::Probe(SecondaryPrefixProbe::Fallback));
            }
            PrefixMatch::NoMatch => {}
        }
        if lookup.order(snap, cell, key_buf)? != Order::Less {
            return Ok(SecondaryLeafStep::Probe(SecondaryPrefixProbe::Absent));
        }
        // A lesser key of the same prefix: whole keys find where the lookup's begin after it.
        let after = at.checked_add(1).ok_or(ReadRefused::OutOfFrame)?;
        let rest = hdr
            .count
            .checked_sub(after)
            .ok_or(ReadRefused::OutOfFrame)?;
        let (Ok(more) | Err(more)) = guided_search(rest, None, |i| {
            let i = after.checked_add(i).ok_or(ReadRefused::OutOfFrame)?;
            Ok(begins(lookup.order(
                snap,
                snap_slot_offset(snap, i)?,
                key_buf,
            )?))
        })?;
        at = after.checked_add(more).ok_or(ReadRefused::OutOfFrame)?;
    };
    if flags.versioned || flags.removed {
        return Ok(SecondaryLeafStep::Probe(SecondaryPrefixProbe::Fallback));
    }
    let next_slot = at.checked_add(1).ok_or(ReadRefused::OutOfFrame)?;
    let next = if next_slot < hdr.count {
        snap_slot_offset(snap, next_slot)?
    } else {
        hdr.high_off
    };
    // The next key, in this leaf or at its bound, is of another row: this one is the only match
    // when that key is of another value.
    let alone = next == 0
        || match snap_order_prefix(snap, next)? {
            Some(prefix) if prefix != lookup.prefix => true,
            _ => match_key(snap_key(snap, next, key_buf)?.1) == PrefixMatch::NoMatch,
        };
    Ok(SecondaryLeafStep::Probe(if alone {
        SecondaryPrefixProbe::UniqueRowid(rowid)
    } else {
        SecondaryPrefixProbe::Fallback
    }))
}

/// Where a lookup goes whose keys begin past a leaf's last cell: right, when the leaf's high key is
/// the lookup's or below it. That key was the right sibling's first when the leaf split, so a row
/// of it may lead that leaf still.
#[inline(never)]
fn optimistic_secondary_past_leaf(
    snap: &ReadSnapshot<'_>,
    hdr: &PageHeader,
    lookup: SecondaryLookup<'_>,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
    match_key: &mut impl FnMut(&[u8]) -> PrefixMatch,
) -> std::result::Result<SecondaryLeafStep, ReadRefused> {
    if hdr.high_off == 0 {
        return Ok(SecondaryLeafStep::Probe(SecondaryPrefixProbe::Absent));
    }
    if lookup.order(snap, hdr.high_off, key_buf)? != Order::Greater {
        return Ok(SecondaryLeafStep::MoveRight(hdr.right));
    }
    Ok(match match_key(snap_key(snap, hdr.high_off, key_buf)?.1) {
        PrefixMatch::NoMatch => SecondaryLeafStep::Probe(SecondaryPrefixProbe::Absent),
        PrefixMatch::Match(_) => SecondaryLeafStep::MoveRight(hdr.right),
        PrefixMatch::Ambiguous => SecondaryLeafStep::Probe(SecondaryPrefixProbe::Fallback),
    })
}

/// Copies the `len` value bytes at `start` into `out[rem..rem + len]` via pure aligned word
/// loads and fixed 8-byte stores (`ReadSnapshot::read_bytes_aligned`), returning `rem`.
#[inline]
fn snap_copy_value(
    snap: &ReadSnapshot<'_>,
    start: usize,
    len: usize,
    out: &mut [u8; SCRATCH_BUF_LEN],
) -> std::result::Result<usize, ReadRefused> {
    snap.read_bytes_aligned(start, len, out)
}

/// Copies only the prefix of a SQLite record at `vstart..vstart + vlen` needed to decode columns
/// `0..=max_col` (returns `(val_start, copied_len)`), falling back cleanly to copying all `vlen`
/// bytes on multi-byte header size, >2-byte serial types, reserved serial types, or malformed/torn
/// bytes. Never called on cells that may overflow (`vlen >= inline_len`).
#[inline(never)]
fn snap_copy_value_prefix(
    snap: &ReadSnapshot<'_>,
    vstart: usize,
    vlen: usize,
    max_col: usize,
    val_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> std::result::Result<(usize, usize), ReadRefused> {
    let rem = vstart & 7;
    let first_word_avail = 8usize.saturating_sub(rem).min(vlen);
    let rem0 = snap.read_bytes_aligned(vstart, first_word_avail, val_buf)?;
    let hdr_byte = *val_buf.get(rem0).ok_or(ReadRefused::OutOfFrame)?;
    if hdr_byte == 0 || hdr_byte >= 0x80 {
        return Ok((snap.read_bytes_aligned(vstart, vlen, val_buf)?, vlen));
    }
    let hdr_size = usize::from(hdr_byte);
    if hdr_size > vlen {
        return Ok((snap.read_bytes_aligned(vstart, vlen, val_buf)?, vlen));
    }
    let mut copied_end = first_word_avail;
    if hdr_size > copied_end {
        let _ = snap.read_bytes_aligned(vstart, hdr_size, val_buf)?;
        let hdr_words = rem0
            .checked_add(hdr_size)
            .ok_or(ReadRefused::OutOfFrame)?
            .div_ceil(8);
        copied_end = hdr_words.saturating_mul(8).saturating_sub(rem0).min(vlen);
    }
    let hdr_end = rem0.checked_add(hdr_size).ok_or(ReadRefused::OutOfFrame)?;
    let hdr = val_buf.get(rem0..hdr_end).ok_or(ReadRefused::OutOfFrame)?;
    let mut pos = 1usize;
    let mut body_needed = 0usize;
    let mut col = 0usize;
    let mut ok = true;
    while col <= max_col && pos < hdr_size {
        let Some(&b) = hdr.get(pos) else {
            ok = false;
            break;
        };
        pos = pos.saturating_add(1);
        let st = if b < 0x80 {
            usize::from(b)
        } else if let Some(&b2) = hdr.get(pos) {
            if b2 >= 0x80 {
                ok = false;
                break;
            }
            pos = pos.saturating_add(1);
            (usize::from(b & 0x7f) << 7) | usize::from(b2)
        } else {
            ok = false;
            break;
        };
        let col_bytes = match st {
            0 | 8 | 9 => 0usize,
            1 => 1,
            2 => 2,
            3 => 3,
            4 => 4,
            5 => 6,
            6 | 7 => 8,
            10 | 11 => {
                ok = false;
                break;
            }
            _ => st.saturating_sub(12) >> 1,
        };
        match body_needed.checked_add(col_bytes) {
            Some(next) => body_needed = next,
            None => {
                ok = false;
                break;
            }
        }
        col = col.saturating_add(1);
    }
    if ok {
        if let Some(needed) = hdr_size.checked_add(body_needed) {
            if needed <= vlen {
                if needed <= copied_end {
                    return Ok((rem0, needed));
                }
                let r = snap.read_bytes_aligned(vstart, needed, val_buf)?;
                return Ok((r, needed));
            }
        }
    }
    Ok((snap.read_bytes_aligned(vstart, vlen, val_buf)?, vlen))
}

fn corrupt_page(what: &str) -> LimboError {
    LimboError::Corrupt(format!("versioned page: {what}"))
}

/// Compact `Copy` error for inner `DirectPageWrite` B-link search/mutation loops (zero `Drop` glue
/// per binary-search or slot-shift iteration; converted to [`LimboError`] once at outer calls).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum DirectPageErr {
    Direct(DirectErr),
    Overflow,
    Corrupt(&'static str),
}

impl From<DirectErr> for DirectPageErr {
    #[inline]
    fn from(err: DirectErr) -> Self {
        Self::Direct(err)
    }
}

impl DirectPageErr {
    #[cold]
    #[inline(never)]
    fn into_limbo(self) -> LimboError {
        match self {
            Self::Direct(err) => err.into_limbo(),
            Self::Overflow => LimboError::IntegerOverflow,
            Self::Corrupt(what) => corrupt_page(what),
        }
    }
}

type DirectResult<T> = std::result::Result<T, DirectPageErr>;

#[inline]
fn flags_to_bits(flags: page::Flags) -> u16 {
    flags.bits()
}

#[inline]
fn direct_u16(w: &DirectPageWrite<'_>, at: usize) -> DirectResult<u16> {
    Ok(w.read_u16_raw(at)?)
}

#[inline]
fn direct_header(w: &DirectPageWrite<'_>) -> DirectResult<PageHeader> {
    let w0 = w.read_u64_le_raw(0)?;
    let w1 = w.read_u64_le_raw(8)?;
    let w2 = w.read_u64_le_raw(16)?;
    let kind = u8::try_from(w0 & 0xff).unwrap_or(0);
    let level = u8::try_from((w0 >> 8) & 0xff).unwrap_or(0);
    let count = usize::try_from((w0 >> 16) & 0xffff).unwrap_or(usize::MAX);
    if count > PAGE_MAX_SLOTS {
        return Err(DirectPageErr::Corrupt("slot count past page"));
    }
    let content = usize::try_from((w0 >> 32) & 0xffff).unwrap_or(0);
    let high_off = usize::try_from((w0 >> 48) & 0xffff).unwrap_or(0);
    Ok(PageHeader {
        kind,
        level,
        count,
        content,
        high_off,
        right: if w1 == 0 { None } else { Some(w1) },
        first: w2,
    })
}

#[inline]
fn direct_slot_pos(i: usize) -> DirectResult<usize> {
    i.checked_mul(PAGE_SLOT)
        .and_then(|o| o.checked_add(PAGE_HEADER))
        .ok_or(DirectPageErr::Overflow)
}

#[inline]
fn direct_slot_offset(w: &DirectPageWrite<'_>, i: usize) -> DirectResult<usize> {
    Ok(usize::from(direct_u16(w, direct_slot_pos(i)?)?))
}

fn direct_key_at(
    w: &DirectPageWrite<'_>,
    at: usize,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> DirectResult<(u16, page::Flags, usize, usize)> {
    let raw_hdr = direct_u16(w, at)?;
    let flags = page::Flags::from_bits(raw_hdr);
    let klen = usize::from(raw_hdr & KEY_LEN_MASK);
    if klen > page::MAX_CELL {
        return Err(DirectPageErr::Corrupt("key length past max cell"));
    }
    let start = at.checked_add(2).ok_or(DirectPageErr::Overflow)?;
    let end = start.checked_add(klen).ok_or(DirectPageErr::Overflow)?;
    if end > page::PAGE_SIZE {
        return Err(DirectPageErr::Corrupt("a key past the page"));
    }
    w.read_at_raw(start..end, key_buf)?;
    Ok((raw_hdr, flags, klen, end))
}

struct FoundLeafCell {
    slot_idx: usize,
    cell_off: usize,
    raw_hdr: u16,
    flags: page::Flags,
    inline_writer: Option<u64>,
    writer_off: usize,
    vlen_off: usize,
    vlen: usize,
    vstart: usize,
}

struct DirectKeyHit {
    slot_idx: usize,
    cell_off: usize,
    raw_hdr: u16,
    flags: page::Flags,
    key_end: usize,
}

#[inline]
fn finish_direct_found(
    w: &DirectPageWrite<'_>,
    hit: DirectKeyHit,
    read_value: bool,
    val_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> DirectResult<FoundLeafCell> {
    let DirectKeyHit {
        slot_idx,
        cell_off,
        raw_hdr,
        flags,
        key_end,
    } = hit;
    let (inline_writer, vlen_off) = if flags.inline_writer {
        let writer = w.read_u64_le_raw(key_end)?;
        let vo = key_end
            .checked_add(page::INLINE_WRITER_BYTES)
            .ok_or(DirectPageErr::Overflow)?;
        (Some(writer), vo)
    } else {
        (None, key_end)
    };
    let vstart = vlen_off.checked_add(2).ok_or(DirectPageErr::Overflow)?;
    if !read_value {
        return Ok(FoundLeafCell {
            slot_idx,
            cell_off,
            raw_hdr,
            flags,
            inline_writer,
            writer_off: key_end,
            vlen_off,
            vlen: 0,
            vstart,
        });
    }
    let vlen = usize::from(direct_u16(w, vlen_off)?);
    if vlen > page::MAX_CELL {
        return Err(DirectPageErr::Corrupt("value length past max cell"));
    }
    let vend = vstart.checked_add(vlen).ok_or(DirectPageErr::Overflow)?;
    if vend > page::PAGE_SIZE {
        return Err(DirectPageErr::Corrupt("a value past the page"));
    }
    if vlen > 0 {
        w.read_at_raw(vstart..vend, val_buf)?;
    }
    Ok(FoundLeafCell {
        slot_idx,
        cell_off,
        raw_hdr,
        flags,
        inline_writer,
        writer_off: key_end,
        vlen_off,
        vlen,
        vstart,
    })
}

struct DirectSearchSpec<'a> {
    hdr: &'a PageHeader,
    key: &'a [u8],
    byte_order: bool,
    cmp: Compare<'a>,
    read_value: bool,
}

fn direct_search_leaf(
    w: &DirectPageWrite<'_>,
    spec: DirectSearchSpec<'_>,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
    val_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> DirectResult<std::result::Result<FoundLeafCell, usize>> {
    let DirectSearchSpec {
        hdr,
        key,
        byte_order,
        cmp,
        read_value,
    } = spec;
    let target_u64 = if byte_order {
        <[u8; 8]>::try_from(key).ok().map(u64::from_be_bytes)
    } else {
        None
    };
    let mut hi = hdr.count;
    let mut hi_key_u64: Option<u64> = None;
    if let (Some(target_be), Some(last_idx)) = (target_u64, hdr.count.checked_sub(1)) {
        let last_off = direct_slot_offset(w, last_idx)?;
        let last_hdr = direct_u16(w, last_off)?;
        let last_klen = usize::from(last_hdr & KEY_LEN_MASK);
        if last_klen == 8 {
            let start = last_off.checked_add(2).ok_or(DirectPageErr::Overflow)?;
            let end = start.checked_add(8).ok_or(DirectPageErr::Overflow)?;
            if end <= page::PAGE_SIZE {
                let last_be = w.read_u64_be_raw(start)?;
                match last_be.cmp(&target_be) {
                    Order::Less => return Ok(Err(hdr.count)),
                    Order::Equal => {
                        return Ok(Ok(finish_direct_found(
                            w,
                            DirectKeyHit {
                                slot_idx: last_idx,
                                cell_off: last_off,
                                raw_hdr: last_hdr,
                                flags: page::Flags::from_bits(last_hdr),
                                key_end: end,
                            },
                            read_value,
                            val_buf,
                        )?));
                    }
                    Order::Greater => {
                        hi = last_idx;
                        hi_key_u64 = Some(last_be);
                        if let Some(pen_idx) = last_idx.checked_sub(1) {
                            let pen_off = direct_slot_offset(w, pen_idx)?;
                            let pen_hdr = direct_u16(w, pen_off)?;
                            let pen_klen = usize::from(pen_hdr & KEY_LEN_MASK);
                            if pen_klen == 8 {
                                let pstart =
                                    pen_off.checked_add(2).ok_or(DirectPageErr::Overflow)?;
                                let pend = pstart.checked_add(8).ok_or(DirectPageErr::Overflow)?;
                                if pend <= page::PAGE_SIZE {
                                    let pen_be = w.read_u64_be_raw(pstart)?;
                                    match pen_be.cmp(&target_be) {
                                        Order::Less => return Ok(Err(last_idx)),
                                        Order::Equal => {
                                            return Ok(Ok(finish_direct_found(
                                                w,
                                                DirectKeyHit {
                                                    slot_idx: pen_idx,
                                                    cell_off: pen_off,
                                                    raw_hdr: pen_hdr,
                                                    flags: page::Flags::from_bits(pen_hdr),
                                                    key_end: pend,
                                                },
                                                read_value,
                                                val_buf,
                                            )?));
                                        }
                                        Order::Greater => {
                                            hi = pen_idx;
                                            hi_key_u64 = Some(pen_be);
                                        }
                                    }
                                }
                            }
                        } else {
                            return Ok(Err(0));
                        }
                    }
                }
            }
        }
    }
    let mut lo = 0usize;
    // Interpolation seed for larger 8-byte leaves when the key sits in the interior.
    if let (Some(target_be), Some(hi_be)) = (target_u64, hi_key_u64) {
        if hi > 4 {
            let first_off = direct_slot_offset(w, 0)?;
            let first_hdr = direct_u16(w, first_off)?;
            if usize::from(first_hdr & KEY_LEN_MASK) == 8 {
                let fstart = first_off.checked_add(2).ok_or(DirectPageErr::Overflow)?;
                let fend = fstart.checked_add(8).ok_or(DirectPageErr::Overflow)?;
                if fend <= page::PAGE_SIZE {
                    let lo_be = w.read_u64_be_raw(fstart)?;
                    match lo_be.cmp(&target_be) {
                        Order::Greater => return Ok(Err(0)),
                        Order::Equal => {
                            return Ok(Ok(finish_direct_found(
                                w,
                                DirectKeyHit {
                                    slot_idx: 0,
                                    cell_off: first_off,
                                    raw_hdr: first_hdr,
                                    flags: page::Flags::from_bits(first_hdr),
                                    key_end: fend,
                                },
                                read_value,
                                val_buf,
                            )?));
                        }
                        Order::Less => {
                            lo = 1;
                            if let Some(guess) = interpolate_index(target_be, lo_be, hi_be, hi) {
                                let at = guess.clamp(lo, hi.saturating_sub(1));
                                let g_off = direct_slot_offset(w, at)?;
                                let g_hdr = direct_u16(w, g_off)?;
                                if usize::from(g_hdr & KEY_LEN_MASK) == 8 {
                                    let gstart =
                                        g_off.checked_add(2).ok_or(DirectPageErr::Overflow)?;
                                    let gend =
                                        gstart.checked_add(8).ok_or(DirectPageErr::Overflow)?;
                                    if gend <= page::PAGE_SIZE {
                                        match w.read_u64_be_raw(gstart)?.cmp(&target_be) {
                                            Order::Equal => {
                                                return Ok(Ok(finish_direct_found(
                                                    w,
                                                    DirectKeyHit {
                                                        slot_idx: at,
                                                        cell_off: g_off,
                                                        raw_hdr: g_hdr,
                                                        flags: page::Flags::from_bits(g_hdr),
                                                        key_end: gend,
                                                    },
                                                    read_value,
                                                    val_buf,
                                                )?));
                                            }
                                            Order::Less => {
                                                lo = at
                                                    .checked_add(1)
                                                    .ok_or(DirectPageErr::Overflow)?;
                                            }
                                            Order::Greater => hi = at,
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    while lo < hi {
        let mid = hi
            .checked_sub(lo)
            .and_then(|d| lo.checked_add(d >> 1))
            .ok_or(DirectPageErr::Overflow)?;
        let cell_off = direct_slot_offset(w, mid)?;
        let (raw_hdr, flags, ord, key_end) = if let Some(target_be) = target_u64 {
            let raw_hdr = direct_u16(w, cell_off)?;
            let flags = page::Flags::from_bits(raw_hdr);
            let klen = usize::from(raw_hdr & KEY_LEN_MASK);
            if klen > page::MAX_CELL {
                return Err(DirectPageErr::Corrupt("key length past max cell"));
            }
            let start = cell_off.checked_add(2).ok_or(DirectPageErr::Overflow)?;
            let end = start.checked_add(klen).ok_or(DirectPageErr::Overflow)?;
            if end > page::PAGE_SIZE {
                return Err(DirectPageErr::Corrupt("a key past the page"));
            }
            if klen == 8 {
                let cell_be = w.read_u64_be_raw(start)?;
                (raw_hdr, flags, cell_be.cmp(&target_be), end)
            } else {
                w.read_at_raw(start..end, key_buf)?;
                let cell_key = key_buf
                    .get(..klen)
                    .ok_or(DirectPageErr::Corrupt("key past scratch"))?;
                (raw_hdr, flags, cell_key.cmp(key), end)
            }
        } else {
            let (raw_hdr, flags, klen, key_end) = direct_key_at(w, cell_off, key_buf)?;
            let cell_key = key_buf
                .get(..klen)
                .ok_or(DirectPageErr::Corrupt("key past scratch"))?;
            let ord = if byte_order {
                cell_key.cmp(key)
            } else {
                cmp(cell_key, key)
            };
            (raw_hdr, flags, ord, key_end)
        };
        match ord {
            Order::Less => lo = mid.checked_add(1).ok_or(DirectPageErr::Overflow)?,
            Order::Greater => hi = mid,
            Order::Equal => {
                return Ok(Ok(finish_direct_found(
                    w,
                    DirectKeyHit {
                        slot_idx: mid,
                        cell_off,
                        raw_hdr,
                        flags,
                        key_end,
                    },
                    read_value,
                    val_buf,
                )?));
            }
        }
    }
    Ok(Err(lo))
}

/// Input descriptor for [`direct_insert_leaf`].
struct DirectLeafInsert<'a> {
    hdr: &'a PageHeader,
    ins_idx: usize,
    key: &'a [u8],
    value: &'a [u8],
    flags: page::Flags,
    inline_writer: Option<u64>,
}

/// Inserts a new leaf cell directly into `w` without a 4 KiB shadow copy-in/copy-out whenever
/// contiguous free space `[floor..content)` holds the cell and new slot. Returns `Ok(false)` when
/// compaction or splitting is required so the caller falls back cleanly to `w.materialize()`.
fn direct_insert_leaf(
    w: &mut DirectPageWrite<'_>,
    ins: DirectLeafInsert<'_>,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> DirectResult<Option<u16>> {
    let DirectLeafInsert {
        hdr,
        ins_idx,
        key,
        value,
        flags,
        inline_writer,
    } = ins;
    if ins_idx > hdr.count || key.len() > usize::from(KEY_LEN_MASK) {
        return Ok(None);
    }
    let eff_flags = if inline_writer.is_some() {
        page::Flags::inline_live()
    } else {
        flags
    };
    let writer_bytes = if inline_writer.is_some() {
        page::INLINE_WRITER_BYTES
    } else {
        0
    };
    let after = hdr.count.checked_add(1).ok_or(DirectPageErr::Overflow)?;
    let floor = direct_slot_pos(after)?;
    let cell_len = 2usize
        .checked_add(key.len())
        .and_then(|n| n.checked_add(writer_bytes))
        .and_then(|n| n.checked_add(2))
        .and_then(|n| n.checked_add(value.len()))
        .ok_or(DirectPageErr::Overflow)?;
    if cell_len > key_buf.len() {
        return Ok(None);
    }
    let Some(at) = hdr.content.checked_sub(cell_len).filter(|&a| a >= floor) else {
        return Ok(None);
    };
    let k_hdr =
        u16::try_from(key.len()).map_err(|_| DirectPageErr::Overflow)? | flags_to_bits(eff_flags);
    let v_len = u16::try_from(value.len()).map_err(|_| DirectPageErr::Overflow)?;
    let at_u16 = u16::try_from(at).map_err(|_| DirectPageErr::Overflow)?;
    let after_u16 = u16::try_from(after).map_err(|_| DirectPageErr::Overflow)?;

    let key_end = 2usize
        .checked_add(key.len())
        .ok_or(DirectPageErr::Overflow)?;
    key_buf
        .get_mut(..2)
        .ok_or(DirectPageErr::Corrupt("cell scratch header"))?
        .copy_from_slice(&k_hdr.to_le_bytes());
    key_buf
        .get_mut(2..key_end)
        .ok_or(DirectPageErr::Corrupt("cell scratch key"))?
        .copy_from_slice(key);
    let (vlen_off, writer_off_u16) = if let Some(writer) = inline_writer {
        let w_end = key_end
            .checked_add(page::INLINE_WRITER_BYTES)
            .ok_or(DirectPageErr::Overflow)?;
        key_buf
            .get_mut(key_end..w_end)
            .ok_or(DirectPageErr::Corrupt("cell scratch inline writer"))?
            .copy_from_slice(&writer.to_le_bytes());
        let woff = at
            .checked_add(key_end)
            .and_then(|o| u16::try_from(o).ok())
            .ok_or(DirectPageErr::Overflow)?;
        (w_end, woff)
    } else {
        (key_end, 0u16)
    };
    let val_start = vlen_off.checked_add(2).ok_or(DirectPageErr::Overflow)?;
    key_buf
        .get_mut(vlen_off..val_start)
        .ok_or(DirectPageErr::Corrupt("cell scratch vlen"))?
        .copy_from_slice(&v_len.to_le_bytes());
    if !value.is_empty() {
        key_buf
            .get_mut(val_start..cell_len)
            .ok_or(DirectPageErr::Corrupt("cell scratch value"))?
            .copy_from_slice(value);
    }
    let cell_bytes = key_buf
        .get(..cell_len)
        .ok_or(DirectPageErr::Corrupt("cell scratch slice"))?;
    w.write_at_raw(at, cell_bytes)?;

    let slot_pos = direct_slot_pos(ins_idx)?;
    let shift_slots = hdr
        .count
        .checked_sub(ins_idx)
        .ok_or(DirectPageErr::Overflow)?;
    w.shift_u16_slots_right_raw(slot_pos, shift_slots, at_u16)?;
    w.write_header_count_content_raw(after_u16, at_u16)?;
    Ok(Some(writer_off_u16))
}

fn direct_remove_slot(w: &mut DirectPageWrite<'_>, count: usize, at: usize) -> DirectResult<()> {
    if at >= count {
        return Err(DirectPageErr::Corrupt("a removal past the cells"));
    }
    let last = count.checked_sub(1).ok_or(DirectPageErr::Overflow)?;
    let rem_slots = last.checked_sub(at).ok_or(DirectPageErr::Overflow)?;
    let total_bytes = rem_slots
        .checked_mul(PAGE_SLOT)
        .ok_or(DirectPageErr::Overflow)?;
    if total_bytes > 0 {
        let mut chunk = [0u8; page::MAX_CELL];
        let src_base = direct_slot_pos(at.checked_add(1).ok_or(DirectPageErr::Overflow)?)?;
        let dst_base = direct_slot_pos(at)?;
        let mut moved = 0usize;
        while moved < total_bytes {
            let remaining = total_bytes
                .checked_sub(moved)
                .ok_or(DirectPageErr::Overflow)?;
            let take = remaining.min(chunk.len());
            let src_start = src_base.checked_add(moved).ok_or(DirectPageErr::Overflow)?;
            let src_end = src_start.checked_add(take).ok_or(DirectPageErr::Overflow)?;
            let dst_start = dst_base.checked_add(moved).ok_or(DirectPageErr::Overflow)?;
            w.read_at_raw(src_start..src_end, &mut chunk)?;
            let slice = chunk
                .get(..take)
                .ok_or(DirectPageErr::Corrupt("slot move slice"))?;
            w.write_at_raw(dst_start, slice)?;
            moved = moved.checked_add(take).ok_or(DirectPageErr::Overflow)?;
        }
    }
    let last_u16 = u16::try_from(last).map_err(|_| DirectPageErr::Overflow)?;
    w.write_at_raw(2, &last_u16.to_le_bytes())?;
    Ok(())
}

/// Returns `true` when `key >= high_key` directly over `DirectPageWrite` without a 4 KiB copy.
fn direct_beyond(
    w: &DirectPageWrite<'_>,
    hdr: &PageHeader,
    key: &[u8],
    byte_order: bool,
    cmp: Compare<'_>,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> DirectResult<bool> {
    if hdr.high_off == 0 {
        return Ok(false);
    }
    if byte_order {
        if let Ok(target_arr) = <[u8; 8]>::try_from(key) {
            let raw_hdr = direct_u16(w, hdr.high_off)?;
            let klen = usize::from(raw_hdr & KEY_LEN_MASK);
            if klen == 8 {
                let start = hdr.high_off.checked_add(2).ok_or(DirectPageErr::Overflow)?;
                let end = start.checked_add(8).ok_or(DirectPageErr::Overflow)?;
                if end <= page::PAGE_SIZE {
                    let hi_be = w.read_u64_be_raw(start)?;
                    return Ok(u64::from_be_bytes(target_arr) >= hi_be);
                }
            }
        }
    }
    let (_, _, klen, _) = direct_key_at(w, hdr.high_off, key_buf)?;
    let high = key_buf
        .get(..klen)
        .ok_or(DirectPageErr::Corrupt("high key past scratch"))?;
    let ord = if byte_order {
        key.cmp(high)
    } else {
        cmp(key, high)
    };
    Ok(ord != Order::Less)
}

/// Binary-searches an inner page's separator keys directly over `DirectPageWrite` with a 1-probe
/// rightmost fast path and 8-byte BE `u64` fast path.
fn direct_search_inner(
    w: &DirectPageWrite<'_>,
    hdr: &PageHeader,
    key: &[u8],
    byte_order: bool,
    cmp: Compare<'_>,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> DirectResult<usize> {
    let target_u64 = if byte_order {
        <[u8; 8]>::try_from(key).ok().map(u64::from_be_bytes)
    } else {
        None
    };
    if let (Some(target_be), Some(last_idx)) = (target_u64, hdr.count.checked_sub(1)) {
        let last_off = direct_slot_offset(w, last_idx)?;
        let last_hdr = direct_u16(w, last_off)?;
        let last_klen = usize::from(last_hdr & KEY_LEN_MASK);
        if last_klen == 8 {
            let start = last_off.checked_add(2).ok_or(DirectPageErr::Overflow)?;
            let end = start.checked_add(8).ok_or(DirectPageErr::Overflow)?;
            if end <= page::PAGE_SIZE && w.read_u64_be_raw(start)? < target_be {
                return Ok(hdr.count);
            }
        }
    }
    let (mut lo, mut hi) = (0usize, hdr.count);
    while lo < hi {
        let mid = lo
            .checked_add(
                hi.checked_sub(lo)
                    .and_then(|d| d.checked_div(2))
                    .ok_or(DirectPageErr::Overflow)?,
            )
            .ok_or(DirectPageErr::Overflow)?;
        let cell_off = direct_slot_offset(w, mid)?;
        let ord = if let Some(target_be) = target_u64 {
            let raw_hdr = direct_u16(w, cell_off)?;
            let klen = usize::from(raw_hdr & KEY_LEN_MASK);
            if klen > page::MAX_CELL {
                return Err(DirectPageErr::Corrupt("inner key length past max cell"));
            }
            let start = cell_off.checked_add(2).ok_or(DirectPageErr::Overflow)?;
            let end = start.checked_add(klen).ok_or(DirectPageErr::Overflow)?;
            if end > page::PAGE_SIZE {
                return Err(DirectPageErr::Corrupt("an inner key past the page"));
            }
            if klen == 8 {
                w.read_u64_be_raw(start)?.cmp(&target_be)
            } else {
                w.read_at_raw(start..end, key_buf)?;
                let cell_key = key_buf
                    .get(..klen)
                    .ok_or(DirectPageErr::Corrupt("inner key past scratch"))?;
                cell_key.cmp(key)
            }
        } else {
            let (_, _, klen, _) = direct_key_at(w, cell_off, key_buf)?;
            let cell_key = key_buf
                .get(..klen)
                .ok_or(DirectPageErr::Corrupt("inner key past scratch"))?;
            if byte_order {
                cell_key.cmp(key)
            } else {
                cmp(cell_key, key)
            }
        };
        match ord {
            Order::Less => lo = mid.checked_add(1).ok_or(DirectPageErr::Overflow)?,
            Order::Greater => hi = mid,
            Order::Equal => return Ok(mid),
        }
    }
    Ok(lo)
}

/// Inserts a separator `(key, child)` cell directly into an inner page via `DirectPageWrite`
/// without a 4 KiB shadow copy-in/copy-out whenever `[floor..content)` has contiguous room.
/// Returns `Ok(false)` when the inner page must split via `w.materialize()`.
fn direct_insert_inner(
    w: &mut DirectPageWrite<'_>,
    hdr: &PageHeader,
    ins_idx: usize,
    key: &[u8],
    child: u64,
    key_buf: &mut [u8; SCRATCH_BUF_LEN],
) -> DirectResult<bool> {
    if hdr.kind != 2 || ins_idx > hdr.count || key.len() > usize::from(KEY_LEN_MASK) {
        return Ok(false);
    }
    let after = hdr.count.checked_add(1).ok_or(DirectPageErr::Overflow)?;
    let floor = direct_slot_pos(after)?;
    let cell_len = 2usize
        .checked_add(key.len())
        .and_then(|n| n.checked_add(8))
        .ok_or(DirectPageErr::Overflow)?;
    if cell_len > key_buf.len() {
        return Ok(false);
    }
    let Some(at) = hdr.content.checked_sub(cell_len).filter(|&a| a >= floor) else {
        return Ok(false);
    };
    let k_hdr = u16::try_from(key.len()).map_err(|_| DirectPageErr::Overflow)?;
    let at_u16 = u16::try_from(at).map_err(|_| DirectPageErr::Overflow)?;
    let after_u16 = u16::try_from(after).map_err(|_| DirectPageErr::Overflow)?;

    let key_end = 2usize
        .checked_add(key.len())
        .ok_or(DirectPageErr::Overflow)?;
    key_buf
        .get_mut(..2)
        .ok_or(DirectPageErr::Corrupt("inner cell scratch header"))?
        .copy_from_slice(&k_hdr.to_le_bytes());
    key_buf
        .get_mut(2..key_end)
        .ok_or(DirectPageErr::Corrupt("inner cell scratch key"))?
        .copy_from_slice(key);
    key_buf
        .get_mut(key_end..cell_len)
        .ok_or(DirectPageErr::Corrupt("inner cell scratch child"))?
        .copy_from_slice(&child.to_le_bytes());
    let cell_bytes = key_buf
        .get(..cell_len)
        .ok_or(DirectPageErr::Corrupt("inner cell scratch slice"))?;
    w.write_at_raw(at, cell_bytes)?;

    let slot_pos = direct_slot_pos(ins_idx)?;
    let shift_slots = hdr
        .count
        .checked_sub(ins_idx)
        .ok_or(DirectPageErr::Overflow)?;
    w.shift_u16_slots_right_raw(slot_pos, shift_slots, at_u16)?;
    w.write_header_count_content_raw(after_u16, at_u16)?;
    Ok(true)
}

fn leaf_has_versioned(p: &[u8]) -> Result<bool> {
    for i in 0..page::count(p)? {
        if page::flags(p, i)?.versioned {
            return Ok(true);
        }
    }
    Ok(false)
}

fn too_tall() -> LimboError {
    LimboError::InternalError(format!("a B-link tree of more than {MAX_LEVELS} levels"))
}

/// The page right of `from`, for a key past its bound, its moves counted: a level's right links
/// never cycle, so more moves than pages handed out (which concurrent splits keep adding to) is a
/// damaged tree.
fn step_right(pool: &Pool, moves: &mut u64, from: u64, next: Option<u64>) -> Result<u64> {
    *moves = moves.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
    if *moves > pool.allocated() {
        return Err(LimboError::Corrupt(format!(
            "versioned storage: right links from page {from} that don't end"
        )));
    }
    next.ok_or_else(|| no_end(from))
}

fn no_end(page: u64) -> LimboError {
    LimboError::Corrupt(format!(
        "versioned storage: page {page}'s bound is below a key, and it has no right sibling"
    ))
}

impl Tree {
    /// A new, empty tree: one leaf, its root.
    pub fn create(pool: &Pool, cmp: Comparator) -> Result<Self> {
        let root = pool.allocate()?;
        {
            let mut w = pool.write(root)?;
            page::init(&mut w, Kind::Leaf, 0)?;
        }
        Ok(Self {
            uid: next_tree_uid(),
            root: AtomicU64::new(root),
            inner_epoch: AtomicU64::new(0),
            cmp: std::sync::Arc::from(cmp),
            byte_order: AtomicBool::new(false),
            #[cfg(test)]
            pause: crate::sync::Mutex::new(None),
        })
    }

    /// The tree whose root is `root`, already in the pool.
    pub fn open(root: u64, cmp: Comparator) -> Self {
        Self {
            uid: next_tree_uid(),
            root: AtomicU64::new(root),
            inner_epoch: AtomicU64::new(0),
            cmp: std::sync::Arc::from(cmp),
            byte_order: AtomicBool::new(false),
            #[cfg(test)]
            pause: crate::sync::Mutex::new(None),
        }
    }

    /// Creates a new [`Tree`] handle sharing this tree's comparator and byte-order mode,
    /// anchored at freshly constructed `root` with a distinct `uid` so descender caches refresh.
    pub(super) fn with_new_root(&self, root: u64) -> Self {
        Self {
            uid: next_tree_uid(),
            root: AtomicU64::new(root),
            inner_epoch: AtomicU64::new(0),
            cmp: std::sync::Arc::clone(&self.cmp),
            byte_order: AtomicBool::new(self.is_byte_order()),
            #[cfg(test)]
            pause: crate::sync::Mutex::new(None),
        }
    }

    /// Iteratively collects every page number reachable from this tree's root (for reclaiming
    /// pages of discarded uncommitted provisional trees).
    pub(super) fn collect_all_pages(&self, pool: &Pool) -> Result<Vec<u64>> {
        let root = self.root();
        if root == 0 {
            return Ok(Vec::new());
        }
        let mut visited = rustc_hash::FxHashSet::default();
        let mut stack = Vec::new();
        let mut pages = Vec::new();
        visited.insert(root);
        stack.push(root);
        while let Some(page_no) = stack.pop() {
            pages.push(page_no);
            let p = pool.read(page_no)?;
            if let Some(right) = page::right(&p)? {
                if right != 0 && visited.insert(right) {
                    stack.push(right);
                }
            }
            if page::kind(&p)? == Kind::Inner {
                let first = page::first(&p)?;
                if first != 0 && visited.insert(first) {
                    stack.push(first);
                }
                let count = page::count(&p)?;
                for i in 0..count {
                    let child = page::child(&p, i)?;
                    if child != 0 && visited.insert(child) {
                        stack.push(child);
                    }
                }
            }
        }
        Ok(pages)
    }

    pub(super) fn shared_comparator(&self) -> SharedComparator {
        std::sync::Arc::clone(&self.cmp)
    }

    /// Marks this tree as strictly lexicographical byte-ordered (e.g. a rowid table tree).
    #[inline]
    pub fn mark_byte_order(&self) {
        self.byte_order.store(true, Ordering::Release);
    }

    /// Whether this tree uses strict lexicographical byte ordering (`a.cmp(b)`).
    #[inline]
    #[must_use]
    pub fn is_byte_order(&self) -> bool {
        self.byte_order.load(Ordering::Acquire)
    }

    pub fn root(&self) -> u64 {
        self.root.load(Ordering::Acquire)
    }

    pub(super) fn compare(&self) -> Compare<'_> {
        if self.is_byte_order() {
            &|a: &[u8], b: &[u8]| a.cmp(b)
        } else {
            &*self.cmp
        }
    }

    /// Lean read-only flat-array inner routing for 8-byte keys on byte-order trees with zero
    /// `Path` construction/copying and route-embedded [`FrameId`] hints so steady-state point
    /// reads skip `Pool::slot` page-table lookups completely.
    #[inline]
    fn descend_leaf_u64(
        &self,
        pool: &Pool,
        d: &mut Descender,
        target_be: u64,
    ) -> Result<Option<LeafDescent>> {
        let root = self.root();
        let raw_copies = &mut d.copies;
        let cache = match d.fast_inner.as_deref_mut() {
            Some(c) => c,
            None => {
                let epoch = self.inner_epoch.load(Ordering::Acquire);
                Descender::init_fast_inner_slot_cold(&mut d.fast_inner, self.uid, epoch, root)
            }
        };
        if cache.tree_uid == self.uid && cache.root_page == root {
            if let Some(cached) = cache.last_read_leaf {
                if cached.contains_bounds(target_be)
                    && (cached.high_be.is_some()
                        || cache.epoch == self.inner_epoch.load(Ordering::Acquire))
                {
                    let fences = Fences {
                        low: cached.low_be,
                        high: cached.high_be,
                    };
                    return Ok(Some((
                        cached.leaf_page,
                        fences,
                        cached.frame_hint,
                        LeafHintLoc::None,
                    )));
                }
            }
            let epoch = self.inner_epoch.load(Ordering::Acquire);
            if cache.epoch != epoch {
                cache.sync_epoch_slow(self.uid, epoch, root, raw_copies);
            }
        } else {
            let epoch = self.inner_epoch.load(Ordering::Acquire);
            let epoch_changed = cache.sync_epoch_slow(self.uid, epoch, root, raw_copies);
            if let Some(cached) = cache.last_read_leaf {
                if cached.contains_bounds(target_be) && (cached.high_be.is_some() || !epoch_changed)
                {
                    let fences = Fences {
                        low: cached.low_be,
                        high: cached.high_be,
                    };
                    return Ok(Some((
                        cached.leaf_page,
                        fences,
                        cached.frame_hint,
                        LeafHintLoc::None,
                    )));
                }
            }
        }
        let vgen = cache.validation_gen;
        let mut page = root;
        let mut cur_low: Option<u64> = None;
        for _ in 0..MAX_LEVELS {
            let mut moves = 0u64;
            let (child, level, next_low, next_high, slot_idx, hint, from_root, parent_page) = loop {
                let is_root = page == cache.root_page;
                let step = if is_root {
                    let entry = match cache.root_entry.as_mut() {
                        Some(existing) => existing,
                        None => cache.init_root_entry_cold(),
                    };
                    if !ensure_fast_inner_page(pool, self.uid, page, vgen, entry, SepOrder::Whole)?
                    {
                        cache.root_entry = None;
                        return Ok(None);
                    }
                    entry.route_with_bounds(target_be, cur_low)
                } else {
                    let entry = match cache.pages.get_mut(&page) {
                        Some(existing) => existing,
                        None => cache.insert_empty_page_cold(page, raw_copies),
                    };
                    if !ensure_fast_inner_page(pool, self.uid, page, vgen, entry, SepOrder::Whole)?
                    {
                        cache.pages.remove(&page);
                        return Ok(None);
                    }
                    entry.route_with_bounds(target_be, cur_low)
                }
                .map_err(|_| corrupt_page("inner route past its separators"))?;
                match step {
                    BoundedStep::MoveRight { next, low_be } => {
                        page = step_right(pool, &mut moves, page, next)?;
                        cur_low = Some(low_be);
                    }
                    BoundedStep::Child {
                        child,
                        level,
                        low_be,
                        high_be,
                        slot_idx,
                        hint,
                    } => break (child, level, low_be, high_be, slot_idx, hint, is_root, page),
                }
            };
            if level == 1 {
                let loc = match (from_root, slot_idx) {
                    (true, None) => LeafHintLoc::RootFirst,
                    (true, Some(idx)) => LeafHintLoc::RootSep(idx),
                    (false, None) => LeafHintLoc::InnerFirst(parent_page),
                    (false, Some(idx)) => LeafHintLoc::InnerSep(parent_page, idx),
                };
                cache.last_read_leaf = Some(CachedReadLeaf {
                    leaf_page: child,
                    low_be: next_low,
                    high_be: next_high,
                    frame_hint: hint,
                });
                let fences = Fences {
                    low: next_low,
                    high: next_high,
                };
                return Ok(Some((child, fences, hint, loc)));
            }
            page = child;
            cur_low = next_low;
        }
        Err(too_tall())
    }

    /// Writer flat-array inner routing for 8-byte keys, returning the recorded inner descent
    /// [`Path`] for splits (reusing the cached leaf + path on hit with zero inner-page routing),
    /// and the leaf's [`Fences`] from its parent's separators.
    #[inline]
    fn descend_fast_u64(
        &self,
        pool: &Pool,
        d: &mut Descender,
        target_be: u64,
    ) -> Result<Option<(u64, Path, Fences)>> {
        let root = self.root();
        let raw_copies = &mut d.copies;
        let cache = match d.fast_inner.as_deref_mut() {
            Some(c) => c,
            None => {
                let epoch = self.inner_epoch.load(Ordering::Acquire);
                Descender::init_fast_inner_slot_cold(&mut d.fast_inner, self.uid, epoch, root)
            }
        };
        // Fast leaf-bounds check BEFORE touching `self.inner_epoch`: under B-link monotonicity
        // (no leaf merges, keys only split right), a cached leaf covering `[low_be, high_be)`
        // remains valid across other threads' splits without bouncing `inner_epoch` across cores;
        // if this leaf itself split, `read_cell`/`modify` follows `right` and refreshes the cache.
        if cache.tree_uid == self.uid && cache.root_page == root {
            if let Some(cached) = cache.last_leaf {
                if cached.contains_bounds(target_be)
                    && (cached.high_be.is_some()
                        || cache.epoch == self.inner_epoch.load(Ordering::Acquire))
                {
                    let fences = Fences {
                        low: cached.low_be,
                        high: cached.high_be,
                    };
                    return Ok(Some((cached.leaf_page, cached.path(), fences)));
                }
            }
            let epoch = self.inner_epoch.load(Ordering::Acquire);
            if cache.epoch != epoch {
                cache.sync_epoch_slow(self.uid, epoch, root, raw_copies);
            }
        } else {
            let epoch = self.inner_epoch.load(Ordering::Acquire);
            let epoch_changed = cache.sync_epoch_slow(self.uid, epoch, root, raw_copies);
            if let Some(cached) = cache.last_leaf {
                if cached.contains_bounds(target_be) && (cached.high_be.is_some() || !epoch_changed)
                {
                    let fences = Fences {
                        low: cached.low_be,
                        high: cached.high_be,
                    };
                    return Ok(Some((cached.leaf_page, cached.path(), fences)));
                }
            }
        }
        let vgen = cache.validation_gen;
        let mut page = root;
        let mut path = Path::new();
        let mut cur_low: Option<u64> = None;
        for _ in 0..MAX_LEVELS {
            let mut moves = 0u64;
            let (child, level, next_low, next_high) = loop {
                let step = if page == cache.root_page {
                    let entry = match cache.root_entry.as_mut() {
                        Some(existing) => existing,
                        None => cache.init_root_entry_cold(),
                    };
                    if !ensure_fast_inner_page(pool, self.uid, page, vgen, entry, SepOrder::Whole)?
                    {
                        cache.root_entry = None;
                        return Ok(None);
                    }
                    entry.route_with_bounds(target_be, cur_low)
                } else {
                    let entry = match cache.pages.get_mut(&page) {
                        Some(existing) => existing,
                        None => cache.insert_empty_page_cold(page, raw_copies),
                    };
                    if !ensure_fast_inner_page(pool, self.uid, page, vgen, entry, SepOrder::Whole)?
                    {
                        cache.pages.remove(&page);
                        return Ok(None);
                    }
                    entry.route_with_bounds(target_be, cur_low)
                }
                .map_err(|_| corrupt_page("inner route past its separators"))?;
                match step {
                    BoundedStep::MoveRight { next, low_be } => {
                        page = step_right(pool, &mut moves, page, next)?;
                        cur_low = Some(low_be);
                    }
                    BoundedStep::Child {
                        child,
                        level,
                        low_be,
                        high_be,
                        ..
                    } => break (child, level, low_be, high_be),
                }
            };
            path.push(page)?;
            if level == 1 {
                path.reverse();
                cache.last_leaf = Some(CachedLeaf {
                    leaf_page: child,
                    low_be: next_low,
                    high_be: next_high,
                    path_pages: path.pages,
                    path_len: path.len,
                });
                let fences = Fences {
                    low: next_low,
                    high: next_high,
                };
                return Ok(Some((child, path, fences)));
            }
            page = child;
            cur_low = next_low;
        }
        Err(too_tall())
    }

    /// The leaf whose keys may include `key`, and the inner pages passed on the way down, one a
    /// level from the leaf's parent up (where a split's separator goes: the parent may have split
    /// since, which moving right from it mends). Uses cached inner copies or lock-free targeted
    /// seqlock routing with zero heap allocations before falling back to a latched read.
    fn descend(&self, pool: &Pool, d: &mut Descender, key: &[u8]) -> Result<(u64, Path)> {
        let byte_order = self.is_byte_order();
        if byte_order {
            if let Ok(arr) = <[u8; 8]>::try_from(key) {
                if let Some((leaf, path, _)) =
                    self.descend_fast_u64(pool, d, u64::from_be_bytes(arr))?
                {
                    return Ok((leaf, path));
                }
            }
        }
        let cmp = self.compare();
        let mut page = self.root();
        let mut path = Path::new();
        for _ in 0..MAX_LEVELS {
            let mut moves = 0u64;
            let (child, level) = loop {
                match inner_step(pool, d, page, key, cmp, byte_order)? {
                    InnerStep::MoveRight(next) => {
                        page = step_right(pool, &mut moves, page, next)?;
                    }
                    InnerStep::AtLeaf => {
                        path.reverse();
                        return Ok((page, path));
                    }
                    InnerStep::Child { child, level } => break (child, level),
                }
            };
            path.push(page)?;
            if level == 1 {
                path.reverse();
                return Ok((child, path));
            }
            page = child;
        }
        Err(too_tall())
    }

    /// Whether a row of `key` and `value` fits a page: larger rows are refused (`TooBig`). The key
    /// must fit an inner page's cell too, where it may go as a separator.
    pub fn check_row(key: &[u8], value: &[u8]) -> Result<()> {
        if page::fits(key, Tail::Value(value))? && page::fits(key, Tail::Child(0))? {
            Ok(())
        } else {
            Err(LimboError::TooBig)
        }
    }

    /// `f` on `key`'s cell (None: no cell): tries lock-free targeted-word seqlock lookup on the
    /// leaf first (0 `RwLock`, 0 heap allocations for absent/unversioned cells) and falls back to
    /// the leaf's shared latch on miss, concurrent write, or versioned cell.
    pub fn read_with<R>(
        &self,
        pool: &Pool,
        d: &mut Descender,
        key: &[u8],
        f: impl FnOnce(Option<Cell<'_>>) -> Result<R>,
    ) -> Result<R> {
        let leaf = if self.is_byte_order() {
            if let Ok(arr) = <[u8; 8]>::try_from(key) {
                match self.descend_leaf_u64(pool, d, u64::from_be_bytes(arr))? {
                    Some((leaf, _, _, _)) => leaf,
                    None => self.descend(pool, d, key)?.0,
                }
            } else {
                self.descend(pool, d, key)?.0
            }
        } else {
            self.descend(pool, d, key)?.0
        };
        self.read_leaf_with(pool, d, leaf, key, f)
    }

    /// [`Tree::read_with`] from leaf `leaf` on, moving right while `key` is past a leaf's bound.
    fn read_leaf_with<R>(
        &self,
        pool: &Pool,
        d: &mut Descender,
        mut leaf: u64,
        key: &[u8],
        f: impl FnOnce(Option<Cell<'_>>) -> Result<R>,
    ) -> Result<R> {
        let byte_order = self.is_byte_order();
        let cmp = self.compare();
        let mut moves = 0u64;
        let scratch = &mut d.scratch;
        loop {
            let probed = if byte_order {
                pool.try_read_optimistic(leaf, |snap| {
                    optimistic_leaf_lookup_bytes(snap, key, scratch)
                })?
            } else {
                pool.try_read_optimistic(leaf, |snap| {
                    optimistic_leaf_lookup(snap, key, cmp, &mut scratch.key, &mut scratch.val)
                })?
            };
            if let Some((probe, _)) = probed {
                match probe {
                    LeafProbe::MoveRight(next) => {
                        leaf = step_right(pool, &mut moves, leaf, next)?;
                        continue;
                    }
                    LeafProbe::Absent => return f(None),
                    LeafProbe::Cell {
                        flags,
                        inline_writer,
                        val_start,
                        val_len,
                    } if !flags.versioned => {
                        let val_start = usize::from(val_start);
                        let val_len = usize::from(val_len);
                        let val_end = val_start.checked_add(val_len).ok_or_else(|| {
                            LimboError::Corrupt("versioned page: cell value past scratch".into())
                        })?;
                        let value = scratch.val.get(val_start..val_end).ok_or_else(|| {
                            LimboError::Corrupt("versioned page: cell value past scratch".into())
                        })?;
                        return f(Some(Cell {
                            flags,
                            inline_writer,
                            value,
                        }));
                    }
                    LeafProbe::Cell { .. } => {}
                }
            }
            let r = pool.read(leaf)?;
            if page::beyond(&r, key, cmp)? {
                leaf = step_right(pool, &mut moves, leaf, page::right(&r)?)?;
                continue;
            }
            let cell = match page::search(&r, key, cmp)? {
                Ok(i) => {
                    let (flags, inline_writer, value) = page::leaf_cell(&r, i)?;
                    Some(Cell {
                        flags,
                        inline_writer,
                        value,
                    })
                }
                Err(_) => None,
            };
            return f(cell);
        }
    }

    /// The leaf where `lookup`'s keys begin, as the order prefixes of the inner pages above it route
    /// it, with its [`Fences`] and frame hint; whole keys route a page whose prefixes don't say.
    fn descend_secondary_leaf(
        &self,
        pool: &Pool,
        d: &mut Descender,
        lookup: SecondaryLookup<'_>,
    ) -> Result<LeafDescent> {
        let root = self.root();
        let epoch = self.inner_epoch.load(Ordering::Acquire);
        let mut page = root;
        for _ in 0..MAX_LEVELS {
            let mut moves = 0u64;
            let (child, level) = loop {
                let raw_copies = &mut d.copies;
                let cache = match d.fast_inner.as_deref_mut() {
                    Some(c) => c,
                    None => Descender::init_fast_inner_slot_cold(
                        &mut d.fast_inner,
                        self.uid,
                        epoch,
                        root,
                    ),
                };
                cache.sync_epoch(self.uid, epoch, root, raw_copies);
                if let Some((found, level)) =
                    cache.route_record(pool, page, lookup.prefix, raw_copies)?
                {
                    if level == 1 {
                        return Ok(found);
                    }
                    break (found.0, level);
                }
                match self.secondary_inner_step(pool, d, page, lookup)? {
                    InnerStep::MoveRight(next) => {
                        page = step_right(pool, &mut moves, page, next)?;
                    }
                    InnerStep::AtLeaf => {
                        return Ok((page, Fences::default(), None, LeafHintLoc::None));
                    }
                    InnerStep::Child { child, level } => break (child, level),
                }
            };
            if level == 1 {
                return Ok((child, Fences::default(), None, LeafHintLoc::None));
            }
            page = child;
        }
        Err(too_tall())
    }

    /// One step of a secondary-index descent by whole keys, where order prefixes don't say.
    #[cold]
    #[inline(never)]
    fn secondary_inner_step(
        &self,
        pool: &Pool,
        d: &mut Descender,
        page: u64,
        lookup: SecondaryLookup<'_>,
    ) -> Result<InnerStep> {
        let (key_buf, _) = d.scratch_mut();
        let step = pool.try_read_optimistic(page, |snap| {
            optimistic_inner_step_secondary(snap, lookup, key_buf)
        })?;
        match step {
            Some((step, _)) => Ok(step),
            None => inner_step(pool, d, page, lookup.least, lookup.cmp, false),
        }
    }

    /// Finds the one row of `target` in a secondary index of one ascending `BINARY` column and the
    /// rowid, with no page latch: `probe_min_key` is `[target, i64::MIN]` and `match_key` says
    /// whether a key is `target`'s. Inner pages are routed by the order prefixes `d` caches of their
    /// separators, at most one read of a page for each of its versions, and leaves searched by the
    /// prefixes of their cells in place; whole keys decide where prefixes are equal.
    /// [`SecondaryPrefixProbe::Fallback`] on a concurrent write, several rows of the key, a
    /// versioned cell, or a key no order prefix is made for.
    pub(crate) fn probe_secondary_unique_prefix_optimistic(
        &self,
        pool: &Pool,
        d: &mut Descender,
        target: SecondaryTarget<'_>,
        probe_min_key: &[u8],
        mut match_key: impl FnMut(&[u8]) -> PrefixMatch,
    ) -> Result<SecondaryPrefixProbe> {
        let Some(prefix) = key_order_prefix(probe_min_key) else {
            return Ok(SecondaryPrefixProbe::Fallback);
        };
        let lookup = SecondaryLookup {
            target,
            prefix,
            least: probe_min_key,
            cmp: self.compare(),
        };
        let (mut leaf, mut fences, mut hint, loc) = self.descend_secondary_leaf(pool, d, lookup)?;
        let mut moves = 0u64;
        loop {
            let (key_buf, _) = d.scratch_mut();
            let Some((step, _, frame)) = pool.try_read_optimistic_hinted(leaf, hint, |snap| {
                optimistic_secondary_prefix_probe(snap, lookup, fences, key_buf, &mut match_key)
            })?
            else {
                return Ok(SecondaryPrefixProbe::Fallback);
            };
            if moves == 0 && hint != Some(frame) {
                d.update_leaf_hint(loc, leaf, frame);
            }
            match step {
                SecondaryLeafStep::Probe(probe) => return Ok(probe),
                SecondaryLeafStep::MoveRight(Some(right)) => {
                    moves = moves.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                    if moves > pool.allocated() {
                        return Err(corrupt_page("right links that don't end"));
                    }
                    leaf = right;
                    fences = Fences::default();
                    hint = None;
                }
                SecondaryLeafStep::MoveRight(None) => return Ok(SecondaryPrefixProbe::Fallback),
            }
        }
    }

    /// Lock-free seqlock-coupled cell lookup for both unversioned and versioned cells (0 `RwLock`
    /// latches, 0 4 KiB leaf copies on the hot path). For versioned or absent cells, runs `f`
    /// optimistically (`optimistic == true`); `f` returns `Ok(Some((res, needs_revalidate)))` and
    /// skips the post-callback `pool.version(leaf)` lookup when `!needs_revalidate` (e.g.
    /// unversioned cell or proven-clean zero-head tree), falling back cleanly to the leaf's shared
    /// latch (`optimistic == false`) if the leaf mutated concurrently or `f` returns `Ok(None)`.
    pub fn read_cell<R>(
        &self,
        pool: &Pool,
        d: &mut Descender,
        key: &[u8],
        f: impl FnMut(Option<Cell<'_>>, bool) -> Result<Option<(R, bool)>>,
    ) -> Result<R> {
        self.read_cell_inner::<false, R>(pool, d, key, 0, f)
    }

    /// Like [`Self::read_cell`], optionally limiting the optimistic leaf value copy to the SQLite
    /// record prefix covering columns `0..=max_col` (never truncating cells that may overflow).
    #[inline]
    pub(crate) fn read_cell_prefix<R>(
        &self,
        pool: &Pool,
        d: &mut Descender,
        key: &[u8],
        max_col_prefix: Option<u32>,
        f: impl FnMut(Option<Cell<'_>>, bool) -> Result<Option<(R, bool)>>,
    ) -> Result<R> {
        match max_col_prefix {
            Some(max_col) => self.read_cell_inner::<true, R>(pool, d, key, max_col, f),
            None => self.read_cell_inner::<false, R>(pool, d, key, 0, f),
        }
    }

    fn read_cell_inner<const PREFIX: bool, R>(
        &self,
        pool: &Pool,
        d: &mut Descender,
        key: &[u8],
        max_col_prefix: u32,
        mut f: impl FnMut(Option<Cell<'_>>, bool) -> Result<Option<(R, bool)>>,
    ) -> Result<R> {
        let byte_order = self.is_byte_order();
        let target_u64 = if byte_order {
            <[u8; 8]>::try_from(key).ok().map(u64::from_be_bytes)
        } else {
            None
        };
        let (mut leaf, mut fences, mut leaf_hint, hint_loc) = match target_u64 {
            Some(be) => match self.descend_leaf_u64(pool, d, be)? {
                Some(found) => found,
                None => (
                    self.descend(pool, d, key)?.0,
                    Fences::default(),
                    None,
                    LeafHintLoc::None,
                ),
            },
            None => (
                self.descend(pool, d, key)?.0,
                Fences::default(),
                None,
                LeafHintLoc::None,
            ),
        };
        let cmp = self.compare();
        let mut moves = 0u64;
        let mut refreshed_hint: Option<FrameId> = None;
        let out = {
            let scratch = &mut d.scratch;
            loop {
                let probed = match target_u64 {
                    Some(be) => pool.try_read_optimistic_hinted(leaf, leaf_hint, |snap| {
                        optimistic_leaf_lookup_bytes_u64::<PREFIX>(
                            snap,
                            be,
                            fences,
                            max_col_prefix,
                            scratch,
                        )
                    })?,
                    None if byte_order => pool
                        .try_read_optimistic(leaf, |snap| {
                            optimistic_leaf_lookup_bytes(snap, key, scratch)
                        })?
                        .map(|(p, v)| (p, v, FrameId::from_index(UNHINTED_FRAME))),
                    None => pool
                        .try_read_optimistic(leaf, |snap| {
                            optimistic_leaf_lookup(
                                snap,
                                key,
                                cmp,
                                &mut scratch.key,
                                &mut scratch.val,
                            )
                        })?
                        .map(|(p, v)| (p, v, FrameId::from_index(UNHINTED_FRAME))),
                };
                if let Some((probe, ver, actual_fid)) = probed {
                    if moves == 0
                        && actual_fid.index() != UNHINTED_FRAME
                        && leaf_hint != Some(actual_fid)
                    {
                        refreshed_hint = Some(actual_fid);
                    }
                    match probe {
                        LeafProbe::MoveRight(next) => {
                            leaf = step_right(pool, &mut moves, leaf, next)?;
                            fences = Fences::default();
                            leaf_hint = None;
                            continue;
                        }
                        LeafProbe::Absent => {
                            if let Some((res, needs_revalidate)) = f(None, true)? {
                                if !needs_revalidate || pool.version(leaf)? == ver {
                                    break res;
                                }
                            }
                        }
                        LeafProbe::Cell {
                            flags,
                            inline_writer,
                            val_start,
                            val_len,
                        } => {
                            let val_start = usize::from(val_start);
                            let val_len = usize::from(val_len);
                            let val_end = val_start.checked_add(val_len).ok_or_else(|| {
                                LimboError::Corrupt(
                                    "versioned page: cell value past scratch".into(),
                                )
                            })?;
                            let value = scratch.val.get(val_start..val_end).ok_or_else(|| {
                                LimboError::Corrupt(
                                    "versioned page: cell value past scratch".into(),
                                )
                            })?;
                            if let Some((res, needs_revalidate)) = f(
                                Some(Cell {
                                    flags,
                                    inline_writer,
                                    value,
                                }),
                                true,
                            )? {
                                if !flags.versioned
                                    || !needs_revalidate
                                    || pool.version(leaf)? == ver
                                {
                                    break res;
                                }
                            }
                        }
                    }
                }
                let r = pool.read(leaf)?;
                if page::beyond(&r, key, cmp)? {
                    leaf = step_right(pool, &mut moves, leaf, page::right(&r)?)?;
                    fences = Fences::default();
                    leaf_hint = None;
                    continue;
                }
                let cell = match page::search(&r, key, cmp)? {
                    Ok(i) => {
                        let (flags, inline_writer, value) = page::leaf_cell(&r, i)?;
                        Some(Cell {
                            flags,
                            inline_writer,
                            value,
                        })
                    }
                    Err(_) => None,
                };
                break f(cell, false)?.map(|(res, _)| res).ok_or_else(|| {
                    LimboError::InternalError(
                        "versioned storage: latched cell callback requested retry".into(),
                    )
                })?;
            }
        };
        if moves > 0 {
            d.clear_last_leaf();
        } else if let Some(fid) = refreshed_hint {
            d.update_leaf_hint(hint_loc, leaf, fid);
        }
        Ok(out)
    }

    /// Stage 1 of AMAC-style batched 8-byte point lookup: routes up to [`MAX_BATCH_WAVE`] big-endian
    /// keys through `d`'s [`FastInnerCache`] with ONE `root()` / `inner_epoch` check per wave and
    /// level-by-level software prefetching (`prefetch_read`) over cached inner `sep_keys` arrays.
    /// Returns the number of populated entries (`keys_be.len().min(out.len()).min(MAX_BATCH_WAVE)`).
    pub(crate) fn route_batch_u64(
        &self,
        pool: &Pool,
        d: &mut Descender,
        keys_be: &[u64],
        out: &mut [WaveRoute],
    ) -> Result<usize> {
        let count = keys_be.len().min(out.len()).min(MAX_BATCH_WAVE);
        if count == 0 {
            return Ok(0);
        }
        if !self.is_byte_order() {
            for idx in 0..count {
                if let (Some(&target_be), Some(slot)) = (keys_be.get(idx), out.get_mut(idx)) {
                    *slot = WaveRoute {
                        target_be,
                        leaf_page: 0,
                        fences: Fences::default(),
                        leaf_hint: None,
                        hint_loc: LeafHintLoc::None,
                        slow_descent: true,
                    };
                }
            }
            return Ok(count);
        }
        let root = self.root();
        let epoch = self.inner_epoch.load(Ordering::Acquire);
        let raw_copies = &mut d.copies;
        let cache = match d.fast_inner.as_deref_mut() {
            Some(c) => c,
            None => Descender::init_fast_inner_slot_cold(&mut d.fast_inner, self.uid, epoch, root),
        };
        cache.sync_epoch(self.uid, epoch, root, raw_copies);
        let vgen = cache.validation_gen;

        let root_ok = {
            let entry = match cache.root_entry.as_mut() {
                Some(existing) => existing,
                None => cache.init_root_entry_cold(),
            };
            ensure_fast_inner_page(pool, self.uid, root, vgen, entry, SepOrder::Whole)?
        };
        if !root_ok {
            cache.root_entry = None;
            // Level-0 single-leaf tree (or non-8-byte root): probe `root` directly (falls back to
            // slow descent if `root` split concurrently into an inner page).
            for idx in 0..count {
                if let (Some(&target_be), Some(slot)) = (keys_be.get(idx), out.get_mut(idx)) {
                    *slot = WaveRoute {
                        target_be,
                        leaf_page: root,
                        fences: Fences::default(),
                        leaf_hint: None,
                        hint_loc: LeafHintLoc::None,
                        slow_descent: false,
                    };
                }
            }
            return Ok(count);
        }

        #[derive(Clone, Copy)]
        struct Pending {
            target_be: u64,
            page: u64,
            cur_low: Option<u64>,
            done: bool,
        }
        let mut pending = [Pending {
            target_be: 0,
            page: root,
            cur_low: None,
            done: false,
        }; MAX_BATCH_WAVE];

        // Level-0 sweep on the L1-resident root page.
        let mut remaining = 0usize;
        for idx in 0..count {
            let Some(&target_be) = keys_be.get(idx) else {
                break;
            };
            let Some(out_slot) = out.get_mut(idx) else {
                break;
            };
            let mut page = root;
            let mut cur_low: Option<u64> = None;
            let mut moves = 0u64;
            let mut fell_back = false;
            let routed = loop {
                let is_root = page == cache.root_page;
                let step = if is_root {
                    let Some(entry) = cache.root_entry.as_ref() else {
                        fell_back = true;
                        break None;
                    };
                    entry.route_with_bounds(target_be, cur_low)
                } else {
                    let entry = match cache.pages.get_mut(&page) {
                        Some(existing) => existing,
                        None => cache.insert_empty_page_cold(page, raw_copies),
                    };
                    if !ensure_fast_inner_page(pool, self.uid, page, vgen, entry, SepOrder::Whole)?
                    {
                        cache.pages.remove(&page);
                        fell_back = true;
                        break None;
                    }
                    entry.route_with_bounds(target_be, cur_low)
                }
                .map_err(|_| corrupt_page("inner route past its separators"))?;
                match step {
                    BoundedStep::MoveRight { next, low_be } => {
                        page = step_right(pool, &mut moves, page, next)?;
                        cur_low = Some(low_be);
                    }
                    BoundedStep::Child {
                        child,
                        level,
                        low_be,
                        high_be,
                        slot_idx,
                        hint,
                    } => {
                        break Some((child, level, low_be, high_be, slot_idx, hint, is_root, page));
                    }
                }
            };
            if fell_back {
                *out_slot = WaveRoute {
                    target_be,
                    leaf_page: 0,
                    fences: Fences::default(),
                    leaf_hint: None,
                    hint_loc: LeafHintLoc::None,
                    slow_descent: true,
                };
                if let Some(p) = pending.get_mut(idx) {
                    p.done = true;
                }
                continue;
            }
            if let Some((child, level, low_be, high_be, slot_idx, hint, is_root, parent_page)) =
                routed
            {
                if level == 1 {
                    let hint_loc = match (is_root, slot_idx) {
                        (true, None) => LeafHintLoc::RootFirst,
                        (true, Some(s)) => LeafHintLoc::RootSep(s),
                        (false, None) => LeafHintLoc::InnerFirst(parent_page),
                        (false, Some(s)) => LeafHintLoc::InnerSep(parent_page, s),
                    };
                    *out_slot = WaveRoute {
                        target_be,
                        leaf_page: child,
                        fences: Fences {
                            low: low_be,
                            high: high_be,
                        },
                        leaf_hint: hint,
                        hint_loc,
                        slow_descent: false,
                    };
                    if let Some(p) = pending.get_mut(idx) {
                        p.done = true;
                    }
                } else {
                    if let Some(p) = pending.get_mut(idx) {
                        *p = Pending {
                            target_be,
                            page: child,
                            cur_low: low_be,
                            done: false,
                        };
                    }
                    remaining = remaining.saturating_add(1);
                }
            }
        }

        // Subsequent levels (level >= 2): prefetch cached inner `sep_keys` across the wave before
        // routing each level so inner-node cache misses overlap.
        for _ in 1..MAX_LEVELS {
            if remaining == 0 {
                break;
            }
            for idx in 0..count {
                if let Some(p) = pending.get(idx).filter(|p| !p.done) {
                    if let Some(inner) = cache.pages.get(&p.page) {
                        prefetch_read(inner.sep_keys.as_ptr().cast::<u8>());
                        prefetch_read(inner.sep_children.as_ptr().cast::<u8>());
                    }
                }
            }
            let mut next_remaining = 0usize;
            for idx in 0..count {
                let Some(mut p) = pending.get(idx).copied().filter(|p| !p.done) else {
                    continue;
                };
                let Some(out_slot) = out.get_mut(idx) else {
                    break;
                };
                let mut moves = 0u64;
                let mut fell_back = false;
                let routed = loop {
                    let entry = match cache.pages.get_mut(&p.page) {
                        Some(existing) => existing,
                        None => cache.insert_empty_page_cold(p.page, raw_copies),
                    };
                    if !ensure_fast_inner_page(
                        pool,
                        self.uid,
                        p.page,
                        vgen,
                        entry,
                        SepOrder::Whole,
                    )? {
                        cache.pages.remove(&p.page);
                        fell_back = true;
                        break None;
                    }
                    let step = entry
                        .route_with_bounds(p.target_be, p.cur_low)
                        .map_err(|_| corrupt_page("inner route past its separators"))?;
                    match step {
                        BoundedStep::MoveRight { next, low_be } => {
                            p.page = step_right(pool, &mut moves, p.page, next)?;
                            p.cur_low = Some(low_be);
                        }
                        BoundedStep::Child {
                            child,
                            level,
                            low_be,
                            high_be,
                            slot_idx,
                            hint,
                        } => break Some((child, level, low_be, high_be, slot_idx, hint, p.page)),
                    }
                };
                if fell_back {
                    *out_slot = WaveRoute {
                        target_be: p.target_be,
                        leaf_page: 0,
                        fences: Fences::default(),
                        leaf_hint: None,
                        hint_loc: LeafHintLoc::None,
                        slow_descent: true,
                    };
                    if let Some(slot) = pending.get_mut(idx) {
                        slot.done = true;
                    }
                    continue;
                }
                if let Some((child, level, low_be, high_be, slot_idx, hint, parent_page)) = routed {
                    if level == 1 {
                        let hint_loc = match slot_idx {
                            None => LeafHintLoc::InnerFirst(parent_page),
                            Some(s) => LeafHintLoc::InnerSep(parent_page, s),
                        };
                        *out_slot = WaveRoute {
                            target_be: p.target_be,
                            leaf_page: child,
                            fences: Fences {
                                low: low_be,
                                high: high_be,
                            },
                            leaf_hint: hint,
                            hint_loc,
                            slow_descent: false,
                        };
                        if let Some(slot) = pending.get_mut(idx) {
                            slot.done = true;
                        }
                    } else {
                        if let Some(slot) = pending.get_mut(idx) {
                            *slot = Pending {
                                target_be: p.target_be,
                                page: child,
                                cur_low: low_be,
                                done: false,
                            };
                        }
                        next_remaining = next_remaining.saturating_add(1);
                    }
                }
            }
            remaining = next_remaining;
        }
        if remaining > 0 {
            return Err(too_tall());
        }
        Ok(count)
    }

    /// Stage 2 of AMAC-style batched 8-byte point lookup: probes one [`WaveRoute`] under a
    /// lock-free hinted seqlock read (falling back to a shared leaf latch on miss/contention/split),
    /// releasing any leaf latch BEFORE invoking `on_inline` on a validated plain or
    /// committed-inline (`!page::unstamped(w) && w <= snap_start`) payload slice. Returns the
    /// probe classification plus any newly discovered [`FrameId`] hint for the leaf.
    #[inline]
    pub(crate) fn probe_routed_u64_with(
        &self,
        pool: &Pool,
        d: &mut Descender,
        route: &WaveRoute,
        snap_start: u64,
        mut on_inline: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<(RoutedProbeOutcome, Option<FrameId>)> {
        let key_bytes = route.target_be.to_be_bytes();
        let (mut leaf, mut fences, mut leaf_hint) = if route.slow_descent {
            (
                self.descend(pool, d, &key_bytes)?.0,
                Fences::default(),
                None,
            )
        } else {
            (route.leaf_page, route.fences, route.leaf_hint)
        };
        let cmp = self.compare();
        let mut moves = 0u64;
        let mut refreshed_hint: Option<FrameId> = None;
        let mut needs_redescend = false;
        let out = {
            let scratch = &mut d.scratch;
            loop {
                let probed = pool.try_read_optimistic_hinted(leaf, leaf_hint, |snap| {
                    optimistic_leaf_lookup_bytes_u64::<false>(
                        snap,
                        route.target_be,
                        fences,
                        0,
                        scratch,
                    )
                })?;
                if let Some((probe, _ver, actual_fid)) = probed {
                    if moves == 0
                        && actual_fid.index() != UNHINTED_FRAME
                        && leaf_hint != Some(actual_fid)
                    {
                        refreshed_hint = Some(actual_fid);
                    }
                    match probe {
                        LeafProbe::MoveRight(next) => {
                            leaf = step_right(pool, &mut moves, leaf, next)?;
                            fences = Fences::default();
                            leaf_hint = None;
                            continue;
                        }
                        LeafProbe::Absent => {
                            break (RoutedProbeOutcome::Absent, refreshed_hint);
                        }
                        LeafProbe::Cell {
                            flags,
                            inline_writer,
                            val_start,
                            val_len,
                        } => {
                            let directly_visible = !flags.versioned
                                || inline_writer
                                    .is_some_and(|w| !page::unstamped(w) && w <= snap_start);
                            if !directly_visible {
                                break (RoutedProbeOutcome::NeedsMvcc, refreshed_hint);
                            }
                            if flags.removed {
                                break (RoutedProbeOutcome::Absent, refreshed_hint);
                            }
                            let val_start = usize::from(val_start);
                            let val_len = usize::from(val_len);
                            let val_end = val_start.checked_add(val_len).ok_or_else(|| {
                                LimboError::Corrupt(
                                    "versioned page: cell value past scratch".into(),
                                )
                            })?;
                            let val_slice =
                                scratch.val.get(val_start..val_end).ok_or_else(|| {
                                    LimboError::Corrupt(
                                        "versioned page: cell value past scratch".into(),
                                    )
                                })?;
                            on_inline(val_slice)?;
                            break (RoutedProbeOutcome::FoundInline, refreshed_hint);
                        }
                    }
                }
                // Fallback to shared leaf latch (also handles concurrent root split where `leaf`
                // became an inner page).
                let (outcome, next_right, copy_len, not_leaf) = {
                    let r = pool.read(leaf)?;
                    if page::kind(&r)? != Kind::Leaf || page::level(&r)? != 0 {
                        (None, None, 0usize, true)
                    } else if page::beyond(&r, &key_bytes, cmp)? {
                        (None, Some(page::right(&r)?), 0usize, false)
                    } else {
                        match page::search(&r, &key_bytes, cmp)? {
                            Ok(i) => {
                                let (flags, inline_writer, value) = page::leaf_cell(&r, i)?;
                                let directly_visible = !flags.versioned
                                    || inline_writer
                                        .is_some_and(|w| !page::unstamped(w) && w <= snap_start);
                                if !directly_visible {
                                    (Some(RoutedProbeOutcome::NeedsMvcc), None, 0usize, false)
                                } else if flags.removed {
                                    (Some(RoutedProbeOutcome::Absent), None, 0usize, false)
                                } else {
                                    let dst =
                                        scratch.val.get_mut(..value.len()).ok_or_else(|| {
                                            LimboError::Corrupt(
                                                "versioned page: cell value past scratch".into(),
                                            )
                                        })?;
                                    dst.copy_from_slice(value);
                                    (
                                        Some(RoutedProbeOutcome::FoundInline),
                                        None,
                                        value.len(),
                                        false,
                                    )
                                }
                            }
                            Err(_) => (Some(RoutedProbeOutcome::Absent), None, 0usize, false),
                        }
                    }
                };
                if not_leaf {
                    needs_redescend = true;
                    break (RoutedProbeOutcome::Absent, None);
                }
                if let Some(right) = next_right {
                    leaf = step_right(pool, &mut moves, leaf, right)?;
                    fences = Fences::default();
                    leaf_hint = None;
                    continue;
                }
                let outcome = outcome.unwrap_or(RoutedProbeOutcome::Absent);
                if outcome == RoutedProbeOutcome::FoundInline {
                    let val_slice = scratch.val.get(..copy_len).ok_or_else(|| {
                        LimboError::Corrupt("versioned page: cell value past scratch".into())
                    })?;
                    on_inline(val_slice)?;
                }
                break (outcome, if moves == 0 { refreshed_hint } else { None });
            }
        };
        if needs_redescend {
            let fresh_leaf = self.descend(pool, d, &key_bytes)?.0;
            return self.probe_routed_u64_after_descend(
                pool,
                d,
                fresh_leaf,
                route.target_be,
                snap_start,
                on_inline,
            );
        }
        Ok(out)
    }

    #[cold]
    fn probe_routed_u64_after_descend(
        &self,
        pool: &Pool,
        d: &mut Descender,
        mut leaf: u64,
        target_be: u64,
        snap_start: u64,
        mut on_inline: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<(RoutedProbeOutcome, Option<FrameId>)> {
        let key_bytes = target_be.to_be_bytes();
        let cmp = self.compare();
        let mut moves = 0u64;
        let (_, val_buf) = d.scratch_mut();
        loop {
            let (outcome, next_right, copy_len) = {
                let r = pool.read(leaf)?;
                if page::beyond(&r, &key_bytes, cmp)? {
                    (None, Some(page::right(&r)?), 0usize)
                } else {
                    match page::search(&r, &key_bytes, cmp)? {
                        Ok(i) => {
                            let (flags, inline_writer, value) = page::leaf_cell(&r, i)?;
                            let directly_visible = !flags.versioned
                                || inline_writer
                                    .is_some_and(|w| !page::unstamped(w) && w <= snap_start);
                            if !directly_visible {
                                (Some(RoutedProbeOutcome::NeedsMvcc), None, 0usize)
                            } else if flags.removed {
                                (Some(RoutedProbeOutcome::Absent), None, 0usize)
                            } else {
                                let dst = val_buf.get_mut(..value.len()).ok_or_else(|| {
                                    LimboError::Corrupt(
                                        "versioned page: cell value past scratch".into(),
                                    )
                                })?;
                                dst.copy_from_slice(value);
                                (Some(RoutedProbeOutcome::FoundInline), None, value.len())
                            }
                        }
                        Err(_) => (Some(RoutedProbeOutcome::Absent), None, 0usize),
                    }
                }
            };
            if let Some(right) = next_right {
                leaf = step_right(pool, &mut moves, leaf, right)?;
                continue;
            }
            let outcome = outcome.unwrap_or(RoutedProbeOutcome::Absent);
            if outcome == RoutedProbeOutcome::FoundInline {
                let val_slice = val_buf.get(..copy_len).ok_or_else(|| {
                    LimboError::Corrupt("versioned page: cell value past scratch".into())
                })?;
                on_inline(val_slice)?;
            }
            return Ok((outcome, None));
        }
    }

    /// Inserts the longest prefix of strictly ascending byte-order `(key, value)` pairs in `rows`
    /// that belong to the target leaf of `rows[0]`, are absent from the leaf, are accepted by
    /// `on_accept`, and fit in the leaf's contiguous free space — all under ONE descent, ONE
    /// exclusive leaf latch, and ONE seqlock publish.
    ///
    /// On any leaf boundary (`key >= high_key`), full leaf, existing key, or `on_accept` refusal,
    /// flushes header metadata for the prefix already inserted (`0..inserted`) before returning so
    /// the leaf stays 100% consistent on both `Ok` and `Err`.
    pub fn insert_sorted_fresh_leaf_batch(
        &self,
        pool: &Pool,
        d: &mut Descender,
        rows: &[(&[u8], &[u8])],
        flags: page::Flags,
        inline_writer: Option<u64>,
        mut on_accept: impl FnMut(usize, u64) -> Result<bool>,
    ) -> Result<LeafBatchOutcome> {
        let Some(&(first_key, _)) = rows.first() else {
            return Ok(LeafBatchOutcome::Inserted { count: 0, leaf: 0 });
        };
        if !self.is_byte_order() {
            return Ok(LeafBatchOutcome::NeedsSplitFirst);
        }
        let cmp = self.compare();
        let (mut leaf, _) = self.descend(pool, d, first_key)?;
        let mut moves = 0u64;
        let (key_buf, val_buf) = d.scratch_mut();
        let (mut w, hdr, high_u64) = loop {
            let w = pool.write_direct(leaf)?;
            let hdr = direct_header(&w).map_err(DirectPageErr::into_limbo)?;
            if hdr.high_off != 0 {
                let (_, _, hlen, _) =
                    direct_key_at(&w, hdr.high_off, key_buf).map_err(DirectPageErr::into_limbo)?;
                let high = key_buf
                    .get(..hlen)
                    .ok_or_else(|| corrupt_page("high key past scratch"))?;
                if first_key.cmp(high) != Order::Less {
                    let right = hdr.right;
                    drop(w);
                    leaf = step_right(pool, &mut moves, leaf, right)?;
                    continue;
                }
                let high_u64 = <[u8; 8]>::try_from(high).ok().map(u64::from_be_bytes);
                break (w, hdr, high_u64);
            }
            break (w, hdr, None);
        };
        let mut ins_idx = match direct_search_leaf(
            &w,
            DirectSearchSpec {
                hdr: &hdr,
                key: first_key,
                byte_order: true,
                cmp,
                read_value: false,
            },
            key_buf,
            val_buf,
        )
        .map_err(DirectPageErr::into_limbo)?
        {
            Ok(_) => return Ok(LeafBatchOutcome::ExistingFirst),
            Err(at) => at,
        };

        let eff_flags = if inline_writer.is_some() {
            page::Flags::inline_live()
        } else {
            flags
        };
        let flag_bits = flags_to_bits(eff_flags);
        let writer_bytes = if inline_writer.is_some() {
            page::INLINE_WRITER_BYTES
        } else {
            0
        };
        let mut count = hdr.count;
        let mut content = hdr.content;
        let mut inserted = 0usize;
        let mut declined_first = false;
        let mut prev_key: Option<&[u8]> = None;

        let flush_header =
            |w: &mut DirectPageWrite<'_>, count: usize, content: usize| -> Result<()> {
                let c_u16 = u16::try_from(count).map_err(|_| LimboError::IntegerOverflow)?;
                let k_u16 = u16::try_from(content).map_err(|_| LimboError::IntegerOverflow)?;
                w.write_header_count_content_raw(c_u16, k_u16)
                    .map_err(DirectErr::into_limbo)?;
                Ok(())
            };

        let loop_res: Result<()> = (|| {
            for (idx, &(key, value)) in rows.iter().enumerate() {
                if let Some(prev) = prev_key {
                    if key <= prev {
                        break;
                    }
                }
                if key.len() > usize::from(KEY_LEN_MASK) {
                    break;
                }
                // Enforce leaf upper bound `key < high_key`.
                if hdr.high_off != 0 {
                    let past = match (
                        high_u64,
                        <[u8; 8]>::try_from(key).ok().map(u64::from_be_bytes),
                    ) {
                        (Some(h), Some(k)) => k >= h,
                        _ => {
                            let (_, _, hlen, _) = direct_key_at(&w, hdr.high_off, key_buf)
                                .map_err(DirectPageErr::into_limbo)?;
                            let high = key_buf
                                .get(..hlen)
                                .ok_or_else(|| corrupt_page("high key past scratch"))?;
                            key.cmp(high) != Order::Less
                        }
                    };
                    if past {
                        break;
                    }
                }

                // Locate insertion slot for `idx > 0`: O(1) when appending at tail (`ins_idx == count`).
                if idx > 0 && ins_idx < count {
                    let slot_off =
                        direct_slot_offset(&w, ins_idx).map_err(DirectPageErr::into_limbo)?;
                    let ord = match <[u8; 8]>::try_from(key).ok().map(u64::from_be_bytes) {
                        Some(k_be) => {
                            let ch = direct_u16(&w, slot_off).map_err(DirectPageErr::into_limbo)?;
                            let klen = usize::from(ch & KEY_LEN_MASK);
                            let start =
                                slot_off.checked_add(2).ok_or(LimboError::IntegerOverflow)?;
                            if klen == 8 {
                                let end =
                                    start.checked_add(8).ok_or(LimboError::IntegerOverflow)?;
                                if end > page::PAGE_SIZE {
                                    return Err(corrupt_page("a key past the page"));
                                }
                                k_be.cmp(&w.read_u64_be(start)?)
                            } else {
                                let (_, _, slen, _) = direct_key_at(&w, slot_off, key_buf)
                                    .map_err(DirectPageErr::into_limbo)?;
                                let sk = key_buf
                                    .get(..slen)
                                    .ok_or_else(|| corrupt_page("key past scratch"))?;
                                key.cmp(sk)
                            }
                        }
                        None => {
                            let (_, _, slen, _) = direct_key_at(&w, slot_off, key_buf)
                                .map_err(DirectPageErr::into_limbo)?;
                            let sk = key_buf
                                .get(..slen)
                                .ok_or_else(|| corrupt_page("key past scratch"))?;
                            key.cmp(sk)
                        }
                    };
                    match ord {
                        Order::Less => {}
                        Order::Equal => break,
                        Order::Greater => {
                            let sub_hdr = PageHeader {
                                kind: hdr.kind,
                                level: hdr.level,
                                count,
                                content,
                                high_off: hdr.high_off,
                                right: hdr.right,
                                first: hdr.first,
                            };
                            match direct_search_leaf(
                                &w,
                                DirectSearchSpec {
                                    hdr: &sub_hdr,
                                    key,
                                    byte_order: true,
                                    cmp,
                                    read_value: false,
                                },
                                key_buf,
                                val_buf,
                            )
                            .map_err(DirectPageErr::into_limbo)?
                            {
                                Ok(_) => break,
                                Err(at) => ins_idx = at,
                            }
                        }
                    }
                }

                // Pre-validate every offset, integer narrowing, scratch pack, and page bound BEFORE
                // calling `on_accept` or mutating any slot so no error can leave a shifted slot
                // table with a stale header count.
                let after = count.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                let next_ins_idx = ins_idx.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                let next_inserted = inserted.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                let floor = direct_slot_pos(after).map_err(DirectPageErr::into_limbo)?;
                let cell_len = 2usize
                    .checked_add(key.len())
                    .and_then(|n| n.checked_add(writer_bytes))
                    .and_then(|n| n.checked_add(2))
                    .and_then(|n| n.checked_add(value.len()))
                    .ok_or(LimboError::IntegerOverflow)?;
                if cell_len > key_buf.len() {
                    break;
                }
                let Some(cell_at) = content.checked_sub(cell_len).filter(|&a| a >= floor) else {
                    break;
                };
                let cell_end = cell_at
                    .checked_add(cell_len)
                    .ok_or(LimboError::IntegerOverflow)?;
                if cell_end > page::PAGE_SIZE || floor > page::PAGE_SIZE {
                    return Err(corrupt_page("leaf batch cell past page"));
                }
                let k_hdr =
                    u16::try_from(key.len()).map_err(|_| LimboError::IntegerOverflow)? | flag_bits;
                let v_len = u16::try_from(value.len()).map_err(|_| LimboError::IntegerOverflow)?;
                let at_u16 = u16::try_from(cell_at).map_err(|_| LimboError::IntegerOverflow)?;
                let key_end = 2usize
                    .checked_add(key.len())
                    .ok_or(LimboError::IntegerOverflow)?;
                let vlen_off = key_end
                    .checked_add(writer_bytes)
                    .ok_or(LimboError::IntegerOverflow)?;
                let val_start = vlen_off.checked_add(2).ok_or(LimboError::IntegerOverflow)?;
                let slot_pos = direct_slot_pos(ins_idx).map_err(DirectPageErr::into_limbo)?;
                let shift_slots = count
                    .checked_sub(ins_idx)
                    .ok_or(LimboError::IntegerOverflow)?;
                let dst_end = slot_pos
                    .checked_add(
                        shift_slots
                            .checked_add(1)
                            .and_then(|s| s.checked_mul(PAGE_SLOT))
                            .ok_or(LimboError::IntegerOverflow)?,
                    )
                    .ok_or(LimboError::IntegerOverflow)?;
                if dst_end > page::PAGE_SIZE {
                    return Err(corrupt_page("leaf batch slot shift past page"));
                }
                key_buf
                    .get_mut(..2)
                    .ok_or_else(|| corrupt_page("cell scratch header"))?
                    .copy_from_slice(&k_hdr.to_le_bytes());
                key_buf
                    .get_mut(2..key_end)
                    .ok_or_else(|| corrupt_page("cell scratch key"))?
                    .copy_from_slice(key);
                if let Some(writer) = inline_writer {
                    key_buf
                        .get_mut(key_end..vlen_off)
                        .ok_or_else(|| corrupt_page("cell scratch inline writer"))?
                        .copy_from_slice(&writer.to_le_bytes());
                }
                key_buf
                    .get_mut(vlen_off..val_start)
                    .ok_or_else(|| corrupt_page("cell scratch vlen"))?
                    .copy_from_slice(&v_len.to_le_bytes());
                if !value.is_empty() {
                    key_buf
                        .get_mut(val_start..cell_len)
                        .ok_or_else(|| corrupt_page("cell scratch value"))?
                        .copy_from_slice(value);
                }

                if !on_accept(idx, leaf)? {
                    if idx == 0 {
                        declined_first = true;
                    }
                    break;
                }

                let cell_bytes = key_buf
                    .get(..cell_len)
                    .ok_or_else(|| corrupt_page("cell scratch slice"))?;
                w.write_at(cell_at, cell_bytes)?;
                w.shift_u16_slots_right_raw(slot_pos, shift_slots, at_u16)
                    .map_err(DirectErr::into_limbo)?;

                count = after;
                ins_idx = next_ins_idx;
                content = cell_at;
                inserted = next_inserted;
                prev_key = Some(key);
            }
            Ok(())
        })();

        if inserted > 0 {
            if let Err(flush_err) = flush_header(&mut w, count, content) {
                return Err(loop_res.err().unwrap_or(flush_err));
            }
        }
        loop_res?;

        if inserted > 0 {
            Ok(LeafBatchOutcome::Inserted {
                count: inserted,
                leaf,
            })
        } else if declined_first {
            Ok(LeafBatchOutcome::ExistingFirst)
        } else {
            Ok(LeafBatchOutcome::NeedsSplitFirst)
        }
    }

    /// `f` on `key`'s cell (None: no cell) under its leaf's exclusive latch, then the change it
    /// returns made to the cell before the latch goes; what `f` returned besides. A value put must
    /// fit ([`Tree::check_row`], asked before: `f` has run by the time a page could refuse it).
    ///
    /// Uses [`Pool::write_direct`] to read only the probed slots/cell and mutate in-place updates
    /// (`Mark`, `Remove`, or same/smaller-size `Put`) directly on the [`OptimisticFrame`] without
    /// a 4 KiB shadow copy-in or copy-out, materializing a full [`PageWrite`] only when a cell
    /// insertion, growth, compaction, or split needs slice layout access.
    pub fn modify<'v, R>(
        &self,
        pool: &Pool,
        d: &mut Descender,
        key: &[u8],
        f: impl FnOnce(Option<Cell<'_>>) -> Result<(Change<'v>, R)>,
    ) -> Result<R> {
        self.modify_with_lwm(pool, d, key, || None, f)
            .map(|(out, _)| out)
    }

    /// [`Tree::modify`], additionally returning the [`InlineStampHint`] of the leaf `key` ended
    /// on: its `writer_off`/`slot_idx` are set (non-zero offset) when an inline cell was placed
    /// directly without materialization/splitting (enabling O(1) commit stamping without
    /// re-searching the leaf), its `frame` caches the pool frame index so commit stamping bypasses
    /// page-table lookups, and `strip_lwm()` is queried lazily only when compaction/splitting
    /// materializes the page.
    pub fn modify_with_lwm<'v, R>(
        &self,
        pool: &Pool,
        d: &mut Descender,
        key: &[u8],
        strip_lwm: impl FnOnce() -> Option<u64>,
        f: impl FnOnce(Option<Cell<'_>>) -> Result<(Change<'v>, R)>,
    ) -> Result<(R, InlineStampHint)> {
        let byte_order = self.is_byte_order();
        let cmp = self.compare();
        let (mut leaf, path) = self.descend(pool, d, key)?;
        let (cached_hint, prev_ins_idx) = d.last_write_leaf_for(self.uid, leaf);
        let mut moves = 0u64;
        let (out, split, grew, final_leaf, writer_off_hint, final_frame_hint, new_ins_idx) = {
            let (key_buf, val_buf) = d.scratch_mut();
            let mut cur_hint = cached_hint;
            let target_u64 = if byte_order {
                <[u8; 8]>::try_from(key).ok().map(u64::from_be_bytes)
            } else {
                None
            };
            let (mut w, hdr, leaf_frame_hint) = loop {
                // Once we have stepped right past a split leaf (`moves > 0`), advance along any
                // further split-behind leaves optimistically without taking exclusive write latches
                // on intermediate pages.
                if moves > 0 {
                    if let Some(target_be) = target_u64 {
                        if let Some((Some(right_opt), _)) =
                            pool.try_read_optimistic(leaf, |snap| {
                                let h = snap_header(snap)?;
                                if h.high_off == 0 {
                                    return Ok(None);
                                }
                                let kh = snap.read_u16(h.high_off)?;
                                if usize::from(kh & KEY_LEN_MASK) != 8 {
                                    return Ok(None);
                                }
                                let start =
                                    h.high_off.checked_add(2).ok_or(ReadRefused::OutOfFrame)?;
                                let hi_be = snap.read_u64_be(start)?;
                                snap.validate()?;
                                if target_be >= hi_be {
                                    Ok(Some(h.right))
                                } else {
                                    Ok(None)
                                }
                            })?
                        {
                            leaf = step_right(pool, &mut moves, leaf, right_opt)?;
                            cur_hint = None;
                            continue;
                        }
                    }
                }
                let (w, resolved_hint) = pool.write_direct_hinted(leaf, cur_hint)?;
                let hdr = direct_header(&w).map_err(DirectPageErr::into_limbo)?;
                if direct_beyond(&w, &hdr, key, byte_order, cmp, key_buf)
                    .map_err(DirectPageErr::into_limbo)?
                {
                    drop(w);
                    leaf = step_right(pool, &mut moves, leaf, hdr.right)?;
                    cur_hint = None;
                    continue;
                }
                break (w, hdr, resolved_hint);
            };
            let found = direct_search_leaf(
                &w,
                DirectSearchSpec {
                    hdr: &hdr,
                    key,
                    byte_order,
                    cmp,
                    read_value: true,
                },
                key_buf,
                val_buf,
            )
            .map_err(DirectPageErr::into_limbo)?;
            let cell = match &found {
                Ok(loc) => Some(Cell {
                    flags: loc.flags,
                    inline_writer: loc.inline_writer,
                    value: val_buf
                        .get(..loc.vlen)
                        .ok_or_else(|| corrupt_page("cell value past scratch"))?,
                }),
                Err(_) => None,
            };
            let (change, out) = f(cell)?;
            let mut writer_off_hint: (u16, u16) = (0, 0);
            let mut new_ins_idx: u16 = u16::MAX;
            // A split root makes the new root before its latch goes (the module's note).
            let (split, grew) = match (change, found) {
                (Change::Keep, _) => (None, false),
                (Change::Mark(flags), Ok(loc)) => {
                    if loc.flags.inline_writer != flags.inline_writer {
                        return Err(LimboError::InternalError(
                            "versioned storage: cannot toggle inline_writer via Change::Mark"
                                .into(),
                        ));
                    }
                    let new_hdr = (loc.raw_hdr & KEY_LEN_MASK) | flags_to_bits(flags);
                    if new_hdr != loc.raw_hdr {
                        w.write_at(loc.cell_off, &new_hdr.to_le_bytes())?;
                    }
                    (None, false)
                }
                (Change::Mark(_), Err(_)) => {
                    return Err(LimboError::InternalError(
                        "versioned storage: flags set on a cell that isn't there".into(),
                    ))
                }
                (Change::Remove, Ok(loc)) => {
                    direct_remove_slot(&mut w, hdr.count, loc.slot_idx)
                        .map_err(DirectPageErr::into_limbo)?;
                    (None, false)
                }
                (Change::Remove, Err(_)) => (None, false),
                (Change::Put(value, flags), Ok(loc))
                    if !flags.inline_writer
                        && ((!loc.flags.inline_writer && value.len() <= loc.vlen)
                            || (loc.flags.inline_writer
                                && value.len()
                                    <= loc.vlen.saturating_add(page::INLINE_WRITER_BYTES))) =>
                {
                    let new_hdr = (loc.raw_hdr & KEY_LEN_MASK) | flags_to_bits(flags);
                    if new_hdr != loc.raw_hdr {
                        w.write_at(loc.cell_off, &new_hdr.to_le_bytes())?;
                    }
                    if loc.flags.inline_writer {
                        // Converting inline_writer cell -> plain/head cell in place: `[vlen][val]`
                        // overwrites starting at `loc.writer_off` (8 bytes earlier, always fits).
                        let new_vlen =
                            u16::try_from(value.len()).map_err(|_| LimboError::IntegerOverflow)?;
                        w.write_at(loc.writer_off, &new_vlen.to_le_bytes())?;
                        let vstart = loc
                            .writer_off
                            .checked_add(2)
                            .ok_or(LimboError::IntegerOverflow)?;
                        if !value.is_empty() {
                            w.write_at(vstart, &value)?;
                        }
                    } else {
                        if value.len() != loc.vlen {
                            let new_vlen = u16::try_from(value.len())
                                .map_err(|_| LimboError::IntegerOverflow)?;
                            w.write_at(loc.vlen_off, &new_vlen.to_le_bytes())?;
                        }
                        if !value.is_empty() {
                            w.write_at(loc.vstart, &value)?;
                        }
                    }
                    (None, false)
                }
                (Change::Put(value, flags), Ok(loc)) => {
                    let lwm = strip_lwm();
                    let mut full = w.materialize();
                    page::remove(&mut full, loc.slot_idx)?;
                    if page::insert_flagged_with_lwm(
                        &mut full,
                        loc.slot_idx,
                        key,
                        Tail::Value(&value),
                        flags,
                        lwm,
                    )? {
                        (None, false)
                    } else {
                        match self.split_and_insert_with_lwm(
                            pool,
                            &mut full,
                            leaf,
                            (key, Tail::Value(&value), flags),
                            SplitOpts {
                                strip_le_ts: lwm,
                                sequential_at_ins: false,
                            },
                        ) {
                            Ok(split) => {
                                let grew = self.grow(pool, &split)?;
                                (Some(split), grew)
                            }
                            Err(err) => {
                                if let Some(old_val) = val_buf.get(..loc.vlen) {
                                    let old_tail = match loc.inline_writer {
                                        Some(writer) => Tail::InlineValue {
                                            writer,
                                            value: old_val,
                                        },
                                        None => Tail::Value(old_val),
                                    };
                                    let _ = page::insert_flagged(
                                        &mut full,
                                        loc.slot_idx,
                                        key,
                                        old_tail,
                                        loc.flags,
                                    );
                                }
                                return Err(err);
                            }
                        }
                    }
                }
                (Change::Put(value, flags), Err(ins_idx)) => {
                    let seq_ins = moves == 0
                        && prev_ins_idx != u16::MAX
                        && ins_idx == usize::from(prev_ins_idx).saturating_add(1);
                    if direct_insert_leaf(
                        &mut w,
                        DirectLeafInsert {
                            hdr: &hdr,
                            ins_idx,
                            key,
                            value: &value,
                            flags,
                            inline_writer: None,
                        },
                        key_buf,
                    )
                    .map_err(DirectPageErr::into_limbo)?
                    .is_some()
                    {
                        new_ins_idx = u16::try_from(ins_idx).unwrap_or(u16::MAX);
                        (None, false)
                    } else {
                        let lwm = strip_lwm();
                        let mut full = w.materialize();
                        if page::insert_flagged_with_lwm(
                            &mut full,
                            ins_idx,
                            key,
                            Tail::Value(&value),
                            flags,
                            lwm,
                        )? {
                            new_ins_idx = u16::try_from(ins_idx).unwrap_or(u16::MAX);
                            (None, false)
                        } else {
                            let split = self.split_and_insert_with_lwm(
                                pool,
                                &mut full,
                                leaf,
                                (key, Tail::Value(&value), flags),
                                SplitOpts {
                                    strip_le_ts: lwm,
                                    sequential_at_ins: seq_ins,
                                },
                            )?;
                            let grew = self.grow(pool, &split)?;
                            (Some(split), grew)
                        }
                    }
                }
                (Change::PutInline(value, writer), Ok(loc))
                    if loc.flags.inline_writer && value.len() <= loc.vlen =>
                {
                    if loc.inline_writer != Some(writer) {
                        w.write_u64_le_raw(loc.writer_off, writer)
                            .map_err(DirectErr::into_limbo)?;
                    }
                    if value.len() != loc.vlen {
                        let new_vlen =
                            u16::try_from(value.len()).map_err(|_| LimboError::IntegerOverflow)?;
                        w.write_at(loc.vlen_off, &new_vlen.to_le_bytes())?;
                    }
                    if !value.is_empty() {
                        w.write_at(loc.vstart, &value)?;
                    }
                    writer_off_hint = u16::try_from(loc.writer_off)
                        .ok()
                        .zip(u16::try_from(loc.slot_idx).ok())
                        .unwrap_or((0, 0));
                    (None, false)
                }
                (Change::PutInline(value, writer), Ok(loc)) => {
                    let lwm = strip_lwm();
                    let flags = page::Flags::inline_live();
                    let tail = Tail::InlineValue {
                        writer,
                        value: &value,
                    };
                    let mut full = w.materialize();
                    page::remove(&mut full, loc.slot_idx)?;
                    if page::insert_flagged_with_lwm(
                        &mut full,
                        loc.slot_idx,
                        key,
                        tail,
                        flags,
                        lwm,
                    )? {
                        (None, false)
                    } else {
                        match self.split_and_insert_with_lwm(
                            pool,
                            &mut full,
                            leaf,
                            (key, tail, flags),
                            SplitOpts {
                                strip_le_ts: lwm,
                                sequential_at_ins: false,
                            },
                        ) {
                            Ok(split) => {
                                let grew = self.grow(pool, &split)?;
                                (Some(split), grew)
                            }
                            Err(err) => {
                                if let Some(old_val) = val_buf.get(..loc.vlen) {
                                    let old_tail = match loc.inline_writer {
                                        Some(old_w) => Tail::InlineValue {
                                            writer: old_w,
                                            value: old_val,
                                        },
                                        None => Tail::Value(old_val),
                                    };
                                    let _ = page::insert_flagged(
                                        &mut full,
                                        loc.slot_idx,
                                        key,
                                        old_tail,
                                        loc.flags,
                                    );
                                }
                                return Err(err);
                            }
                        }
                    }
                }
                (Change::PutInline(value, writer), Err(ins_idx)) => {
                    let seq_ins = moves == 0
                        && prev_ins_idx != u16::MAX
                        && ins_idx == usize::from(prev_ins_idx).saturating_add(1);
                    let flags = page::Flags::inline_live();
                    if let Some(woff) = direct_insert_leaf(
                        &mut w,
                        DirectLeafInsert {
                            hdr: &hdr,
                            ins_idx,
                            key,
                            value: &value,
                            flags,
                            inline_writer: Some(writer),
                        },
                        key_buf,
                    )
                    .map_err(DirectPageErr::into_limbo)?
                    {
                        new_ins_idx = u16::try_from(ins_idx).unwrap_or(u16::MAX);
                        if new_ins_idx != u16::MAX {
                            writer_off_hint = (woff, new_ins_idx);
                        }
                        (None, false)
                    } else {
                        let lwm = strip_lwm();
                        let tail = Tail::InlineValue {
                            writer,
                            value: &value,
                        };
                        let mut full = w.materialize();
                        if page::insert_flagged_with_lwm(&mut full, ins_idx, key, tail, flags, lwm)?
                        {
                            new_ins_idx = u16::try_from(ins_idx).unwrap_or(u16::MAX);
                            (None, false)
                        } else {
                            let split = self.split_and_insert_with_lwm(
                                pool,
                                &mut full,
                                leaf,
                                (key, tail, flags),
                                SplitOpts {
                                    strip_le_ts: lwm,
                                    sequential_at_ins: seq_ins,
                                },
                            )?;
                            let grew = self.grow(pool, &split)?;
                            (Some(split), grew)
                        }
                    }
                }
            };
            let (final_leaf, final_frame_hint) = match &split {
                Some(s) if cmp(key, &s.separator) != Order::Less => (s.right, s.right_hint),
                _ => (leaf, leaf_frame_hint),
            };
            (
                out,
                split,
                grew,
                final_leaf,
                writer_off_hint,
                final_frame_hint,
                new_ins_idx,
            )
        };
        d.record_write_leaf(self.uid, final_leaf, final_frame_hint, new_ins_idx);
        #[cfg(test)]
        if grew {
            self.pause_after_root_split();
        }
        if moves > 0 {
            d.clear_last_leaf();
        }
        if let Some(split) = split {
            let split_hint = if !grew && byte_order {
                <[u8; 8]>::try_from(key)
                    .ok()
                    .zip(<[u8; 8]>::try_from(split.separator.as_slice()).ok())
                    .map(|(k, sep)| {
                        (
                            split.left,
                            split.right,
                            u64::from_be_bytes(sep),
                            u64::from_be_bytes(k),
                        )
                    })
            } else {
                None
            };
            if !grew {
                self.post(pool, d, split, path.as_slice())?;
            }
            if let Some((left_p, right_p, sep_be, target_be)) = split_hint {
                d.update_last_leaf_after_split(
                    self.uid,
                    self.root(),
                    left_p,
                    right_p,
                    sep_be,
                    target_be,
                );
            }
        }
        let (writer_off, slot_idx) = writer_off_hint;
        Ok((
            out,
            InlineStampHint {
                leaf: final_leaf,
                frame: final_frame_hint,
                writer_off,
                slot_idx,
            },
        ))
    }

    /// Stamps `commit_ts` into an `INLINE_WRITER` leaf cell matching `expected_writer` in place,
    /// probing `hint` (`leaf`, `frame`, `writer_off`) in O(1) directly on the leaf first (zero
    /// page-table probe and zero leaf search on steady-state commits) and falling back cleanly to
    /// `direct_search_leaf` / B-link right hops if a concurrent compaction or split moved the cell.
    pub fn stamp_inline_writer(
        &self,
        pool: &Pool,
        d: &mut Descender,
        hint: InlineStampHint,
        key: &[u8],
        expected_writer: u64,
        commit_ts: u64,
    ) -> Result<()> {
        let byte_order = self.is_byte_order();
        let cmp = self.compare();
        let (mut leaf, mut cur_hint) = if hint.leaf != 0 {
            (hint.leaf, hint.frame)
        } else {
            (self.descend(pool, d, key)?.0, None)
        };
        let mut try_fast_off = hint.writer_off;
        let mut moves = 0u64;
        loop {
            let (mut w, _) = pool.write_direct_hinted(leaf, cur_hint)?;
            let (key_buf, val_buf) = d.scratch_mut();
            if try_fast_off != 0 {
                let woff = usize::from(try_fast_off);
                try_fast_off = 0;
                // Read word 0 only (`kind`, `level`, `content`) on the O(1) direct-stamp fast path.
                let w0 = w.read_u64_le_raw(0).map_err(DirectErr::into_limbo)?;
                let kind = u8::try_from(w0 & 0xff).unwrap_or(0);
                let level = u8::try_from((w0 >> 8) & 0xff).unwrap_or(0);
                let count = usize::try_from((w0 >> 16) & 0xffff).unwrap_or(0);
                let content = usize::try_from((w0 >> 32) & 0xffff).unwrap_or(0);
                let slot = usize::from(hint.slot_idx);
                if kind == KIND_LEAF && level == 0 && slot < count.min(PAGE_MAX_SLOTS) {
                    if let Some(cell_off) =
                        woff.checked_sub(key.len()).and_then(|n| n.checked_sub(2))
                    {
                        if cell_off >= content
                            && woff
                                .checked_add(page::INLINE_WRITER_BYTES)
                                .is_some_and(|end| end <= page::PAGE_SIZE)
                            && direct_slot_offset(&w, slot).map_err(DirectPageErr::into_limbo)?
                                == cell_off
                        {
                            let k_hdr =
                                direct_u16(&w, cell_off).map_err(DirectPageErr::into_limbo)?;
                            let hdr_ok = (k_hdr & page::INLINE_WRITER) != 0
                                && usize::from(k_hdr & KEY_LEN_MASK) == key.len();
                            let key_ok = hdr_ok
                                && match <[u8; 8]>::try_from(key) {
                                    Ok(arr) => {
                                        w.read_u64_be_raw(cell_off.saturating_add(2))
                                            .map_err(DirectErr::into_limbo)?
                                            == u64::from_be_bytes(arr)
                                    }
                                    Err(_) => {
                                        if let Some(dst) = key_buf.get_mut(..key.len()) {
                                            w.read_at_raw(cell_off.saturating_add(2)..woff, dst)
                                                .map_err(DirectErr::into_limbo)?;
                                            dst == key
                                        } else {
                                            false
                                        }
                                    }
                                };
                            if key_ok
                                && w.read_u64_le_raw(woff).map_err(DirectErr::into_limbo)?
                                    == expected_writer
                            {
                                w.write_u64_le_raw(woff, commit_ts)
                                    .map_err(DirectErr::into_limbo)?;
                                return Ok(());
                            }
                        }
                    }
                }
            }
            let hdr = direct_header(&w).map_err(DirectPageErr::into_limbo)?;
            if hdr.kind != KIND_LEAF || hdr.level != 0 {
                drop(w);
                try_fast_off = 0;
                cur_hint = None;
                leaf = self.descend(pool, d, key)?.0;
                continue;
            }
            if direct_beyond(&w, &hdr, key, byte_order, cmp, key_buf)
                .map_err(DirectPageErr::into_limbo)?
            {
                let right = hdr.right;
                drop(w);
                cur_hint = None;
                leaf = step_right(pool, &mut moves, leaf, right)?;
                continue;
            }
            if let Ok(loc) = direct_search_leaf(
                &w,
                DirectSearchSpec {
                    hdr: &hdr,
                    key,
                    byte_order,
                    cmp,
                    read_value: false,
                },
                key_buf,
                val_buf,
            )
            .map_err(DirectPageErr::into_limbo)?
            {
                if loc.flags.inline_writer && loc.inline_writer == Some(expected_writer) {
                    w.write_u64_le_raw(loc.writer_off, commit_ts)
                        .map_err(DirectErr::into_limbo)?;
                }
            }
            return Ok(());
        }
    }

    /// Stamps a contiguous run of keys sharing `leaf_hint` under ONE exclusive leaf latch when
    /// none split off the hinted page, falling back cleanly per key via [`Self::stamp_inline_writer`]
    /// if any key moved right across a split.
    pub fn stamp_inline_run(
        &self,
        pool: &Pool,
        d: &mut Descender,
        leaf_hint: u64,
        keys: &[&[u8]],
        expected_writer: u64,
        commit_ts: u64,
    ) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        if keys.len() == 1 || leaf_hint == 0 {
            let hint = InlineStampHint {
                leaf: leaf_hint,
                ..InlineStampHint::default()
            };
            for &key in keys {
                self.stamp_inline_writer(pool, d, hint, key, expected_writer, commit_ts)?;
            }
            return Ok(());
        }
        let byte_order = self.is_byte_order();
        let cmp = self.compare();
        let mut spilled_start: Option<usize> = None;
        {
            let (key_buf, val_buf) = d.scratch_mut();
            let mut w = pool.write_direct(leaf_hint)?;
            let hdr = direct_header(&w).map_err(DirectPageErr::into_limbo)?;
            if hdr.kind != KIND_LEAF || hdr.level != 0 {
                spilled_start = Some(0);
            } else {
                for (i, &key) in keys.iter().enumerate() {
                    if direct_beyond(&w, &hdr, key, byte_order, cmp, key_buf)
                        .map_err(DirectPageErr::into_limbo)?
                    {
                        spilled_start = Some(i);
                        break;
                    }
                    if let Ok(loc) = direct_search_leaf(
                        &w,
                        DirectSearchSpec {
                            hdr: &hdr,
                            key,
                            byte_order,
                            cmp,
                            read_value: false,
                        },
                        key_buf,
                        val_buf,
                    )
                    .map_err(DirectPageErr::into_limbo)?
                    {
                        if loc.flags.inline_writer && loc.inline_writer == Some(expected_writer) {
                            w.write_u64_le_raw(loc.writer_off, commit_ts)
                                .map_err(DirectErr::into_limbo)?;
                        }
                    }
                }
            }
        }
        if let Some(start) = spilled_start {
            let hint = InlineStampHint {
                leaf: leaf_hint,
                ..InlineStampHint::default()
            };
            for &key in keys.get(start..).unwrap_or(&[]) {
                self.stamp_inline_writer(pool, d, hint, key, expected_writer, commit_ts)?;
            }
        }
        Ok(())
    }

    /// Removes an uncommitted `INLINE_WRITER` leaf cell owned by `expected_writer` (used on abort
    /// and savepoint rollback), starting directly at `leaf_hint`.
    pub fn remove_inline_writer(
        &self,
        pool: &Pool,
        d: &mut Descender,
        leaf_hint: u64,
        key: &[u8],
        expected_writer: u64,
    ) -> Result<()> {
        let byte_order = self.is_byte_order();
        let cmp = self.compare();
        let mut leaf = if leaf_hint != 0 {
            leaf_hint
        } else {
            self.descend(pool, d, key)?.0
        };
        let mut moves = 0u64;
        loop {
            let mut w = pool.write_direct(leaf)?;
            let hdr = direct_header(&w).map_err(DirectPageErr::into_limbo)?;
            if hdr.kind != KIND_LEAF || hdr.level != 0 {
                drop(w);
                leaf = self.descend(pool, d, key)?.0;
                continue;
            }
            let (key_buf, val_buf) = d.scratch_mut();
            if direct_beyond(&w, &hdr, key, byte_order, cmp, key_buf)
                .map_err(DirectPageErr::into_limbo)?
            {
                let right = hdr.right;
                drop(w);
                leaf = step_right(pool, &mut moves, leaf, right)?;
                continue;
            }
            if let Ok(loc) = direct_search_leaf(
                &w,
                DirectSearchSpec {
                    hdr: &hdr,
                    key,
                    byte_order,
                    cmp,
                    read_value: false,
                },
                key_buf,
                val_buf,
            )
            .map_err(DirectPageErr::into_limbo)?
            {
                if loc.flags.inline_writer && loc.inline_writer == Some(expected_writer) {
                    direct_remove_slot(&mut w, hdr.count, loc.slot_idx)
                        .map_err(DirectPageErr::into_limbo)?;
                }
            }
            return Ok(());
        }
    }

    /// The value under `key`, if any.
    pub fn get(&self, pool: &Pool, d: &mut Descender, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.read_with(pool, d, key, |cell| Ok(cell.map(|c| c.value.to_vec())))
    }

    /// `f` on each key of `keys` and its cell (None: no cell), as [`Tree::read_with`] calls it for
    /// one key, the keys' descents interleaved on one core's `sched`
    /// (`docs/CONCURRENCY_DESIGN_PT2.md` Phase 6, Item 6.1): `f` is called with the key's index
    /// in `keys`, in the order the probes reach their leaves. A lone runnable probe runs straight
    /// through (the scheduler's bypass). A page not resident is read between sweeps while its
    /// probe is parked; a read that fails ends the batch with its error
    /// ([`CoreCoroScheduler::fail_io`]), as does a step `f` or a page refuses. `interrupted`, asked
    /// before each sweep, ends the batch with [`LimboError::Interrupt`] (a cancel, or an expired
    /// statement timeout: [`Cancelled::refusal`]). However the batch ends, every slot of `sched`
    /// is free after it; a `sched` holding probes it didn't start is refused ([`LimboError::Busy`]).
    pub fn read_many<F>(
        &self,
        pool: &Pool,
        d: &mut Descender,
        sched: &mut CoreCoroScheduler<usize>,
        keys: &[&[u8]],
        interrupted: &dyn Fn() -> bool,
        f: F,
    ) -> Result<()>
    where
        F: FnMut(usize, Option<Cell<'_>>) -> Result<()>,
    {
        let slots = sched.capacity();
        if slots == 0 || slots > MAX_SCHED_SLOTS {
            return Err(LimboError::InternalError(format!(
                "versioned storage: scheduler capacity {slots} outside 1..={MAX_SCHED_SLOTS}"
            )));
        }
        if sched.vacant() != slots {
            return Err(LimboError::Busy);
        }
        if keys.is_empty() {
            return Ok(());
        }
        let mut probes = Probes::new(self, pool, d, keys, slots, f)?;
        let mut guard = SlotGuard::new(sched, slots);
        let ended = drive(&mut guard, &mut probes, interrupted);
        let freed = guard.finish();
        ended?;
        freed
    }

    /// Puts `value` under `key`: the value it replaced, if any. A row too large for a page is
    /// refused (`TooBig`).
    pub fn put(
        &self,
        pool: &Pool,
        d: &mut Descender,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        Self::check_row(key, value)?;
        self.modify(pool, d, key, |cell| {
            let old = cell.map(|c| c.value.to_vec());
            Ok((
                Change::Put(Cow::Borrowed(value), page::Flags::default()),
                old,
            ))
        })
    }

    /// Splits the full, latched `w` (page `no`) into it and a new page, inserts `new`'s cell into
    /// whichever half covers it (applying [`SplitOpts`]), and returns the separator and the new
    /// page for the parent.
    fn split_and_insert_with_lwm(
        &self,
        pool: &Pool,
        w: &mut [u8],
        no: u64,
        new: (&[u8], Tail<'_>, page::Flags),
        opts: SplitOpts,
    ) -> Result<Split> {
        let cmp = self.compare();
        let level = page::level(w)?;
        let root = self.reserve_root(pool, no, level)?;
        let right_no = pool.allocate()?;
        let (dw, right_hint) = pool.write_direct_hinted(right_no, None)?;
        let mut right = dw.materialize();
        let separator = page::split_with_lwm(w, &mut right, right_no, new, cmp, opts)?;
        Ok(Split {
            left: no,
            right: right_no,
            right_hint,
            separator,
            level,
            root,
        })
    }

    /// The page a split of page `no` at `level` makes the new root, taken before the split
    /// changes anything when `no` is the root, so [`Tree::grow`] can't be refused after it: a
    /// tree too tall, or a pool without a page, refuses the split with every page as it was. A
    /// page taken for a split refused after it is never named and never read: its number is
    /// skipped, as [`Pool::allocate`] skips one whose frame can't be had.
    fn reserve_root(&self, pool: &Pool, no: u64, level: u8) -> Result<Option<u64>> {
        if self.root() != no {
            return Ok(None);
        }
        let above = level.checked_add(1).ok_or_else(too_tall)?;
        if usize::from(above) >= MAX_LEVELS {
            return Err(too_tall());
        }
        pool.allocate().map(Some)
    }

    /// Posts a split to the level above: the separator and the new page into the parent, which may
    /// split in turn, and so on up; a split of the root makes a new root.
    fn post(&self, pool: &Pool, d: &mut Descender, first: Split, path: &[u64]) -> Result<()> {
        let cmp = self.compare();
        let byte_order = self.byte_order.load(Ordering::Acquire);
        let mut split = first;
        let mut levels = path.iter();
        let mut key_buf = [0u8; SCRATCH_BUF_LEN];
        for lvl in 0..MAX_LEVELS {
            let parent = match levels.next() {
                Some(&p) => p,
                // The tree grew since the descent: the parent is found from the root, which is
                // above this split's page (a split root grows before its latch goes).
                None => {
                    d.clear_last_leaf();
                    self.parent_of(pool, d, &split)?
                }
            };
            let mut node = parent;
            let mut moves = 0u64;
            let next = loop {
                let mut dw = pool.write_direct(node)?;
                let hdr = direct_header(&dw).map_err(DirectPageErr::into_limbo)?;
                if direct_beyond(&dw, &hdr, &split.separator, byte_order, cmp, &mut key_buf)
                    .map_err(DirectPageErr::into_limbo)?
                {
                    let right = hdr.right;
                    drop(dw);
                    node = step_right(pool, &mut moves, node, right)?;
                    continue;
                }
                let at =
                    direct_search_inner(&dw, &hdr, &split.separator, byte_order, cmp, &mut key_buf)
                        .map_err(DirectPageErr::into_limbo)?;
                if direct_insert_inner(
                    &mut dw,
                    &hdr,
                    at,
                    &split.separator,
                    split.right,
                    &mut key_buf,
                )
                .map_err(DirectPageErr::into_limbo)?
                {
                    drop(dw);
                    self.inner_epoch.fetch_add(1, Ordering::Release);
                    if moves > 0 {
                        d.update_cached_path_level(self.uid, lvl, node);
                    }
                    return Ok(());
                }
                let mut w = dw.materialize();
                if page::insert(&mut w, at, &split.separator, Tail::Child(split.right))? {
                    drop(w);
                    self.inner_epoch.fetch_add(1, Ordering::Release);
                    if moves > 0 {
                        d.update_cached_path_level(self.uid, lvl, node);
                    }
                    return Ok(());
                }
                let next = self.split_inner(pool, &mut w, node, &split)?;
                if self.grow(pool, &next)? {
                    drop(w);
                    self.inner_epoch.fetch_add(1, Ordering::Release);
                    d.clear_last_leaf();
                    #[cfg(test)]
                    self.pause_after_root_split();
                    return Ok(());
                }
                drop(w);
                self.inner_epoch.fetch_add(1, Ordering::Release);
                d.clear_last_leaf();
                break next;
            };
            split = next;
        }
        Err(too_tall())
    }

    /// Splits the full inner page `w` (page `no`) and posts `child`'s separator into its half.
    fn split_inner(&self, pool: &Pool, w: &mut [u8], no: u64, child: &Split) -> Result<Split> {
        let cmp = self.compare();
        let level = page::level(w)?;
        let root = self.reserve_root(pool, no, level)?;
        let right_no = pool.allocate()?;
        let mut right = pool.write(right_no)?;
        let separator = page::split(
            w,
            &mut right,
            right_no,
            (
                &child.separator,
                Tail::Child(child.right),
                page::Flags::default(),
            ),
            cmp,
        )?;
        Ok(Split {
            left: no,
            right: right_no,
            right_hint: None,
            separator,
            level,
            root,
        })
    }

    /// Makes the page [`Tree::reserve_root`] took the new root over `split` if its page is the
    /// root: true once made. Called under the latch of the page that split, so the root it
    /// compares with can't change meanwhile: only this, under the root's latch, replaces the root.
    fn grow(&self, pool: &Pool, split: &Split) -> Result<bool> {
        let Some(root) = split.root else {
            return Ok(false);
        };
        if self.root() != split.left {
            return Ok(false);
        }
        let level = split.level.checked_add(1).ok_or_else(too_tall)?;
        {
            let mut w = pool.write(root)?;
            page::init(&mut w, Kind::Inner, split.left)?;
            page::set_level(&mut w, level)?;
            if !page::insert(&mut w, 0, &split.separator, Tail::Child(split.right))? {
                return Err(LimboError::Corrupt(
                    "versioned storage: a new root without room for one cell".into(),
                ));
            }
        }
        self.root.store(root, Ordering::Release);
        self.inner_epoch.fetch_add(1, Ordering::Release);
        Ok(true)
    }

    /// The page one level above `split`'s pages whose keys include its separator, found from the
    /// root.
    fn parent_of(&self, pool: &Pool, d: &mut Descender, split: &Split) -> Result<u64> {
        let cmp = self.compare();
        let want = split.level.checked_add(1).ok_or_else(too_tall)?;
        let mut page = self.root();
        for _ in 0..MAX_LEVELS {
            let image = d.image(pool, page)?;
            let level = page::level(image)?;
            if level == want {
                return Ok(page);
            }
            if level < want {
                break;
            }
            page = page::route(image, &split.separator, cmp)?;
        }
        Err(LimboError::Corrupt(
            "versioned storage: no level above a split page".into(),
        ))
    }

    /// Removes `key`: the value it held, if any. Pages emptied stay (they are never merged).
    pub fn remove(&self, pool: &Pool, d: &mut Descender, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.modify(pool, d, key, |cell| {
            let old = cell.map(|c| c.value.to_vec());
            Ok((Change::Remove, old))
        })
    }

    /// `f` on each key and cell from `from` on (from the least key with none), in order, reading
    /// unversioned resident leaves optimistically under the seqlock and falling back to each
    /// leaf's shared latch otherwise, until `f` says stop (false).
    pub fn scan_with(
        &self,
        pool: &Pool,
        d: &mut Descender,
        from: Option<&[u8]>,
        mut f: impl FnMut(&[u8], Cell<'_>) -> Result<bool>,
    ) -> Result<()> {
        let cmp = self.compare();
        let mut leaf = match from {
            Some(key) => self.descend(pool, d, key)?.0,
            None => self.leftmost(pool, d)?,
        };
        let mut moves = 0u64;
        let mut page_buf = [0u8; page::PAGE_SIZE];
        loop {
            if pool
                .try_read_page_optimistic(leaf, &mut page_buf)?
                .is_some()
                && !leaf_has_versioned(&page_buf)?
            {
                for i in 0..page::count(&page_buf)? {
                    let k = page::key(&page_buf, i)?;
                    if from.is_some_and(|f| cmp(k, f) == Order::Less) {
                        continue;
                    }
                    let (flags, inline_writer, value) = page::leaf_cell(&page_buf, i)?;
                    let cell = Cell {
                        flags,
                        inline_writer,
                        value,
                    };
                    if !f(k, cell)? {
                        return Ok(());
                    }
                }
                match page::right(&page_buf)? {
                    Some(next) => {
                        leaf = step_right(pool, &mut moves, leaf, Some(next))?;
                        continue;
                    }
                    None => return Ok(()),
                }
            }
            let r = pool.read(leaf)?;
            for i in 0..page::count(&r)? {
                let k = page::key(&r, i)?;
                if from.is_some_and(|f| cmp(k, f) == Order::Less) {
                    continue;
                }
                let (flags, inline_writer, value) = page::leaf_cell(&r, i)?;
                let cell = Cell {
                    flags,
                    inline_writer,
                    value,
                };
                if !f(k, cell)? {
                    return Ok(());
                }
            }
            match page::right(&r)? {
                Some(next) => leaf = step_right(pool, &mut moves, leaf, Some(next))?,
                None => return Ok(()),
            }
        }
    }

    /// Up to `most` keys and values from `from` on (from the least key with none), in order.
    pub fn scan(
        &self,
        pool: &Pool,
        d: &mut Descender,
        from: Option<&[u8]>,
        most: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        if most == 0 {
            return Ok(out);
        }
        self.scan_with(pool, d, from, |k, cell| {
            out.push((k.to_vec(), cell.value.to_vec()));
            Ok(out.len() < most)
        })?;
        Ok(out)
    }

    /// Drops removed rows' tombstone cells on recovery (no snapshot outlives the process, decision
    /// 8), and inline cells still naming an open writer (`TX | id`): the checkpoint's corrections
    /// and the replay put every change committed by then back as a plain cell, so one still
    /// naming its writer is a change no transaction committed. Live cells whose `versioned` bit
    /// is set remain universally visible when `t.heads` is empty (`head_state == 0`), so leaves
    /// holding neither stay clean and avoid dirtying multi-GB databases on reopen; leaves that do
    /// drop both and clear `versioned` flags under one write latch.
    pub fn clear_versions(&self, pool: &Pool, d: &mut Descender) -> Result<()> {
        let dead = |p: &[u8], i: usize| -> Result<bool> {
            let f = page::flags(p, i)?;
            Ok(f.removed
                || (f.inline_writer && page::leaf_cell(p, i)?.1.is_some_and(page::unstamped)))
        };
        let mut leaf = self.leftmost(pool, d)?;
        let mut moves = 0u64;
        loop {
            let (has_dead, right) = {
                let r = pool.read(leaf)?;
                let mut has_dead = false;
                for i in 0..page::count(&r)? {
                    if dead(&r, i)? {
                        has_dead = true;
                        break;
                    }
                }
                (has_dead, page::right(&r)?)
            };
            if has_dead {
                let mut w = pool.write(leaf)?;
                let mut has_inline = false;
                // Each turn removes a cell or moves past one.
                let mut i = 0usize;
                while i < page::count(&w)? {
                    if dead(&w, i)? {
                        page::remove(&mut w, i)?;
                        continue;
                    }
                    let f = page::flags(&w, i)?;
                    if f.inline_writer {
                        has_inline = true;
                    } else if f.versioned {
                        page::set_flags(&mut w, i, page::Flags::default())?;
                    }
                    i = i.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                }
                if has_inline {
                    page::compact_stripping_inline(&mut w, u64::MAX)?;
                }
            }
            match right {
                Some(next) => leaf = step_right(pool, &mut moves, leaf, Some(next))?,
                None => return Ok(()),
            }
        }
    }

    /// The leaf whose keys may include those on either side of `before`'s point, and its lower
    /// bound (None: the leftmost leaf), from the root through the descender's copies of the inner
    /// pages, moving right past splits as [`Tree::descend`] does. A child's lower bound is the key
    /// of the parent's cell that leads to it (the parent's own, for its first child), and a page
    /// moved right to has the bound of the page moved from as its own: pages split only to the
    /// right, so a page's lower bound never changes.
    pub fn leaf_for(
        &self,
        pool: &Pool,
        d: &mut Descender,
        before: Before<'_>,
    ) -> Result<(u64, Option<Vec<u8>>)> {
        let mut page = self.root();
        let mut low: Option<Vec<u8>> = None;
        for _ in 0..MAX_LEVELS {
            let mut moves = 0u64;
            let image = loop {
                let image = d.image(pool, page)?;
                let past = match page::high(image)? {
                    Some(high) => before(high)?,
                    None => false,
                };
                if !past {
                    break d.image(pool, page)?;
                }
                let high = page::high(image)?.map(<[u8]>::to_vec);
                let next = page::right(image)?;
                page = step_right(pool, &mut moves, page, next)?;
                low = high;
            };
            let level = page::level(image)?;
            if level == 0 {
                return Ok((page, low));
            }
            let child = match cells_before(image, before)?.checked_sub(1) {
                None => page::first(image)?,
                Some(i) => {
                    low = Some(page::key(image, i)?.to_vec());
                    page::child(image, i)?
                }
            };
            if level == 1 {
                return Ok((child, low));
            }
            page = child;
        }
        Err(too_tall())
    }

    /// `f` on the leaf from `start` (whose lower bound is `low`) that holds the keys on either
    /// side of `before`'s point: reads unversioned resident leaves optimistically under the
    /// seqlock and falls back to the leaf's shared latch otherwise, moving right past splits made
    /// since `start` was found.
    pub fn read_leaf<R>(
        &self,
        pool: &Pool,
        start: u64,
        low: Option<Vec<u8>>,
        before: Before<'_>,
        f: impl FnOnce(Leaf<'_>) -> Result<R>,
    ) -> Result<R> {
        let (mut leaf, mut low, mut moves) = (start, low, 0u64);
        let mut page_buf = [0u8; page::PAGE_SIZE];
        loop {
            if let Some(version) = pool.try_read_page_optimistic(leaf, &mut page_buf)? {
                if let Some(high) = page::high(&page_buf)? {
                    if before(high)? {
                        let next = page::right(&page_buf)?;
                        low = Some(high.to_vec());
                        leaf = step_right(pool, &mut moves, leaf, next)?;
                        continue;
                    }
                }
                if !leaf_has_versioned(&page_buf)? {
                    let split = cells_before(&page_buf, before)?;
                    return f(Leaf {
                        no: leaf,
                        version,
                        low: low.as_deref(),
                        split,
                        page: &page_buf,
                    });
                }
            }
            let r = pool.read(leaf)?;
            if let Some(high) = page::high(&r)? {
                if before(high)? {
                    let next = page::right(&r)?;
                    low = Some(high.to_vec());
                    leaf = step_right(pool, &mut moves, leaf, next)?;
                    continue;
                }
            }
            let split = cells_before(&r, before)?;
            return f(Leaf {
                no: leaf,
                version: r.version(),
                low: low.as_deref(),
                split,
                page: &r,
            });
        }
    }

    /// The leftmost leaf.
    fn leftmost(&self, pool: &Pool, d: &mut Descender) -> Result<u64> {
        let mut page = self.root();
        for _ in 0..MAX_LEVELS {
            let image = d.image(pool, page)?;
            if page::level(image)? == 0 {
                return Ok(page);
            }
            page = page::first(image)?;
        }
        Err(too_tall())
    }
}

#[cfg(test)]
impl Tree {
    /// Pauses the next split of the root once the root's latch is released: a receiver that hears
    /// when it has, and a sender that lets it go on.
    fn pause_next_root_split(
        &self,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release) = std::sync::mpsc::channel();
        *self.pause.lock() = Some(Pause { entered, release });
        (entered_rx, release_tx)
    }

    fn pause_after_root_split(&self) {
        let pause = self.pause.lock().take();
        if let Some(pause) = pause {
            pause.entered.send(()).ok();
            pause.release.recv().ok();
        }
    }
}

/// A key's cell as a tree hands it to a callback: its flags, optional inline MVCC writer, and its
/// value, in the latched page.
#[derive(Clone, Copy, Debug)]
pub struct Cell<'a> {
    pub flags: page::Flags,
    pub inline_writer: Option<u64>,
    pub value: &'a [u8],
}

/// What [`Tree::modify`] makes of a key's cell.
#[derive(Debug)]
pub enum Change<'a> {
    /// Leaves it as it is.
    Keep,
    /// Puts this value with these flags (the cell made if there was none).
    Put(Cow<'a, [u8]>, page::Flags),
    /// Puts this value with an 8-byte inline MVCC writer (`VERSIONED | INLINE_WRITER`).
    PutInline(Cow<'a, [u8]>, u64),
    /// Sets the cell's flags.
    Mark(page::Flags),
    /// Removes the cell.
    Remove,
}

/// Outcome of [`Tree::insert_sorted_fresh_leaf_batch`] for a strictly ascending slice of rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeafBatchOutcome {
    /// Inserted `count` consecutive rows starting at index `0` into `leaf` under a single latch
    /// and seqlock publish.
    Inserted { count: usize, leaf: u64 },
    /// `rows[0]` already exists on the leaf or was declined by `on_accept`; caller handles it via
    /// the single-row path.
    ExistingFirst,
    /// `rows[0]` does not fit in the leaf's contiguous free space without compaction or split;
    /// caller handles it via [`Tree::modify`].
    NeedsSplitFirst,
}

/// Whether a key comes before a point between keys that a cursor moves from (a seek's place, or
/// the place just short of or just past a key): true for every key up to the point, false from it
/// on, in the tree's order. The point is never a key, so no key is at it.
pub type Before<'a> = &'a mut dyn FnMut(&[u8]) -> Result<bool>;

/// How many of a page's cells hold keys before `before`'s point (its cells are in key order).
fn cells_before(p: &[u8], before: Before<'_>) -> Result<usize> {
    let (mut lo, mut hi) = (0usize, page::count(p)?);
    while lo < hi {
        let mid = lo
            .checked_add(hi.checked_sub(lo).ok_or(LimboError::IntegerOverflow)? / 2)
            .ok_or(LimboError::IntegerOverflow)?;
        if before(page::key(p, mid)?)? {
            lo = mid.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        } else {
            hi = mid;
        }
    }
    Ok(lo)
}

/// A leaf under its shared latch, as [`Tree::read_leaf`] hands it to a cursor.
pub struct Leaf<'a> {
    /// Its page.
    pub no: u64,
    /// Its frame's version: the leaf is as read while the frame's version stays this.
    pub version: u64,
    /// Its lower bound: the least key it may hold (None: the leftmost leaf).
    pub low: Option<&'a [u8]>,
    /// How many of its cells come before the point it was read for.
    pub split: usize,
    pub page: &'a [u8],
}

/// Fixed-capacity stack buffer capped at `N` `Copy` elements (zero heap allocation).
struct FixedStack<T, const N: usize> {
    items: [T; N],
    len: usize,
}

impl<T: Copy, const N: usize> FixedStack<T, N> {
    fn new(fill: T) -> Self {
        Self {
            items: [fill; N],
            len: 0,
        }
    }

    fn as_slice(&self) -> &[T] {
        self.items.get(..self.len).unwrap_or(&[])
    }

    fn clear(&mut self) {
        self.len = 0;
    }

    fn push(&mut self, cap: usize, item: T) -> Result<()> {
        if self.len >= cap {
            return Err(LimboError::Busy);
        }
        let slot = self.items.get_mut(self.len).ok_or(LimboError::Busy)?;
        *slot = item;
        self.len = self.len.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        Ok(())
    }

    fn pop(&mut self) -> Option<T> {
        let prev = self.len.checked_sub(1)?;
        let item = self.items.get(prev).copied()?;
        self.len = prev;
        Some(item)
    }
}

/// Per-slot state for one active point probe in `Probes`.
#[derive(Clone, Copy)]
struct ActiveProbe {
    key_idx: usize,
    moves: u64,
}

/// A batch of point probes as a [`CoroProbeBackend`] on a tree's pool. The pool keeps its frames
/// to itself, so a resident page is found again by its number, and the line a probe asks for
/// before it yields is the descender's copy of the inner page its next turn reads.
struct Probes<'b, 'k, F> {
    tree: &'b Tree,
    pool: &'b Pool,
    d: &'b mut Descender,
    keys: &'b [&'k [u8]],
    /// The scheduler's slots: the most probes in flight, and so the most reads outstanding, as a
    /// parked probe issues no other.
    slots: usize,
    /// Bitmask of free entries in `active` (`0..slots`).
    free_states: u64,
    /// Active probes indexed by state index (`0..slots`), holding each probe's key index and
    /// rightward inner-page move count ([`step_right`]).
    active: [ActiveProbe; MAX_SCHED_SLOTS],
    /// The reads handed to the ring during a sweep, done after it.
    reads: FixedStack<(u64, u32), MAX_SCHED_SLOTS>,
    /// The pages read in after the last sweep: resident to the next one's probes even if evicted
    /// since, so a probe parked on a read reads its page on its next turn.
    fetched: FixedStack<u64, MAX_SCHED_SLOTS>,
    on_cell: F,
}

impl<'b, 'k, F> Probes<'b, 'k, F> {
    fn new(
        tree: &'b Tree,
        pool: &'b Pool,
        d: &'b mut Descender,
        keys: &'b [&'k [u8]],
        slots: usize,
        on_cell: F,
    ) -> Result<Self> {
        let unused = u64::BITS
            .checked_sub(u32::try_from(slots).map_err(|_| LimboError::IntegerOverflow)?)
            .ok_or(LimboError::IntegerOverflow)?;
        Ok(Self {
            tree,
            pool,
            d,
            keys,
            slots,
            free_states: u64::MAX.checked_shr(unused).unwrap_or(0),
            active: [ActiveProbe {
                key_idx: 0,
                moves: 0,
            }; MAX_SCHED_SLOTS],
            reads: FixedStack::new((0, 0)),
            fetched: FixedStack::new(0),
            on_cell,
        })
    }

    fn alloc_state(&mut self, key_idx: usize) -> Result<usize> {
        if self.free_states == 0 {
            return Err(LimboError::Busy);
        }
        let bit_idx = self.free_states.trailing_zeros();
        let state = usize::try_from(bit_idx).map_err(|_| LimboError::IntegerOverflow)?;
        let entry = self
            .active
            .get_mut(state)
            .ok_or_else(|| past_batch(state))?;
        let bit = 1u64
            .checked_shl(bit_idx)
            .ok_or(LimboError::IntegerOverflow)?;
        self.free_states &= !bit;
        *entry = ActiveProbe { key_idx, moves: 0 };
        Ok(state)
    }

    fn release_state(&mut self, state: usize) -> Result<()> {
        let bit_idx = u32::try_from(state).map_err(|_| LimboError::IntegerOverflow)?;
        let bit = 1u64
            .checked_shl(bit_idx)
            .ok_or(LimboError::IntegerOverflow)?;
        self.free_states |= bit;
        Ok(())
    }
}

impl<F> CoroProbeBackend for Probes<'_, '_, F>
where
    F: FnMut(usize, Option<Cell<'_>>) -> Result<()>,
{
    type Request = usize;

    fn locate(&mut self, page_id: u64) -> Result<Frame> {
        let now = self.pool.version(page_id)?;
        if now == u64::MAX && !self.fetched.as_slice().contains(&page_id) {
            return Ok(Frame::Missing);
        }
        let line = self
            .d
            .copies
            .get(&page_id)
            .filter(|(v, _)| *v == now)
            .map_or(std::ptr::null(), |(_, image)| image.as_ptr());
        Ok(Frame::Resident { frame_idx: 0, line })
    }

    fn inspect(
        &mut self,
        state_idx: &usize,
        _frame_idx: u32,
        page_id: u64,
        level: u8,
    ) -> Result<Inspected> {
        let state_idx = *state_idx;
        let key_idx = self
            .active
            .get(state_idx)
            .ok_or_else(|| past_batch(state_idx))?
            .key_idx;
        let (tree, pool) = (self.tree, self.pool);
        let key = *self.keys.get(key_idx).ok_or_else(|| past_batch(key_idx))?;
        let cmp = tree.compare();
        let byte_order = tree.is_byte_order();
        if level > 0 {
            match inner_step(pool, self.d, page_id, key, cmp, byte_order)? {
                InnerStep::MoveRight(next) => {
                    let entry = self
                        .active
                        .get_mut(state_idx)
                        .ok_or_else(|| past_batch(state_idx))?;
                    let next = step_right(pool, &mut entry.moves, page_id, next)?;
                    return Ok(Inspected::Descend {
                        page_id: next,
                        level,
                    });
                }
                InnerStep::Child { child, level } => {
                    let below = level.checked_sub(1).ok_or(LimboError::IntegerOverflow)?;
                    return Ok(Inspected::Descend {
                        page_id: child,
                        level: below,
                    });
                }
                InnerStep::AtLeaf => {}
            }
        }
        let on_cell = &mut self.on_cell;
        let found = tree.read_leaf_with(pool, self.d, page_id, key, |cell| {
            let found = cell.is_some();
            on_cell(key_idx, cell)?;
            Ok(found)
        })?;
        Ok(Inspected::Done { found })
    }

    fn submit_read(&mut self, page_id: u64, ring_token: u32) -> Result<()> {
        self.reads.push(self.slots, (page_id, ring_token))
    }
}

fn past_batch(probe: usize) -> LimboError {
    LimboError::InternalError(format!(
        "versioned storage: probe {probe} past its batch's keys"
    ))
}

#[derive(Clone, Copy)]
struct HeldSlot {
    ticket: ProbeTicket,
    state: usize,
}

/// RAII guard for active tickets on a [`CoreCoroScheduler`]: `finish` cancels and drains any
/// remaining slots and propagates cleanup errors; `Drop` frees and drains any remaining slots on
/// unwind so a panic in a callback or comparator never wedges the scheduler.
struct SlotGuard<'a> {
    sched: &'a mut CoreCoroScheduler<usize>,
    tickets: [Option<HeldSlot>; MAX_SCHED_SLOTS],
    slots: usize,
}

impl<'a> SlotGuard<'a> {
    fn new(sched: &'a mut CoreCoroScheduler<usize>, slots: usize) -> Self {
        Self {
            sched,
            tickets: [None; MAX_SCHED_SLOTS],
            slots,
        }
    }

    fn all_free(&self) -> bool {
        self.tickets.iter().take(self.slots).all(Option::is_none)
    }

    fn submit(&mut self, state: usize, root: u64, root_level: u8) -> Result<()> {
        let ticket = self.sched.submit(state, root, root_level)?;
        let Some(held) = self
            .tickets
            .get_mut(..self.slots)
            .and_then(|active| active.get_mut(ticket.slot()))
        else {
            let _ = self.sched.cancel(ticket);
            return Err(past_batch(state));
        };
        *held = Some(HeldSlot { ticket, state });
        Ok(())
    }

    fn forget(&mut self, ticket: ProbeTicket) -> Option<usize> {
        self.tickets
            .get_mut(..self.slots)
            .and_then(|active| active.get_mut(ticket.slot()))
            .and_then(Option::take)
            .map(|held| held.state)
    }

    fn finish(mut self) -> Result<()> {
        free_slots(self.sched, &mut self.tickets, self.slots)
    }
}

impl Drop for SlotGuard<'_> {
    fn drop(&mut self) {
        let _ = free_slots(self.sched, &mut self.tickets, self.slots);
    }
}

/// Live per-sweep step budget and batch round ceiling derived from `pool.allocated()`.
///
/// A probe visits at most `MAX_LEVELS` levels downward and `allocated` pages rightward
/// ([`step_right`]); each visit takes at most 3 steps (locate, yield/park, inspect).
fn probe_bounds(allocated: u64, slots: usize, keys: usize) -> Result<(usize, usize)> {
    let allocated = usize::try_from(allocated).map_err(|_| LimboError::IntegerOverflow)?;
    let per_probe = MAX_LEVELS
        .checked_add(allocated)
        .and_then(|visits| visits.checked_mul(3))
        .ok_or(LimboError::IntegerOverflow)?;
    let budget = per_probe
        .checked_mul(slots)
        .ok_or(LimboError::IntegerOverflow)?;
    let rounds = per_probe
        .checked_mul(keys)
        .and_then(|steps| steps.checked_mul(2))
        .and_then(|rounds| rounds.checked_add(1))
        .ok_or(LimboError::IntegerOverflow)?;
    Ok((budget, rounds))
}

/// Runs `probes`' batch on `guard`'s scheduler to its end: probes submitted as slots free up
/// (refreshing the tree root on splits), swept, their answers taken, and the reads they handed
/// the ring done between sweeps.
fn drive<F>(
    guard: &mut SlotGuard<'_>,
    probes: &mut Probes<'_, '_, F>,
    interrupted: &dyn Fn() -> bool,
) -> Result<()>
where
    F: FnMut(usize, Option<Cell<'_>>) -> Result<()>,
{
    let keys = probes.keys.len();
    let mut root_info: Option<(u64, u8)> = None;
    let mut next = 0usize;
    let mut round = 0usize;
    loop {
        if interrupted() {
            return Err(LimboError::Interrupt);
        }
        let (budget, rounds) = probe_bounds(probes.pool.allocated(), probes.slots, keys)?;
        if round >= rounds {
            return Err(LimboError::InternalError(
                "versioned storage: a probe batch that doesn't end".into(),
            ));
        }
        while next < keys && guard.sched.vacant() > 0 {
            let live_root = probes.tree.root();
            let (root, root_level) = match root_info {
                Some((r, lvl)) if r == live_root => (r, lvl),
                _ => {
                    let lvl = page::level(probes.d.image(probes.pool, live_root)?)?;
                    root_info = Some((live_root, lvl));
                    (live_root, lvl)
                }
            };
            let state = probes.alloc_state(next)?;
            if let Err(err) = guard.submit(state, root, root_level) {
                let _ = probes.release_state(state);
                return Err(err);
            }
            next = next.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        }
        if let Err(failure) = guard.sched.run(probes, budget) {
            if let Some(state) = guard.forget(failure.ticket) {
                let _ = probes.release_state(state);
            }
            return Err(failure.error);
        }
        for held in guard.tickets.iter_mut().take(guard.slots) {
            if let Some(HeldSlot { ticket, state }) = *held {
                if guard.sched.take(ticket)?.is_some() {
                    *held = None;
                    probes.release_state(state)?;
                }
            }
        }
        probes.fetched.clear();
        while let Some((page, ring_token)) = probes.reads.pop() {
            match probes.pool.read(page) {
                Ok(_resident) => {
                    probes.fetched.push(probes.slots, page)?;
                    guard.sched.complete_io(ring_token)?;
                }
                Err(error) => match guard.sched.fail_io(ring_token, error)? {
                    FailedIo::Failed(failure) => {
                        if let Some(state) = guard.forget(failure.ticket) {
                            let _ = probes.release_state(state);
                        }
                        return Err(failure.error);
                    }
                    FailedIo::Drained => {}
                },
            }
        }
        if next == keys && guard.all_free() {
            return Ok(());
        }
        round = round.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
    }
}

/// Ends every probe `tickets` still holds, a parked one's slot drained at once: a batch does the
/// reads its probes hand the ring between its sweeps, so none is under way. Continues freeing
/// remaining slots on error and returns the first failure.
fn free_slots(
    sched: &mut CoreCoroScheduler<usize>,
    tickets: &mut [Option<HeldSlot>; MAX_SCHED_SLOTS],
    slots: usize,
) -> Result<()> {
    let mut first_err: Option<LimboError> = None;
    for held in tickets.iter_mut().take(slots) {
        if let Some(HeldSlot { ticket, .. }) = held.take() {
            let res = match sched.cancel(ticket) {
                Ok(Cancelled::Freed) => Ok(()),
                Ok(Cancelled::Draining { ring_token }) => sched.complete_io(ring_token).map(|_| ()),
                Err(err) => Err(err),
            };
            if let Err(err) = res {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
    }
    first_err.map_or(Ok(()), Err)
}

/// A split: the page that split, the page it split into, the key dividing them and their level.
struct Split {
    left: u64,
    right: u64,
    right_hint: Option<PoolFrameHint>,
    separator: Vec<u8>,
    level: u8,
    /// The page taken to become the new root when `left` was the root ([`Tree::reserve_root`]).
    root: Option<u64>,
}

/// Page allocation and reclamation seam for [`FreshTreeBuilder`], letting transactional layers
/// recycle aborted/unreachable pages without leaking pool page numbers.
pub trait FreshPageAllocator {
    fn alloc_page(&self, pool: &Pool) -> Result<u64>;
    fn reclaim_pages(&self, pages: &[u64]);
}

/// Memory budget metering seam for [`FreshTreeBuilder`], charging every `O(log N)` open level
/// page buffer, previous-key buffer, and allocated-page tracking capacity before allocation.
pub trait FreshMemoryMeter {
    fn take(&self, what: &'static str, bytes: u64) -> Result<()>;
    fn give(&self, bytes: u64);
}

/// Structural metadata produced by [`FreshTreeBuilder::finish`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FreshTreeBuilt {
    pub root_page: u64,
    pub height: u8,
    pub key_count: u64,
    pub allocated_pages: Vec<u64>,
    pub root_index: usize,
    /// Exact budget bytes still charged for `allocated_pages.capacity()` (transferred to the
    /// owning transaction when metered, `0` when unmetered).
    pub allocated_cap_charged: u64,
}

/// Structural verification summary returned by [`Tree::verify_structure`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TreeStructureStats {
    pub root_page: u64,
    pub height: u8,
    pub leaf_pages: u64,
    pub inner_pages: u64,
    pub key_count: u64,
}

struct OpenLevel {
    page_no: u64,
    buf: Box<[u8; page::PAGE_SIZE]>,
    count: usize,
}

const FRESH_LEVEL_WHAT: &str = "fresh tree builder level page";
const FRESH_KEY_WHAT: &str = "fresh tree builder previous key";
const FRESH_PAGES_WHAT: &str = "fresh tree builder page list";

/// Lifetime-free owned state for bottom-up B-link tree construction, shared by borrowed
/// [`FreshTreeBuilder`] and streaming cross-message sessions (`FreshCopySession`).
pub(super) struct FreshTreeState {
    cmp: SharedComparator,
    byte_order: bool,
    levels: smallvec::SmallVec<[OpenLevel; MAX_LEVELS]>,
    allocated_pages: Vec<u64>,
    allocated_cap_charged: u64,
    level_bufs_charged: u64,
    prev_key: Vec<u8>,
    prev_key_cap_charged: u64,
    has_prev_key: bool,
    key_count: u64,
    finished: bool,
}

/// Unified bottom-up B-link tree builder accepting strictly ascending `(key, value)` pairs for
/// both lexicographical byte-order trees and custom-comparator index trees (`L4`).
///
/// Keeps strictly one open page buffer per active tree level (`O(log N)` memory bounded by
/// [`MAX_LEVELS`]), derives leaf/inner fill directly from [`page::PAGE_SIZE`] and cell/header
/// geometry with zero picked constants, sets exact Lehman–Yao `high_key` and `right` links on
/// every closed page, and reclaims every allocated page plus refunds every budget byte on error
/// or drop before [`FreshTreeBuilder::finish`].
pub struct FreshTreeBuilder<'a> {
    pool: &'a Pool,
    allocator: Option<&'a dyn FreshPageAllocator>,
    meter: Option<&'a dyn FreshMemoryMeter>,
    state: FreshTreeState,
}

#[inline]
fn read_page_u16(p: &[u8], at: usize) -> Result<u16> {
    let end = at.checked_add(2).ok_or(LimboError::IntegerOverflow)?;
    let bytes: [u8; 2] = p
        .get(at..end)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| corrupt_page("header u16 past page"))?;
    Ok(u16::from_le_bytes(bytes))
}

#[inline]
fn read_page_u64(p: &[u8], at: usize) -> Result<u64> {
    let end = at.checked_add(8).ok_or(LimboError::IntegerOverflow)?;
    let bytes: [u8; 8] = p
        .get(at..end)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| corrupt_page("header u64 past page"))?;
    Ok(u64::from_le_bytes(bytes))
}

#[inline]
fn write_page_u64(p: &mut [u8], at: usize, val: u64) -> Result<()> {
    let end = at.checked_add(8).ok_or(LimboError::IntegerOverflow)?;
    let slot = p
        .get_mut(at..end)
        .ok_or_else(|| corrupt_page("header u64 past page"))?;
    slot.copy_from_slice(&val.to_le_bytes());
    Ok(())
}

/// Exact contiguous free bytes on a freshly packed page between its slot array and cell area.
#[inline]
fn packed_free_bytes(p: &[u8], count: usize) -> Result<usize> {
    let content = usize::from(read_page_u16(p, 4)?);
    let slot_end = count
        .checked_mul(PAGE_SLOT)
        .and_then(|n| n.checked_add(PAGE_HEADER))
        .ok_or(LimboError::IntegerOverflow)?;
    Ok(content.saturating_sub(slot_end))
}

fn alloc_boxed_page() -> Result<Box<[u8; page::PAGE_SIZE]>> {
    let mut v = Vec::new();
    v.try_reserve_exact(page::PAGE_SIZE)
        .map_err(|_| LimboError::OutOfMemory)?;
    v.resize(page::PAGE_SIZE, 0u8);
    let boxed = v.into_boxed_slice();
    Box::<[u8; page::PAGE_SIZE]>::try_from(boxed)
        .map_err(|_| LimboError::InternalError("fresh tree builder page allocation size".into()))
}

impl FreshTreeState {
    pub(super) fn new(
        pool: &Pool,
        cmp: SharedComparator,
        byte_order: bool,
        allocator: Option<&dyn FreshPageAllocator>,
        meter: Option<&dyn FreshMemoryMeter>,
    ) -> Result<Self> {
        let mut state = Self {
            cmp,
            byte_order,
            levels: smallvec::SmallVec::new(),
            allocated_pages: Vec::new(),
            allocated_cap_charged: 0,
            level_bufs_charged: 0,
            prev_key: Vec::new(),
            prev_key_cap_charged: 0,
            has_prev_key: false,
            key_count: 0,
            finished: false,
        };
        let init_res: Result<()> = (|| {
            let leaf_no = state.alloc_page(pool, allocator, meter)?;
            let mut buf = state.alloc_level_buf(meter)?;
            page::init(&mut *buf, Kind::Leaf, 0)?;
            state.levels.push(OpenLevel {
                page_no: leaf_no,
                buf,
                count: 0,
            });
            Ok(())
        })();
        if let Err(err) = init_res {
            state.cleanup(allocator, meter);
            return Err(err);
        }
        Ok(state)
    }

    #[inline]
    pub(super) fn key_count(&self) -> u64 {
        self.key_count
    }

    #[inline]
    pub(super) fn allocated_page_count(&self) -> usize {
        self.allocated_pages.len()
    }

    #[inline]
    fn cmp_keys(&self, a: &[u8], b: &[u8]) -> Order {
        if self.byte_order {
            a.cmp(b)
        } else {
            (self.cmp)(a, b)
        }
    }

    fn take_budget(
        meter: Option<&dyn FreshMemoryMeter>,
        what: &'static str,
        bytes: u64,
    ) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        if let Some(meter) = meter {
            meter.take(what, bytes)?;
        }
        Ok(())
    }

    fn give_budget(meter: Option<&dyn FreshMemoryMeter>, bytes: u64) {
        if bytes > 0 {
            if let Some(meter) = meter {
                meter.give(bytes);
            }
        }
    }

    fn alloc_level_buf(
        &mut self,
        meter: Option<&dyn FreshMemoryMeter>,
    ) -> Result<Box<[u8; page::PAGE_SIZE]>> {
        let bytes = u64::try_from(page::PAGE_SIZE).map_err(|_| LimboError::IntegerOverflow)?;
        Self::take_budget(meter, FRESH_LEVEL_WHAT, bytes)?;
        match alloc_boxed_page() {
            Ok(buf) => {
                self.level_bufs_charged = self
                    .level_bufs_charged
                    .checked_add(bytes)
                    .ok_or(LimboError::IntegerOverflow)?;
                Ok(buf)
            }
            Err(err) => {
                Self::give_budget(meter, bytes);
                Err(err)
            }
        }
    }

    fn ensure_alloc_pages_cap(&mut self, meter: Option<&dyn FreshMemoryMeter>) -> Result<()> {
        if self.allocated_pages.len() < self.allocated_pages.capacity() {
            return Ok(());
        }
        let next_cap = if self.allocated_pages.capacity() == 0 {
            4usize
        } else {
            self.allocated_pages
                .capacity()
                .checked_mul(2)
                .ok_or(LimboError::IntegerOverflow)?
        };
        let want_bytes = u64::try_from(
            next_cap
                .checked_mul(std::mem::size_of::<u64>())
                .ok_or(LimboError::IntegerOverflow)?,
        )
        .map_err(|_| LimboError::IntegerOverflow)?;
        let delta = want_bytes.saturating_sub(self.allocated_cap_charged);
        Self::take_budget(meter, FRESH_PAGES_WHAT, delta)?;
        let extra = next_cap.saturating_sub(self.allocated_pages.len());
        if self.allocated_pages.try_reserve(extra).is_err() {
            Self::give_budget(meter, delta);
            return Err(LimboError::OutOfMemory);
        }
        let actual_bytes = u64::try_from(
            self.allocated_pages
                .capacity()
                .checked_mul(std::mem::size_of::<u64>())
                .ok_or(LimboError::IntegerOverflow)?,
        )
        .map_err(|_| LimboError::IntegerOverflow)?;
        let new_charged = self.allocated_cap_charged.saturating_add(delta);
        if actual_bytes > new_charged {
            let extra_bytes = actual_bytes.saturating_sub(new_charged);
            if let Err(err) = Self::take_budget(meter, FRESH_PAGES_WHAT, extra_bytes) {
                self.allocated_cap_charged = new_charged;
                return Err(err);
            }
            self.allocated_cap_charged = actual_bytes;
        } else {
            let surplus = new_charged.saturating_sub(actual_bytes);
            Self::give_budget(meter, surplus);
            self.allocated_cap_charged = actual_bytes;
        }
        Ok(())
    }

    fn ensure_prev_key_cap(
        &mut self,
        meter: Option<&dyn FreshMemoryMeter>,
        needed: usize,
    ) -> Result<()> {
        if needed <= self.prev_key.capacity() {
            return Ok(());
        }
        let want_bytes = u64::try_from(needed).map_err(|_| LimboError::IntegerOverflow)?;
        let delta = want_bytes.saturating_sub(self.prev_key_cap_charged);
        Self::take_budget(meter, FRESH_KEY_WHAT, delta)?;
        let extra = needed.saturating_sub(self.prev_key.len());
        if self.prev_key.try_reserve(extra).is_err() {
            Self::give_budget(meter, delta);
            return Err(LimboError::OutOfMemory);
        }
        let actual_bytes =
            u64::try_from(self.prev_key.capacity()).map_err(|_| LimboError::IntegerOverflow)?;
        let new_charged = self.prev_key_cap_charged.saturating_add(delta);
        if actual_bytes > new_charged {
            let extra_bytes = actual_bytes.saturating_sub(new_charged);
            if let Err(err) = Self::take_budget(meter, FRESH_KEY_WHAT, extra_bytes) {
                self.prev_key_cap_charged = new_charged;
                return Err(err);
            }
            self.prev_key_cap_charged = actual_bytes;
        } else {
            let surplus = new_charged.saturating_sub(actual_bytes);
            Self::give_budget(meter, surplus);
            self.prev_key_cap_charged = actual_bytes;
        }
        Ok(())
    }

    fn record_prev_key(&mut self, key: &[u8]) {
        self.prev_key.clear();
        self.prev_key.extend_from_slice(key);
        self.has_prev_key = true;
    }

    fn alloc_page(
        &mut self,
        pool: &Pool,
        allocator: Option<&dyn FreshPageAllocator>,
        meter: Option<&dyn FreshMemoryMeter>,
    ) -> Result<u64> {
        self.ensure_alloc_pages_cap(meter)?;
        let page_no = match allocator {
            Some(alloc) => alloc.alloc_page(pool)?,
            None => pool.allocate()?,
        };
        self.allocated_pages.push(page_no);
        Ok(page_no)
    }

    fn flush_page(pool: &Pool, page_no: u64, buf: &[u8; page::PAGE_SIZE]) -> Result<()> {
        let mut w = pool.write(page_no)?;
        w.copy_from_slice(buf);
        Ok(())
    }

    pub(super) fn push(
        &mut self,
        pool: &Pool,
        allocator: Option<&dyn FreshPageAllocator>,
        meter: Option<&dyn FreshMemoryMeter>,
        key: &[u8],
        value: &[u8],
    ) -> Result<()> {
        if self.finished {
            return Err(LimboError::InvalidArgument(
                "fresh tree builder already finished".into(),
            ));
        }
        Tree::check_row(key, value)?;
        if self.has_prev_key {
            match self.cmp_keys(&self.prev_key, key) {
                Order::Less => {}
                Order::Equal => {
                    return Err(LimboError::Constraint(
                        "UNIQUE constraint failed: duplicate key in fresh tree build".into(),
                    ));
                }
                Order::Greater => {
                    return Err(LimboError::InvalidArgument(
                        "fresh tree build requires strictly ascending keys".into(),
                    ));
                }
            }
        }
        // Reserve `prev_key` growth before mutating leaf state so a budget refusal leaves all
        // builder state untouched; copy `key` into `prev_key` only after insertion succeeds.
        self.ensure_prev_key_cap(meter, key.len())?;

        let inserted = {
            let leaf = self.levels.first_mut().ok_or_else(|| {
                LimboError::InternalError("fresh tree builder missing leaf".into())
            })?;
            if page::insert(&mut *leaf.buf, leaf.count, key, Tail::Value(value))? {
                leaf.count = leaf
                    .count
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                true
            } else {
                false
            }
        };
        if inserted {
            self.record_prev_key(key);
            self.key_count = self
                .key_count
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
            return Ok(());
        }

        // Current leaf is full: allocate its right sibling, close it with exact Lehman–Yao
        // `high_key` and `right` link, flush to `pool`, and propagate the separator upward.
        let next_leaf_no = self.alloc_page(pool, allocator, meter)?;
        let bound_need = key
            .len()
            .checked_add(2)
            .ok_or(LimboError::IntegerOverflow)?;
        let (old_leaf_no, sep): (u64, smallvec::SmallVec<[u8; page::MAX_CELL]>) = {
            let leaf = self.levels.first_mut().ok_or_else(|| {
                LimboError::InternalError("fresh tree builder missing leaf".into())
            })?;
            let old_no = leaf.page_no;
            let free = packed_free_bytes(&*leaf.buf, leaf.count)?;
            if free >= bound_need {
                page::set_high(&mut *leaf.buf, Some(key))?;
                page::set_right(&mut *leaf.buf, Some(next_leaf_no))?;
                let mut w = pool.write(old_no)?;
                w.copy_from_slice(&*leaf.buf);
                drop(w);
                page::init(&mut *leaf.buf, Kind::Leaf, 0)?;
                if !page::insert(&mut *leaf.buf, 0, key, Tail::Value(value))? {
                    return Err(corrupt_page("fresh leaf without room for first cell"));
                }
                leaf.page_no = next_leaf_no;
                leaf.count = 1;
                (old_no, smallvec::SmallVec::from_slice(key))
            } else {
                // `MAX_CELL <= (PAGE_SIZE - HEADER) / 4 - SLOT`, so a full leaf holds >= 3 cells
                // and ejecting its last cell frees `2 + |k| + 2 + |v| + SLOT >= (2 + |k|) + 4`,
                // mathematically guaranteeing room for `high_key = last_key` after compaction.
                let last_idx = leaf
                    .count
                    .checked_sub(1)
                    .filter(|&i| i >= 1)
                    .ok_or_else(|| corrupt_page("fresh leaf ejection with fewer than two cells"))?;
                let last_key: smallvec::SmallVec<[u8; page::MAX_CELL]> =
                    smallvec::SmallVec::from_slice(page::key(&*leaf.buf, last_idx)?);
                let last_val: smallvec::SmallVec<[u8; page::MAX_CELL]> =
                    smallvec::SmallVec::from_slice(page::value(&*leaf.buf, last_idx)?);
                page::remove(&mut *leaf.buf, last_idx)?;
                page::set_high(&mut *leaf.buf, Some(&last_key))?;
                page::set_right(&mut *leaf.buf, Some(next_leaf_no))?;
                let mut w = pool.write(old_no)?;
                w.copy_from_slice(&*leaf.buf);
                drop(w);
                page::init(&mut *leaf.buf, Kind::Leaf, 0)?;
                if !page::insert(&mut *leaf.buf, 0, &last_key, Tail::Value(&last_val))? {
                    return Err(corrupt_page("fresh leaf without room for ejected cell"));
                }
                if !page::insert(&mut *leaf.buf, 1, key, Tail::Value(value))? {
                    return Err(corrupt_page("fresh leaf without room for second cell"));
                }
                leaf.page_no = next_leaf_no;
                leaf.count = 2;
                (old_no, last_key)
            }
        };

        self.push_inner_iterative(pool, allocator, meter, old_leaf_no, &sep, next_leaf_no)?;
        self.record_prev_key(key);
        self.key_count = self
            .key_count
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        Ok(())
    }

    /// Iteratively inserts `(sep, right_child)` into open inner pages starting at `start_level`
    /// (`CLAUDE.md §11`: flat loop bounded by [`MAX_LEVELS`], zero runtime recursion).
    fn push_inner_iterative(
        &mut self,
        pool: &Pool,
        allocator: Option<&dyn FreshPageAllocator>,
        meter: Option<&dyn FreshMemoryMeter>,
        left_child: u64,
        sep: &[u8],
        right_child: u64,
    ) -> Result<()> {
        let mut cur_left = left_child;
        let mut cur_right = right_child;
        let mut cur_sep: smallvec::SmallVec<[u8; page::MAX_CELL]> =
            smallvec::SmallVec::from_slice(sep);

        for lvl in 1..MAX_LEVELS {
            let lvl_u8 = u8::try_from(lvl).map_err(|_| too_tall())?;
            if lvl == self.levels.len() {
                let inner_no = self.alloc_page(pool, allocator, meter)?;
                let mut buf = self.alloc_level_buf(meter)?;
                page::init(&mut *buf, Kind::Inner, cur_left)?;
                page::set_level(&mut *buf, lvl_u8)?;
                if !page::insert(&mut *buf, 0, &cur_sep, Tail::Child(cur_right))? {
                    return Err(corrupt_page("fresh inner root without room for first cell"));
                }
                self.levels.push(OpenLevel {
                    page_no: inner_no,
                    buf,
                    count: 1,
                });
                return Ok(());
            }

            let fitted = {
                let inner = self
                    .levels
                    .get_mut(lvl)
                    .ok_or_else(|| LimboError::InternalError("fresh inner level missing".into()))?;
                if page::insert(
                    &mut *inner.buf,
                    inner.count,
                    &cur_sep,
                    Tail::Child(cur_right),
                )? {
                    inner.count = inner
                        .count
                        .checked_add(1)
                        .ok_or(LimboError::IntegerOverflow)?;
                    true
                } else {
                    false
                }
            };
            if fitted {
                return Ok(());
            }

            // Full inner page (`count >= 3`): eject its last cell `(last_key, last_child)` so
            // `last_key` becomes both `I.high_key` (guaranteed `>= 10` bytes spare) and the
            // separator propagated to `lvl + 1`, while `I_next` starts with `first = last_child`
            // and cell `0 = (cur_sep, cur_right)` (`count == 1`, zero empty inner pages).
            let next_inner_no = self.alloc_page(pool, allocator, meter)?;
            let (old_inner_no, promoted_sep) = {
                let inner = self
                    .levels
                    .get_mut(lvl)
                    .ok_or_else(|| LimboError::InternalError("fresh inner level missing".into()))?;
                let old_no = inner.page_no;
                let last_idx = inner
                    .count
                    .checked_sub(1)
                    .filter(|&i| i >= 1)
                    .ok_or_else(|| corrupt_page("fresh inner split with fewer than two cells"))?;
                let last_key: smallvec::SmallVec<[u8; page::MAX_CELL]> =
                    smallvec::SmallVec::from_slice(page::key(&*inner.buf, last_idx)?);
                let last_child = page::child(&*inner.buf, last_idx)?;
                page::remove(&mut *inner.buf, last_idx)?;
                page::set_high(&mut *inner.buf, Some(&last_key))?;
                page::set_right(&mut *inner.buf, Some(next_inner_no))?;
                let mut w = pool.write(old_no)?;
                w.copy_from_slice(&*inner.buf);
                drop(w);
                page::init(&mut *inner.buf, Kind::Inner, last_child)?;
                page::set_level(&mut *inner.buf, lvl_u8)?;
                if !page::insert(&mut *inner.buf, 0, &cur_sep, Tail::Child(cur_right))? {
                    return Err(corrupt_page(
                        "fresh inner sibling without room for first cell",
                    ));
                }
                inner.page_no = next_inner_no;
                inner.count = 1;
                (old_no, last_key)
            };
            cur_left = old_inner_no;
            cur_right = next_inner_no;
            cur_sep = promoted_sep;
        }
        Err(too_tall())
    }

    pub(super) fn finish(
        &mut self,
        pool: &Pool,
        meter: Option<&dyn FreshMemoryMeter>,
    ) -> Result<FreshTreeBuilt> {
        if self.finished {
            return Err(LimboError::InvalidArgument(
                "fresh tree builder already finished".into(),
            ));
        }
        for lvl in &self.levels {
            Self::flush_page(pool, lvl.page_no, &lvl.buf)?;
        }
        let root_page = self
            .levels
            .last()
            .ok_or_else(|| LimboError::InternalError("fresh tree builder has no root".into()))?
            .page_no;
        let height = u8::try_from(self.levels.len()).map_err(|_| too_tall())?;
        let root_index = self
            .allocated_pages
            .iter()
            .position(|&p| p == root_page)
            .ok_or_else(|| {
                LimboError::InternalError("fresh tree root missing from allocated pages".into())
            })?;
        self.levels.clear();
        let level_bytes = std::mem::take(&mut self.level_bufs_charged);
        Self::give_budget(meter, level_bytes);
        self.prev_key = Vec::new();
        let key_bytes = std::mem::take(&mut self.prev_key_cap_charged);
        Self::give_budget(meter, key_bytes);

        self.finished = true;
        let allocated_pages = std::mem::take(&mut self.allocated_pages);
        let allocated_cap_charged = std::mem::take(&mut self.allocated_cap_charged);
        Ok(FreshTreeBuilt {
            root_page,
            height,
            key_count: self.key_count,
            allocated_pages,
            root_index,
            allocated_cap_charged,
        })
    }

    pub(super) fn cleanup(
        &mut self,
        allocator: Option<&dyn FreshPageAllocator>,
        meter: Option<&dyn FreshMemoryMeter>,
    ) {
        self.levels.clear();
        let level_bytes = std::mem::take(&mut self.level_bufs_charged);
        Self::give_budget(meter, level_bytes);

        self.prev_key = Vec::new();
        let key_bytes = std::mem::take(&mut self.prev_key_cap_charged);
        Self::give_budget(meter, key_bytes);

        if !self.finished && !self.allocated_pages.is_empty() {
            if let Some(allocator) = allocator {
                allocator.reclaim_pages(&self.allocated_pages);
            }
        }
        self.allocated_pages = Vec::new();
        let alloc_bytes = std::mem::take(&mut self.allocated_cap_charged);
        Self::give_budget(meter, alloc_bytes);
        self.finished = true;
    }
}

impl<'a> FreshTreeBuilder<'a> {
    /// Starts a standalone bottom-up build allocating directly from `pool`.
    pub fn new(pool: &'a Pool, cmp: Comparator, byte_order: bool) -> Result<Self> {
        Self::with_hooks(pool, std::sync::Arc::from(cmp), byte_order, None, None)
    }

    /// Starts a bottom-up build using `pool`, shared comparator, optional page recycler, and
    /// optional memory meter.
    pub(super) fn with_hooks(
        pool: &'a Pool,
        cmp: SharedComparator,
        byte_order: bool,
        allocator: Option<&'a dyn FreshPageAllocator>,
        meter: Option<&'a dyn FreshMemoryMeter>,
    ) -> Result<Self> {
        let state = FreshTreeState::new(pool, cmp, byte_order, allocator, meter)?;
        Ok(Self {
            pool,
            allocator,
            meter,
            state,
        })
    }

    #[inline]
    pub fn key_count(&self) -> u64 {
        self.state.key_count()
    }

    #[inline]
    pub fn allocated_page_count(&self) -> usize {
        self.state.allocated_page_count()
    }

    /// Appends one `(key, value)` pair to the tree in strictly ascending order.
    pub fn push(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.state
            .push(self.pool, self.allocator, self.meter, key, value)
    }

    /// Flushes all open rightmost level pages (`0..height`) to the buffer pool and returns the
    /// finalized tree root, height, key count, and allocated page list.
    pub fn finish(mut self) -> Result<FreshTreeBuilt> {
        self.state.finish(self.pool, self.meter)
    }
}

impl Drop for FreshTreeBuilder<'_> {
    fn drop(&mut self) {
        self.state.cleanup(self.allocator, self.meter);
    }
}

/// Relocates internal page links of a freshly built page to 1-based relative page indices
/// (`rel_idx + 1`, with `0` meaning `None`) and strips its zero free-space middle gap into
/// `(head_len, tail_start)` + compact `out_data` for redo logging.
pub(super) fn encode_fresh_page_compact(
    page_bytes: &[u8],
    page_to_rel: &[(u64, u64)],
    out_data: &mut Vec<u8>,
) -> Result<(u16, u16)> {
    if page_bytes.len() != page::PAGE_SIZE {
        return Err(corrupt_page("fresh page image wrong length"));
    }
    let mut copy = [0u8; page::PAGE_SIZE];
    copy.copy_from_slice(page_bytes);

    let map_ptr = |pool_page: u64| -> Result<u64> {
        let idx = page_to_rel
            .binary_search_by_key(&pool_page, |&(p, _)| p)
            .map_err(|_| corrupt_page("fresh page link outside built page set"))?;
        let rel = page_to_rel
            .get(idx)
            .map(|&(_, r)| r)
            .ok_or_else(|| corrupt_page("fresh page link outside built page set"))?;
        rel.checked_add(1).ok_or(LimboError::IntegerOverflow)
    };

    if let Some(right) = page::right(&copy)? {
        write_page_u64(&mut copy, 8, map_ptr(right)?)?;
    }
    let count = page::count(&copy)?;
    if page::kind(&copy)? == Kind::Inner {
        let first = page::first(&copy)?;
        write_page_u64(&mut copy, 16, map_ptr(first)?)?;
        for i in 0..count {
            let slot_off = i
                .checked_mul(PAGE_SLOT)
                .and_then(|n| n.checked_add(PAGE_HEADER))
                .ok_or(LimboError::IntegerOverflow)?;
            let cell_at = usize::from(read_page_u16(&copy, slot_off)?);
            let klen = usize::from(read_page_u16(&copy, cell_at)? & KEY_LEN_MASK);
            let child_off = cell_at
                .checked_add(2)
                .and_then(|n| n.checked_add(klen))
                .ok_or(LimboError::IntegerOverflow)?;
            let child = read_page_u64(&copy, child_off)?;
            write_page_u64(&mut copy, child_off, map_ptr(child)?)?;
        }
    }

    let head_len = count
        .checked_mul(PAGE_SLOT)
        .and_then(|n| n.checked_add(PAGE_HEADER))
        .ok_or(LimboError::IntegerOverflow)?;
    let tail_start = usize::from(read_page_u16(&copy, 4)?);
    let can_strip = head_len <= tail_start
        && tail_start <= page::PAGE_SIZE
        && copy
            .get(head_len..tail_start)
            .is_some_and(|gap| gap.iter().all(|&b| b == 0));

    out_data.clear();
    if can_strip {
        let head_slice = copy
            .get(..head_len)
            .ok_or_else(|| corrupt_page("fresh page head past page"))?;
        let tail_slice = copy
            .get(tail_start..)
            .ok_or_else(|| corrupt_page("fresh page tail past page"))?;
        let total = head_slice
            .len()
            .checked_add(tail_slice.len())
            .ok_or(LimboError::IntegerOverflow)?;
        if out_data.capacity() < total {
            out_data
                .try_reserve(total.saturating_sub(out_data.len()))
                .map_err(|_| LimboError::OutOfMemory)?;
        }
        out_data.extend_from_slice(head_slice);
        out_data.extend_from_slice(tail_slice);
        Ok((
            u16::try_from(head_len).map_err(|_| LimboError::IntegerOverflow)?,
            u16::try_from(tail_start).map_err(|_| LimboError::IntegerOverflow)?,
        ))
    } else {
        if out_data.capacity() < page::PAGE_SIZE {
            out_data
                .try_reserve(page::PAGE_SIZE.saturating_sub(out_data.len()))
                .map_err(|_| LimboError::OutOfMemory)?;
        }
        out_data.extend_from_slice(&copy);
        let full = u16::try_from(page::PAGE_SIZE).map_err(|_| LimboError::IntegerOverflow)?;
        Ok((full, full))
    }
}

/// Reconstructs a compact fresh page image into `dst` (`PAGE_SIZE` bytes), structurally validates
/// its header/cells fail-closed, and relocates all 1-based relative page links into `rel_to_pool`.
pub(super) fn decode_and_relocate_fresh_page(
    head_len: u16,
    tail_start: u16,
    data: &[u8],
    rel_to_pool: &[u64],
    dst: &mut [u8],
) -> Result<()> {
    if dst.len() != page::PAGE_SIZE {
        return Err(corrupt_page("fresh page destination wrong length"));
    }
    let head_len = usize::from(head_len);
    let tail_start = usize::from(tail_start);
    if head_len > tail_start || tail_start > page::PAGE_SIZE {
        return Err(corrupt_page("fresh page compact bounds invalid"));
    }
    let tail_len = page::PAGE_SIZE
        .checked_sub(tail_start)
        .ok_or(LimboError::IntegerOverflow)?;
    let expected_len = head_len
        .checked_add(tail_len)
        .ok_or(LimboError::IntegerOverflow)?;
    if data.len() != expected_len {
        return Err(corrupt_page("fresh page compact data length mismatch"));
    }

    dst.fill(0);
    let head_src = data
        .get(..head_len)
        .ok_or_else(|| corrupt_page("fresh page head truncated"))?;
    let tail_src = data
        .get(head_len..)
        .ok_or_else(|| corrupt_page("fresh page tail truncated"))?;
    dst.get_mut(..head_len)
        .ok_or_else(|| corrupt_page("fresh page head out of bounds"))?
        .copy_from_slice(head_src);
    dst.get_mut(tail_start..)
        .ok_or_else(|| corrupt_page("fresh page tail out of bounds"))?
        .copy_from_slice(tail_src);

    let resolve_rel = |rel_1based: u64| -> Result<u64> {
        let idx_u64 = rel_1based
            .checked_sub(1)
            .ok_or_else(|| corrupt_page("fresh page link is zero"))?;
        let idx =
            usize::try_from(idx_u64).map_err(|_| corrupt_page("fresh page link index overflow"))?;
        rel_to_pool
            .get(idx)
            .copied()
            .ok_or_else(|| corrupt_page("fresh page link past page_count"))
    };

    let kind = page::kind(dst)?;
    let level = page::level(dst)?;
    match kind {
        Kind::Leaf if level == 0 => {}
        Kind::Inner if level > 0 && usize::from(level) < MAX_LEVELS => {}
        _ => return Err(corrupt_page("fresh page kind/level mismatch")),
    }
    let _ = page::high(dst)?;
    let count = page::count(dst)?;

    if let Some(rel_right) = page::right(dst)? {
        write_page_u64(dst, 8, resolve_rel(rel_right)?)?;
    }
    match kind {
        Kind::Leaf => {
            for i in 0..count {
                let _ = page::key(dst, i)?;
                let _ = page::value(dst, i)?;
            }
        }
        Kind::Inner => {
            let rel_first = page::first(dst)?;
            write_page_u64(dst, 16, resolve_rel(rel_first)?)?;
            for i in 0..count {
                let slot_off = i
                    .checked_mul(PAGE_SLOT)
                    .and_then(|n| n.checked_add(PAGE_HEADER))
                    .ok_or(LimboError::IntegerOverflow)?;
                let cell_at = usize::from(read_page_u16(dst, slot_off)?);
                let klen = usize::from(read_page_u16(dst, cell_at)? & KEY_LEN_MASK);
                let child_off = cell_at
                    .checked_add(2)
                    .and_then(|n| n.checked_add(klen))
                    .ok_or(LimboError::IntegerOverflow)?;
                let rel_child = read_page_u64(dst, child_off)?;
                write_page_u64(dst, child_off, resolve_rel(rel_child)?)?;
            }
        }
    }
    Ok(())
}

impl Tree {
    /// Iteratively verifies all B-link structural invariants (`CLAUDE.md §11`: level-by-level
    /// breadth-first walk, zero recursion): level numbers, page kinds, non-empty inner pages,
    /// strictly ascending keys under [`Tree::compare`], exact parent-to-child fence bounds, and
    /// exact left-to-right `high_key` / `right` sibling chains across every level.
    pub fn verify_structure(&self, pool: &Pool) -> Result<TreeStructureStats> {
        let cmp = self.compare();
        let root_page = self.root();
        let root_r = pool.read(root_page)?;
        let root_level = page::level(&root_r)?;
        if usize::from(root_level) >= MAX_LEVELS {
            return Err(too_tall());
        }
        let expected_root_kind = if root_level == 0 {
            Kind::Leaf
        } else {
            Kind::Inner
        };
        if page::kind(&root_r)? != expected_root_kind {
            return Err(corrupt_page("root kind does not match level"));
        }
        if page::right(&root_r)?.is_some() || page::high(&root_r)?.is_some() {
            return Err(corrupt_page("root must have no right sibling or high key"));
        }
        drop(root_r);

        type LevelNode = (u64, Option<Vec<u8>>, Option<Vec<u8>>);
        let height = root_level.checked_add(1).ok_or_else(too_tall)?;
        let mut cur_level: Vec<LevelNode> = vec![(root_page, None, None)];
        let mut leaf_pages = 0u64;
        let mut inner_pages = 0u64;
        let mut key_count = 0u64;
        let mut global_prev_leaf_key: Option<Vec<u8>> = None;

        for step in 0..usize::from(height) {
            let expected_lvl = root_level
                .checked_sub(u8::try_from(step).map_err(|_| too_tall())?)
                .ok_or_else(too_tall)?;
            let expected_kind = if expected_lvl == 0 {
                Kind::Leaf
            } else {
                Kind::Inner
            };
            let mut next_level: Vec<LevelNode> = Vec::new();
            let mut seen_pages: rustc_hash::FxHashSet<u64> = rustc_hash::FxHashSet::default();

            for (idx, (page_no, low_fence, high_fence)) in cur_level.iter().enumerate() {
                if !seen_pages.insert(*page_no) {
                    return Err(corrupt_page("cycle or duplicate page in B-link level"));
                }
                let r = pool.read(*page_no)?;
                if page::kind(&r)? != expected_kind || page::level(&r)? != expected_lvl {
                    return Err(corrupt_page("page kind/level mismatch during verification"));
                }
                let expected_right = cur_level.get(idx.saturating_add(1)).map(|(p, _, _)| *p);
                if page::right(&r)? != expected_right {
                    return Err(corrupt_page(
                        "page right sibling disagrees with parent order",
                    ));
                }
                let actual_high = page::high(&r)?;
                if actual_high != high_fence.as_deref() {
                    return Err(corrupt_page(
                        "page high_key disagrees with parent separator",
                    ));
                }
                let count = page::count(&r)?;
                let mut prev_in_page: Option<Vec<u8>> = None;
                for i in 0..count {
                    let k = page::key(&r, i)?;
                    if let Some(prev) = prev_in_page.as_deref() {
                        if cmp(prev, k) != Order::Less {
                            return Err(corrupt_page("non-ascending keys inside page"));
                        }
                    }
                    if let Some(low) = low_fence.as_deref() {
                        if cmp(k, low) == Order::Less {
                            return Err(corrupt_page("key below page low fence"));
                        }
                    }
                    if let Some(high) = actual_high {
                        if cmp(k, high) != Order::Less {
                            return Err(corrupt_page("key at or above page high_key"));
                        }
                    }
                    prev_in_page = Some(k.to_vec());
                }

                if expected_lvl == 0 {
                    leaf_pages = leaf_pages
                        .checked_add(1)
                        .ok_or(LimboError::IntegerOverflow)?;
                    for i in 0..count {
                        let k = page::key(&r, i)?;
                        if let Some(prev) = global_prev_leaf_key.as_deref() {
                            if cmp(prev, k) != Order::Less {
                                return Err(corrupt_page("leaf keys not globally ascending"));
                            }
                        }
                        global_prev_leaf_key = Some(k.to_vec());
                        key_count = key_count
                            .checked_add(1)
                            .ok_or(LimboError::IntegerOverflow)?;
                    }
                } else {
                    if count == 0 {
                        return Err(corrupt_page("inner page has zero separator cells"));
                    }
                    inner_pages = inner_pages
                        .checked_add(1)
                        .ok_or(LimboError::IntegerOverflow)?;
                    let first_child = page::first(&r)?;
                    let first_high = page::key(&r, 0)?.to_vec();
                    next_level.push((first_child, low_fence.clone(), Some(first_high)));
                    for i in 0..count {
                        let child_no = page::child(&r, i)?;
                        let child_low = Some(page::key(&r, i)?.to_vec());
                        let child_high = if i.saturating_add(1) < count {
                            Some(page::key(&r, i.saturating_add(1))?.to_vec())
                        } else {
                            high_fence.clone()
                        };
                        next_level.push((child_no, child_low, child_high));
                    }
                }
            }
            cur_level = next_level;
        }

        Ok(TreeStructureStats {
            root_page,
            height,
            leaf_pages,
            inner_pages,
            key_count,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::Arc;
    use std::collections::BTreeMap;

    fn bytes() -> Comparator {
        Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
    }

    fn key(n: u64) -> Vec<u8> {
        n.to_be_bytes().to_vec()
    }

    /// The ascending keys of each shape a rowid table holds: dense, sparse, skewed, a lone key,
    /// none, the extremes of `i64` (as `rowid_key` orders them), and duplicates-free gaps.
    fn search_shapes() -> Vec<(&'static str, Vec<u64>)> {
        let rowid = |r: i64| u64::from_be_bytes(super::super::cursor::rowid_key(r));
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut sparse: Vec<u64> = (0..300)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state
            })
            .collect();
        sparse.sort_unstable();
        sparse.dedup();
        vec![
            ("empty", Vec::new()),
            ("one", vec![rowid(7)]),
            ("dense", (1..=120).map(rowid).collect()),
            (
                "dense_with_holes",
                (1..=200).filter(|r| r % 7 != 0).map(rowid).collect(),
            ),
            ("skewed", (0..60).map(|e| rowid(1i64 << e)).collect()),
            ("negative", (-150..-30).map(rowid).collect()),
            (
                "extremes",
                vec![
                    rowid(i64::MIN),
                    rowid(-1),
                    rowid(0),
                    rowid(1),
                    rowid(i64::MAX),
                ],
            ),
            ("sparse_u64", sparse),
        ]
    }

    /// Do: search every key, every gap between keys, below the least and above the greatest,
    /// from no guess and from every slot as the guess. Expect: `guided_search` answers exactly as
    /// `slice::binary_search` (`AC-NS.2.1`), within `2 * (log2(n) + 1) + 1` probes.
    #[test]
    fn guided_search_matches_binary_search_from_any_guess() {
        for (shape, keys) in search_shapes() {
            let mut targets: Vec<u64> = Vec::new();
            for &k in &keys {
                targets.extend([k.wrapping_sub(1), k, k.wrapping_add(1)]);
            }
            targets.extend([0, u64::MAX]);
            let n = keys.len();
            let bound = 2 * (usize::BITS - n.leading_zeros()) as usize + 1;
            let guesses: Vec<Option<usize>> =
                std::iter::once(None).chain((0..=n).map(Some)).collect();
            for &target in &targets {
                let want = keys.binary_search(&target);
                for &guess in &guesses {
                    let mut probes = 0usize;
                    let got = guided_search(n, guess, |i| {
                        probes += 1;
                        Ok(keys[i].cmp(&target))
                    })
                    .unwrap();
                    assert_eq!(got, want, "{shape}: target {target:#x} guess {guess:?}");
                    assert!(
                        probes <= bound.max(1),
                        "{shape}: {probes} probes > {bound} for target {target:#x} guess {guess:?}"
                    );
                }
            }
        }
    }

    /// Do: interpolate each key of a dense run of rowids between the run's fences. Expect: the
    /// key's own slot (one probe on densely packed keys); `None` outside `[lo, hi)` or for an
    /// empty or inverted span; an in-range slot for skewed keys.
    #[test]
    fn interpolation_lands_on_dense_keys_and_refuses_outside_fences() {
        let rowid = |r: i64| u64::from_be_bytes(super::super::cursor::rowid_key(r));
        let keys: Vec<u64> = (500..560).map(rowid).collect();
        let (lo, hi) = (rowid(500), rowid(560));
        for (slot, &k) in keys.iter().enumerate() {
            assert_eq!(interpolate_index(k, lo, hi, keys.len()), Some(slot));
        }
        assert_eq!(interpolate_index(rowid(499), lo, hi, keys.len()), None);
        assert_eq!(interpolate_index(hi, lo, hi, keys.len()), None);
        assert_eq!(interpolate_index(lo, lo, lo, keys.len()), None);
        assert_eq!(interpolate_index(lo, hi, lo, keys.len()), None);
        assert_eq!(interpolate_index(lo, lo, hi, 0), None);
        let wide = interpolate_index(u64::MAX - 1, 0, u64::MAX, 4096);
        assert!(wide.is_some_and(|slot| slot < 4096), "{wide:?}");
    }

    /// Do: put, replace and remove 20,000 random keys with values of random sizes in one tree.
    /// Expect: every key's value as a sorted map's, after each step for the key and at the end for
    /// all of them in order by a scan; the tree several levels tall.
    #[test]
    fn one_writer_keeps_the_tree_as_a_sorted_map() {
        let pool = Pool::new(20_000);
        let tree = Tree::create(&pool, bytes()).unwrap();
        let mut d = Descender::new();
        let mut model = BTreeMap::new();
        let mut seed = 11u64;
        for _ in 0..20_000 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let k = key((seed >> 32) % 8_000);
            let v = vec![
                u8::try_from((seed >> 8) & 0xff).unwrap();
                usize::try_from((seed >> 16) % 200).unwrap()
            ];
            if (seed >> 60).is_multiple_of(4) {
                assert_eq!(tree.remove(&pool, &mut d, &k).unwrap(), model.remove(&k));
            } else {
                assert_eq!(
                    tree.put(&pool, &mut d, &k, &v).unwrap(),
                    model.insert(k.clone(), v)
                );
            }
            assert_eq!(tree.get(&pool, &mut d, &k).unwrap(), model.get(&k).cloned());
        }
        let all = tree.scan(&pool, &mut d, None, usize::MAX).unwrap();
        assert_eq!(all, model.into_iter().collect::<Vec<_>>());
        let root = pool.read(tree.root()).unwrap();
        assert!(
            page::level(&root).unwrap() >= 2,
            "a tree of one or two levels"
        );
    }

    /// Do: 32 threads put disjoint keys at once (interleaved, so they meet in the same leaves),
    /// each reading back what it put, while 4 threads read keys at random, five times over a fresh
    /// tree. Expect: every key put readable by every thread after, a scan in order holding exactly
    /// them; no reader ever finds a key with another key's value, and none walks right into an
    /// error while splits add pages under it (a bound on its moves fixed when it began did).
    #[test]
    fn many_writers_and_readers_at_once_lose_nothing() {
        for _ in 0..5 {
            many_at_once();
        }
    }

    fn many_at_once() {
        let pool = Arc::new(Pool::new(40_000));
        let tree = Arc::new(Tree::create(&pool, bytes()).unwrap());
        let writers = 32u64;
        let each = 1_500u64;
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|r| {
                let (pool, tree, done) = (pool.clone(), tree.clone(), done.clone());
                std::thread::spawn(move || {
                    let mut d = Descender::new();
                    let mut seed = 99u64 + r;
                    while !done.load(std::sync::atomic::Ordering::Relaxed) {
                        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        let n = (seed >> 33) % (writers * each);
                        if let Some(v) = tree.get(&pool, &mut d, &key(n)).unwrap() {
                            assert_eq!(v, key(n), "key {n} with another's value");
                        }
                    }
                })
            })
            .collect();
        let threads: Vec<_> = (0..writers)
            .map(|w| {
                let (pool, tree) = (pool.clone(), tree.clone());
                std::thread::spawn(move || {
                    let mut d = Descender::new();
                    for i in 0..each {
                        let n = i * writers + w;
                        tree.put(&pool, &mut d, &key(n), &key(n)).unwrap();
                        assert_eq!(tree.get(&pool, &mut d, &key(n)).unwrap(), Some(key(n)));
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        for r in readers {
            r.join().unwrap();
        }
        let mut d = Descender::new();
        for n in 0..writers * each {
            assert_eq!(
                tree.get(&pool, &mut d, &key(n)).unwrap(),
                Some(key(n)),
                "key {n}"
            );
        }
        let all = tree.scan(&pool, &mut d, None, usize::MAX).unwrap();
        assert_eq!(u64::try_from(all.len()).unwrap(), writers * each);
        assert!(all.windows(2).all(|w| w[0].0 < w[1].0));
    }

    /// Do: split the root, a leaf and then an inner page, with the splitter paused once the root's
    /// latch is released, and meanwhile put keys past the split until the root's new right page
    /// splits too. Expect: every put done and every key read back after: the level above the new
    /// page exists before another writer reaches it. (Under load, `many_at_once`'s writers met
    /// this: one splitting that page while the splitter of the root was descheduled found no level
    /// above it, Corrupt "no level above a split page".) Many writers at once: AC-T1.3.1.
    #[test]
    fn a_root_split_is_whole_before_another_writer_reaches_its_new_page() {
        for level in [0u8, 1] {
            root_split_raced(level);
        }
    }

    /// Of keys 0, 1, ... put in order into a new tree, the first whose put splits a root of `level`.
    fn root_split_at(level: u8) -> u64 {
        let pool = Pool::new(4_000);
        let tree = Tree::create(&pool, bytes()).unwrap();
        let mut d = Descender::new();
        (0..100_000u64)
            .find(|&n| {
                tree.put(&pool, &mut d, &key(n), &key(n)).unwrap();
                page::level(&pool.read(tree.root()).unwrap()).unwrap() > level
            })
            .unwrap()
    }

    fn root_split_raced(level: u8) {
        let n = root_split_at(level);
        let pool = Arc::new(Pool::new(4_000));
        let tree = Arc::new(Tree::create(&pool, bytes()).unwrap());
        let mut d = Descender::new();
        for k in 0..n {
            tree.put(&pool, &mut d, &key(k), &key(k)).unwrap();
        }
        let (entered, release) = tree.pause_next_root_split();
        let splitter = {
            let (pool, tree) = (pool.clone(), tree.clone());
            std::thread::spawn(move || tree.put(&pool, &mut Descender::new(), &key(n), &key(n)))
        };
        entered.recv().unwrap();
        // As many keys again, all past the split's separator: the root's new right page fills and
        // splits while the splitter waits.
        for k in n + 1..=2 * n {
            let put = tree.put(&pool, &mut d, &key(k), &key(k));
            assert!(
                put.is_ok(),
                "key {k} put while a root of level {level} split: {put:?}"
            );
        }
        release.send(()).unwrap();
        assert!(splitter.join().unwrap().is_ok());
        for k in 0..=2 * n {
            assert_eq!(
                tree.get(&pool, &mut d, &key(k)).unwrap(),
                Some(key(k)),
                "key {k}"
            );
        }
        let all = tree.scan(&pool, &mut d, None, usize::MAX).unwrap();
        assert_eq!(u64::try_from(all.len()).unwrap(), 2 * n + 1);
        assert!(all.windows(2).all(|w| w[0].0 < w[1].0));
    }

    /// Do: a row larger than a page can hold a quarter of. Expect: `TooBig`, the tree unchanged.
    #[test]
    fn a_row_too_large_for_a_page_is_refused() {
        let pool = Pool::new(10);
        let tree = Tree::create(&pool, bytes()).unwrap();
        let mut d = Descender::new();
        let big = vec![0u8; page::MAX_CELL];
        assert!(matches!(
            tree.put(&pool, &mut d, b"k", &big),
            Err(LimboError::TooBig)
        ));
        assert_eq!(tree.scan(&pool, &mut d, None, 10).unwrap(), vec![]);
    }

    /// AC-NS.2.1: `FastInnerCache` invalidates cleanly across inner splits and root growth so
    /// 8-byte byte-order point lookups never observe stale inner routing after structural splits.
    #[test]
    fn fast_inner_cache_tracks_root_splits_and_inner_splits() {
        let pool = Pool::new(2_000);
        let tree = Tree::create(&pool, bytes()).unwrap();
        tree.mark_byte_order();
        let mut writer_d = Descender::new();
        let mut reader_d = Descender::new();

        // Phase 1: grow past level 1 and warm reader's FastInnerCache.
        for k in 0..400u64 {
            tree.put(&pool, &mut writer_d, &key(k * 2), &key(k))
                .unwrap();
        }
        for k in 0..400u64 {
            assert_eq!(
                tree.get(&pool, &mut reader_d, &key(k * 2)).unwrap(),
                Some(key(k))
            );
        }
        assert!(reader_d.fast_inner.is_some());

        // Phase 2: force many additional leaf + inner + root splits while reusing `reader_d`.
        for k in 400..2_500u64 {
            tree.put(&pool, &mut writer_d, &key(k * 2), &key(k))
                .unwrap();
        }
        for k in 0..2_500u64 {
            assert_eq!(
                tree.get(&pool, &mut reader_d, &key(k * 2)).unwrap(),
                Some(key(k)),
                "stale FastInnerCache on key {}",
                k * 2
            );
            assert_eq!(
                tree.get(&pool, &mut reader_d, &key(k * 2 + 1)).unwrap(),
                None
            );
        }
    }

    /// AC-NS.2.1: `Tree::insert_sorted_fresh_leaf_batch` preserves exact sorted B-link layout
    /// across leaf splits, mid-leaf interleaved inserts, and existing-key stops.
    #[test]
    fn insert_sorted_fresh_leaf_batch_handles_splits_mid_leaf_and_existing_keys() {
        let pool = Pool::new(2_000);
        let tree = Tree::create(&pool, bytes()).unwrap();
        tree.mark_byte_order();
        let mut d = Descender::new();
        let mut want = std::collections::BTreeMap::new();

        let keys_even: Vec<Vec<u8>> = (0..500u64).map(|i| key(i * 2)).collect();
        let vals_even: Vec<Vec<u8>> = (0..500u64)
            .map(|i| vec![u8::try_from(i % 251).unwrap(); 32])
            .collect();
        let pairs_even: Vec<(&[u8], &[u8])> = keys_even
            .iter()
            .zip(vals_even.iter())
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect();
        let mut pos = 0usize;
        while pos < pairs_even.len() {
            match tree
                .insert_sorted_fresh_leaf_batch(
                    &pool,
                    &mut d,
                    &pairs_even[pos..],
                    page::Flags::default(),
                    None,
                    |_, _| Ok(true),
                )
                .unwrap()
            {
                LeafBatchOutcome::Inserted { count: n, .. } if n > 0 => {
                    for (k, v) in &pairs_even[pos..pos + n] {
                        want.insert(k.to_vec(), v.to_vec());
                    }
                    pos += n;
                }
                _ => {
                    let (k, v) = pairs_even[pos];
                    tree.put(&pool, &mut d, k, v).unwrap();
                    want.insert(k.to_vec(), v.to_vec());
                    pos += 1;
                }
            }
        }

        // Interleave odd keys mid-leaf, then verify existing even key returns `ExistingFirst`.
        let keys_odd: Vec<Vec<u8>> = (0..500u64).map(|i| key(i * 2 + 1)).collect();
        let pairs_odd: Vec<(&[u8], &[u8])> = keys_odd
            .iter()
            .zip(vals_even.iter())
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect();
        pos = 0;
        while pos < pairs_odd.len() {
            match tree
                .insert_sorted_fresh_leaf_batch(
                    &pool,
                    &mut d,
                    &pairs_odd[pos..],
                    page::Flags::default(),
                    None,
                    |_, _| Ok(true),
                )
                .unwrap()
            {
                LeafBatchOutcome::Inserted { count: n, .. } if n > 0 => {
                    for (k, v) in &pairs_odd[pos..pos + n] {
                        want.insert(k.to_vec(), v.to_vec());
                    }
                    pos += n;
                }
                _ => {
                    let (k, v) = pairs_odd[pos];
                    tree.put(&pool, &mut d, k, v).unwrap();
                    want.insert(k.to_vec(), v.to_vec());
                    pos += 1;
                }
            }
        }

        let dup_outcome = tree
            .insert_sorted_fresh_leaf_batch(
                &pool,
                &mut d,
                &[pairs_even[10]],
                page::Flags::default(),
                None,
                |_, _| Ok(true),
            )
            .unwrap();
        assert_eq!(dup_outcome, LeafBatchOutcome::ExistingFirst);

        let got: std::collections::BTreeMap<_, _> = tree
            .scan(&pool, &mut d, None, usize::MAX)
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn sequential_splits_past_inner_split_keep_cached_path_fresh() {
        let pool = Pool::new(2_048);
        let tree = Tree::create(&pool, bytes()).unwrap();
        tree.mark_byte_order();
        let mut d = Descender::new();
        let val = [0xABu8; 320];
        // ~11 cells per leaf * ~220 children per inner page => ~2,500 inserts forces >1 inner split.
        for i in 1u64..=3_200 {
            let k = i.to_be_bytes();
            tree.put(&pool, &mut d, &k, &val).unwrap();
        }
        // After the last insert, the cached leaf's parent (`path_pages[0]`) must cover the
        // current rightmost leaf directly (its right link must be None, not an old left sibling
        // from before the inner split).
        let cached = d
            .fast_inner
            .as_ref()
            .and_then(|c| c.last_leaf)
            .expect("sequential puts cache last_leaf");
        assert!(cached.path_len >= 2, "tree must reach at least height 2");
        let cached_parent = cached.path_pages[0];
        let parent_img = pool.read(cached_parent).unwrap();
        assert_eq!(
            page::right(&parent_img).unwrap(),
            None,
            "cached parent inner page must advance past inner splits instead of staying stale"
        );
    }

    /// AC-NS.2.1: a descender that followed an inner page's right link before the split reached the
    /// root keeps the sibling's true low fence for the leaf it caches, so reusing it for a key
    /// below that fence still finds the existing row (a fresh descender is the oracle).
    #[test]
    fn a_reused_descender_finds_keys_below_a_leaf_reached_by_an_inner_right_link() {
        let pool = Arc::new(Pool::new(2048));
        let tree = Arc::new(Tree::create(&pool, Box::new(|a, b| a.cmp(b))).unwrap());
        tree.mark_byte_order();
        let value = [37u8; 900];
        let mut d = Descender::new();
        let mut id = 1u64;
        let full = (page::PAGE_SIZE - 24) / (2 + 8 + 8 + 2);
        let parent = loop {
            tree.put(&pool, &mut d, &id.to_be_bytes(), &value).unwrap();
            id += 1;
            assert!(id < 8000, "the tree never grew a full rightmost inner page");
            let root = pool.read(tree.root()).unwrap();
            if page::level(&root).unwrap() != 2 {
                continue;
            }
            let p = page::child(&root, page::count(&root).unwrap() - 1).unwrap();
            let inner = pool.read(p).unwrap();
            if page::count(&inner).unwrap() == full {
                break p;
            }
        };
        // A shared root latch lets the writer split the inner page and link its sibling while
        // posting the separator to the root waits.
        let root_latch = pool.read(tree.root()).unwrap();
        let writer = {
            let (tree, pool) = (Arc::clone(&tree), Arc::clone(&pool));
            std::thread::spawn(move || {
                let mut d = Descender::new();
                for i in id..id + 8 {
                    tree.put(&pool, &mut d, &i.to_be_bytes(), &value).unwrap();
                }
            })
        };
        let pivot = loop {
            let inner = pool.read(parent).unwrap();
            if let Some(high) = page::high(&inner).unwrap() {
                break u64::from_be_bytes(high.try_into().unwrap());
            }
            drop(inner);
            assert!(!writer.is_finished(), "the writer split nothing");
            std::thread::yield_now();
        };
        let mut warm = Descender::new();
        assert_eq!(
            tree.get(&pool, &mut warm, &pivot.to_be_bytes())
                .unwrap()
                .as_deref(),
            Some(value.as_slice())
        );
        drop(root_latch);
        writer.join().unwrap();
        let fresh = tree
            .get(&pool, &mut Descender::new(), &1u64.to_be_bytes())
            .unwrap();
        assert_eq!(fresh.as_deref(), Some(value.as_slice()));
        assert_eq!(
            tree.get(&pool, &mut warm, &1u64.to_be_bytes()).unwrap(),
            fresh,
            "a reused descender lost an existing row"
        );
    }

    /// W3-1 (`CLAUDE.md §5`, `no-picked-constants`): `derive_batch_wave_width` derives wave width
    /// strictly from `l1d_bytes / (2 * PAGE_SIZE)` when reported, or `os_page_bytes / PAGE_SIZE`
    /// when L1D is unavailable, bounded to `1..=MAX_BATCH_WAVE`.
    #[test]
    fn batch_wave_width_derives_from_l1d_and_os_page_without_magic_constants() {
        let page_bytes = page::PAGE_SIZE;
        assert_eq!(
            MAX_BATCH_WAVE,
            page_bytes / std::mem::size_of::<WaveRoute>()
        );
        const { assert!(MAX_BATCH_WAVE >= 16) };
        assert_eq!(derive_batch_wave_width(Some(32 * 1024), Some(4096)), 4);
        assert_eq!(derive_batch_wave_width(Some(48 * 1024), Some(4096)), 6);
        assert_eq!(derive_batch_wave_width(Some(64 * 1024), Some(4096)), 8);
        assert_eq!(derive_batch_wave_width(Some(128 * 1024), Some(16384)), 16);
        assert_eq!(
            derive_batch_wave_width(Some(1024 * 1024), Some(4096)),
            MAX_BATCH_WAVE
        );
        assert_eq!(derive_batch_wave_width(Some(page_bytes), Some(4096)), 1);
        assert_eq!(derive_batch_wave_width(None, Some(4096)), 1);
        assert_eq!(derive_batch_wave_width(None, Some(16384)), 4);
        assert_eq!(derive_batch_wave_width(None, Some(65536)), 16);
        assert_eq!(derive_batch_wave_width(None, None), 1);
        let live = batch_wave_width();
        assert!((1..=MAX_BATCH_WAVE).contains(&live));
    }

    /// W18B / AC-NS.2.1: alternating reads and right-edge appends across two multi-level
    /// byte-order trees (`accounts` + `history`) through one `Descender` preserves cached inner
    /// pages and per-tree write hints without cross-tree aliasing or stale rightmost-leaf hits
    /// after concurrent splits.
    #[test]
    fn w18b_fast_inner_cache_preserves_routes_and_write_hints_across_alternating_trees() {
        let pool = Arc::new(Pool::new(4_096));
        let accounts = Arc::new(Tree::create(&pool, bytes()).unwrap());
        let history = Arc::new(Tree::create(&pool, bytes()).unwrap());
        accounts.mark_byte_order();
        history.mark_byte_order();

        let val_a = [0x11u8; 320];
        let val_h = [0x22u8; 240];
        let mut seed_d = Descender::new();
        // ~11 cells/leaf * ~220 children/inner => 3,500 rows forces height >= 2 on `accounts`.
        for i in 1u64..=3_500 {
            accounts
                .put(&pool, &mut seed_d, &i.to_be_bytes(), &val_a)
                .unwrap();
        }
        for i in 1u64..=1_500 {
            history
                .put(&pool, &mut seed_d, &i.to_be_bytes(), &val_h)
                .unwrap();
        }

        let mut d = Descender::new();
        // Alternate reads and right-edge appends across both trees on one Descender.
        for step in 1u64..=400 {
            let aid = ((step * 37) % 3_500) + 1;
            let got_a = accounts
                .get(&pool, &mut d, &aid.to_be_bytes())
                .unwrap()
                .expect("account must exist");
            assert_eq!(got_a, val_a);
            let hid = 1_500 + step;
            history
                .put(&pool, &mut d, &hid.to_be_bytes(), &val_h)
                .unwrap();
        }
        let cache = d
            .fast_inner
            .as_ref()
            .expect("alternating multi-tree workload must keep FastInnerCache warm");
        assert!(
            !cache.saved.is_empty(),
            "inactive tree metadata must be preserved across tree switches"
        );
        assert!(
            !cache.pages.is_empty(),
            "shared level-1 inner pages must not be wiped on tree switches"
        );

        // Concurrent thread forces multiple right-edge splits on `history` while `d` holds a warm
        // rightmost-leaf cache entry; `d` must see all new keys and append cleanly past them.
        let mut other = Descender::new();
        for hid in 1_901u64..=2_400 {
            history
                .put(&pool, &mut other, &hid.to_be_bytes(), &val_h)
                .unwrap();
        }
        let got_split = history
            .get(&pool, &mut d, &2_400u64.to_be_bytes())
            .unwrap()
            .expect("concurrently split rightmost key must be found");
        assert_eq!(got_split, val_h);
        history
            .put(&pool, &mut d, &2_401u64.to_be_bytes(), &val_h)
            .unwrap();
        assert_eq!(
            history
                .get(&pool, &mut Descender::new(), &2_401u64.to_be_bytes())
                .unwrap()
                .as_deref(),
            Some(val_h.as_slice())
        );
    }

    /// REV-L117-L120 P4: combined inner-page entries across `copies` + `fast_inner.pages` +
    /// `fast_inner.saved` never exceed `COPIES`.
    #[test]
    fn w20b_descender_combined_copies_pages_saved_respects_copies_bound() {
        let mut d = Descender::new();
        for p in 0..(COPIES / 2) as u64 {
            d.copies.insert(p, (1, vec![0u8; page::PAGE_SIZE]));
        }
        let cache = Descender::init_fast_inner_slot_cold(&mut d.fast_inner, 1, 0, 1);
        for p in 0..(COPIES * 2) as u64 {
            let _ = cache.insert_empty_page_cold(p, &mut d.copies);
            let total = d.copies.len() + cache.pages.len() + cache.saved.len();
            assert!(
                total <= COPIES,
                "insert_empty_page_cold exceeded COPIES: copies={} pages={} saved={}",
                d.copies.len(),
                cache.pages.len(),
                cache.saved.len()
            );
        }
        for uid in 2..(COPIES * 2) as u64 {
            let _ = cache.sync_epoch_slow(uid, 0, uid, &mut d.copies);
            let total = d.copies.len() + cache.pages.len() + cache.saved.len();
            assert!(
                total <= COPIES,
                "sync_epoch_slow exceeded COPIES: copies={} pages={} saved={}",
                d.copies.len(),
                cache.pages.len(),
                cache.saved.len()
            );
        }
    }

    /// A value of an index's first column, as the tests model SQLite's.
    #[derive(Clone, Debug, PartialEq)]
    enum Col {
        Null,
        Int(i64),
        Real(f64),
        Text(Vec<u8>),
        Blob(Vec<u8>),
    }

    impl Col {
        fn text(s: &str) -> Self {
            Self::Text(s.as_bytes().to_vec())
        }

        /// SQLite's order of values ("Datatypes In SQLite", section 4.1), written apart from the
        /// engine's: an integer and a real by their exact values.
        fn order(&self, other: &Self) -> Order {
            let class = |c: &Self| match c {
                Self::Null => 0,
                Self::Int(_) | Self::Real(_) => 1,
                Self::Text(_) => 2,
                Self::Blob(_) => 3,
            };
            let int_real = |i: i64, r: f64| {
                if r >= 9_223_372_036_854_775_808.0 {
                    Order::Less
                } else if r < -9_223_372_036_854_775_808.0 {
                    Order::Greater
                } else {
                    i.cmp(&(r.floor() as i64)).then(if r.fract() == 0.0 {
                        Order::Equal
                    } else {
                        Order::Less
                    })
                }
            };
            match (self, other) {
                (Self::Int(a), Self::Int(b)) => a.cmp(b),
                (Self::Real(a), Self::Real(b)) => a.partial_cmp(b).unwrap(),
                (Self::Int(a), Self::Real(b)) => int_real(*a, *b),
                (Self::Real(a), Self::Int(b)) => int_real(*b, *a).reverse(),
                (Self::Text(a), Self::Text(b)) | (Self::Blob(a), Self::Blob(b)) => a.cmp(b),
                (a, b) => class(a).cmp(&class(b)),
            }
        }

        /// Serial type and body, as SQLite's file format writes the value.
        fn serial(&self) -> (usize, Vec<u8>) {
            match self {
                Self::Null => (0, Vec::new()),
                Self::Int(0) => (8, Vec::new()),
                Self::Int(1) => (9, Vec::new()),
                Self::Int(i) => {
                    let all = i.to_be_bytes();
                    let width = [1usize, 2, 3, 4, 6, 8]
                        .into_iter()
                        .find(|w| {
                            let shift = 64 - 8 * *w as u32;
                            (i << shift) >> shift == *i
                        })
                        .unwrap();
                    let serial = match width {
                        6 => 5,
                        8 => 6,
                        w => w,
                    };
                    (serial, all[8 - width..].to_vec())
                }
                Self::Real(r) => (7, r.to_be_bytes().to_vec()),
                Self::Text(t) => (13 + 2 * t.len(), t.clone()),
                Self::Blob(b) => (12 + 2 * b.len(), b.clone()),
            }
        }
    }

    /// The index record `[column, rowid]`.
    fn index_key(column: &Col, rowid: i64) -> Vec<u8> {
        let (serial, body) = column.serial();
        let (rowid_serial, rowid_body) = Col::Int(rowid).serial();
        let mut header = Vec::new();
        for serial in [serial, rowid_serial] {
            if serial >= 0x80 {
                header.push(0x80 | u8::try_from(serial >> 7).unwrap());
            }
            header.push(u8::try_from(serial & 0x7f).unwrap());
        }
        let mut key = vec![u8::try_from(header.len() + 1).unwrap()];
        key.extend(header);
        key.extend(body);
        key.extend(rowid_body);
        key
    }

    /// Values at every edge a prefix has: class bounds, integer widths, the halves two integers
    /// share, signed zeros and the reals between integers, text that is a prefix of other text,
    /// multi-byte text, and text equal past its first eight bytes.
    fn edge_columns() -> Vec<Col> {
        let mut all = vec![
            Col::Null,
            Col::Real(-0.0),
            Col::Real(0.0),
            Col::Real(0.5),
            Col::Real(-0.5),
            Col::Real(1e300),
            Col::Real(-1e300),
            Col::Real(f64::INFINITY),
            Col::Real(f64::NEG_INFINITY),
            Col::Real(9_007_199_254_740_992.0),
            Col::Blob(Vec::new()),
            Col::Blob(vec![0]),
            Col::Blob(vec![0xff; 9]),
            Col::Text(b"ab\0".to_vec()),
        ];
        for bits in [0u32, 1, 7, 8, 15, 16, 23, 24, 31, 32, 47, 48, 53, 62] {
            let at = 1i64 << bits;
            all.extend([at - 1, at, at + 1, -at - 1, -at, 1 - at].map(Col::Int));
        }
        all.extend([i64::MIN, i64::MIN + 1, i64::MIN + 2, i64::MAX - 1, i64::MAX].map(Col::Int));
        all.extend(
            [
                "",
                "a",
                "ab",
                "abcdefg",
                "abcdefgh",
                "abcdefgi",
                "abcdefghi",
                "abcdefghj",
                "z",
                "é",
                "éé",
                "日本",
                "日本語",
                "日本語の",
                "😀",
                "😀😀",
                "😀😀😀",
                "Abc",
                "ABC",
            ]
            .map(Col::text),
        );
        all.extend((0..4).map(|i| Col::text(&format!("{}{i}", "shared/prefix/".repeat(5)))));
        all.extend((0..4).map(|i| Col::text(&format!("{}{i}", "long".repeat(40)))));
        all
    }

    /// Do: take the order prefix of every pair of edge values. Expect: a smaller prefix only for a
    /// smaller key, by SQLite's order of the values (`AC-NS.2.1`); a prefix for every value but a
    /// REAL; and different prefixes wherever eight bytes tell two values of a class apart.
    #[test]
    fn an_order_prefix_never_contradicts_the_order_of_its_keys() {
        let mut columns = edge_columns();
        // Text SQLite would store as it is, though no tree here is sorted on it: the engine's whole
        // comparison reads text as UTF-8.
        columns.extend([8, 9].map(|len| Col::Text(vec![0xff; len])));
        let mut told_apart = 0;
        for a in &columns {
            let prefix_a = key_order_prefix(&index_key(a, 7));
            assert_eq!(prefix_a.is_none(), matches!(a, Col::Real(_)), "{a:?}");
            assert_eq!(prefix_a, key_order_prefix(&index_key(a, i64::MIN)), "{a:?}");
            for b in &columns {
                let (Some(pa), Some(pb)) = (prefix_a, key_order_prefix(&index_key(b, 7))) else {
                    continue;
                };
                match pa.cmp(&pb) {
                    Order::Equal => {}
                    differs => {
                        assert_eq!(differs, a.order(b), "{a:?} against {b:?}");
                        told_apart += 1;
                    }
                }
            }
        }
        assert!(
            told_apart > columns.len() * columns.len() / 2,
            "{told_apart} pairs told apart"
        );
        let prefix = |c: Col| key_order_prefix(&index_key(&c, 7)).unwrap();
        assert!(prefix(Col::Int(5)) < prefix(Col::Int(6)));
        assert!(prefix(Col::Int(i64::MAX)) < prefix(Col::text("")));
        assert!(prefix(Col::text("abcdefg")) < prefix(Col::text("abcdefgh")));
        assert_eq!(
            prefix(Col::text("abcdefgh")),
            prefix(Col::text("abcdefghi"))
        );
    }

    /// Do: ask for the prefix of keys cut short, with reserved serial types, or with headers over
    /// 127 bytes. Expect: none, so whole keys decide (`AC-NS.2.1`).
    #[test]
    fn a_key_that_is_no_whole_record_has_no_order_prefix() {
        let whole = index_key(&Col::text("abcdefghij"), 300);
        for cut in 0..whole.len() - 2 {
            assert_eq!(key_order_prefix(&whole[..cut]), None, "cut to {cut}");
        }
        for serial in [7u8, 10, 11] {
            assert_eq!(
                key_order_prefix(&[3, serial, 8, 1, 2, 3, 4, 5, 6, 7, 8]),
                None
            );
        }
        assert_eq!(key_order_prefix(&[0x80, 1, 8, 1]), None);
        assert_eq!(key_order_prefix(&[4, 0x81, 0x80, 8, 1]), None);
        assert_eq!(key_order_prefix(&[2, 1, 1]), None);
    }

    /// A secondary index of one ascending `BINARY` column, and its rows by their keys.
    struct Index {
        pool: Pool,
        tree: Tree,
        rows: BTreeMap<Vec<u8>, (Col, i64)>,
    }

    impl Index {
        fn of(rows: Vec<(Col, i64)>) -> Self {
            let column = crate::types::KeyInfo {
                sort_order: amphora_engine_parser::ast::SortOrder::Asc,
                collation: crate::translate::collate::CollationSeq::Binary,
                nulls_order: None,
            };
            let info = crate::types::IndexInfo {
                key_info: [column; 2].into_iter().collect(),
                has_rowid: true,
                num_cols: 2,
                ..Default::default()
            };
            let order = super::super::cursor::KeyOrder::index(Arc::new(info));
            let pool = Pool::new(4_096);
            let tree = Tree::create(&pool, order.comparator()).unwrap();
            let mut index = Self {
                pool,
                tree,
                rows: BTreeMap::new(),
            };
            for (column, rowid) in rows {
                index.add(column, rowid);
            }
            index
        }

        fn add(&mut self, column: Col, rowid: i64) {
            let key = index_key(&column, rowid);
            self.tree
                .put(&self.pool, &mut Descender::new(), &key, &[])
                .unwrap();
            self.rows.insert(key, (column, rowid));
        }

        /// The probe of `target`, as the engine makes it.
        fn probe(&self, d: &mut Descender, target: &Col) -> SecondaryPrefixProbe {
            let least = index_key(target, i64::MIN);
            let target_ref = match target {
                Col::Int(i) => SecondaryTarget::Int(*i),
                Col::Text(t) => SecondaryTarget::Text(std::str::from_utf8(t).unwrap()),
                other => panic!("no lookup of {other:?}"),
            };
            self.tree
                .probe_secondary_unique_prefix_optimistic(
                    &self.pool,
                    d,
                    target_ref,
                    &least,
                    |key| match self.rows.get(key) {
                        None => panic!("matched against a key no row has"),
                        Some((Col::Real(_), _)) if matches!(target, Col::Int(_)) => {
                            PrefixMatch::Ambiguous
                        }
                        Some((column, rowid)) if column == target => PrefixMatch::Match(*rowid),
                        Some(_) => PrefixMatch::NoMatch,
                    },
                )
                .unwrap()
        }

        /// What the rows say of `target`: the rowid of its one row, or that it has none. `None`
        /// when it has several, or equals a REAL: the probe may only fall back.
        fn says(&self, target: &Col) -> Option<SecondaryPrefixProbe> {
            let equal: Vec<_> = self
                .rows
                .values()
                .filter(|(column, _)| column.order(target) == Order::Equal)
                .collect();
            match equal[..] {
                [] => Some(SecondaryPrefixProbe::Absent),
                [(column, rowid)] if column == target => {
                    Some(SecondaryPrefixProbe::UniqueRowid(*rowid))
                }
                _ => None,
            }
        }

        /// Probes each of `targets` on one reader: never an answer the rows don't give. How many it
        /// answered of those the rows give one for.
        fn check(&self, targets: &[Col]) -> (usize, usize) {
            let mut d = Descender::new();
            let (mut answered, mut sure) = (0, 0);
            for target in targets {
                let got = self.probe(&mut d, target);
                match self.says(target) {
                    Some(want) => {
                        sure += 1;
                        if got != SecondaryPrefixProbe::Fallback {
                            assert_eq!(got, want, "{target:?}");
                            answered += 1;
                        }
                    }
                    None => assert_eq!(got, SecondaryPrefixProbe::Fallback, "{target:?}"),
                }
            }
            (answered, sure)
        }
    }

    fn shuffled<T>(mut items: Vec<T>) -> Vec<T> {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        for i in (1..items.len()).rev() {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            items.swap(i, (state % (i as u64 + 1)) as usize);
        }
        items
    }

    /// Do: look up every key, every gap, and past both ends of indexes over several levels, of
    /// integers spread and dense, text told apart early, late, or only past eight bytes, in a
    /// shuffled order of inserts. Expect: each key's one row or none, as the rows say
    /// (`AC-NS.2.1`), and never a fall back: no writer runs and no key repeats.
    #[test]
    fn a_secondary_lookup_answers_as_the_rows_do() {
        let spread = |i: u64| (i.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 1) as i64;
        let shapes: Vec<(&str, Vec<Col>)> = vec![
            ("one leaf", (0..20).map(|i| Col::Int(i * 3)).collect()),
            ("spread", (0..6_000).map(|i| Col::Int(spread(i))).collect()),
            ("dense", (-3_000..3_000).map(|i| Col::Int(i * 2)).collect()),
            (
                "names",
                (0..6_000)
                    .map(|i| {
                        Col::text(&format!(
                            "{}-{:06x}",
                            ["the", "agent", "quorum"][i % 3],
                            i * 7
                        ))
                    })
                    .collect(),
            ),
            (
                "one prefix",
                (0..3_000)
                    .map(|i| Col::text(&format!("https://example.com/item/{i:06}")))
                    .collect(),
            ),
        ];
        for (shape, columns) in shapes {
            let rows = columns.iter().cloned().zip(1..).collect::<Vec<_>>();
            let index = Index::of(shuffled(rows));
            let mut targets = columns.clone();
            for column in &columns {
                targets.push(match column {
                    Col::Int(i) => Col::Int(i + 1),
                    Col::Text(t) => Col::Text([&t[..], b"!"].concat()),
                    other => other.clone(),
                });
            }
            targets.extend([i64::MIN, i64::MAX].map(Col::Int));
            targets.extend(["", "\u{10ffff}"].map(Col::text));
            let targets = shuffled(targets);
            let (answered, sure) = index.check(&targets);
            assert_eq!((answered, sure), (targets.len(), targets.len()), "{shape}");
        }
    }

    /// Do: look up integers and text in an index of every edge value at once, each twice over with
    /// rows of its own, some repeated, many between. Expect: only what the rows say
    /// (`AC-NS.2.1`): a key several rows have, or one equal to a REAL, always falls back.
    #[test]
    fn a_secondary_lookup_among_mixed_types_and_repeats_is_never_wrong() {
        let mut rows: Vec<(Col, i64)> = Vec::new();
        for (column, at) in edge_columns().into_iter().zip(0i64..) {
            rows.push((column.clone(), 10 * at + 1));
            if at % 3 == 0 {
                rows.push((column, 10 * at + 2));
            }
        }
        rows.extend((0..4_000).map(|i| (Col::Int(i * 1_000_003), 100_000 + i)));
        rows.extend((0..4_000).map(|i| (Col::text(&format!("abcdefgh{i}")), 200_000 + i)));
        let index = Index::of(shuffled(rows));
        let targets: Vec<Col> = index
            .rows
            .values()
            .map(|(column, _)| column.clone())
            .chain((0..500).map(|i| Col::Int(i * 1_000_003 + 1)))
            .filter(|column| match column {
                Col::Int(_) => true,
                Col::Text(t) => std::str::from_utf8(t).is_ok(),
                _ => false,
            })
            .collect();
        let reals = index
            .rows
            .values()
            .filter(|(column, _)| matches!(column, Col::Real(_)))
            .count();
        let (answered, sure) = index.check(&shuffled(targets));
        // Beside a REAL an integer's lookup can't tell whether it is alone, and falls back.
        assert!(sure - answered <= reals, "{answered} answered of {sure}");
        assert!(sure > 8_000, "{sure} lookups the rows answer");
    }

    /// Do: look keys up from two threads, each with a reader of its own, while a third inserts
    /// thousands of them and splits the pages they route through. Expect: a key written before a
    /// lookup began is found, or the lookup falls back; one never written is never found
    /// (`AC-NS.2.1`); and with the writer done, the same readers find every key.
    #[test]
    fn a_secondary_lookup_beside_a_writer_never_misses_what_was_written_before_it() {
        let index = Index::of(Vec::new());
        let keys = shuffled((0..6_000i64).map(|i| i * 977).collect::<Vec<_>>());
        let written = AtomicU64::new(0);
        let probe = |d: &mut Descender, key: i64| {
            let row = index_key(&Col::Int(key), key);
            index
                .tree
                .probe_secondary_unique_prefix_optimistic(
                    &index.pool,
                    d,
                    SecondaryTarget::Int(key),
                    &index_key(&Col::Int(key), i64::MIN),
                    |cell| {
                        if cell == row {
                            PrefixMatch::Match(key)
                        } else {
                            PrefixMatch::NoMatch
                        }
                    },
                )
                .unwrap()
        };
        std::thread::scope(|s| {
            for reader in 0..2usize {
                let (keys, written, probe) = (&keys, &written, &probe);
                s.spawn(move || {
                    let mut d = Descender::new();
                    let mut at = reader;
                    loop {
                        let done = written.load(Ordering::Acquire) as usize;
                        if done > 0 {
                            at = (at + 7_919) % done;
                            let key = keys[at];
                            assert_ne!(probe(&mut d, key), SecondaryPrefixProbe::Absent, "{key}");
                            assert!(!matches!(
                                probe(&mut d, key + 1),
                                SecondaryPrefixProbe::UniqueRowid(_)
                            ));
                        }
                        if done == keys.len() {
                            break;
                        }
                    }
                    for &key in keys {
                        assert_eq!(probe(&mut d, key), SecondaryPrefixProbe::UniqueRowid(key));
                    }
                });
            }
            let mut d = Descender::new();
            for (n, &key) in (1u64..).zip(&keys) {
                index
                    .tree
                    .put(&index.pool, &mut d, &index_key(&Col::Int(key), key), &[])
                    .unwrap();
                written.store(n, Ordering::Release);
            }
        });
    }

    /// Do: keep one reader through thousands of inserts that split the leaves and inner pages it
    /// has routed through. Expect: every lookup between them answers as the rows do then
    /// (`AC-NS.2.1`).
    #[test]
    fn a_secondary_readers_cached_prefixes_follow_splits() {
        let mut index = Index::of(Vec::new());
        let mut d = Descender::new();
        let columns = shuffled((0..5_000i64).map(|i| i * 977).collect::<Vec<_>>());
        for (n, &column) in columns.iter().enumerate() {
            assert_eq!(
                index.probe(&mut d, &Col::Int(column)),
                SecondaryPrefixProbe::Absent
            );
            index.add(Col::Int(column), column);
            for held in [column, columns[n / 2]] {
                assert_eq!(
                    index.probe(&mut d, &Col::Int(held)),
                    SecondaryPrefixProbe::UniqueRowid(held)
                );
            }
        }
        for &column in &columns {
            index.probe(&mut d, &Col::Int(column));
        }
        // Every inner page is held now: a separator's prefix, child and frame hint are 20 bytes,
        // all of them counted as the reader's memory, and never a tree's worth of leaves.
        let stats = index.tree.verify_structure(&index.pool).unwrap();
        let separators = usize::try_from(stats.leaf_pages - 1).unwrap();
        assert!(stats.height > 1 && separators > 20, "{stats:?}");
        let held = d.heap_bytes();
        assert!(
            held >= 20 * separators,
            "{held} bytes for {separators} separators"
        );
        assert!(
            held < 8 * columns.len(),
            "{held} bytes: a key's prefix each"
        );
    }
}
