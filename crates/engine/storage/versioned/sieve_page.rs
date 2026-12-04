//! Amphora: zero-lock `SIEVE` / `S3-FIFO` frame eviction and the LeanStore B-link page format
//! (`docs/CONCURRENCY_DESIGN_PT2.md` Item 6.3 and §13.1 Risk #5).
//!
//! Eviction. Every frame carries its eviction state in [`FrameMeta`], alone on its cache lines: a
//! hit only reads the `visited` bit (and the `S3-FIFO` frequency) and stores it only when it was
//! clear, so a hot frame costs no lock and no cache-line write ([`sieve_touch`]). The single
//! evictor owns an [`EvictionRing`]: the frames' queue order kept as index links in flat arrays,
//! so removing a victim and admitting a frame at the head move no entries and allocate nothing.
//! `SIEVE` (Zhang et al., "SIEVE is Simpler than LRU", NSDI 2024) sweeps one hand from the tail
//! toward the head, clearing visited bits and evicting the first unvisited frame; `S3-FIFO` (Yang
//! et al., "FIFO queues are all you need for cache eviction", SOSP 2023) filters new pages through
//! a small FIFO of a tenth of the frames, promotes the ones hit there into the main FIFO, and
//! remembers the small FIFO's victims in a ghost ring as large as the main FIFO, so a page that
//! returns while remembered enters the main FIFO directly. The policy is switched both ways in
//! place ([`EvictionRing::switch_policy`]).
//!
//! A scan examines at most twice as many frames as are resident: the first pass follows the
//! policy, the second takes a frame no one pins whatever its history (`SIEVE` the first its hand
//! reaches, `S3-FIFO` the one hit least). `S3-FIFO` looks at each frame of its small FIFO at most
//! once a scan. A dirty victim is not evicted: the scan names it
//! ([`EvictDecision::KickDirtyWriteback`]) for the caller to write back, pinned until clean;
//! `S3-FIFO` names the first one its first pass passed over only when that pass found no clean
//! victim. A pool whose every frame stays pinned through both passes is refused with
//! [`LimboError::Busy`]; the scan never spins.
//!
//! Page. A LeanStore B-link page (Alhomssi, Haubenschild and Leis, "The Evolution of LeanStore",
//! BTW 2023), kinds `3` (leaf) and `4` (inner) beside [`super::page`]'s `1` and `2`: the page's
//! immutable lower (inclusive) and upper (exclusive) fence keys, the common prefix of the two
//! stripped from every key on the page, an 8-byte [`KeySlot`] per cell carrying the first four
//! bytes after the prefix as a big-endian integer, and sixteen of those heads sampled evenly
//! across the slots in one 64-byte line ([`LeanPageHeader::hints`]) that narrow a search before
//! it touches a slot. Heads, hints and prefix truncation are used only under orders that compare
//! bytes ([`KeyOrder::bytewise`]); under `NOCASE` and `RTRIM` the page keeps whole keys and
//! searches with the collation itself.
//!
//! Layout, little-endian: the header ([`LeanPageHeader`], `repr(C)`, 104 bytes), the slots in key
//! order growing up from it, free space, then the fences and cells growing down from the page's
//! end. A cell is its suffix's length and its value's length, each a `u16`, then the two.

use crate::error::LimboError;
use crate::storage::versioned::page::PAGE_SIZE;
use crate::sync::atomic::{AtomicBool, AtomicU32, AtomicU8, Ordering};
use crate::Result;
use std::cmp::Ordering as KeyOrdering;
use std::collections::HashMap;
use std::mem::{offset_of, size_of};

/// Set in a frame's pin word while the evictor holds it: taken only when no pin is held, and
/// refusing pins until the frame is admitted again.
pub(crate) const CLAIMED: u32 = 0x8000_0000;

/// The most pins a frame holds at once: every bit of the pin word below [`CLAIMED`].
pub(crate) const MAX_PINS: u32 = 0x7FFF_FFFF;

/// `S3-FIFO`'s access counter saturates at three: two bits per object (Yang et al., SOSP 2023,
/// §4).
const FREQ_CAP: u8 = 3;

/// The share of the frames `S3-FIFO`'s small FIFO holds: one in ten, the paper's evaluated size
/// (Yang et al., SOSP 2023, §4 and §5).
const SMALL_SHARE: u32 = 10;

/// Marks `visited` hot: a load, and a store only when the bit was clear, so a frame that is
/// already hot takes no write to its line.
#[inline]
pub fn sieve_touch(visited: &AtomicBool) {
    if !visited.load(Ordering::Relaxed) {
        visited.store(true, Ordering::Relaxed);
    }
}

/// Zero-lock `SIEVE` + `S3-FIFO` frame hit update: performs zero stores once hot.
#[inline]
pub(crate) fn touch_meta(visited: &AtomicBool, freq: &AtomicU8) {
    sieve_touch(visited);
    let cur = freq.load(Ordering::Relaxed);
    if cur < FREQ_CAP {
        if let Some(next) = cur.checked_add(1) {
            freq.store(next, Ordering::Relaxed);
        }
    }
}

/// One frame's eviction state, alone on its 128-byte lines like `seqlock_pool`'s frames: x86_64's
/// adjacent-line prefetcher pulls 64-byte lines in pairs, and Apple Silicon's lines are 128 bytes.
#[repr(C, align(128))]
pub struct FrameMeta {
    visited: AtomicBool,
    freq: AtomicU8,
    dirty: AtomicBool,
    pins: AtomicU32,
}

impl FrameMeta {
    /// A frame holding no page: claimed, so it refuses pins until a page is admitted into it.
    fn empty() -> Self {
        Self {
            visited: AtomicBool::new(false),
            freq: AtomicU8::new(0),
            dirty: AtomicBool::new(false),
            pins: AtomicU32::new(CLAIMED),
        }
    }

    fn touch(&self) {
        touch_meta(&self.visited, &self.freq);
    }

    fn pinned(&self) -> bool {
        self.pins.load(Ordering::Acquire) != 0
    }

    /// Takes the frame for eviction when no pin is held: one attempt, never a loop.
    fn try_claim(&self) -> bool {
        self.pins
            .compare_exchange(0, CLAIMED, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
    }

    /// Clears [`CLAIMED`] so readers may pin the frame again; `Release` publishes any metadata
    /// reset written before the claim ends.
    fn release_claim(&self) {
        self.pins.fetch_and(!CLAIMED, Ordering::Release);
    }
}

/// A frame held by its reader or writer: never chosen by a scan while this lives.
pub struct FramePin<'f> {
    meta: &'f FrameMeta,
}

impl FramePin<'_> {
    /// Marks the pinned frame's page changed since it was last written.
    pub fn mark_dirty(&self) {
        self.meta.dirty.store(true, Ordering::Release);
    }
}

impl Drop for FramePin<'_> {
    fn drop(&mut self) {
        self.meta.pins.fetch_sub(1, Ordering::Release);
    }
}

/// Every frame's [`FrameMeta`], shared by readers (touch, pin) and the evictor.
pub struct FrameTable {
    frames: Box<[FrameMeta]>,
}

impl FrameTable {
    /// `frame_count` frames, none visited or dirty, each refusing pins until a page is admitted
    /// into it; refused for zero frames.
    pub fn new(frame_count: u32) -> Result<Self> {
        if frame_count == 0 {
            return Err(LimboError::InvalidArgument(
                "frame table: a pool needs at least one frame".to_string(),
            ));
        }
        Ok(Self {
            frames: (0..frame_count).map(|_| FrameMeta::empty()).collect(),
        })
    }

    /// How many frames the table holds.
    pub fn len(&self) -> usize {
        self.frames.len()
    }

    /// Whether the table holds no frame: never, as [`FrameTable::new`] refuses zero frames.
    pub fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    fn meta(&self, frame: u32) -> Result<&FrameMeta> {
        usize::try_from(frame)
            .ok()
            .and_then(|at| self.frames.get(at))
            .ok_or_else(|| no_frame(frame))
    }

    /// Records a hit on `frame`: no lock, and no store when it is already hot.
    pub fn touch(&self, frame: u32) -> Result<()> {
        self.meta(frame)?.touch();
        Ok(())
    }

    /// Pins `frame`; refused with [`LimboError::Busy`], the pin word unwritten, while the frame
    /// holds no page or a scan holds it for eviction, or when it already holds [`MAX_PINS`]. The
    /// exchange is retried only after another pin, unpin or claim changed the word in between.
    pub fn pin(&self, frame: u32) -> Result<FramePin<'_>> {
        let meta = self.meta(frame)?;
        let mut cur = meta.pins.load(Ordering::Acquire);
        loop {
            if cur & CLAIMED != 0 || cur == MAX_PINS {
                return Err(LimboError::Busy);
            }
            let next = cur.checked_add(1).ok_or(LimboError::Busy)?;
            match meta
                .pins
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Ok(FramePin { meta }),
                Err(seen) => {
                    cur = seen;
                    std::hint::spin_loop();
                }
            }
        }
    }

    /// Marks `frame`'s page written back.
    pub fn mark_clean(&self, frame: u32) -> Result<()> {
        self.meta(frame)?.dirty.store(false, Ordering::Release);
        Ok(())
    }
}

fn no_frame(frame: u32) -> LimboError {
    LimboError::InvalidArgument(format!("eviction: no frame {frame}"))
}

fn ring_broken(what: &str) -> LimboError {
    LimboError::InternalError(format!("eviction ring: {what}"))
}

/// Which policy chooses victims.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvictionPolicy {
    /// One FIFO swept by `SIEVE`'s hand.
    Sieve,
    /// `S3-FIFO`: a small entry FIFO, a main FIFO and a ghost ring.
    S3Fifo,
}

/// What a scan decided.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvictDecision {
    /// `frame_idx` holds no page any more: claimed, out of every queue, refusing pins until
    /// [`EvictionRing::admit`] puts a page in it.
    Evict { frame_idx: u32 },
    /// `frame_idx` is the victim but dirty: write it back (pinned meanwhile), then scan again.
    KickDirtyWriteback { frame_idx: u32 },
}

/// Work every scan did, counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EvictStats {
    /// Scans run.
    pub scans: u64,
    /// Frames examined, across every scan.
    pub steps: u64,
    /// The most frames one scan examined.
    pub max_scan_steps: u64,
    /// Scans that evicted a frame.
    pub evictions: u64,
    /// Scans that named a dirty victim.
    pub dirty_kicks: u64,
    /// Scans refused because every frame stayed pinned.
    pub busy: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Queue {
    Free,
    Sieve,
    Small,
    Main,
}

#[derive(Clone, Copy)]
struct Link {
    newer: Option<u32>,
    older: Option<u32>,
    queue: Queue,
    page: u64,
}

#[derive(Clone, Copy, Default)]
struct Fifo {
    head: Option<u32>,
    tail: Option<u32>,
    len: u32,
}

/// Internal per-frame metadata view allowing [`EvictionRing`] to drive both [`FrameTable`] and
/// live buffer pools (`seqlock_pool::SlabPool`, `pool::Pool`) through one eviction engine.
pub(crate) trait FrameMetaView {
    fn frame_count(&self) -> usize;
    fn reset_on_admit(&mut self, frame: u32) -> Result<()>;
    fn carry_to_sieve(&mut self, frame: u32) -> Result<()>;
    fn carry_to_s3fifo(&mut self, frame: u32) -> Result<()>;
    fn is_pinned(&mut self, frame: u32) -> Result<bool>;
    fn visited(&self, frame: u32) -> Result<bool>;
    fn clear_visited(&mut self, frame: u32) -> Result<()>;
    fn freq(&self, frame: u32) -> Result<u8>;
    fn set_freq(&mut self, frame: u32, freq: u8) -> Result<()>;
    fn try_claim(&mut self, frame: u32) -> Result<bool>;
    fn release_claim(&mut self, frame: u32) -> Result<()>;
    fn is_dirty(&self, frame: u32) -> Result<bool>;
}

struct TableView<'a>(&'a FrameTable);

impl FrameMetaView for TableView<'_> {
    fn frame_count(&self) -> usize {
        self.0.len()
    }

    fn reset_on_admit(&mut self, frame: u32) -> Result<()> {
        let meta = self.0.meta(frame)?;
        meta.visited.store(false, Ordering::Relaxed);
        meta.freq.store(0, Ordering::Relaxed);
        meta.dirty.store(false, Ordering::Release);
        meta.release_claim();
        Ok(())
    }

    fn carry_to_sieve(&mut self, frame: u32) -> Result<()> {
        let meta = self.0.meta(frame)?;
        let hit = meta.freq.swap(0, Ordering::Relaxed) > 0;
        meta.visited.store(hit, Ordering::Relaxed);
        Ok(())
    }

    fn carry_to_s3fifo(&mut self, frame: u32) -> Result<()> {
        let meta = self.0.meta(frame)?;
        let hit = meta.visited.swap(false, Ordering::Relaxed);
        meta.freq.store(u8::from(hit), Ordering::Relaxed);
        Ok(())
    }

    fn is_pinned(&mut self, frame: u32) -> Result<bool> {
        Ok(self.0.meta(frame)?.pinned())
    }

    fn visited(&self, frame: u32) -> Result<bool> {
        Ok(self.0.meta(frame)?.visited.load(Ordering::Relaxed))
    }

    fn clear_visited(&mut self, frame: u32) -> Result<()> {
        self.0.meta(frame)?.visited.store(false, Ordering::Relaxed);
        Ok(())
    }

    fn freq(&self, frame: u32) -> Result<u8> {
        Ok(self.0.meta(frame)?.freq.load(Ordering::Relaxed))
    }

    fn set_freq(&mut self, frame: u32, freq: u8) -> Result<()> {
        self.0.meta(frame)?.freq.store(freq, Ordering::Relaxed);
        Ok(())
    }

    fn try_claim(&mut self, frame: u32) -> Result<bool> {
        Ok(self.0.meta(frame)?.try_claim())
    }

    fn release_claim(&mut self, frame: u32) -> Result<()> {
        self.0.meta(frame)?.release_claim();
        Ok(())
    }

    fn is_dirty(&self, frame: u32) -> Result<bool> {
        Ok(self.0.meta(frame)?.dirty.load(Ordering::Acquire))
    }
}

/// The pages `S3-FIFO`'s small FIFO evicted most recently, as many as the main FIFO holds: a
/// ring of page numbers and their positions, never more entries than the ring's slots.
struct Ghost {
    pages: Vec<Option<u64>>,
    next: usize,
    members: HashMap<u64, usize>,
}

impl Ghost {
    fn new(capacity: usize) -> Self {
        Self {
            pages: vec![None; capacity],
            next: 0,
            members: HashMap::with_capacity(capacity),
        }
    }

    fn empty() -> Self {
        Self {
            pages: Vec::new(),
            next: 0,
            members: HashMap::new(),
        }
    }

    fn grow_capacity(&mut self, new_cap: usize) -> Result<()> {
        let old_len = self.pages.len();
        if new_cap <= old_len {
            return Ok(());
        }
        let extra = new_cap.saturating_sub(old_len);
        self.pages
            .try_reserve(extra)
            .map_err(|_| LimboError::OutOfMemory)?;
        let member_extra = new_cap.saturating_sub(self.members.len());
        self.members
            .try_reserve(member_extra)
            .map_err(|_| LimboError::OutOfMemory)?;
        self.pages.resize(new_cap, None);
        if self.next < old_len && old_len > 0 {
            self.next = old_len;
        }
        Ok(())
    }

    fn remember(&mut self, page: u64) {
        let at = self.next;
        let Some(slot) = self.pages.get_mut(at) else {
            return;
        };
        if let Some(old) = slot.replace(page) {
            if self.members.get(&old) == Some(&at) {
                self.members.remove(&old);
            }
        }
        self.members.insert(page, at);
        self.next = at
            .checked_add(1)
            .filter(|next| *next < self.pages.len())
            .unwrap_or(0);
    }

    fn take(&mut self, page: u64) -> bool {
        let Some(at) = self.members.remove(&page) else {
            return false;
        };
        if let Some(slot) = self.pages.get_mut(at) {
            *slot = None;
        }
        true
    }

    fn forget_all(&mut self) {
        self.pages.iter_mut().for_each(|slot| *slot = None);
        self.members.clear();
        self.next = 0;
    }
}

/// The evictor's queues over a [`FrameTable`]'s frames; one owner mutates it.
pub struct EvictionRing {
    policy: EvictionPolicy,
    links: Vec<Link>,
    sieve: Fifo,
    hand: Option<u32>,
    small: Fifo,
    main: Fifo,
    small_target: u32,
    ghost: Ghost,
    stats: EvictStats,
}

impl EvictionRing {
    /// Queues for `frame_count` frames, all free, choosing victims by `policy`.
    pub fn new(policy: EvictionPolicy, frame_count: u32) -> Result<Self> {
        if frame_count == 0 {
            return Err(LimboError::InvalidArgument(
                "eviction ring: a pool needs at least one frame".to_string(),
            ));
        }
        let small_target = frame_count.checked_div(SMALL_SHARE).unwrap_or(0).max(1);
        let main_target = frame_count.saturating_sub(small_target).max(1);
        let ghost = usize::try_from(main_target).map_err(|_| LimboError::IntegerOverflow)?;
        let free = Link {
            newer: None,
            older: None,
            queue: Queue::Free,
            page: 0,
        };
        let count = usize::try_from(frame_count).map_err(|_| LimboError::IntegerOverflow)?;
        Ok(Self {
            policy,
            links: vec![free; count],
            sieve: Fifo::default(),
            hand: None,
            small: Fifo::default(),
            main: Fifo::default(),
            small_target,
            ghost: Ghost::new(ghost),
            stats: EvictStats::default(),
        })
    }

    /// Empty growable ring (0 bytes allocated until frames are grown lazily by a buffer pool).
    pub(crate) fn new_growable(policy: EvictionPolicy) -> Self {
        Self {
            policy,
            links: Vec::new(),
            sieve: Fifo::default(),
            hand: None,
            small: Fifo::default(),
            main: Fifo::default(),
            small_target: 1,
            ghost: Ghost::empty(),
            stats: EvictStats::default(),
        }
    }

    /// Extends the ring lazily to cover `frame_count` frames, updating `S3-FIFO` targets.
    pub(crate) fn grow_to(&mut self, frame_count: u32) -> Result<()> {
        let target_len = usize::try_from(frame_count).map_err(|_| LimboError::IntegerOverflow)?;
        if target_len <= self.links.len() {
            return Ok(());
        }
        let small_target = frame_count.checked_div(SMALL_SHARE).unwrap_or(0).max(1);
        let main_target = frame_count.saturating_sub(small_target).max(1);
        let ghost_cap = usize::try_from(main_target).map_err(|_| LimboError::IntegerOverflow)?;
        let extra = target_len.saturating_sub(self.links.len());
        self.links
            .try_reserve(extra)
            .map_err(|_| LimboError::OutOfMemory)?;
        self.ghost.grow_capacity(ghost_cap)?;
        let free = Link {
            newer: None,
            older: None,
            queue: Queue::Free,
            page: 0,
        };
        self.links.resize(target_len, free);
        self.small_target = small_target;
        Ok(())
    }

    /// Number of frame slots currently tracked by the ring.
    pub(crate) fn frame_count(&self) -> usize {
        self.links.len()
    }

    /// Page number last stored on `frame_idx` (remains readable immediately after `Evict`).
    pub(crate) fn last_page(&self, frame_idx: u32) -> Option<u64> {
        let idx = usize::try_from(frame_idx).ok()?;
        self.links.get(idx).map(|link| link.page)
    }

    /// The policy choosing victims now.
    pub fn policy(&self) -> EvictionPolicy {
        self.policy
    }

    /// The work counted so far.
    pub fn stats(&self) -> EvictStats {
        self.stats
    }

    /// How many frames hold a page.
    pub fn resident(&self) -> u32 {
        match self.policy {
            EvictionPolicy::Sieve => self.sieve.len,
            EvictionPolicy::S3Fifo => self.small.len.saturating_add(self.main.len),
        }
    }

    fn check_view(&self, frame_count: usize) -> Result<()> {
        if frame_count != self.links.len() {
            return Err(LimboError::InvalidArgument(format!(
                "eviction ring of {} frames given a table of {}",
                self.links.len(),
                frame_count
            )));
        }
        Ok(())
    }

    fn link(&self, frame: u32) -> Result<&Link> {
        usize::try_from(frame)
            .ok()
            .and_then(|at| self.links.get(at))
            .ok_or_else(|| no_frame(frame))
    }

    fn link_mut(&mut self, frame: u32) -> Result<&mut Link> {
        usize::try_from(frame)
            .ok()
            .and_then(|at| self.links.get_mut(at))
            .ok_or_else(|| no_frame(frame))
    }

    fn fifo(&self, queue: Queue) -> Result<Fifo> {
        match queue {
            Queue::Sieve => Ok(self.sieve),
            Queue::Small => Ok(self.small),
            Queue::Main => Ok(self.main),
            Queue::Free => Err(ring_broken("the free frames are not a queue")),
        }
    }

    fn fifo_mut(&mut self, queue: Queue) -> Result<&mut Fifo> {
        match queue {
            Queue::Sieve => Ok(&mut self.sieve),
            Queue::Small => Ok(&mut self.small),
            Queue::Main => Ok(&mut self.main),
            Queue::Free => Err(ring_broken("the free frames are not a queue")),
        }
    }

    fn push_head(&mut self, queue: Queue, frame: u32) -> Result<()> {
        let fifo = self.fifo(queue)?;
        let link = self.link_mut(frame)?;
        if link.queue != Queue::Free {
            return Err(ring_broken("a frame queued twice"));
        }
        link.queue = queue;
        link.newer = None;
        link.older = fifo.head;
        if let Some(old_head) = fifo.head {
            self.link_mut(old_head)?.newer = Some(frame);
        }
        let fifo = self.fifo_mut(queue)?;
        fifo.head = Some(frame);
        if fifo.tail.is_none() {
            fifo.tail = Some(frame);
        }
        fifo.len = fifo.len.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        Ok(())
    }

    fn unlink(&mut self, frame: u32) -> Result<()> {
        let link = *self.link(frame)?;
        match link.newer {
            Some(newer) => self.link_mut(newer)?.older = link.older,
            None => self.fifo_mut(link.queue)?.head = link.older,
        }
        match link.older {
            Some(older) => self.link_mut(older)?.newer = link.newer,
            None => self.fifo_mut(link.queue)?.tail = link.newer,
        }
        let fifo = self.fifo_mut(link.queue)?;
        fifo.len = fifo
            .len
            .checked_sub(1)
            .ok_or_else(|| ring_broken("a queue's count fell below zero"))?;
        let link = self.link_mut(frame)?;
        link.queue = Queue::Free;
        link.newer = None;
        link.older = None;
        Ok(())
    }

    fn requeue(&mut self, from: Queue, to: Queue, frame: u32) -> Result<()> {
        if self.link(frame)?.queue != from {
            return Err(ring_broken("a frame moved from a queue it is not in"));
        }
        self.unlink(frame)?;
        self.push_head(to, frame)
    }

    /// Puts `page` in `frame_idx`, a frame no queue holds (never used, or just evicted): it
    /// enters at the head unvisited, clean and unpinned, `S3-FIFO` sending it to the main FIFO
    /// when its ghost remembers `page`.
    pub fn admit(&mut self, frames: &FrameTable, frame_idx: u32, page: u64) -> Result<()> {
        self.admit_with(&mut TableView(frames), frame_idx, page)
    }

    /// Pool-internal [`Self::admit`] over any [`FrameMetaView`].
    pub(crate) fn admit_with(
        &mut self,
        frames: &mut impl FrameMetaView,
        frame_idx: u32,
        page: u64,
    ) -> Result<()> {
        self.check_view(frames.frame_count())?;
        if self.link(frame_idx)?.queue != Queue::Free {
            return Err(LimboError::InvalidArgument(format!(
                "eviction ring: frame {frame_idx} already holds a page"
            )));
        }
        frames.reset_on_admit(frame_idx)?;
        self.link_mut(frame_idx)?.page = page;
        let queue = match self.policy {
            EvictionPolicy::Sieve => Queue::Sieve,
            EvictionPolicy::S3Fifo if self.ghost.take(page) => Queue::Main,
            EvictionPolicy::S3Fifo => Queue::Small,
        };
        self.push_head(queue, frame_idx)
    }

    /// Removes `frame_idx` from whichever queue holds it (for external reclamation or after a
    /// dirty write-back kick), advancing `SIEVE`'s hand when needed and optionally remembering a
    /// small-FIFO page in the ghost. Returns `None` if the frame is already free.
    pub(crate) fn remove(&mut self, frame_idx: u32, remember_ghost: bool) -> Result<Option<u64>> {
        let Some(link) = usize::try_from(frame_idx)
            .ok()
            .and_then(|at| self.links.get(at))
            .copied()
        else {
            return Ok(None);
        };
        if link.queue == Queue::Free {
            return Ok(None);
        }
        if self.hand == Some(frame_idx) {
            self.hand = self
                .sieve_next(frame_idx)?
                .filter(|next| *next != frame_idx);
        }
        self.unlink(frame_idx)?;
        if remember_ghost && link.queue == Queue::Small {
            self.ghost.remember(link.page);
        }
        Ok(Some(link.page))
    }

    /// Whether `frame_idx` currently resides in any eviction queue (not `Queue::Free`).
    #[must_use]
    pub(crate) fn is_resident(&self, frame_idx: u32) -> bool {
        usize::try_from(frame_idx)
            .ok()
            .and_then(|at| self.links.get(at))
            .is_some_and(|link| link.queue != Queue::Free)
    }

    /// Completes eviction of a dirty frame returned by [`EvictDecision::KickDirtyWriteback`]
    /// once its caller has written it back clean.
    pub(crate) fn remove_kicked(&mut self, frame_idx: u32) -> Result<Option<u64>> {
        let removed = self.remove(frame_idx, true)?;
        if removed.is_some() {
            self.stats.evictions = self.stats.evictions.saturating_add(1);
        }
        Ok(removed)
    }

    /// Switches the policy in place, keeping every resident frame: `SIEVE`'s queue becomes the
    /// main FIFO in the same order, and `S3-FIFO`'s main then small FIFOs become `SIEVE`'s queue.
    /// Each frame's history is carried into the new policy's terms and the old policy's state
    /// cleared: `SIEVE` never lowers a frequency and `S3-FIFO` never clears a visited bit, so
    /// either left as it was would count hits the hand already passed.
    pub fn switch_policy(&mut self, frames: &FrameTable, policy: EvictionPolicy) -> Result<()> {
        self.switch_policy_with(&mut TableView(frames), policy)
    }

    /// Pool-internal [`Self::switch_policy`] over any [`FrameMetaView`].
    pub(crate) fn switch_policy_with(
        &mut self,
        frames: &mut impl FrameMetaView,
        policy: EvictionPolicy,
    ) -> Result<()> {
        self.check_view(frames.frame_count())?;
        let moves: &[(Queue, Queue)] = match (self.policy, policy) {
            (EvictionPolicy::Sieve, EvictionPolicy::Sieve)
            | (EvictionPolicy::S3Fifo, EvictionPolicy::S3Fifo) => return Ok(()),
            (EvictionPolicy::Sieve, EvictionPolicy::S3Fifo) => &[(Queue::Sieve, Queue::Main)],
            (EvictionPolicy::S3Fifo, EvictionPolicy::Sieve) => {
                &[(Queue::Main, Queue::Sieve), (Queue::Small, Queue::Sieve)]
            }
        };
        for &(from, to) in moves {
            let mut left = self.fifo(from)?.len;
            while left > 0 {
                let tail = self
                    .fifo(from)?
                    .tail
                    .ok_or_else(|| ring_broken("a queue counted more frames than it links"))?;
                self.requeue(from, to, tail)?;
                left = left.saturating_sub(1);
            }
        }
        for idx in 0..self.links.len() {
            let Some(link) = self.links.get(idx) else {
                continue;
            };
            if link.queue == Queue::Free {
                continue;
            }
            let frame = u32::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
            match policy {
                EvictionPolicy::Sieve => frames.carry_to_sieve(frame)?,
                EvictionPolicy::S3Fifo => frames.carry_to_s3fifo(frame)?,
            }
        }
        self.hand = None;
        self.ghost.forget_all();
        self.policy = policy;
        Ok(())
    }

    /// Chooses a victim in at most twice as many steps as there are resident frames.
    pub fn evict(&mut self, frames: &FrameTable) -> Result<EvictDecision> {
        self.evict_with(&mut TableView(frames))
    }

    /// Pool-internal [`Self::evict`] over any [`FrameMetaView`].
    pub(crate) fn evict_with(&mut self, frames: &mut impl FrameMetaView) -> Result<EvictDecision> {
        self.check_view(frames.frame_count())?;
        let mut steps = 0u64;
        let outcome = match self.policy {
            EvictionPolicy::Sieve => self.evict_sieve(frames, &mut steps),
            EvictionPolicy::S3Fifo => self.evict_s3fifo(frames, &mut steps),
        };
        let stats = &mut self.stats;
        stats.scans = stats.scans.saturating_add(1);
        stats.steps = stats.steps.saturating_add(steps);
        stats.max_scan_steps = stats.max_scan_steps.max(steps);
        match &outcome {
            Ok(EvictDecision::Evict { .. }) => stats.evictions = stats.evictions.saturating_add(1),
            Ok(EvictDecision::KickDirtyWriteback { .. }) => {
                stats.dirty_kicks = stats.dirty_kicks.saturating_add(1);
            }
            Err(LimboError::Busy) => stats.busy = stats.busy.saturating_add(1),
            Err(_) => {}
        }
        outcome
    }

    /// The frame after `frame` toward the head, the tail after the head.
    fn sieve_next(&self, frame: u32) -> Result<Option<u32>> {
        Ok(self.link(frame)?.newer.or(self.sieve.tail))
    }

    fn evict_sieve(
        &mut self,
        frames: &mut impl FrameMetaView,
        steps: &mut u64,
    ) -> Result<EvictDecision> {
        let resident = u64::from(self.sieve.len);
        let budget = resident.saturating_mul(2);
        let mut cursor = self.hand.or(self.sieve.tail);
        let mut first_dirty: Option<(u32, Option<u32>)> = None;
        while *steps < budget {
            let Some(frame) = cursor else {
                break;
            };
            let forced = *steps >= resident;
            *steps = steps.saturating_add(1);
            let next = self.sieve_next(frame)?;
            if frames.is_pinned(frame)? {
                cursor = next;
                continue;
            }
            if !forced && frames.visited(frame)? {
                frames.clear_visited(frame)?;
                cursor = next;
                continue;
            }
            if !frames.try_claim(frame)? {
                cursor = next;
                continue;
            }
            if frames.is_dirty(frame)? {
                frames.release_claim(frame)?;
                first_dirty.get_or_insert((frame, next));
                cursor = next;
                continue;
            }
            self.hand = next.filter(|next| *next != frame);
            self.unlink(frame)?;
            return Ok(EvictDecision::Evict { frame_idx: frame });
        }
        if let Some((frame_idx, hand_next)) = first_dirty {
            self.hand = hand_next;
            return Ok(EvictDecision::KickDirtyWriteback { frame_idx });
        }
        self.hand = cursor;
        Err(LimboError::Busy)
    }

    /// The first pass follows `S3-FIFO` for at most as many steps as there are resident frames,
    /// looking at each frame of the small FIFO at most once; a frame it cannot take (pinned,
    /// dirty, or pinned in a race with the claim) goes to its queue's head. When the first pass
    /// finds no clean victim, the second pass takes the coldest clean unpinned frame, naming a
    /// dirty victim only when no clean unpinned frame exists.
    fn evict_s3fifo(
        &mut self,
        frames: &mut impl FrameMetaView,
        steps: &mut u64,
    ) -> Result<EvictDecision> {
        let resident = u64::from(self.small.len.saturating_add(self.main.len));
        let mut small_looks = self.small.len;
        while *steps < resident {
            let from_small =
                small_looks > 0 && (self.small.len >= self.small_target || self.main.len == 0);
            let queue = if from_small {
                Queue::Small
            } else {
                Queue::Main
            };
            let Some(frame) = self.fifo(queue)?.tail else {
                break;
            };
            *steps = steps.saturating_add(1);
            if from_small {
                small_looks = small_looks.saturating_sub(1);
            }
            if frames.is_pinned(frame)? {
                self.requeue(queue, queue, frame)?;
                continue;
            }
            let freq = frames.freq(frame)?;
            if let Some(less) = freq.checked_sub(1) {
                if from_small {
                    frames.set_freq(frame, 0)?;
                } else {
                    frames.set_freq(frame, less)?;
                }
                self.requeue(queue, Queue::Main, frame)?;
                continue;
            }
            match self.take(frames, queue, frame)? {
                Taken::Evicted => return Ok(EvictDecision::Evict { frame_idx: frame }),
                Taken::Dirty | Taken::Pinned => self.requeue(queue, queue, frame)?,
            }
        }
        self.evict_coldest(frames, steps, resident)
    }

    /// The second pass: of the frames no one pins, the first clean one with the fewest hits (or
    /// the coldest dirty one when none is clean) from the small FIFO's tail through the main
    /// FIFO's head, in at most `resident` steps.
    fn evict_coldest(
        &mut self,
        frames: &mut impl FrameMetaView,
        steps: &mut u64,
        resident: u64,
    ) -> Result<EvictDecision> {
        let mut coldest: Option<((bool, u8), Queue, u32)> = None;
        let mut looked = 0u64;
        'scan: for queue in [Queue::Small, Queue::Main] {
            let mut cursor = self.fifo(queue)?.tail;
            while let Some(frame) = cursor {
                if looked >= resident {
                    break 'scan;
                }
                looked = looked.saturating_add(1);
                *steps = steps.saturating_add(1);
                cursor = self.link(frame)?.newer;
                if frames.is_pinned(frame)? {
                    continue;
                }
                let rank = (frames.is_dirty(frame)?, frames.freq(frame)?);
                if coldest.is_none_or(|(least, _, _)| rank < least) {
                    coldest = Some((rank, queue, frame));
                    if rank == (false, 0) {
                        break 'scan;
                    }
                }
            }
        }
        let Some((_, queue, frame)) = coldest else {
            return Err(LimboError::Busy);
        };
        match self.take(frames, queue, frame)? {
            Taken::Evicted => Ok(EvictDecision::Evict { frame_idx: frame }),
            Taken::Dirty => Ok(EvictDecision::KickDirtyWriteback { frame_idx: frame }),
            Taken::Pinned => Err(LimboError::Busy),
        }
    }

    /// Claims `frame` and takes it out of `queue`, remembering a small-FIFO page in the ghost;
    /// a frame not taken stays where it is.
    fn take(&mut self, frames: &mut impl FrameMetaView, queue: Queue, frame: u32) -> Result<Taken> {
        if !frames.try_claim(frame)? {
            return Ok(Taken::Pinned);
        }
        if frames.is_dirty(frame)? {
            frames.release_claim(frame)?;
            return Ok(Taken::Dirty);
        }
        let page = self.link(frame)?.page;
        self.unlink(frame)?;
        if queue == Queue::Small {
            self.ghost.remember(page);
        }
        Ok(Taken::Evicted)
    }
}

/// What became of a frame a scan tried to take.
enum Taken {
    /// Claimed and out of its queue.
    Evicted,
    /// Dirty: claimed and let go, still queued.
    Dirty,
    /// A pin raced the claim.
    Pinned,
}

/// The page kind byte of a LeanStore leaf.
pub const LEAN_LEAF: u8 = 3;
/// The page kind byte of a LeanStore inner page.
pub const LEAN_INNER: u8 = 4;

/// How many key heads the header samples: as many `u32`s as fill one 64-byte line.
pub const HINT_COUNT: usize = 16;

/// A LeanStore page's header, as it lies at the page's start (little-endian).
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeanPageHeader {
    /// [`LEAN_LEAF`] or [`LEAN_INNER`].
    pub kind: u8,
    /// 0 for a leaf, one more for each inner level above.
    pub level: u8,
    /// [`PageFlags`]: which fences the page has, and the key order it was written under.
    pub flags: u16,
    /// Cells on the page.
    pub slot_count: u16,
    /// Bytes not used by slots, cells or fences, including holes between cells.
    pub free_bytes: u16,
    /// Where the lower fence's bytes lie.
    pub lower_fence_off: u16,
    /// The lower fence's length.
    pub lower_fence_len: u16,
    /// Where the upper fence's bytes lie.
    pub upper_fence_off: u16,
    /// The upper fence's length.
    pub upper_fence_len: u16,
    /// The bytes every key on the page starts with, stripped from its cells: the fences' common
    /// prefix under a bytewise order, 0 otherwise.
    pub prefix_len: u16,
    /// Where the fences and cells begin.
    pub data_start: u16,
    /// Zero: the bytes `repr(C)` would otherwise pad before `right_sibling`.
    pub reserved: u32,
    /// The page to the right on the same level, 0 for none.
    pub right_sibling: u64,
    /// An inner page's child for keys below its first key.
    pub first_child: u64,
    /// Key heads sampled evenly across the slots.
    pub hints: [u32; HINT_COUNT],
}

/// A cell's slot: its key's head, where it lies, and its flags.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeySlot {
    /// The four bytes after the page's prefix as a big-endian integer, zero-padded; 0 under an
    /// order that does not compare bytes.
    pub key_head: u32,
    /// Where the cell begins.
    pub cell_off: u16,
    /// [`CellFlags`].
    pub cell_flags: u16,
}

const _: [(); 64] = [(); size_of::<[u32; HINT_COUNT]>()];
const _: [(); 8] = [(); size_of::<KeySlot>()];
const _: [(); 104] = [(); size_of::<LeanPageHeader>()];
const _: [(); 24] = [(); offset_of!(LeanPageHeader, right_sibling)];
const _: [(); 40] = [(); offset_of!(LeanPageHeader, hints)];

const HEADER_BYTES: usize = size_of::<LeanPageHeader>();
const SLOT_BYTES: usize = size_of::<KeySlot>();
/// A cell's two `u16` lengths.
const CELL_HEADER: usize = 2 * size_of::<u16>();
/// The bytes cells, slots and fences share.
const USABLE: usize = PAGE_SIZE - HEADER_BYTES;
/// Three cells' slots and lengths: the overhead in [`lean_max_inline_cell`]'s bound.
const SPLIT_OVERHEAD: usize = 3 * (SLOT_BYTES + CELL_HEADER);
/// Hints narrow a search only on pages holding more than twice as many slots as hints, as
/// LeanStore's `BTreeNode::searchHint` does.
const HINTED_SLOTS: usize = 2 * HINT_COUNT;
/// The gaps the hints divide the slots into.
const HINT_GAPS: usize = HINT_COUNT + 1;

const OFF_KIND: usize = offset_of!(LeanPageHeader, kind);
const OFF_LEVEL: usize = offset_of!(LeanPageHeader, level);
const OFF_FLAGS: usize = offset_of!(LeanPageHeader, flags);
const OFF_COUNT: usize = offset_of!(LeanPageHeader, slot_count);
const OFF_FREE: usize = offset_of!(LeanPageHeader, free_bytes);
const OFF_LOWER_OFF: usize = offset_of!(LeanPageHeader, lower_fence_off);
const OFF_LOWER_LEN: usize = offset_of!(LeanPageHeader, lower_fence_len);
const OFF_UPPER_OFF: usize = offset_of!(LeanPageHeader, upper_fence_off);
const OFF_UPPER_LEN: usize = offset_of!(LeanPageHeader, upper_fence_len);
const OFF_PREFIX: usize = offset_of!(LeanPageHeader, prefix_len);
const OFF_DATA: usize = offset_of!(LeanPageHeader, data_start);
const OFF_RESERVED: usize = offset_of!(LeanPageHeader, reserved);
const OFF_RIGHT: usize = offset_of!(LeanPageHeader, right_sibling);
const OFF_FIRST: usize = offset_of!(LeanPageHeader, first_child);
const OFF_HINTS: usize = offset_of!(LeanPageHeader, hints);

/// The most `key.len() + value.len()` a cell carries inline on a page whose prefix is
/// `prefix_len`; a larger value goes to overflow ([`CellFlags::OVERFLOW`]).
///
/// A split of a full page plus one cell gives each half at most half the bytes, one cell
/// straddling the middle, and two fence keys, each a key the page took: with `x` this limit and
/// a cell at most `x - prefix_len` bytes plus its slot and lengths (`c`), each half fits when
/// `(USABLE + c) / 2 + c + 2x <= USABLE`, that is `3c + 4x <= USABLE`, so
/// `x <= (USABLE + 3 prefix_len - 3 (slot + lengths)) / 7`.
pub const fn lean_max_inline_cell(prefix_len: usize) -> usize {
    USABLE
        .saturating_add(prefix_len.saturating_mul(3))
        .saturating_sub(SPLIT_OVERHEAD)
        / 7
}

/// The longest key any page takes, whatever its prefix: a key a split posts as a separator must
/// fit, with its 8-byte child, a fenceless inner page, whose prefix is empty.
pub const LEAN_MAX_KEY: usize = lean_max_inline_cell(0).saturating_sub(size_of::<u64>());

/// A cell's flags, opaque to the page.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CellFlags(u16);

impl CellFlags {
    /// The row has versions older than the cell's.
    pub const VERSIONED: CellFlags = CellFlags(1);
    /// The cell's version is the row's removal.
    pub const REMOVED: CellFlags = CellFlags(1 << 1);
    /// The value is a reference to overflow pages.
    pub const OVERFLOW: CellFlags = CellFlags(1 << 2);
    const ALL: u16 = 0b111;

    /// No flag set.
    pub const fn empty() -> Self {
        CellFlags(0)
    }

    /// Both flag sets.
    pub const fn union(self, other: CellFlags) -> Self {
        CellFlags(self.0 | other.0)
    }

    /// Whether every flag of `other` is set.
    pub const fn contains(self, other: CellFlags) -> bool {
        self.0 & other.0 == other.0
    }

    /// The flags' bits.
    pub const fn bits(self) -> u16 {
        self.0
    }

    fn parse(bits: u16) -> Result<Self> {
        if bits & !Self::ALL != 0 {
            return Err(corrupt("a cell flag no version knows"));
        }
        Ok(CellFlags(bits))
    }
}

/// A page's header flags.
pub struct PageFlags;

impl PageFlags {
    /// The page has a lower fence; without one it starts at the least key.
    pub const HAS_LOWER: u16 = 1;
    /// The page has an upper fence; without one it is its level's rightmost.
    pub const HAS_UPPER: u16 = 1 << 1;
    const ORDER_UTF8: u16 = 0x10;
    const ORDER_NOCASE: u16 = 0x20;
    const ORDER_RTRIM: u16 = 0x30;
    const ORDER_DESCENDING: u16 = 0x40;
    const ORDER_MASK: u16 = 0x70;
    const ALL: u16 = Self::HAS_LOWER | Self::HAS_UPPER | Self::ORDER_MASK;
}

/// A collation keys are compared under.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Collation {
    /// Bytes compared as unsigned integers (SQLite `BINARY`).
    Binary,
    /// UTF-8 text in code point order, which is UTF-8's byte order (RFC 3629 §1; PostgreSQL's
    /// `C` collation); keys that are not UTF-8 are refused.
    Utf8,
    /// ASCII letters folded to lower case, then bytes, a NUL both keys hold at one place ending
    /// the comparison there, then lengths (SQLite `NOCASE`, `sqlite3StrNICmp`).
    NoCase,
    /// Trailing spaces ignored, then bytes (SQLite `RTRIM`).
    Rtrim,
}

/// The order of a page's keys: a collation, ascending or descending.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyOrder {
    /// How two keys compare.
    pub collation: Collation,
    /// Whether the order is reversed (`DESC`).
    pub descending: bool,
}

impl KeyOrder {
    /// Ascending `collation`.
    pub const fn ascending(collation: Collation) -> Self {
        Self {
            collation,
            descending: false,
        }
    }

    /// Descending `collation`.
    pub const fn descending(collation: Collation) -> Self {
        Self {
            collation,
            descending: true,
        }
    }

    /// Whether the order is the bytes' order or its reverse, so key heads, hints and prefix
    /// truncation agree with it.
    pub const fn bytewise(&self) -> bool {
        matches!(self.collation, Collation::Binary | Collation::Utf8)
    }

    /// How `a` compares with `b`.
    pub fn compare(&self, a: &[u8], b: &[u8]) -> KeyOrdering {
        let ascending = match self.collation {
            Collation::Binary | Collation::Utf8 => a.cmp(b),
            Collation::NoCase => nocase(a, b),
            Collation::Rtrim => trim_spaces(a).cmp(trim_spaces(b)),
        };
        self.direct(ascending)
    }

    fn direct(&self, ascending: KeyOrdering) -> KeyOrdering {
        if self.descending {
            ascending.reverse()
        } else {
            ascending
        }
    }

    fn code(&self) -> u16 {
        let collation = match self.collation {
            Collation::Binary => 0,
            Collation::Utf8 => PageFlags::ORDER_UTF8,
            Collation::NoCase => PageFlags::ORDER_NOCASE,
            Collation::Rtrim => PageFlags::ORDER_RTRIM,
        };
        if self.descending {
            collation | PageFlags::ORDER_DESCENDING
        } else {
            collation
        }
    }

    fn accepts(&self, key: &[u8]) -> Result<()> {
        if self.collation == Collation::Utf8 && std::str::from_utf8(key).is_err() {
            return Err(LimboError::InvalidArgument(
                "lean page: a key under a UTF-8 collation is not UTF-8".to_string(),
            ));
        }
        Ok(())
    }
}

/// `translate/collate.rs`'s `nocase_cmp` over bytes, so a page orders keys as SQL compares them.
fn nocase(a: &[u8], b: &[u8]) -> KeyOrdering {
    for (x, y) in a.iter().zip(b) {
        let (x, y) = (x.to_ascii_lowercase(), y.to_ascii_lowercase());
        if x != y {
            return x.cmp(&y);
        }
        if x == 0 {
            break;
        }
    }
    a.len().cmp(&b.len())
}

fn trim_spaces(key: &[u8]) -> &[u8] {
    let end = key
        .iter()
        .rposition(|b| *b != b' ')
        .map_or(0, |last| last.saturating_add(1));
    key.get(..end).unwrap_or(key)
}

/// Which kind a page is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeanKind {
    /// Keys and their values.
    Leaf,
    /// Keys and the children for keys from them.
    Inner,
}

impl LeanKind {
    const fn byte(self) -> u8 {
        match self {
            LeanKind::Leaf => LEAN_LEAF,
            LeanKind::Inner => LEAN_INNER,
        }
    }

    fn parse(byte: u8) -> Result<Self> {
        match byte {
            LEAN_LEAF => Ok(LeanKind::Leaf),
            LEAN_INNER => Ok(LeanKind::Inner),
            _ => Err(corrupt("a kind that is not a LeanStore page")),
        }
    }

    /// Whether a page of this kind may sit at `level` with `first_child`: a leaf at level 0
    /// without a child, an inner page above it.
    const fn holds(self, level: u8, first_child: u64) -> bool {
        match self {
            LeanKind::Leaf => level == 0 && first_child == 0,
            LeanKind::Inner => level > 0,
        }
    }
}

/// A seek's comparison.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeekOp {
    /// The last key before.
    Lt,
    /// The last key at or before.
    Le,
    /// The key itself.
    Eq,
    /// The first key at or after.
    Ge,
    /// The first key after.
    Gt,
}

/// Whether a put took effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Put {
    /// The page holds the cell.
    Done,
    /// The page has no room: split it ([`LeanPage::split`]) and put again.
    Full,
}

/// A cell to place during a split.
#[derive(Clone, Copy, Debug)]
pub struct NewCell<'a> {
    /// Its whole key.
    pub key: &'a [u8],
    /// Its value (a child's number, little-endian, on an inner page).
    pub value: &'a [u8],
    /// Its flags.
    pub flags: CellFlags,
}

/// What a split made: the right half and the key that separates the halves.
pub struct Split {
    /// The right half's lower fence and the left half's upper fence.
    pub separator: Vec<u8>,
    /// The right half.
    pub right: LeanPage,
}

fn corrupt(what: &str) -> LimboError {
    LimboError::Corrupt(format!("lean page: {what}"))
}

fn field<const N: usize>(p: &[u8], at: usize) -> Result<[u8; N]> {
    let end = at.checked_add(N).ok_or(LimboError::IntegerOverflow)?;
    p.get(at..end)
        .and_then(|b| b.try_into().ok())
        .ok_or_else(|| corrupt("a field past the page"))
}

fn put_field(p: &mut [u8], at: usize, bytes: &[u8]) -> Result<()> {
    let end = at
        .checked_add(bytes.len())
        .ok_or(LimboError::IntegerOverflow)?;
    p.get_mut(at..end)
        .ok_or_else(|| corrupt("a field past the page"))?
        .copy_from_slice(bytes);
    Ok(())
}

fn to_u16(v: usize) -> Result<u16> {
    u16::try_from(v).map_err(|_| LimboError::IntegerOverflow)
}

fn lcp(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// The four bytes of `suffix` from its start as a big-endian integer, zero-padded: a smaller head
/// means a smaller suffix, an equal one says nothing.
fn head_of(suffix: &[u8]) -> u32 {
    let mut head = [0u8; 4];
    head.iter_mut().zip(suffix).for_each(|(h, s)| *h = *s);
    u32::from_be_bytes(head)
}

/// A fence's bytes after the page's prefix, which every key on the page shares with it: a key
/// compares with the fence as its own bytes after the prefix compare with these.
fn after_prefix(fence: Option<&[u8]>, prefix_len: usize) -> Result<Option<&[u8]>> {
    fence
        .map(|f| {
            f.get(prefix_len..)
                .ok_or_else(|| corrupt("a fence shorter than the prefix"))
        })
        .transpose()
}

/// The bits in one word of an [`Occupancy`].
const WORD_BITS: usize = 64;

/// The bytes of a page claimed by fences and cells so far, one bit each, on the stack.
struct Occupancy([u64; PAGE_SIZE / WORD_BITS]);

impl Default for Occupancy {
    fn default() -> Self {
        Self([0; PAGE_SIZE / WORD_BITS])
    }
}

impl Occupancy {
    /// Claims bytes `start..end`, refused as corrupt when another fence or cell holds one.
    fn claim(&mut self, start: usize, end: usize) -> Result<()> {
        for byte in start..end {
            let word = self
                .0
                .get_mut(byte / WORD_BITS)
                .ok_or_else(|| corrupt("a cell past the page"))?;
            let shift = u32::try_from(byte % WORD_BITS).map_err(|_| LimboError::IntegerOverflow)?;
            let bit = 1u64.checked_shl(shift).ok_or(LimboError::IntegerOverflow)?;
            if *word & bit != 0 {
                return Err(corrupt("cells or fences that overlap"));
            }
            *word |= bit;
        }
        Ok(())
    }
}

/// A LeanStore B-link page: its bytes and the order its keys are kept in.
#[derive(Clone)]
pub struct LeanPage {
    bytes: Box<[u8; PAGE_SIZE]>,
    order: KeyOrder,
}

/// Where a search key stands against a page whose keys all start with the page's prefix.
enum Probe<'k> {
    /// Before every key.
    Below,
    /// After every key.
    Above,
    /// Its bytes after the prefix, and their head.
    Suffix(&'k [u8], u32),
}

impl LeanPage {
    /// An empty page of `kind` at `level` covering keys from `lower` (inclusive, the least key
    /// when `None`) up to `upper` (exclusive, past the greatest when `None`); refused for a leaf
    /// above level 0 or with a first child, an inner page at level 0, or a fence longer than
    /// [`LEAN_MAX_KEY`].
    pub fn new(
        kind: LeanKind,
        level: u8,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        first_child: u64,
        order: KeyOrder,
    ) -> Result<Self> {
        if !kind.holds(level, first_child) {
            return Err(LimboError::InvalidArgument(format!(
                "lean page: a {kind:?} page at level {level} with first child {first_child}"
            )));
        }
        if let (Some(lower), Some(upper)) = (lower, upper) {
            if order.compare(lower, upper) != KeyOrdering::Less {
                return Err(LimboError::InvalidArgument(
                    "lean page: a lower fence not below its upper fence".to_string(),
                ));
            }
        }
        let prefix = match (lower, upper) {
            (Some(lower), Some(upper)) if order.bytewise() => lcp(lower, upper),
            _ => 0,
        };
        for fence in [lower, upper].into_iter().flatten() {
            order.accepts(fence)?;
            if fence.len() > LEAN_MAX_KEY {
                return Err(LimboError::TooBig);
            }
        }
        let mut page = Self {
            bytes: Box::new([0u8; PAGE_SIZE]),
            order,
        };
        let mut flags = order.code();
        let mut data_start = PAGE_SIZE;
        let mut fence_at = |fence: Option<&[u8]>, flag: u16, p: &mut Self| -> Result<(u16, u16)> {
            let Some(fence) = fence else {
                return Ok((0, 0));
            };
            flags |= flag;
            data_start = data_start
                .checked_sub(fence.len())
                .ok_or(LimboError::IntegerOverflow)?;
            put_field(p.bytes.as_mut_slice(), data_start, fence)?;
            Ok((to_u16(data_start)?, to_u16(fence.len())?))
        };
        let (lower_off, lower_len) = fence_at(lower, PageFlags::HAS_LOWER, &mut page)?;
        let (upper_off, upper_len) = fence_at(upper, PageFlags::HAS_UPPER, &mut page)?;
        let free = data_start
            .checked_sub(HEADER_BYTES)
            .ok_or(LimboError::IntegerOverflow)?;
        let header = LeanPageHeader {
            kind: kind.byte(),
            level,
            flags,
            slot_count: 0,
            free_bytes: to_u16(free)?,
            lower_fence_off: lower_off,
            lower_fence_len: lower_len,
            upper_fence_off: upper_off,
            upper_fence_len: upper_len,
            prefix_len: to_u16(prefix)?,
            data_start: to_u16(data_start)?,
            reserved: 0,
            right_sibling: 0,
            first_child,
            hints: [0; HINT_COUNT],
        };
        page.write_header(&header)?;
        Ok(page)
    }

    /// Reads a page from `bytes`, refused as corrupt unless it is exactly a page this code writes
    /// under `order`: its header, fences, slots and cells checked once here, so every read after
    /// trusts them.
    pub fn from_bytes(bytes: &[u8], order: KeyOrder) -> Result<Self> {
        let bytes: [u8; PAGE_SIZE] = bytes
            .try_into()
            .map_err(|_| corrupt("a page that is not PAGE_SIZE bytes"))?;
        let page = Self {
            bytes: Box::new(bytes),
            order,
        };
        page.validate()?;
        Ok(page)
    }

    fn validate(&self) -> Result<()> {
        let header = self.header()?;
        let kind = LeanKind::parse(header.kind)?;
        if header.flags & !PageFlags::ALL != 0 {
            return Err(corrupt("a header flag no version knows"));
        }
        if header.flags & PageFlags::ORDER_MASK != self.order.code() {
            return Err(corrupt("a page written under another key order"));
        }
        if header.reserved != 0 {
            return Err(corrupt("reserved header bytes set"));
        }
        if !kind.holds(header.level, header.first_child) {
            return Err(corrupt("a kind, level and first child no page has"));
        }
        let data_start = usize::from(header.data_start);
        let slots_end = self.slots_end()?;
        if slots_end > data_start || data_start > PAGE_SIZE {
            return Err(corrupt("slots past the cells"));
        }
        let mut used = Occupancy::default();
        let lower = self.checked_fence(
            &header,
            PageFlags::HAS_LOWER,
            (header.lower_fence_off, header.lower_fence_len),
            &mut used,
        )?;
        let upper = self.checked_fence(
            &header,
            PageFlags::HAS_UPPER,
            (header.upper_fence_off, header.upper_fence_len),
            &mut used,
        )?;
        if let (Some(lower), Some(upper)) = (lower, upper) {
            if self.order.compare(lower, upper) != KeyOrdering::Less {
                return Err(corrupt("a lower fence not below its upper fence"));
            }
        }
        let prefix_len = usize::from(header.prefix_len);
        let expected = match (lower, upper) {
            (Some(lower), Some(upper)) if self.order.bytewise() => lcp(lower, upper),
            _ => 0,
        };
        if prefix_len != expected {
            return Err(corrupt("a prefix that is not its fences' common prefix"));
        }
        let prefix = self.prefix()?;
        let lower_rest = after_prefix(lower, prefix_len)?;
        let upper_rest = after_prefix(upper, prefix_len)?;
        let mut key = [0u8; LEAN_MAX_KEY];
        key.get_mut(..prefix_len)
            .ok_or_else(|| corrupt("a prefix past the max key"))?
            .copy_from_slice(prefix);
        let mut cells = 0usize;
        let mut previous: Option<&[u8]> = None;
        for i in 0..self.count()? {
            let slot = self.slot_raw(i)?;
            CellFlags::parse(slot.cell_flags)?;
            let off = usize::from(slot.cell_off);
            if off < data_start {
                return Err(corrupt("a cell before the cells begin"));
            }
            let (suffix, value, len) = self.cell_at(slot.cell_off)?;
            used.claim(
                off,
                off.checked_add(len).ok_or(LimboError::IntegerOverflow)?,
            )?;
            cells = cells.checked_add(len).ok_or(LimboError::IntegerOverflow)?;
            if kind == LeanKind::Inner && value.len() != size_of::<u64>() {
                return Err(corrupt("a child that is not eight bytes"));
            }
            let key_len = prefix_len
                .checked_add(suffix.len())
                .ok_or(LimboError::IntegerOverflow)?;
            let logical = key_len
                .checked_add(value.len())
                .ok_or(LimboError::IntegerOverflow)?;
            if key_len > LEAN_MAX_KEY || logical > lean_max_inline_cell(prefix_len) {
                return Err(corrupt("a cell larger than a page takes"));
            }
            let head = if self.order.bytewise() {
                head_of(suffix)
            } else {
                0
            };
            if slot.key_head != head {
                return Err(corrupt("a key head that is not its key's"));
            }
            if self.order.collation == Collation::Utf8 {
                key.get_mut(prefix_len..key_len)
                    .ok_or_else(|| corrupt("a key past the max key"))?
                    .copy_from_slice(suffix);
                let whole = key.get(..key_len).unwrap_or_default();
                if std::str::from_utf8(whole).is_err() {
                    return Err(corrupt("a key under a UTF-8 collation that is not UTF-8"));
                }
            }
            let in_order = match (previous, lower_rest) {
                (Some(previous), _) => self.order.compare(previous, suffix) == KeyOrdering::Less,
                (None, Some(lower)) => match kind {
                    LeanKind::Leaf => self.order.compare(suffix, lower) != KeyOrdering::Less,
                    LeanKind::Inner => self.order.compare(suffix, lower) == KeyOrdering::Greater,
                },
                (None, None) => true,
            };
            if !in_order {
                return Err(corrupt("keys out of order or outside the lower fence"));
            }
            previous = Some(suffix);
        }
        if let (Some(last), Some(upper)) = (previous, upper_rest) {
            if self.order.compare(last, upper) != KeyOrdering::Less {
                return Err(corrupt("a key at or past the upper fence"));
            }
        }
        let fences = [lower, upper]
            .into_iter()
            .flatten()
            .try_fold(0usize, |sum, f| sum.checked_add(f.len()))
            .ok_or(LimboError::IntegerOverflow)?;
        let free = PAGE_SIZE
            .checked_sub(slots_end)
            .and_then(|n| n.checked_sub(fences))
            .and_then(|n| n.checked_sub(cells))
            .ok_or_else(|| corrupt("cells and fences larger than the page"))?;
        if usize::from(header.free_bytes) != free {
            return Err(corrupt("a free count that is not the page's"));
        }
        if header.hints != self.sampled_hints()? {
            return Err(corrupt("hints that are not the slots' heads"));
        }
        Ok(())
    }

    /// A fence's bytes once its header fields are checked: an absent fence has offset and length
    /// 0, a present one lies among the cells, its bytes claimed in `used`; under a UTF-8
    /// collation it is UTF-8, and it is no longer than a key.
    fn checked_fence(
        &self,
        header: &LeanPageHeader,
        flag: u16,
        (off, len): (u16, u16),
        used: &mut Occupancy,
    ) -> Result<Option<&[u8]>> {
        if header.flags & flag == 0 {
            if off != 0 || len != 0 {
                return Err(corrupt("an absent fence with an offset or a length"));
            }
            return Ok(None);
        }
        let start = usize::from(off);
        let end = start
            .checked_add(usize::from(len))
            .ok_or(LimboError::IntegerOverflow)?;
        if start < usize::from(header.data_start) || end > PAGE_SIZE {
            return Err(corrupt("a fence outside the cells"));
        }
        used.claim(start, end)?;
        let fence = self
            .bytes
            .get(start..end)
            .ok_or_else(|| corrupt("a fence past the page"))?;
        if fence.len() > LEAN_MAX_KEY || self.order.accepts(fence).is_err() {
            return Err(corrupt("a fence no page takes"));
        }
        Ok(Some(fence))
    }

    /// The page's bytes.
    pub fn as_bytes(&self) -> &[u8; PAGE_SIZE] {
        &self.bytes
    }

    /// The order the page's keys are kept in.
    pub fn order(&self) -> KeyOrder {
        self.order
    }

    /// The page's header, decoded.
    pub fn header(&self) -> Result<LeanPageHeader> {
        let p = self.bytes.as_slice();
        let u16_at = |at| field::<2>(p, at).map(u16::from_le_bytes);
        let mut hints = [0u32; HINT_COUNT];
        for (i, hint) in hints.iter_mut().enumerate() {
            let at = i
                .checked_mul(4)
                .and_then(|o| o.checked_add(OFF_HINTS))
                .ok_or(LimboError::IntegerOverflow)?;
            *hint = u32::from_le_bytes(field::<4>(p, at)?);
        }
        Ok(LeanPageHeader {
            kind: u8::from_le_bytes(field::<1>(p, OFF_KIND)?),
            level: u8::from_le_bytes(field::<1>(p, OFF_LEVEL)?),
            flags: u16_at(OFF_FLAGS)?,
            slot_count: u16_at(OFF_COUNT)?,
            free_bytes: u16_at(OFF_FREE)?,
            lower_fence_off: u16_at(OFF_LOWER_OFF)?,
            lower_fence_len: u16_at(OFF_LOWER_LEN)?,
            upper_fence_off: u16_at(OFF_UPPER_OFF)?,
            upper_fence_len: u16_at(OFF_UPPER_LEN)?,
            prefix_len: u16_at(OFF_PREFIX)?,
            data_start: u16_at(OFF_DATA)?,
            reserved: u32::from_le_bytes(field::<4>(p, OFF_RESERVED)?),
            right_sibling: u64::from_le_bytes(field::<8>(p, OFF_RIGHT)?),
            first_child: u64::from_le_bytes(field::<8>(p, OFF_FIRST)?),
            hints,
        })
    }

    fn write_header(&mut self, h: &LeanPageHeader) -> Result<()> {
        let p = self.bytes.as_mut_slice();
        put_field(p, OFF_KIND, &[h.kind])?;
        put_field(p, OFF_LEVEL, &[h.level])?;
        put_field(p, OFF_FLAGS, &h.flags.to_le_bytes())?;
        put_field(p, OFF_COUNT, &h.slot_count.to_le_bytes())?;
        put_field(p, OFF_FREE, &h.free_bytes.to_le_bytes())?;
        put_field(p, OFF_LOWER_OFF, &h.lower_fence_off.to_le_bytes())?;
        put_field(p, OFF_LOWER_LEN, &h.lower_fence_len.to_le_bytes())?;
        put_field(p, OFF_UPPER_OFF, &h.upper_fence_off.to_le_bytes())?;
        put_field(p, OFF_UPPER_LEN, &h.upper_fence_len.to_le_bytes())?;
        put_field(p, OFF_PREFIX, &h.prefix_len.to_le_bytes())?;
        put_field(p, OFF_DATA, &h.data_start.to_le_bytes())?;
        put_field(p, OFF_RESERVED, &h.reserved.to_le_bytes())?;
        put_field(p, OFF_RIGHT, &h.right_sibling.to_le_bytes())?;
        put_field(p, OFF_FIRST, &h.first_child.to_le_bytes())?;
        for (i, hint) in h.hints.iter().enumerate() {
            let at = i
                .checked_mul(4)
                .and_then(|o| o.checked_add(OFF_HINTS))
                .ok_or(LimboError::IntegerOverflow)?;
            put_field(p, at, &hint.to_le_bytes())?;
        }
        Ok(())
    }

    fn get16(&self, at: usize) -> Result<u16> {
        field::<2>(self.bytes.as_slice(), at).map(u16::from_le_bytes)
    }

    fn set16(&mut self, at: usize, v: u16) -> Result<()> {
        put_field(self.bytes.as_mut_slice(), at, &v.to_le_bytes())
    }

    /// Which kind the page is.
    pub fn kind(&self) -> Result<LeanKind> {
        LeanKind::parse(u8::from_le_bytes(field::<1>(
            self.bytes.as_slice(),
            OFF_KIND,
        )?))
    }

    /// How many cells the page holds.
    pub fn count(&self) -> Result<usize> {
        self.get16(OFF_COUNT).map(usize::from)
    }

    /// The bytes every key on the page starts with.
    pub fn prefix(&self) -> Result<&[u8]> {
        let len = usize::from(self.get16(OFF_PREFIX)?);
        match self.lower_fence()? {
            Some(lower) => lower
                .get(..len)
                .ok_or_else(|| corrupt("a prefix longer than its fence")),
            None if len == 0 => Ok(&[]),
            None => Err(corrupt("a prefix without fences")),
        }
    }

    fn fence(&self, flag: u16, off_at: usize, len_at: usize) -> Result<Option<&[u8]>> {
        if self.get16(OFF_FLAGS)? & flag == 0 {
            return Ok(None);
        }
        let off = usize::from(self.get16(off_at)?);
        let end = off
            .checked_add(usize::from(self.get16(len_at)?))
            .ok_or(LimboError::IntegerOverflow)?;
        self.bytes
            .get(off..end)
            .map(Some)
            .ok_or_else(|| corrupt("a fence past the page"))
    }

    /// The least key the page may hold, `None` from the least key there is.
    pub fn lower_fence(&self) -> Result<Option<&[u8]>> {
        self.fence(PageFlags::HAS_LOWER, OFF_LOWER_OFF, OFF_LOWER_LEN)
    }

    /// The key the page's keys stay below, `None` on its level's rightmost page.
    pub fn upper_fence(&self) -> Result<Option<&[u8]>> {
        self.fence(PageFlags::HAS_UPPER, OFF_UPPER_OFF, OFF_UPPER_LEN)
    }

    /// The page to the right on the same level.
    pub fn right_sibling(&self) -> Result<Option<u64>> {
        let right = u64::from_le_bytes(field::<8>(self.bytes.as_slice(), OFF_RIGHT)?);
        Ok(if right == 0 { None } else { Some(right) })
    }

    /// Sets the page to the right on the same level.
    pub fn set_right_sibling(&mut self, right: Option<u64>) -> Result<()> {
        put_field(
            self.bytes.as_mut_slice(),
            OFF_RIGHT,
            &right.unwrap_or(0).to_le_bytes(),
        )
    }

    /// An inner page's child for keys below its first key.
    pub fn first_child(&self) -> Result<u64> {
        Ok(u64::from_le_bytes(field::<8>(
            self.bytes.as_slice(),
            OFF_FIRST,
        )?))
    }

    /// The sampled key heads.
    pub fn hints(&self) -> Result<[u32; HINT_COUNT]> {
        Ok(self.header()?.hints)
    }

    fn slots_end(&self) -> Result<usize> {
        self.count()?
            .checked_mul(SLOT_BYTES)
            .and_then(|n| n.checked_add(HEADER_BYTES))
            .ok_or(LimboError::IntegerOverflow)
    }

    fn slot_at(i: usize) -> Result<usize> {
        i.checked_mul(SLOT_BYTES)
            .and_then(|n| n.checked_add(HEADER_BYTES))
            .ok_or(LimboError::IntegerOverflow)
    }

    /// Slot `i`.
    pub fn slot(&self, i: usize) -> Result<KeySlot> {
        if i >= self.count()? {
            return Err(LimboError::InvalidArgument(format!(
                "lean page: no slot {i}"
            )));
        }
        self.slot_raw(i)
    }

    fn write_slot(&mut self, i: usize, slot: KeySlot) -> Result<()> {
        let at = Self::slot_at(i)?;
        let p = self.bytes.as_mut_slice();
        put_field(p, at, &slot.key_head.to_le_bytes())?;
        put_field(
            p,
            at.checked_add(4).ok_or(LimboError::IntegerOverflow)?,
            &slot.cell_off.to_le_bytes(),
        )?;
        put_field(
            p,
            at.checked_add(6).ok_or(LimboError::IntegerOverflow)?,
            &slot.cell_flags.to_le_bytes(),
        )
    }

    /// The suffix and value of the cell at `off`, and the cell's length.
    fn cell_at(&self, off: u16) -> Result<(&[u8], &[u8], usize)> {
        let off = usize::from(off);
        let p = self.bytes.as_slice();
        let suffix_len = usize::from(u16::from_le_bytes(field::<2>(p, off)?));
        let value_len = usize::from(u16::from_le_bytes(field::<2>(
            p,
            off.checked_add(2).ok_or(LimboError::IntegerOverflow)?,
        )?));
        let suffix_at = off
            .checked_add(CELL_HEADER)
            .ok_or(LimboError::IntegerOverflow)?;
        let value_at = suffix_at
            .checked_add(suffix_len)
            .ok_or(LimboError::IntegerOverflow)?;
        let end = value_at
            .checked_add(value_len)
            .ok_or(LimboError::IntegerOverflow)?;
        let suffix = p
            .get(suffix_at..value_at)
            .ok_or_else(|| corrupt("a key past the page"))?;
        let value = p
            .get(value_at..end)
            .ok_or_else(|| corrupt("a value past the page"))?;
        let len = end.checked_sub(off).ok_or(LimboError::IntegerOverflow)?;
        Ok((suffix, value, len))
    }

    /// Cell `i`'s key without the page's prefix.
    pub fn suffix(&self, i: usize) -> Result<&[u8]> {
        let slot = self.slot(i)?;
        Ok(self.cell_at(slot.cell_off)?.0)
    }

    /// Cell `i`'s whole key.
    pub fn key(&self, i: usize) -> Result<Vec<u8>> {
        let prefix = self.prefix()?;
        let suffix = self.suffix(i)?;
        let mut key = Vec::with_capacity(prefix.len().saturating_add(suffix.len()));
        key.extend_from_slice(prefix);
        key.extend_from_slice(suffix);
        Ok(key)
    }

    /// Cell `i`'s value.
    pub fn value(&self, i: usize) -> Result<&[u8]> {
        let slot = self.slot(i)?;
        Ok(self.cell_at(slot.cell_off)?.1)
    }

    /// Cell `i`'s flags.
    pub fn flags(&self, i: usize) -> Result<CellFlags> {
        CellFlags::parse(self.slot(i)?.cell_flags)
    }

    /// An inner page's child for keys from cell `i`'s key; refused on a leaf, which has no
    /// children.
    pub fn child(&self, i: usize) -> Result<u64> {
        if self.kind()? == LeanKind::Leaf {
            return Err(LimboError::InvalidArgument(
                "lean page: a leaf holds no child".to_string(),
            ));
        }
        let value: [u8; 8] = self
            .value(i)?
            .try_into()
            .map_err(|_| corrupt("a child that is not eight bytes"))?;
        Ok(u64::from_le_bytes(value))
    }

    /// Where `key` stands against the page's prefix.
    fn probe<'k>(&self, key: &'k [u8]) -> Result<Probe<'k>> {
        let prefix = self.prefix()?;
        if !self.order.bytewise() {
            return Ok(Probe::Suffix(key, 0));
        }
        let shared = lcp(key, prefix);
        if shared == prefix.len() {
            let suffix = key.get(shared..).unwrap_or_default();
            return Ok(Probe::Suffix(suffix, head_of(suffix)));
        }
        let below = match (key.get(shared), prefix.get(shared)) {
            (Some(k), Some(p)) => k < p,
            (None, _) => true,
            (Some(_), None) => false,
        };
        Ok(if below != self.order.descending {
            Probe::Below
        } else {
            Probe::Above
        })
    }

    /// How cell `i`'s key compares with the probed suffix and head.
    fn compare_at(&self, i: usize, suffix: &[u8], head: u32) -> Result<KeyOrdering> {
        let slot = self.slot(i)?;
        if self.order.bytewise() {
            let by_head = self.order.direct(slot.key_head.cmp(&head));
            if by_head != KeyOrdering::Equal {
                return Ok(by_head);
            }
            let cell = self.cell_at(slot.cell_off)?.0;
            return Ok(self.order.direct(cell.cmp(suffix)));
        }
        let cell = self.cell_at(slot.cell_off)?.0;
        Ok(self.order.compare(cell, suffix))
    }

    /// The slots a key with `head` lies among, narrowed by the hints: LeanStore's `searchHint`,
    /// used when the page holds more than twice as many slots as hints.
    fn window(&self, head: u32, count: usize) -> Result<(usize, usize)> {
        if !self.order.bytewise() || count <= HINTED_SLOTS {
            return Ok((0, count));
        }
        let hints = self.hints()?;
        let below = |hint: u32| self.order.direct(hint.cmp(&head)) == KeyOrdering::Less;
        let above = |hint: u32| self.order.direct(hint.cmp(&head)) == KeyOrdering::Greater;
        let first_not_below = hints.iter().position(|h| !below(*h)).unwrap_or(HINT_COUNT);
        let lo = match first_not_below.checked_sub(1) {
            Some(i) => hint_position(i, count)?
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?,
            None => 0,
        };
        let hi = match hints.iter().skip(first_not_below).position(|h| above(*h)) {
            Some(i) => hint_position(
                i.checked_add(first_not_below)
                    .ok_or(LimboError::IntegerOverflow)?,
                count,
            )?,
            None => count,
        };
        Ok((lo.min(count), hi.min(count).max(lo.min(count))))
    }

    /// `Ok(i)` when cell `i` holds `key`, or `Err(i)`: where `key` would go.
    pub fn search(&self, key: &[u8]) -> Result<std::result::Result<usize, usize>> {
        let count = self.count()?;
        let (suffix, head) = match self.probe(key)? {
            Probe::Below => return Ok(Err(0)),
            Probe::Above => return Ok(Err(count)),
            Probe::Suffix(suffix, head) => (suffix, head),
        };
        let (mut lo, mut hi) = self.window(head, count)?;
        while lo < hi {
            let mid = lo
                .checked_add(hi.checked_sub(lo).ok_or(LimboError::IntegerOverflow)? / 2)
                .ok_or(LimboError::IntegerOverflow)?;
            match self.compare_at(mid, suffix, head)? {
                KeyOrdering::Less => lo = mid.checked_add(1).ok_or(LimboError::IntegerOverflow)?,
                KeyOrdering::Greater => hi = mid,
                KeyOrdering::Equal => return Ok(Ok(mid)),
            }
        }
        Ok(Err(lo))
    }

    /// The cell a seek by `op` from `key` lands on, `None` past either end of the page.
    pub fn lookup(&self, key: &[u8], op: SeekOp) -> Result<Option<usize>> {
        let count = self.count()?;
        let found = self.search(key)?;
        let at = match (op, found) {
            (SeekOp::Eq, Ok(i)) | (SeekOp::Le, Ok(i)) | (SeekOp::Ge, Ok(i)) => Some(i),
            (SeekOp::Eq, Err(_)) => None,
            (SeekOp::Ge, Err(i)) => Some(i),
            (SeekOp::Gt, Ok(i)) => i.checked_add(1),
            (SeekOp::Gt, Err(i)) => Some(i),
            (SeekOp::Le, Err(i)) | (SeekOp::Lt, Ok(i)) | (SeekOp::Lt, Err(i)) => i.checked_sub(1),
        };
        Ok(at.filter(|i| *i < count))
    }

    /// An inner page's child for `key`; refused on a leaf, which has no children.
    pub fn route(&self, key: &[u8]) -> Result<u64> {
        if self.kind()? == LeanKind::Leaf {
            return Err(LimboError::InvalidArgument(
                "lean page: a leaf routes to no child".to_string(),
            ));
        }
        match self.lookup(key, SeekOp::Le)? {
            Some(i) => self.child(i),
            None => self.first_child(),
        }
    }

    fn check_entry(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.order.accepts(key)?;
        let kind = self.kind()?;
        let above_lower = |lower: &[u8]| match kind {
            LeanKind::Leaf => self.order.compare(key, lower) != KeyOrdering::Less,
            LeanKind::Inner => self.order.compare(key, lower) == KeyOrdering::Greater,
        };
        let in_range = self.lower_fence()?.is_none_or(above_lower)
            && self
                .upper_fence()?
                .is_none_or(|upper| self.order.compare(key, upper) == KeyOrdering::Less);
        if !in_range {
            return Err(LimboError::InvalidArgument(
                "lean page: a key outside the page's fences".to_string(),
            ));
        }
        if kind == LeanKind::Inner && value.len() != size_of::<u64>() {
            return Err(LimboError::InvalidArgument(format!(
                "lean page: an inner page's child of {} bytes, not 8",
                value.len()
            )));
        }
        Ok(())
    }

    fn check_key(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.check_entry(key, value)?;
        let prefix = usize::from(self.get16(OFF_PREFIX)?);
        check_cell_size(prefix, key.len(), value.len())
    }

    /// Puts a cell of `parts` (the key's bytes after the prefix, in pieces) and `value` at slot
    /// `at`, compacting first when the room is only in holes; `Full` without room.
    fn place(
        &mut self,
        at: usize,
        parts: [&[u8]; 2],
        value: &[u8],
        flags: CellFlags,
    ) -> Result<Put> {
        let need = cell_bytes(parts, value)?
            .checked_add(SLOT_BYTES)
            .ok_or(LimboError::IntegerOverflow)?;
        if need > usize::from(self.get16(OFF_FREE)?) {
            return Ok(Put::Full);
        }
        if need > self.gap()? {
            self.compact()?;
        }
        self.write_cell(at, parts, value, flags)
    }

    /// The free bytes between the slots and the cells.
    fn gap(&self) -> Result<usize> {
        usize::from(self.get16(OFF_DATA)?)
            .checked_sub(self.slots_end()?)
            .ok_or_else(|| corrupt("slots past the cells"))
    }

    /// Writes a cell into the gap and its slot at `at`, refused when the gap lacks room.
    fn write_cell(
        &mut self,
        at: usize,
        parts: [&[u8]; 2],
        value: &[u8],
        flags: CellFlags,
    ) -> Result<Put> {
        let [first, second] = parts;
        let suffix_len = first
            .len()
            .checked_add(second.len())
            .ok_or(LimboError::IntegerOverflow)?;
        let cell_len = cell_bytes(parts, value)?;
        let need = cell_len
            .checked_add(SLOT_BYTES)
            .ok_or(LimboError::IntegerOverflow)?;
        if need > self.gap()? {
            return Ok(Put::Full);
        }
        let free = usize::from(self.get16(OFF_FREE)?);
        let data_start = usize::from(self.get16(OFF_DATA)?)
            .checked_sub(cell_len)
            .ok_or_else(|| corrupt("no room the free count promised"))?;
        let p = self.bytes.as_mut_slice();
        put_field(p, data_start, &to_u16(suffix_len)?.to_le_bytes())?;
        let at_value_len = data_start
            .checked_add(2)
            .ok_or(LimboError::IntegerOverflow)?;
        put_field(p, at_value_len, &to_u16(value.len())?.to_le_bytes())?;
        let at_first = data_start
            .checked_add(CELL_HEADER)
            .ok_or(LimboError::IntegerOverflow)?;
        put_field(p, at_first, first)?;
        let at_second = at_first
            .checked_add(first.len())
            .ok_or(LimboError::IntegerOverflow)?;
        put_field(p, at_second, second)?;
        let at_value = at_second
            .checked_add(second.len())
            .ok_or(LimboError::IntegerOverflow)?;
        put_field(p, at_value, value)?;
        let count = self.count()?;
        if at > count {
            return Err(LimboError::InvalidArgument(format!(
                "lean page: no slot {at} to put a cell at"
            )));
        }
        let mut i = count;
        while i > at {
            let below = i.checked_sub(1).ok_or(LimboError::IntegerOverflow)?;
            self.write_slot(i, self.slot_raw(below)?)?;
            i = below;
        }
        let mut head_bytes = [0u8; 4];
        head_bytes
            .iter_mut()
            .zip(first.iter().chain(second))
            .for_each(|(h, s)| *h = *s);
        let key_head = if self.order.bytewise() {
            u32::from_be_bytes(head_bytes)
        } else {
            0
        };
        self.write_slot(
            at,
            KeySlot {
                key_head,
                cell_off: to_u16(data_start)?,
                cell_flags: flags.bits(),
            },
        )?;
        self.set16(
            OFF_COUNT,
            to_u16(count.checked_add(1).ok_or(LimboError::IntegerOverflow)?)?,
        )?;
        self.set16(OFF_DATA, to_u16(data_start)?)?;
        self.set16(
            OFF_FREE,
            to_u16(free.checked_sub(need).ok_or(LimboError::IntegerOverflow)?)?,
        )?;
        Ok(Put::Done)
    }

    /// Slot `i` without the count check: for moving slots while the count changes.
    fn slot_raw(&self, i: usize) -> Result<KeySlot> {
        let at = Self::slot_at(i)?;
        let p = self.bytes.as_slice();
        Ok(KeySlot {
            key_head: u32::from_le_bytes(field::<4>(p, at)?),
            cell_off: u16::from_le_bytes(field::<2>(
                p,
                at.checked_add(4).ok_or(LimboError::IntegerOverflow)?,
            )?),
            cell_flags: u16::from_le_bytes(field::<2>(
                p,
                at.checked_add(6).ok_or(LimboError::IntegerOverflow)?,
            )?),
        })
    }

    /// The hints the slots give: their heads at [`hint_position`]s, 0 under an order that does
    /// not compare bytes.
    fn sampled_hints(&self) -> Result<[u32; HINT_COUNT]> {
        let count = self.count()?;
        let mut hints = [0u32; HINT_COUNT];
        if count > 0 && self.order.bytewise() {
            for (i, hint) in hints.iter_mut().enumerate() {
                *hint = self.slot(hint_position(i, count)?)?.key_head;
            }
        }
        Ok(hints)
    }

    /// Rewrites the hints from the slots: once per operation that moves slots, after its last
    /// cell.
    fn rehint(&mut self) -> Result<()> {
        let hints = self.sampled_hints()?;
        for (i, hint) in hints.iter().enumerate() {
            let at = i
                .checked_mul(4)
                .and_then(|o| o.checked_add(OFF_HINTS))
                .ok_or(LimboError::IntegerOverflow)?;
            put_field(self.bytes.as_mut_slice(), at, &hint.to_le_bytes())?;
        }
        Ok(())
    }

    /// Inserts `key` with `value`: refused when the key is outside the fences, already on the
    /// page, or larger than [`lean_max_inline_cell`] allows; `Full` without room.
    pub fn insert(&mut self, key: &[u8], value: &[u8], flags: CellFlags) -> Result<Put> {
        self.check_key(key, value)?;
        let at = match self.search(key)? {
            Ok(_) => {
                return Err(LimboError::Constraint(
                    "lean page: the key is already on the page".to_string(),
                ));
            }
            Err(at) => at,
        };
        let prefix = usize::from(self.get16(OFF_PREFIX)?);
        let suffix = key
            .get(prefix..)
            .ok_or_else(|| corrupt("a key shorter than the page's prefix"))?;
        let put = self.place(at, [suffix, &[]], value, flags)?;
        if put == Put::Done {
            self.rehint()?;
        }
        Ok(put)
    }

    /// Replaces the value and flags of the row `key` names, keeping the key as stored (under
    /// `RTRIM` `key` may carry trailing spaces the stored key does not); refused when the key is
    /// not on the page, `Full` (the page unchanged) without room.
    pub fn update(&mut self, key: &[u8], value: &[u8], flags: CellFlags) -> Result<Put> {
        self.check_entry(key, value)?;
        let Ok(at) = self.search(key)? else {
            return Err(LimboError::InvalidArgument(
                "lean page: no such key to update".to_string(),
            ));
        };
        let slot = self.slot(at)?;
        let (suffix, old_value, old_len) = self.cell_at(slot.cell_off)?;
        let prefix_len = usize::from(self.get16(OFF_PREFIX)?);
        let stored_key_len = prefix_len
            .checked_add(suffix.len())
            .ok_or(LimboError::IntegerOverflow)?;
        check_cell_size(prefix_len, stored_key_len, value.len())?;
        if old_value.len() == value.len() {
            let value_at = usize::from(slot.cell_off)
                .checked_add(CELL_HEADER)
                .and_then(|n| n.checked_add(suffix.len()))
                .ok_or(LimboError::IntegerOverflow)?;
            put_field(self.bytes.as_mut_slice(), value_at, value)?;
            return self
                .write_slot(
                    at,
                    KeySlot {
                        cell_flags: flags.bits(),
                        ..slot
                    },
                )
                .map(|()| Put::Done);
        }
        let new_len = cell_bytes([suffix, &[]], value)?;
        let free = usize::from(self.get16(OFF_FREE)?);
        if new_len
            > free
                .checked_add(old_len)
                .ok_or(LimboError::IntegerOverflow)?
        {
            return Ok(Put::Full);
        }
        let stored = suffix.to_vec();
        self.remove_at(at)?;
        if self.place(at, [&stored, &[]], value, flags)? == Put::Full {
            return Err(corrupt("a cell that no longer fits the room it left"));
        }
        self.rehint()?;
        Ok(Put::Done)
    }

    /// Drops slot `at` and counts its cell's bytes free; the caller rewrites the hints.
    fn remove_at(&mut self, at: usize) -> Result<()> {
        let count = self.count()?;
        let slot = self.slot(at)?;
        let (_, _, len) = self.cell_at(slot.cell_off)?;
        let mut i = at;
        let last = count.checked_sub(1).ok_or(LimboError::IntegerOverflow)?;
        while i < last {
            let above = i.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            self.write_slot(i, self.slot(above)?)?;
            i = above;
        }
        let free = usize::from(self.get16(OFF_FREE)?)
            .checked_add(len)
            .and_then(|n| n.checked_add(SLOT_BYTES))
            .ok_or(LimboError::IntegerOverflow)?;
        self.set16(OFF_COUNT, to_u16(last)?)?;
        self.set16(OFF_FREE, to_u16(free)?)
    }

    /// Removes `key`'s cell; whether it was on the page.
    pub fn remove(&mut self, key: &[u8]) -> Result<bool> {
        match self.search(key)? {
            Ok(at) => {
                self.remove_at(at)?;
                self.rehint()?;
                Ok(true)
            }
            Err(_) => Ok(false),
        }
    }

    /// Rewrites the fences and cells together at the page's end, so every free byte is in one
    /// gap.
    pub fn compact(&mut self) -> Result<()> {
        let image = self.clone();
        let header = image.header()?;
        let lower = image.lower_fence()?;
        let upper = image.upper_fence()?;
        let mut fresh = LeanPage::new(
            LeanKind::parse(header.kind)?,
            header.level,
            lower,
            upper,
            header.first_child,
            self.order,
        )?;
        fresh.set_right_sibling(image.right_sibling()?)?;
        for i in 0..image.count()? {
            let slot = image.slot(i)?;
            let (suffix, value, _) = image.cell_at(slot.cell_off)?;
            let flags = CellFlags::parse(slot.cell_flags)?;
            if fresh.write_cell(i, [suffix, &[]], value, flags)? == Put::Full {
                return Err(corrupt("cells that no longer fit their page"));
            }
        }
        fresh.rehint()?;
        *self = fresh;
        Ok(())
    }

    /// Appends cell `i` of `self` to `fresh`, re-truncating its key to `fresh`'s prefix; `Full`
    /// when it does not fit or exceeds `fresh`'s inline limit.
    fn append_old(&self, fresh: &mut LeanPage, i: usize) -> Result<Put> {
        let old_prefix = self.prefix()?;
        let new_prefix = usize::from(fresh.get16(OFF_PREFIX)?);
        let slot = self.slot(i)?;
        let (suffix, value, _) = self.cell_at(slot.cell_off)?;
        let logical = old_prefix
            .len()
            .checked_add(suffix.len())
            .and_then(|n| n.checked_add(value.len()))
            .ok_or(LimboError::IntegerOverflow)?;
        if logical > lean_max_inline_cell(new_prefix) {
            return Ok(Put::Full);
        }
        let parts: [&[u8]; 2] = match new_prefix.checked_sub(old_prefix.len()) {
            Some(skip) => [
                suffix
                    .get(skip..)
                    .ok_or_else(|| corrupt("a key shorter than its page's prefix"))?,
                &[],
            ],
            None => [old_prefix.get(new_prefix..).unwrap_or_default(), suffix],
        };
        let at = fresh.count()?;
        fresh.place(at, parts, value, CellFlags::parse(slot.cell_flags)?)
    }

    /// Appends cells `range` of `self` to `fresh`.
    fn append_range(&self, fresh: &mut LeanPage, range: std::ops::Range<usize>) -> Result<Put> {
        for i in range {
            if self.append_old(fresh, i)? == Put::Full {
                return Ok(Put::Full);
            }
        }
        Ok(Put::Done)
    }

    /// Cell `j` of the page's cells with `new` placed at `at` among them.
    fn combined<'c>(&self, j: usize, new: Option<(usize, NewCell<'c>)>) -> Result<Combined<'c>> {
        Ok(match new {
            Some((at, cell)) if j == at => Combined::New(cell),
            Some((at, _)) if j > at => {
                Combined::Old(j.checked_sub(1).ok_or(LimboError::IntegerOverflow)?)
            }
            _ => Combined::Old(j),
        })
    }

    fn append_combined(&self, fresh: &mut LeanPage, cell: Combined<'_>) -> Result<Put> {
        match cell {
            Combined::Old(i) => self.append_old(fresh, i),
            Combined::New(cell) => {
                let prefix = usize::from(fresh.get16(OFF_PREFIX)?);
                let logical = cell
                    .key
                    .len()
                    .checked_add(cell.value.len())
                    .ok_or(LimboError::IntegerOverflow)?;
                if logical > lean_max_inline_cell(prefix) {
                    return Ok(Put::Full);
                }
                let suffix = cell
                    .key
                    .get(prefix..)
                    .ok_or_else(|| corrupt("a key shorter than its page's prefix"))?;
                let at = fresh.count()?;
                fresh.place(at, [suffix, &[]], cell.value, cell.flags)
            }
        }
    }

    /// Splits the page into two of about equal bytes, `new` (when given) placed among its cells
    /// first: this page keeps the left half, its upper fence becoming the separator and its right
    /// sibling `right_no`; the right half covers from the separator to the old upper fence. Each
    /// half's prefix is its new fences' common prefix, its keys re-truncated to it. An inner
    /// page's separator moves up: its child becomes the right half's first child.
    pub fn split(&mut self, right_no: u64, new: Option<NewCell<'_>>) -> Result<Split> {
        let count = self.count()?;
        let new = match new {
            Some(cell) => {
                self.check_key(cell.key, cell.value)?;
                match self.search(cell.key)? {
                    Ok(_) => {
                        return Err(LimboError::Constraint(
                            "lean page: the key is already on the page".to_string(),
                        ));
                    }
                    Err(at) => Some((at, cell)),
                }
            }
            None => None,
        };
        let total = if new.is_some() {
            count.checked_add(1).ok_or(LimboError::IntegerOverflow)?
        } else {
            count
        };
        if total < 2 {
            return Err(LimboError::InvalidArgument(
                "lean page: a split needs at least two cells".to_string(),
            ));
        }
        let prefix_len = usize::from(self.get16(OFF_PREFIX)?);
        let mut sizes = Vec::with_capacity(total);
        for j in 0..total {
            let cell = match self.combined(j, new)? {
                Combined::Old(i) => self.cell_at(self.slot(i)?.cell_off)?.2,
                Combined::New(cell) => {
                    let suffix = cell.key.len().saturating_sub(prefix_len);
                    cell_bytes([&[], &[]], cell.value)?
                        .checked_add(suffix)
                        .ok_or(LimboError::IntegerOverflow)?
                }
            };
            sizes.push(
                cell.checked_add(SLOT_BYTES)
                    .ok_or(LimboError::IntegerOverflow)?,
            );
        }
        let mid = split_point(&sizes)?;
        let header = self.header()?;
        let kind = LeanKind::parse(header.kind)?;
        let (separator, right_first) = match self.combined(mid, new)? {
            Combined::Old(i) => (
                self.key(i)?,
                match kind {
                    LeanKind::Leaf => 0,
                    LeanKind::Inner => self.child(i)?,
                },
            ),
            Combined::New(cell) => (
                cell.key.to_vec(),
                match kind {
                    LeanKind::Leaf => 0,
                    LeanKind::Inner => u64::from_le_bytes(
                        cell.value
                            .try_into()
                            .map_err(|_| corrupt("a child that is not eight bytes"))?,
                    ),
                },
            ),
        };
        let right_from = match kind {
            LeanKind::Leaf => mid,
            LeanKind::Inner => mid.checked_add(1).ok_or(LimboError::IntegerOverflow)?,
        };
        let lower = self.lower_fence()?.map(<[u8]>::to_vec);
        let upper = self.upper_fence()?.map(<[u8]>::to_vec);
        let mut left = LeanPage::new(
            kind,
            header.level,
            lower.as_deref(),
            Some(&separator),
            header.first_child,
            self.order,
        )?;
        let mut right = LeanPage::new(
            kind,
            header.level,
            Some(&separator),
            upper.as_deref(),
            right_first,
            self.order,
        )?;
        for j in 0..mid {
            if self.append_combined(&mut left, self.combined(j, new)?)? == Put::Full {
                return Err(corrupt("a split half that does not fit its page"));
            }
        }
        for j in right_from..total {
            if self.append_combined(&mut right, self.combined(j, new)?)? == Put::Full {
                return Err(corrupt("a split half that does not fit its page"));
            }
        }
        left.rehint()?;
        right.rehint()?;
        right.set_right_sibling(self.right_sibling()?)?;
        left.set_right_sibling(Some(right_no))?;
        *self = left;
        Ok(Split { separator, right })
    }

    /// Takes `right`, this page's right sibling on the same level, into this page when the two
    /// fit one: whether it did. The merged page covers both ranges, its prefix their outer
    /// fences' common prefix; an inner page takes the separator down with `right`'s first child.
    pub fn merge(&mut self, right: &LeanPage) -> Result<bool> {
        let header = self.header()?;
        let right_header = right.header()?;
        if header.kind != right_header.kind
            || header.level != right_header.level
            || self.order != right.order
        {
            return Err(LimboError::InvalidArgument(
                "lean page: a merge of pages of different kinds, levels or orders".to_string(),
            ));
        }
        let separator = match (self.upper_fence()?, right.lower_fence()?) {
            (Some(upper), Some(lower)) if upper == lower => upper.to_vec(),
            _ => {
                return Err(LimboError::InvalidArgument(
                    "lean page: a merge of pages that are not neighbours".to_string(),
                ));
            }
        };
        let kind = LeanKind::parse(header.kind)?;
        let mut merged = LeanPage::new(
            kind,
            header.level,
            self.lower_fence()?,
            right.upper_fence()?,
            header.first_child,
            self.order,
        )?;
        if self.append_range(&mut merged, 0..self.count()?)? == Put::Full {
            return Ok(false);
        }
        if kind == LeanKind::Inner {
            let child = right.first_child()?.to_le_bytes();
            let prefix = usize::from(merged.get16(OFF_PREFIX)?);
            let logical = separator
                .len()
                .checked_add(child.len())
                .ok_or(LimboError::IntegerOverflow)?;
            if logical > lean_max_inline_cell(prefix) {
                return Ok(false);
            }
            let suffix = separator
                .get(prefix..)
                .ok_or_else(|| corrupt("a separator shorter than the merged prefix"))?;
            let at = merged.count()?;
            if merged.place(at, [suffix, &[]], &child, CellFlags::empty())? == Put::Full {
                return Ok(false);
            }
        }
        if right.append_range(&mut merged, 0..right.count()?)? == Put::Full {
            return Ok(false);
        }
        merged.rehint()?;
        merged.set_right_sibling(right.right_sibling()?)?;
        *self = merged;
        Ok(true)
    }
}

/// A cell of a page being split: one of its own, or the one being placed.
#[derive(Clone, Copy)]
enum Combined<'c> {
    Old(usize),
    New(NewCell<'c>),
}

fn check_cell_size(prefix_len: usize, key_len: usize, value_len: usize) -> Result<()> {
    let logical = key_len
        .checked_add(value_len)
        .ok_or(LimboError::IntegerOverflow)?;
    if key_len > LEAN_MAX_KEY || logical > lean_max_inline_cell(prefix_len) {
        return Err(LimboError::TooBig);
    }
    Ok(())
}

/// A cell's bytes: its lengths, key pieces and value.
fn cell_bytes(parts: [&[u8]; 2], value: &[u8]) -> Result<usize> {
    let [first, second] = parts;
    CELL_HEADER
        .checked_add(first.len())
        .and_then(|n| n.checked_add(second.len()))
        .and_then(|n| n.checked_add(value.len()))
        .ok_or(LimboError::IntegerOverflow)
}

/// The slot hint `i` samples among `count` slots: evenly spaced, never the last gap's end.
fn hint_position(i: usize, count: usize) -> Result<usize> {
    let spaced = i
        .checked_add(1)
        .and_then(|n| n.checked_mul(count))
        .ok_or(LimboError::IntegerOverflow)?
        / HINT_GAPS;
    Ok(spaced.min(count.saturating_sub(1)))
}

/// The first cell of the right half: the least index whose preceding cells hold at least half
/// the bytes, kept inside `1..sizes.len()`.
fn split_point(sizes: &[usize]) -> Result<usize> {
    let total = sizes
        .iter()
        .try_fold(0usize, |sum, n| sum.checked_add(*n))
        .ok_or(LimboError::IntegerOverflow)?;
    let mut sum = 0usize;
    let mut mid = 0usize;
    for size in sizes {
        if sum.checked_mul(2).ok_or(LimboError::IntegerOverflow)? >= total {
            break;
        }
        sum = sum.checked_add(*size).ok_or(LimboError::IntegerOverflow)?;
        mid = mid.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
    }
    let last = sizes.len().saturating_sub(1);
    Ok(mid.clamp(1, last.max(1)))
}
