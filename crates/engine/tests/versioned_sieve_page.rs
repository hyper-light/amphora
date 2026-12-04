//! Behavioral suite for Part 2 Item 6.3 (`docs/CONCURRENCY_DESIGN_PT2.md` §6.3 and §13.1 Risk #5):
//! `SIEVE` / `S3-FIFO` eviction over a `FrameTable` and the LeanStore B-link page (kinds 3 and 4).
//! Every expected value comes from an independent oracle: hand-worked traces of the published
//! algorithms, a `BTreeMap` under a separately written comparator, an LRU written here, and
//! `page.rs`'s legacy pages.

#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

use amphora_engine::storage::versioned::page::{self, PAGE_SIZE};
use amphora_engine::storage::versioned::sieve_page::{
    lean_max_inline_cell, sieve_touch, CellFlags, Collation, EvictDecision, EvictionPolicy,
    EvictionRing, FrameTable, KeyOrder, KeySlot, LeanKind, LeanPage, LeanPageHeader, NewCell, Put,
    SeekOp, HINT_COUNT, LEAN_INNER, LEAN_LEAF, LEAN_MAX_KEY,
};
use amphora_engine::LimboError;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::mem::size_of;
use std::ops::Bound;
use std::sync::atomic::AtomicBool;

/// SplitMix64: a seeded generator so every run replays.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

// ---------------------------------------------------------------------------------------------
// Layout.

#[test]
fn layout_is_exact_and_kinds_stay_apart_from_legacy_pages() {
    assert_eq!(size_of::<[u32; HINT_COUNT]>(), 64);
    assert_eq!(size_of::<KeySlot>(), 8);
    assert_eq!(size_of::<LeanPageHeader>(), 104);
    assert_eq!((LEAN_LEAF, LEAN_INNER), (3, 4));
    // (4096 - 104 - 3 * (8 + 4)) / 7 = 565 bytes inline, less an 8-byte child.
    assert_eq!((lean_max_inline_cell(0), LEAN_MAX_KEY), (565, 557));

    let order = KeyOrder::ascending(Collation::Binary);
    let leaf = LeanPage::new(LeanKind::Leaf, 0, Some(b"a"), Some(b"b"), 0, order).unwrap();
    assert_eq!(leaf.as_bytes()[0], 3);
    // A legacy reader refuses the new kind instead of misreading it.
    assert!(matches!(
        page::kind(leaf.as_bytes()),
        Err(LimboError::Corrupt(_))
    ));
    // And a LeanStore reader refuses a legacy page.
    let mut legacy = vec![0u8; PAGE_SIZE];
    page::init(&mut legacy, page::Kind::Leaf, 0).unwrap();
    assert!(matches!(
        LeanPage::from_bytes(&legacy, order),
        Err(LimboError::Corrupt(_))
    ));
    // A page read back under another order is refused.
    assert!(matches!(
        LeanPage::from_bytes(leaf.as_bytes(), KeyOrder::ascending(Collation::NoCase)),
        Err(LimboError::Corrupt(_))
    ));
    let back = LeanPage::from_bytes(leaf.as_bytes(), order).unwrap();
    assert_eq!(back.header().unwrap(), leaf.header().unwrap());
}

// ---------------------------------------------------------------------------------------------
// Eviction.

#[test]
fn sieve_touch_marks_once_and_leaves_hot_bits_alone() {
    let visited = AtomicBool::new(false);
    sieve_touch(&visited);
    assert!(visited.load(std::sync::atomic::Ordering::Relaxed));
    sieve_touch(&visited);
    assert!(visited.load(std::sync::atomic::Ordering::Relaxed));
}

/// Hand-worked from SIEVE's algorithm (NSDI 2024, Fig. 2): the hand starts at the tail, clears
/// visited bits moving toward the head, and evicts the first unvisited object; it then stays
/// where it stopped.
#[test]
fn sieve_evicts_in_the_published_order() {
    let frames = FrameTable::new(4).unwrap();
    let mut ring = EvictionRing::new(EvictionPolicy::Sieve, 4).unwrap();
    for f in 0..4 {
        ring.admit(&frames, f, 100 + u64::from(f)).unwrap();
    }
    frames.touch(0).unwrap();
    frames.touch(2).unwrap();
    // Tail is frame 0 (visited: cleared), then frame 1 (unvisited: evicted).
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 1 }
    );
    ring.admit(&frames, 1, 200).unwrap();
    // The hand stayed at frame 2 (visited: cleared), then frame 3 is evicted; the new page in
    // frame 1 sits at the head, behind frame 3.
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 3 }
    );
    // Next the hand passes the head (frame 1, unvisited): evicted before wrapping to the tail.
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 1 }
    );
    // Wrapped: frame 0 and 2 were cleared on the first pass and not touched since.
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 0 }
    );
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 2 }
    );
    assert_eq!(ring.resident(), 0);
}

/// Hand-worked from S3-FIFO's algorithm (SOSP 2023, Algorithm 1): ten frames give a small FIFO
/// of one; small evictions go to the ghost, a ghost hit enters the main FIFO, a page hit while in
/// the small FIFO is promoted, and the main FIFO is used only once the small one is below target.
#[test]
fn s3fifo_evicts_in_the_published_order() {
    let frames = FrameTable::new(10).unwrap();
    let mut ring = EvictionRing::new(EvictionPolicy::S3Fifo, 10).unwrap();
    for f in 0..10 {
        ring.admit(&frames, f, 1 + u64::from(f)).unwrap();
    }
    frames.touch(2).unwrap();
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 0 }
    );
    // Page 1 returns while the ghost remembers it: it enters the main FIFO.
    ring.admit(&frames, 0, 1).unwrap();
    let mut order = Vec::new();
    for _ in 0..10 {
        match ring.evict(&frames).unwrap() {
            EvictDecision::Evict { frame_idx } => order.push(frame_idx),
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(order, vec![1, 3, 4, 5, 6, 7, 8, 9, 0, 2]);
}

/// §13.1 Risk #5: with every frame pinned a scan stops within `2 * frame_count` steps and refuses
/// with `Busy`; one unpinned dirty frame is named for write-back in the same bound; once clean it
/// is evicted, and it refuses pins until a page is admitted into it.
#[test]
fn pinned_pool_scan_is_bounded_and_kicks_the_first_dirty_victim() {
    for policy in [EvictionPolicy::Sieve, EvictionPolicy::S3Fifo] {
        let n = 8u32;
        let frames = FrameTable::new(n).unwrap();
        let mut ring = EvictionRing::new(policy, n).unwrap();
        for f in 0..n {
            ring.admit(&frames, f, 1000 + u64::from(f)).unwrap();
            frames.touch(f).unwrap();
        }
        let mut pins: Vec<_> = (0..n).map(|f| Some(frames.pin(f).unwrap())).collect();

        let before = ring.stats();
        assert!(
            matches!(ring.evict(&frames), Err(LimboError::Busy)),
            "{policy:?}"
        );
        let after = ring.stats();
        assert!(
            after.steps - before.steps <= u64::from(2 * n),
            "{policy:?} {after:?}"
        );
        assert!(
            after.steps - before.steps >= u64::from(n),
            "{policy:?}: every frame examined"
        );
        assert_eq!(after.busy, 1);
        assert_eq!(ring.resident(), n);

        pins[5].as_ref().unwrap().mark_dirty();
        pins[5] = None;
        let before = ring.stats();
        assert_eq!(
            ring.evict(&frames).unwrap(),
            EvictDecision::KickDirtyWriteback { frame_idx: 5 },
            "{policy:?}"
        );
        assert!(ring.stats().steps - before.steps <= u64::from(2 * n));
        assert_eq!(ring.resident(), n, "a kicked frame stays resident");

        frames.mark_clean(5).unwrap();
        let before = ring.stats();
        assert_eq!(
            ring.evict(&frames).unwrap(),
            EvictDecision::Evict { frame_idx: 5 },
            "{policy:?}"
        );
        assert!(ring.stats().steps - before.steps <= u64::from(2 * n));
        assert_eq!(ring.resident(), n - 1);
        assert!(matches!(frames.pin(5), Err(LimboError::Busy)));
        ring.admit(&frames, 5, 77).unwrap();
        drop(frames.pin(5).unwrap());
        assert!(ring.stats().max_scan_steps <= u64::from(2 * n));
        drop(pins);
    }
}

#[test]
fn admitting_a_resident_frame_or_a_foreign_table_is_refused() {
    let frames = FrameTable::new(4).unwrap();
    let mut ring = EvictionRing::new(EvictionPolicy::Sieve, 4).unwrap();
    ring.admit(&frames, 0, 1).unwrap();
    assert!(matches!(
        ring.admit(&frames, 0, 2),
        Err(LimboError::InvalidArgument(_))
    ));
    let other = FrameTable::new(5).unwrap();
    assert!(matches!(
        ring.evict(&other),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        FrameTable::new(0),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        EvictionRing::new(EvictionPolicy::S3Fifo, 0),
        Err(LimboError::InvalidArgument(_))
    ));
}

/// Switching policies in place keeps every resident frame and both directions keep evicting.
#[test]
fn policy_switch_is_reversible_and_keeps_residents() {
    let n = 20u32;
    let frames = FrameTable::new(n).unwrap();
    let mut ring = EvictionRing::new(EvictionPolicy::S3Fifo, n).unwrap();
    for f in 0..n {
        ring.admit(&frames, f, u64::from(f)).unwrap();
    }
    ring.switch_policy(&frames, EvictionPolicy::Sieve).unwrap();
    assert_eq!((ring.policy(), ring.resident()), (EvictionPolicy::Sieve, n));
    ring.switch_policy(&frames, EvictionPolicy::S3Fifo).unwrap();
    assert_eq!(
        (ring.policy(), ring.resident()),
        (EvictionPolicy::S3Fifo, n)
    );
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..n {
        match ring.evict(&frames).unwrap() {
            EvictDecision::Evict { frame_idx } => assert!(seen.insert(frame_idx)),
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(seen.len(), n as usize);
    assert!(matches!(ring.evict(&frames), Err(LimboError::Busy)));
}

/// Four reader threads touch, pin and unpin frames while one evictor scans and re-admits: a
/// frame a scan evicts is never one a reader holds, it refuses pins until a page is admitted into
/// it, and every scan stays within its step bound.
#[test]
fn concurrent_readers_never_hold_an_evicted_frame() {
    use std::sync::atomic::{AtomicU32, Ordering as Mem};
    /// Stops the readers however the evictor ends, so a failed assertion fails the test instead
    /// of leaving the scope waiting on readers that never stop.
    struct StopOnDrop<'a>(&'a AtomicBool);
    impl Drop for StopOnDrop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Mem::Relaxed);
        }
    }
    const N: u32 = 64;
    for policy in [EvictionPolicy::Sieve, EvictionPolicy::S3Fifo] {
        let frames = FrameTable::new(N).unwrap();
        let holders: Vec<AtomicU32> = (0..N).map(|_| AtomicU32::new(0)).collect();
        let stop = AtomicBool::new(false);
        let mut ring = EvictionRing::new(policy, N).unwrap();
        for f in 0..N {
            ring.admit(&frames, f, u64::from(f)).unwrap();
        }
        std::thread::scope(|s| {
            let readers: Vec<_> = (0..4u64)
                .map(|t| {
                    let (frames, holders, stop) = (&frames, &holders, &stop);
                    s.spawn(move || {
                        let mut rng = Rng(0xC0C0 + t);
                        let mut held = 0u64;
                        while !stop.load(Mem::Relaxed) {
                            let f = rng.below(u64::from(N)) as u32;
                            frames.touch(f).unwrap();
                            if let Ok(pin) = frames.pin(f) {
                                holders[f as usize].fetch_add(1, Mem::SeqCst);
                                held += 1;
                                std::hint::spin_loop();
                                holders[f as usize].fetch_sub(1, Mem::SeqCst);
                                drop(pin);
                            }
                        }
                        held
                    })
                })
                .collect();
            let stopper = StopOnDrop(&stop);
            let mut page = u64::from(N);
            let mut evictions = 0u64;
            for _ in 0..20_000 {
                match ring.evict(&frames) {
                    Ok(EvictDecision::Evict { frame_idx }) => {
                        assert_eq!(holders[frame_idx as usize].load(Mem::SeqCst), 0);
                        assert!(matches!(frames.pin(frame_idx), Err(LimboError::Busy)));
                        ring.admit(&frames, frame_idx, page).unwrap();
                        page += 1;
                        evictions += 1;
                    }
                    Ok(other) => panic!("no frame here is dirty: {other:?}"),
                    Err(LimboError::Busy) => {}
                    Err(e) => panic!("{e:?}"),
                }
            }
            drop(stopper);
            let held: u64 = readers.into_iter().map(|r| r.join().unwrap()).sum();
            assert!(
                evictions > 0 && held > 0,
                "{policy:?}: {evictions} evictions, {held} pins"
            );
        });
        assert_eq!(ring.resident(), N);
        assert!(ring.stats().max_scan_steps <= 2 * u64::from(N));
    }
}

/// A pool of frames under one policy, driven one access at a time.
struct Pool {
    frames: FrameTable,
    ring: EvictionRing,
    resident: HashMap<u64, u32>,
    page_of: Vec<Option<u64>>,
    free: Vec<u32>,
}

impl Pool {
    fn new(policy: EvictionPolicy, n: u32) -> Self {
        Self {
            frames: FrameTable::new(n).unwrap(),
            ring: EvictionRing::new(policy, n).unwrap(),
            resident: HashMap::new(),
            page_of: vec![None; n as usize],
            free: (0..n).rev().collect(),
        }
    }

    fn access(&mut self, page: u64) -> bool {
        if let Some(&f) = self.resident.get(&page) {
            self.frames.touch(f).unwrap();
            return true;
        }
        let f = match self.free.pop() {
            Some(f) => f,
            None => match self.ring.evict(&self.frames).unwrap() {
                EvictDecision::Evict { frame_idx } => {
                    let old = self.page_of[frame_idx as usize].take().unwrap();
                    self.resident.remove(&old);
                    frame_idx
                }
                other => panic!("no page here is dirty: {other:?}"),
            },
        };
        self.ring.admit(&self.frames, f, page).unwrap();
        self.resident.insert(page, f);
        self.page_of[f as usize] = Some(page);
        false
    }
}

/// Ten frames whose first nine sit in the main FIFO, unvisited and clean, and whose last holds a
/// fresh page in the small FIFO (of one): S3-FIFO promotes frames 0-8 (each hit once) and evicts
/// frame 9 on the first scan, and a page the ghost does not know enters the small FIFO.
fn small_one_main_nine() -> (FrameTable, EvictionRing) {
    let frames = FrameTable::new(10).unwrap();
    let mut ring = EvictionRing::new(EvictionPolicy::S3Fifo, 10).unwrap();
    for f in 0..10 {
        ring.admit(&frames, f, u64::from(f)).unwrap();
    }
    for f in 0..9 {
        frames.touch(f).unwrap();
    }
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 9 }
    );
    ring.admit(&frames, 9, 100).unwrap();
    (frames, ring)
}

fn touch_times(frames: &FrameTable, frame: u32, times: u32) {
    for _ in 0..times {
        frames.touch(frame).unwrap();
    }
}

/// §13.1 Risk #5, S3-FIFO: a dirty frame in the small FIFO is passed over for the clean frames of
/// the main FIFO, in their FIFO order, and named for write-back only once no clean frame is left.
#[test]
fn s3fifo_passes_a_dirty_small_frame_for_clean_main_frames() {
    let (frames, mut ring) = small_one_main_nine();
    frames.pin(9).unwrap().mark_dirty();
    for f in 0..9 {
        assert_eq!(
            ring.evict(&frames).unwrap(),
            EvictDecision::Evict { frame_idx: f }
        );
    }
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::KickDirtyWriteback { frame_idx: 9 }
    );
    assert_eq!(ring.resident(), 1);
}

/// §13.1 Risk #5, S3-FIFO: a pinned frame in the small FIFO is looked at once per scan, not spun
/// on until the scan's budget runs out, and the main FIFO then gives up its first frame not hit
/// since the hand last passed, never a hot one before it.
#[test]
fn s3fifo_steps_past_a_pinned_small_frame_to_the_cold_main_frame() {
    let (frames, mut ring) = small_one_main_nine();
    let pin = frames.pin(9).unwrap();
    for f in 1..9 {
        touch_times(&frames, f, 3);
    }
    let before = ring.stats().steps;
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 0 }
    );
    assert_eq!(
        ring.stats().steps - before,
        2,
        "one look at the pinned small frame, one at the main FIFO's cold tail"
    );
    drop(pin);

    let (frames, mut ring) = small_one_main_nine();
    let pin = frames.pin(9).unwrap();
    for f in 0..8 {
        touch_times(&frames, f, 3);
    }
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 8 },
        "frames 0-7 were hit three times; frame 8 never"
    );
    drop(pin);
}

/// §13.1 Risk #5, S3-FIFO: when a scan's first pass ends without a victim, the second takes the
/// coldest frame no one pins, never a frame hit three times over one not hit since it was last
/// passed. Twenty frames give a small FIFO of two: frame 19 sits alone in it (below target, so the
/// first pass works the main FIFO only), hit three times; the main FIFO holds frames 0-17, hit
/// three times, then frame 18, hit once. The first pass's twenty steps take frames 0-17 to two
/// hits, frame 18 to none and frame 0 to one: the second pass must take frame 18, not frame 19.
#[test]
fn s3fifo_second_pass_takes_the_coldest_frame_not_a_hot_small_one() {
    let frames = FrameTable::new(20).unwrap();
    let mut ring = EvictionRing::new(EvictionPolicy::S3Fifo, 20).unwrap();
    for f in 0..20 {
        ring.admit(&frames, f, u64::from(f)).unwrap();
    }
    for f in 0..18 {
        frames.touch(f).unwrap();
    }
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 18 }
    );
    ring.admit(&frames, 18, 18).unwrap();
    for f in 0..18 {
        touch_times(&frames, f, 3);
    }
    frames.touch(18).unwrap();
    touch_times(&frames, 19, 3);
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 18 }
    );
    assert!(ring.stats().max_scan_steps <= 2 * 20);
}

/// §13.1 Risk #5, S3-FIFO Pass 2: a clean unpinned frame beats a dirty unpinned frame even when
/// the dirty frame sits earlier in scan order with `freq == 0`.
#[test]
fn s3fifo_second_pass_prefers_clean_over_dirty_even_at_zero_freq() {
    let setup = |clean_touches: u32| {
        let frames = FrameTable::new(20).unwrap();
        let mut ring = EvictionRing::new(EvictionPolicy::S3Fifo, 20).unwrap();
        for f in 0..20 {
            ring.admit(&frames, f, u64::from(f)).unwrap();
        }
        for f in 0..18 {
            frames.touch(f).unwrap();
        }
        assert_eq!(
            ring.evict(&frames).unwrap(),
            EvictDecision::Evict { frame_idx: 18 }
        );
        // Frame 18 re-enters Main via ghost; frame 19 stays alone in Small (< small_target = 2).
        ring.admit(&frames, 18, 18).unwrap();
        frames.pin(19).unwrap().mark_dirty();
        for f in 0..18 {
            touch_times(&frames, f, 3);
        }
        touch_times(&frames, 18, clean_touches);
        (frames, ring)
    };

    // Pass 1 (20 steps on Main) reduces frame 18 from freq=1 to freq=0; Pass 2 visits Small
    // first (dirty frame 19, freq=0) then Main (clean frame 18, freq=0) and must evict 18.
    let (frames, mut ring) = setup(1);
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 18 }
    );
    assert_eq!(ring.resident(), 19);
    assert!(ring.stats().max_scan_steps <= 2 * 20);

    // Even when the cleanest unpinned frame has freq=1 after Pass 1, clean still beats dirty
    // freq=0 in Pass 2.
    let (frames, mut ring) = setup(2);
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 18 }
    );
    assert_eq!(ring.resident(), 19);
    assert!(ring.stats().max_scan_steps <= 2 * 20);
}

/// A switch carries each frame's history into the new policy's terms. Under `SIEVE` a frame hit
/// three times, then passed by the hand, is no longer hot: `S3-FIFO` takes it first, not frame 2
/// behind it. Under `S3-FIFO` frames 0-8, hit once in the small FIFO, keep their visited bits after
/// promotion resets their counts: `SIEVE` takes frame 1, the first not hit since, not frame 9,
/// the one frame whose stale bit is clear.
#[test]
fn policy_switch_carries_history_not_stale_bits() {
    let frames = FrameTable::new(4).unwrap();
    let mut ring = EvictionRing::new(EvictionPolicy::Sieve, 4).unwrap();
    for f in 0..4 {
        ring.admit(&frames, f, u64::from(f)).unwrap();
    }
    touch_times(&frames, 0, 3);
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 1 }
    );
    ring.switch_policy(&frames, EvictionPolicy::S3Fifo).unwrap();
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 0 }
    );

    let (frames, mut ring) = small_one_main_nine();
    frames.touch(0).unwrap();
    ring.switch_policy(&frames, EvictionPolicy::Sieve).unwrap();
    assert_eq!(
        ring.evict(&frames).unwrap(),
        EvictDecision::Evict { frame_idx: 1 }
    );
}

/// A frame no page was ever admitted into refuses pins, as an evicted one does.
#[test]
fn a_frame_never_admitted_refuses_pins() {
    let frames = FrameTable::new(4).unwrap();
    let mut ring = EvictionRing::new(EvictionPolicy::Sieve, 4).unwrap();
    assert!(matches!(frames.pin(0), Err(LimboError::Busy)));
    ring.admit(&frames, 0, 1).unwrap();
    drop(frames.pin(0).unwrap());
    assert!(matches!(frames.pin(1), Err(LimboError::Busy)));
}

/// Least-recently-used, the non-vacuity control.
struct Lru {
    cap: usize,
    clock: u64,
    by_page: HashMap<u64, u64>,
    by_age: BTreeMap<u64, u64>,
}

impl Lru {
    fn access(&mut self, page: u64) -> bool {
        self.clock += 1;
        if let Some(age) = self.by_page.insert(page, self.clock) {
            self.by_age.remove(&age);
            self.by_age.insert(self.clock, page);
            return true;
        }
        if self.by_age.len() == self.cap {
            let (_, old) = self.by_age.pop_first().unwrap();
            self.by_page.remove(&old);
        }
        self.by_age.insert(self.clock, page);
        false
    }
}

/// S6.3.2: a Zipfian hot set warmed in a 1,024-frame pool, then four scans of a cold table eight
/// times the pool, interleaved with it (each hot access between eight pages of each scan, the
/// scans staggered a quarter table apart). Hot hits stay at or above 90% under SIEVE and S3-FIFO;
/// LRU, under the same accesses, falls below half.
#[test]
fn s6_3_2_hot_set_survives_four_cold_scans_where_lru_does_not() {
    const FRAMES: u32 = 1024;
    const HOT: usize = 256;
    const SCANS: u64 = 4;
    const PAGES_PER_SCAN_STEP: u64 = 8;
    const ZIPF: f64 = 0.9;
    let cold = 8 * u64::from(FRAMES);
    let weights: Vec<f64> = (1..=HOT).map(|r| 1.0 / (r as f64).powf(ZIPF)).collect();
    let total: f64 = weights.iter().sum();
    let mut cdf = Vec::with_capacity(HOT);
    let mut acc = 0.0;
    for w in &weights {
        acc += w / total;
        cdf.push(acc);
    }
    let draw = |rng: &mut Rng| -> u64 {
        let u = rng.unit();
        cdf.partition_point(|c| *c < u).min(HOT - 1) as u64
    };

    let run = |access: &mut dyn FnMut(u64) -> bool| -> f64 {
        let mut rng = Rng(0x5eed_6302);
        for _ in 0..20_000 {
            access(draw(&mut rng));
        }
        let mut cursors: Vec<u64> = (0..SCANS).map(|s| s * cold / SCANS).collect();
        let (mut hits, mut hot) = (0u64, 0u64);
        for _ in 0..20_000 {
            for cursor in cursors.iter_mut() {
                for _ in 0..PAGES_PER_SCAN_STEP {
                    access(1_000_000 + *cursor);
                    *cursor = (*cursor + 1) % cold;
                }
            }
            hot += 1;
            if access(draw(&mut rng)) {
                hits += 1;
            }
        }
        hits as f64 / hot as f64
    };

    let mut sieve = Pool::new(EvictionPolicy::Sieve, FRAMES);
    let sieve_ratio = run(&mut |p| sieve.access(p));
    let mut s3 = Pool::new(EvictionPolicy::S3Fifo, FRAMES);
    let s3_ratio = run(&mut |p| s3.access(p));
    let mut lru = Lru {
        cap: FRAMES as usize,
        clock: 0,
        by_page: HashMap::new(),
        by_age: BTreeMap::new(),
    };
    let lru_ratio = run(&mut |p| lru.access(p));
    assert!(sieve_ratio >= 0.90, "SIEVE hot hit ratio {sieve_ratio}");
    assert!(s3_ratio >= 0.90, "S3-FIFO hot hit ratio {s3_ratio}");
    assert!(lru_ratio < 0.50, "LRU control hot hit ratio {lru_ratio}");
    for stats in [sieve.ring.stats(), s3.ring.stats()] {
        assert!(stats.evictions > 0 && stats.busy == 0);
        assert!(stats.max_scan_steps <= 2 * u64::from(FRAMES));
    }
}

// ---------------------------------------------------------------------------------------------
// Pages.

/// The test's own comparator: what each collation means, written apart from the page's.
#[derive(Clone, Copy, Debug)]
struct Ord8 {
    collation: Collation,
    descending: bool,
}

impl Ord8 {
    fn cmp(&self, a: &[u8], b: &[u8]) -> Ordering {
        fn norm(c: Collation, k: &[u8]) -> Vec<u8> {
            match c {
                Collation::Binary | Collation::Utf8 | Collation::NoCase => k.to_vec(),
                Collation::Rtrim => {
                    let mut v = k.to_vec();
                    while v.last() == Some(&b' ') {
                        v.pop();
                    }
                    v
                }
            }
        }
        /// SQLite's `sqlite3StrNICmp` over the shorter key's bytes, ASCII letters folded, a NUL
        /// both keys share ending it; then the lengths.
        fn nocase(a: &[u8], b: &[u8]) -> Ordering {
            let fold = |c: u8| if c.is_ascii_uppercase() { c + 32 } else { c };
            let mut i = 0;
            while i < a.len() && i < b.len() {
                let (x, y) = (fold(a[i]), fold(b[i]));
                if x != y {
                    return x.cmp(&y);
                }
                if x == 0 {
                    break;
                }
                i += 1;
            }
            a.len().cmp(&b.len())
        }
        let o = match self.collation {
            Collation::NoCase => nocase(a, b),
            c => norm(c, a).cmp(&norm(c, b)),
        };
        if self.descending {
            o.reverse()
        } else {
            o
        }
    }
}

#[derive(Clone, Debug)]
struct OKey(Vec<u8>, Ord8);

impl PartialEq for OKey {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}
impl Eq for OKey {}
impl PartialOrd for OKey {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for OKey {
    fn cmp(&self, o: &Self) -> Ordering {
        self.1.cmp(&self.0, &o.0)
    }
}

fn oracle_seek(map: &BTreeMap<OKey, Vec<u8>>, key: &OKey, op: SeekOp) -> Option<Vec<u8>> {
    let hit = match op {
        SeekOp::Eq => map.get_key_value(key),
        SeekOp::Ge => map.range(key.clone()..).next(),
        SeekOp::Gt => map
            .range((Bound::Excluded(key.clone()), Bound::Unbounded))
            .next(),
        SeekOp::Le => map.range(..=key.clone()).next_back(),
        SeekOp::Lt => map.range(..key.clone()).next_back(),
    };
    hit.map(|(k, _)| k.0.clone())
}

/// One level of leaves, in key order, split and merged through the page's own operations.
struct Level {
    pages: Vec<LeanPage>,
    order: KeyOrder,
    next_no: u64,
}

impl Level {
    fn new(order: KeyOrder) -> Self {
        Self {
            pages: vec![LeanPage::new(LeanKind::Leaf, 0, None, None, 0, order).unwrap()],
            order,
            next_no: 2,
        }
    }

    fn find(&self, key: &[u8]) -> usize {
        let p = self
            .pages
            .partition_point(|page| match page.lower_fence().unwrap() {
                None => true,
                Some(lower) => self.order.compare(lower, key) != Ordering::Greater,
            });
        p.saturating_sub(1)
    }

    fn insert(&mut self, key: &[u8], value: &[u8]) -> Result<(), LimboError> {
        let idx = self.find(key);
        match self.pages[idx].insert(key, value, CellFlags::empty())? {
            Put::Done => Ok(()),
            Put::Full => {
                self.next_no += 1;
                let cell = NewCell {
                    key,
                    value,
                    flags: CellFlags::empty(),
                };
                let split = self.pages[idx].split(self.next_no, Some(cell))?;
                self.pages.insert(idx + 1, split.right);
                Ok(())
            }
        }
    }

    fn update(&mut self, key: &[u8], value: &[u8]) {
        let idx = self.find(key);
        if self.pages[idx]
            .update(key, value, CellFlags::VERSIONED)
            .unwrap()
            == Put::Full
        {
            assert!(self.pages[idx].remove(key).unwrap());
            self.insert(key, value).unwrap();
        }
    }

    fn remove(&mut self, key: &[u8]) -> bool {
        let idx = self.find(key);
        self.pages[idx].remove(key).unwrap()
    }

    fn merge_pass(&mut self) -> usize {
        let mut merged = 0;
        let mut i = 0;
        while i + 1 < self.pages.len() {
            let right = self.pages[i + 1].clone();
            if self.pages[i].merge(&right).unwrap() {
                self.pages.remove(i + 1);
                merged += 1;
            } else {
                i += 1;
            }
        }
        merged
    }

    fn seek(&self, key: &[u8], op: SeekOp) -> Option<Vec<u8>> {
        let idx = self.find(key);
        if let Some(i) = self.pages[idx].lookup(key, op).unwrap() {
            return Some(self.pages[idx].key(i).unwrap());
        }
        match op {
            SeekOp::Eq => None,
            SeekOp::Ge | SeekOp::Gt => self.pages[idx + 1..]
                .iter()
                .find(|p| p.count().unwrap() > 0)
                .map(|p| p.key(0).unwrap()),
            SeekOp::Le | SeekOp::Lt => self.pages[..idx]
                .iter()
                .rev()
                .find(|p| p.count().unwrap() > 0)
                .map(|p| p.key(p.count().unwrap() - 1).unwrap()),
        }
    }

    fn scan(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = Vec::new();
        for p in &self.pages {
            for i in 0..p.count().unwrap() {
                out.push((p.key(i).unwrap(), p.value(i).unwrap().to_vec()));
            }
        }
        out
    }

    /// Every page's keys lie inside its fences, start with its prefix, and its hints are its
    /// slots' heads in key order; neighbours share their fences; every page reads back from its
    /// bytes.
    fn check_structure(&self) {
        for (n, p) in self.pages.iter().enumerate() {
            LeanPage::from_bytes(p.as_bytes(), p.order()).unwrap();
            let lower = p.lower_fence().unwrap();
            let upper = p.upper_fence().unwrap();
            if n > 0 {
                assert_eq!(self.pages[n - 1].upper_fence().unwrap(), lower);
            }
            let prefix = p.prefix().unwrap().to_vec();
            if self.order.bytewise() {
                if let (Some(l), Some(u)) = (lower, upper) {
                    let lcp = l.iter().zip(u).take_while(|(a, b)| a == b).count();
                    assert_eq!(prefix.len(), lcp);
                }
            } else {
                assert!(prefix.is_empty());
            }
            check_hints(p);
            for i in 0..p.count().unwrap() {
                let k = p.key(i).unwrap();
                assert!(k.starts_with(&prefix));
                if let Some(l) = lower {
                    assert_ne!(self.order.compare(&k, l), Ordering::Less);
                }
                if let Some(u) = upper {
                    assert_eq!(self.order.compare(&k, u), Ordering::Less);
                }
            }
        }
    }
}

/// Hints are in key order and sample the page's own slot heads.
fn check_hints(p: &LeanPage) {
    let hints = p.hints().unwrap();
    let order = p.order();
    let n = p.count().unwrap();
    if !order.bytewise() || n == 0 {
        assert_eq!(hints, [0; HINT_COUNT]);
        return;
    }
    let heads: Vec<u32> = (0..n).map(|i| p.slot(i).unwrap().key_head).collect();
    for w in hints.windows(2) {
        let o = if order.descending {
            w[1].cmp(&w[0])
        } else {
            w[0].cmp(&w[1])
        };
        assert_ne!(o, Ordering::Greater, "hints out of order: {hints:?}");
    }
    for h in hints {
        assert!(heads.contains(&h), "hint {h:#x} is no slot's head");
    }
}

const ORDERS: [Ord8; 6] = [
    Ord8 {
        collation: Collation::Binary,
        descending: false,
    },
    Ord8 {
        collation: Collation::NoCase,
        descending: false,
    },
    Ord8 {
        collation: Collation::Rtrim,
        descending: false,
    },
    Ord8 {
        collation: Collation::Binary,
        descending: true,
    },
    Ord8 {
        collation: Collation::Utf8,
        descending: false,
    },
    Ord8 {
        collation: Collation::NoCase,
        descending: true,
    },
];

fn key_order(o: Ord8) -> KeyOrder {
    KeyOrder {
        collation: o.collation,
        descending: o.descending,
    }
}

fn random_suffix(rng: &mut Rng, collation: Collation) -> Vec<u8> {
    let len = 1 + rng.below(10) as usize;
    match collation {
        Collation::Utf8 => {
            const CHARS: [char; 10] = ['a', 'B', 'z', 'é', 'ß', '中', '😀', ' ', '0', '~'];
            (0..len)
                .map(|_| CHARS[rng.below(10) as usize])
                .collect::<String>()
                .into_bytes()
        }
        Collation::Binary => (0..len).map(|_| rng.next() as u8).collect(),
        Collation::NoCase => {
            const BYTES: &[u8] = b"aAbBcCzZ  09_~\0";
            (0..len)
                .map(|_| BYTES[rng.below(BYTES.len() as u64) as usize])
                .collect()
        }
        Collation::Rtrim => {
            const BYTES: &[u8] = b"aAbBcCzZ  09_~";
            (0..len)
                .map(|_| BYTES[rng.below(BYTES.len() as u64) as usize])
                .collect()
        }
    }
}

fn check_seeks(level: &Level, oracle: &BTreeMap<OKey, Vec<u8>>, probes: &[Vec<u8>], o: Ord8) {
    for probe in probes {
        let ok = OKey(probe.clone(), o);
        for op in [SeekOp::Lt, SeekOp::Le, SeekOp::Eq, SeekOp::Ge, SeekOp::Gt] {
            assert_eq!(
                level.seek(probe, op),
                oracle_seek(oracle, &ok, op),
                "{o:?} {op:?} probe {probe:?}"
            );
        }
    }
    let scanned = level.scan();
    let expected: Vec<(Vec<u8>, Vec<u8>)> = oracle
        .iter()
        .map(|(k, v)| (k.0.clone(), v.clone()))
        .collect();
    assert_eq!(scanned, expected, "{o:?} range scan");
}

/// S6.3.1: keys sharing 0-, 3-, 64- and 500-byte prefixes under BINARY, NOCASE, RTRIM, DESC and
/// UTF-8 orders, through splits, merges and re-inserts: every LT/LE/EQ/GE/GT seek and the full
/// scan match a `BTreeMap` under the test's own comparator; comparator-equal keys are refused.
#[test]
fn s6_3_1_prefix_truncation_and_collations_match_the_oracle() {
    for o in ORDERS {
        for prefix_len in [0usize, 3, 64, 500] {
            let order = key_order(o);
            let prefix: Vec<u8> = b"ns/family/"
                .iter()
                .cycle()
                .take(prefix_len)
                .copied()
                .collect();
            let mut rng = Rng(0x6310 ^ (prefix_len as u64) ^ ((o.collation as u64) << 20));
            let mut level = Level::new(order);
            let mut oracle: BTreeMap<OKey, Vec<u8>> = BTreeMap::new();
            let mut probes: Vec<Vec<u8>> = vec![Vec::new(), vec![0xFF; 3], prefix.clone()];
            if let Some(cut) = prefix_len.checked_sub(1) {
                probes.push(prefix[..cut].to_vec());
            }
            let rounds = if prefix_len == 500 { 120 } else { 400 };
            let put = |level: &mut Level, oracle: &mut BTreeMap<OKey, Vec<u8>>, rng: &mut Rng| {
                let mut key = prefix.clone();
                key.extend(random_suffix(rng, o.collation));
                let value = rng.next().to_le_bytes().to_vec();
                let ok = OKey(key.clone(), o);
                match level.insert(&key, &value) {
                    Ok(()) => {
                        assert!(!oracle.contains_key(&ok), "{o:?}: an equal key was taken");
                        oracle.insert(ok, value);
                    }
                    Err(LimboError::Constraint(_)) => {
                        assert!(oracle.contains_key(&ok), "{o:?}: a new key was refused")
                    }
                    Err(e) => panic!("{o:?} prefix {prefix_len}: {e:?}"),
                }
                key
            };
            for _ in 0..rounds {
                let key = put(&mut level, &mut oracle, &mut rng);
                probes.push(key);
            }
            for _ in 0..50 {
                let mut p = prefix.clone();
                p.extend(random_suffix(&mut rng, o.collation));
                probes.push(p);
            }
            assert!(
                level.pages.len() > 1,
                "{o:?} {prefix_len}: no split happened"
            );
            level.check_structure();
            check_seeks(&level, &oracle, &probes, o);

            let keys: Vec<OKey> = oracle.keys().cloned().collect();
            for (i, k) in keys.iter().enumerate() {
                if i % 5 != 0 {
                    assert!(level.remove(&k.0));
                    oracle.remove(k);
                }
            }
            let pages_before = level.pages.len();
            let merged = level.merge_pass();
            assert!(
                merged > 0 && level.pages.len() < pages_before,
                "{o:?}: no merge"
            );
            level.check_structure();
            check_seeks(&level, &oracle, &probes, o);

            for _ in 0..rounds / 2 {
                let key = put(&mut level, &mut oracle, &mut rng);
                probes.push(key);
            }
            level.check_structure();
            check_seeks(&level, &oracle, &probes, o);
        }
    }
}

/// Inner pages (kind 4) route each key to the child whose range holds it, through a split and a
/// merge of the inner page.
#[test]
fn inner_pages_route_through_split_and_merge() {
    let order = KeyOrder::ascending(Collation::Binary);
    let mut inner = LeanPage::new(LeanKind::Inner, 1, None, None, 1, order).unwrap();
    let seps: Vec<Vec<u8>> = (1..=200u32)
        .map(|i| format!("tenant/{:06}", i * 10).into_bytes())
        .collect();
    let mut pages = vec![];
    let mut no = 1000u64;
    for (i, s) in seps.iter().enumerate() {
        let child = (i as u64 + 2).to_le_bytes();
        if inner.insert(s, &child, CellFlags::empty()).unwrap() == Put::Full {
            no += 1;
            let split = inner
                .split(
                    no,
                    Some(NewCell {
                        key: s,
                        value: &child,
                        flags: CellFlags::empty(),
                    }),
                )
                .unwrap();
            pages.push(std::mem::replace(&mut inner, split.right));
        }
    }
    pages.push(inner);
    assert!(pages.len() > 1);
    let route = |key: &[u8]| -> u64 {
        let p = pages.partition_point(|p| match p.lower_fence().unwrap() {
            None => true,
            Some(l) => l <= key,
        }) - 1;
        pages[p].route(key).unwrap()
    };
    for probe in 0..2100u32 {
        let key = format!("tenant/{probe:06}").into_bytes();
        let expected = seps
            .iter()
            .filter(|s| s.as_slice() <= key.as_slice())
            .count() as u64
            + 1;
        assert_eq!(route(&key), expected, "probe {probe}");
    }
    // Two halves of one split hold a full page between them: the merge is refused, unchanged.
    let mut left = pages[0].clone();
    let before = *left.as_bytes();
    if !left.merge(&pages[1]).unwrap() {
        assert_eq!(*left.as_bytes(), before);
    }

    // A split and the merge of its halves route every key as the page did.
    let mut small = LeanPage::new(LeanKind::Inner, 1, None, None, 1, order).unwrap();
    for (i, s) in seps.iter().take(12).enumerate() {
        let child = (i as u64 + 2).to_le_bytes();
        assert_eq!(
            small.insert(s, &child, CellFlags::empty()).unwrap(),
            Put::Done
        );
    }
    let probes: Vec<Vec<u8>> = (0..140u32)
        .map(|p| format!("tenant/{p:06}").into_bytes())
        .collect();
    let routes: Vec<u64> = probes.iter().map(|k| small.route(k).unwrap()).collect();
    let mut halves = small.clone();
    let split = halves.split(5000, None).unwrap();
    assert_eq!(halves.right_sibling().unwrap(), Some(5000));
    for (k, expected) in probes.iter().zip(&routes) {
        let half = if k.as_slice() < split.separator.as_slice() {
            &halves
        } else {
            &split.right
        };
        assert_eq!(half.route(k).unwrap(), *expected);
    }
    assert!(halves.merge(&split.right).unwrap());
    assert_eq!(halves.count().unwrap(), small.count().unwrap());
    for (k, expected) in probes.iter().zip(&routes) {
        assert_eq!(halves.route(k).unwrap(), *expected);
    }
}

/// Refusals: keys outside the fences, too large for the page's prefix, not UTF-8 under UTF-8, an
/// update of a missing key, and a merge of pages that are not neighbours.
#[test]
fn boundary_refusals_are_typed() {
    let order = KeyOrder::ascending(Collation::Binary);
    let mut p = LeanPage::new(LeanKind::Leaf, 0, Some(b"k100"), Some(b"k200"), 0, order).unwrap();
    assert_eq!(p.prefix().unwrap(), b"k");
    assert!(matches!(
        p.insert(b"k200", b"v", CellFlags::empty()),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        p.insert(b"k099", b"v", CellFlags::empty()),
        Err(LimboError::InvalidArgument(_))
    ));
    let big = vec![7u8; lean_max_inline_cell(1)];
    assert!(matches!(
        p.insert(b"k150", &big, CellFlags::empty()),
        Err(LimboError::TooBig)
    ));
    assert_eq!(
        p.insert(b"k150", b"v", CellFlags::OVERFLOW).unwrap(),
        Put::Done
    );
    assert!(p.flags(0).unwrap().contains(CellFlags::OVERFLOW));
    assert!(matches!(
        p.insert(b"k150", b"w", CellFlags::empty()),
        Err(LimboError::Constraint(_))
    ));
    assert!(matches!(
        p.update(b"k151", b"w", CellFlags::empty()),
        Err(LimboError::InvalidArgument(_))
    ));
    let utf8 = KeyOrder::ascending(Collation::Utf8);
    let mut u = LeanPage::new(LeanKind::Leaf, 0, None, None, 0, utf8).unwrap();
    assert!(matches!(
        u.insert(&[0xC3, 0x28], b"v", CellFlags::empty()),
        Err(LimboError::InvalidArgument(_))
    ));
    let other = LeanPage::new(LeanKind::Leaf, 0, Some(b"k300"), None, 0, order).unwrap();
    assert!(matches!(
        p.merge(&other),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(lean_max_inline_cell(500) > lean_max_inline_cell(0));
}

/// S6.3.3: 100,000 random inserts, updates, deletes, splits and compactions on one level: after
/// each, the touched page's hints stay ordered and sampled from its slots, and the touched key is
/// found exactly (or its insertion gap after a delete); every 10,000 the whole level matches the
/// oracle.
#[test]
fn s6_3_3_hints_and_prefixes_hold_across_100k_mutations() {
    let o = ORDERS[0];
    let order = key_order(o);
    let mut level = Level::new(order);
    let mut oracle: BTreeMap<OKey, Vec<u8>> = BTreeMap::new();
    let mut rng = Rng(0x6333);
    let key_of = |n: u64| {
        let mut k = b"amphora/s633/".to_vec();
        k.extend_from_slice(&(n as u32).to_be_bytes());
        k
    };
    let mut splits = 0;
    let mut compactions = 0;
    let mut merges = 0;
    for step in 0..100_000u32 {
        let key = key_of(rng.below(20_000));
        let ok = OKey(key.clone(), o);
        let value: Vec<u8> = (0..rng.below(33)).map(|_| rng.next() as u8).collect();
        let roll = rng.below(100);
        let idx = level.find(&key);
        match roll {
            0..=39 => match level.insert(&key, &value) {
                Ok(()) => {
                    assert!(oracle.insert(ok.clone(), value.clone()).is_none());
                }
                Err(LimboError::Constraint(_)) => assert!(oracle.contains_key(&ok)),
                Err(e) => panic!("{e:?}"),
            },
            40..=59 => {
                if oracle.contains_key(&ok) {
                    level.update(&key, &value);
                    oracle.insert(ok.clone(), value.clone());
                }
            }
            60..=89 => {
                assert_eq!(level.remove(&key), oracle.remove(&ok).is_some());
            }
            90..=94 => {
                if level.pages[idx].count().unwrap() >= 2 {
                    level.next_no += 1;
                    let split = level.pages[idx].split(level.next_no, None).unwrap();
                    level.pages.insert(idx + 1, split.right);
                    splits += 1;
                }
            }
            95..=97 => {
                level.pages[idx].compact().unwrap();
                compactions += 1;
            }
            _ => {
                if idx + 1 < level.pages.len() {
                    let right = level.pages[idx + 1].clone();
                    if level.pages[idx].merge(&right).unwrap() {
                        level.pages.remove(idx + 1);
                        merges += 1;
                    }
                }
            }
        }
        let at = level.find(&key);
        let page = &level.pages[at];
        check_hints(page);
        match (page.search(&key).unwrap(), oracle.get(&ok)) {
            (Ok(i), Some(v)) => assert_eq!(page.value(i).unwrap(), v.as_slice()),
            (Err(gap), None) => {
                if gap > 0 {
                    assert_eq!(
                        order.compare(&page.key(gap - 1).unwrap(), &key),
                        Ordering::Less
                    );
                }
                if gap < page.count().unwrap() {
                    assert_eq!(
                        order.compare(&page.key(gap).unwrap(), &key),
                        Ordering::Greater
                    );
                }
            }
            (found, expected) => panic!("step {step}: page {found:?}, oracle {expected:?}"),
        }
        if step % 10_000 == 9_999 {
            level.check_structure();
            let scanned = level.scan();
            let expected: Vec<(Vec<u8>, Vec<u8>)> = oracle
                .iter()
                .map(|(k, v)| (k.0.clone(), v.clone()))
                .collect();
            assert_eq!(scanned, expected, "step {step}");
        }
    }
    assert!(splits > 0 && compactions > 0 && merges > 0 && level.pages.len() > 1);
    let hinted = level
        .pages
        .iter()
        .filter(|p| {
            let h = p.hints().unwrap();
            p.count().unwrap() > 2 * HINT_COUNT && h[0] != h[HINT_COUNT - 1]
        })
        .count();
    assert!(hinted > 0, "no page exercised its hints");
}

/// The composite key `(namespace, family, key, rev)` of `__amphora_versions`: 20,000 rows put in
/// a seeded random order take at least 35% fewer LeanStore pages than legacy `page.rs` pages.
#[test]
fn composite_keys_take_at_least_35_percent_fewer_pages_than_legacy() {
    let mut rows = Vec::new();
    for id in 0..2_000u64 {
        for rev in 0..10u64 {
            let mut k = b"kiln.prod.us-east-1.tenant-000042".to_vec();
            k.push(0);
            k.extend_from_slice(b"conversation_history");
            k.push(0);
            k.extend_from_slice(format!("{:016x}", id.wrapping_mul(0x9E37_79B9)).as_bytes());
            k.extend_from_slice(&rev.to_be_bytes());
            rows.push((k, (id ^ rev).to_le_bytes().repeat(2)));
        }
    }
    let mut rng = Rng(0x35);
    for i in (1..rows.len()).rev() {
        let j = rng.below(i as u64 + 1) as usize;
        rows.swap(i, j);
    }

    let mut lean = Level::new(KeyOrder::ascending(Collation::Binary));
    for (k, v) in &rows {
        lean.insert(k, v).unwrap();
    }
    let lean_pages = lean.pages.len();

    let cmp = |a: &[u8], b: &[u8]| a.cmp(b);
    let mut legacy: Vec<Vec<u8>> = vec![vec![0u8; PAGE_SIZE]];
    page::init(&mut legacy[0], page::Kind::Leaf, 0).unwrap();
    for (n, (k, v)) in rows.iter().enumerate() {
        let idx = legacy
            .partition_point(|p| matches!(page::high(p).unwrap(), Some(h) if h <= k.as_slice()));
        let at = page::search(&legacy[idx], k, &cmp).unwrap().unwrap_err();
        if !page::insert(&mut legacy[idx], at, k, page::Tail::Value(v)).unwrap() {
            let mut right = vec![0u8; PAGE_SIZE];
            page::split(
                &mut legacy[idx],
                &mut right,
                n as u64 + 2,
                (k, page::Tail::Value(v), page::Flags::default()),
                &cmp,
            )
            .unwrap();
            legacy.insert(idx + 1, right);
        }
    }
    let legacy_pages = legacy.len();
    let legacy_cells: usize = legacy.iter().map(|p| page::count(p).unwrap()).sum();
    assert_eq!(legacy_cells, rows.len());
    assert_eq!(lean.scan().len(), rows.len());
    assert!(
        lean_pages * 100 <= legacy_pages * 65,
        "lean {lean_pages} pages vs legacy {legacy_pages}"
    );
}

/// S6.3.1 split balance: a root leaf of 227 one-byte keys and one 565-byte cell (a 557-byte key,
/// the longest a key may be, and an 8-byte value) takes a second such cell by splitting. Each
/// cell costs its slot too: weighed without slots, 228 cells go left and need 3,528 bytes under a
/// 557-byte separator fence that leaves 3,435.
#[test]
fn split_weighs_each_cell_with_its_slot() {
    let order = KeyOrder::ascending(Collation::Binary);
    let mut leaf = LeanPage::new(LeanKind::Leaf, 0, None, None, 0, order).unwrap();
    for b in 0..227u8 {
        assert_eq!(
            leaf.insert(&[b], b"", CellFlags::empty()).unwrap(),
            Put::Done
        );
    }
    let big = |fill: u8| vec![fill; lean_max_inline_cell(0) - size_of::<u64>()];
    let value = [7u8; 8];
    assert_eq!(
        leaf.insert(&big(0xF0), &value, CellFlags::empty()).unwrap(),
        Put::Done
    );
    let second = big(0xF1);
    assert_eq!(
        leaf.insert(&second, &value, CellFlags::empty()).unwrap(),
        Put::Full
    );
    let split = leaf
        .split(
            9,
            Some(NewCell {
                key: &second,
                value: &value,
                flags: CellFlags::empty(),
            }),
        )
        .unwrap();
    let mut keys = Vec::new();
    for page in [&leaf, &split.right] {
        for i in 0..page.count().unwrap() {
            keys.push(page.key(i).unwrap());
        }
    }
    let mut expected: Vec<Vec<u8>> = (0..227u8).map(|b| vec![b]).collect();
    expected.push(big(0xF0));
    expected.push(second);
    assert_eq!(keys, expected);
    assert_eq!(
        split.right.lower_fence().unwrap(),
        Some(split.separator.as_slice())
    );
}

/// S6.3.1 under RTRIM: `"a   "` names the row stored as `"a"`. An update through it whose new
/// value fits beside the stored key replaces the value and keeps the stored key; one that does
/// not fit leaves the page byte for byte as it was. The row is never lost.
#[test]
fn rtrim_update_through_a_padded_key_keeps_the_row() {
    let order = KeyOrder::ascending(Collation::Rtrim);
    let mut p = LeanPage::new(LeanKind::Leaf, 0, None, None, 0, order).unwrap();
    assert_eq!(p.insert(b"a", &[1], CellFlags::empty()).unwrap(), Put::Done);
    let mut fillers = 0u32;
    while p
        .insert(
            format!("b{fillers:04}").as_bytes(),
            &[2u8; 20],
            CellFlags::empty(),
        )
        .unwrap()
        == Put::Done
    {
        fillers += 1;
    }
    let free = usize::from(p.header().unwrap().free_bytes);
    assert!(
        free >= 2,
        "the old value is one byte; the new one must differ"
    );

    let before = *p.as_bytes();
    assert_eq!(
        p.update(b"a   ", &vec![8u8; free + 2], CellFlags::VERSIONED)
            .unwrap(),
        Put::Full
    );
    assert_eq!(*p.as_bytes(), before, "a full update changes nothing");

    let value = vec![9u8; free];
    assert_eq!(
        p.update(b"a   ", &value, CellFlags::VERSIONED).unwrap(),
        Put::Done
    );
    let at = p
        .search(b"a")
        .unwrap()
        .expect("the row is still on the page");
    assert_eq!(p.key(at).unwrap(), b"a");
    assert_eq!(p.value(at).unwrap(), value.as_slice());
    assert_eq!(p.flags(at).unwrap(), CellFlags::VERSIONED);
    assert_eq!(p.count().unwrap(), fillers as usize + 1);
    for n in 0..fillers {
        let i = p
            .search(format!("b{n:04}").as_bytes())
            .unwrap()
            .expect("a filler is still on the page");
        assert_eq!(p.value(i).unwrap(), &[2u8; 20]);
    }
}

fn put16(b: &mut [u8], at: usize, v: u16) {
    b[at..at + 2].copy_from_slice(&v.to_le_bytes());
}

fn get16(b: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([b[at], b[at + 1]])
}

/// Where slot `i` lies: the slots follow the header.
fn slot_at(i: usize) -> usize {
    size_of::<LeanPageHeader>() + i * size_of::<KeySlot>()
}

fn cell_of(b: &[u8], i: usize) -> usize {
    usize::from(get16(b, slot_at(i) + 4))
}

/// Hostile input to the page parser: every field of a valid image changed to a value the page
/// could not have written is refused as `Corrupt` when read back, and the valid images load.
#[test]
fn from_bytes_refuses_every_corrupt_image() {
    use std::mem::offset_of;
    let binary = KeyOrder::ascending(Collation::Binary);
    let mut leaf =
        LeanPage::new(LeanKind::Leaf, 0, Some(b"k100"), Some(b"k200"), 0, binary).unwrap();
    for n in (110..200).step_by(10) {
        leaf.insert(format!("k{n}").as_bytes(), b"v", CellFlags::empty())
            .unwrap();
    }
    let mut inner = LeanPage::new(LeanKind::Inner, 1, None, None, 9, binary).unwrap();
    for n in 0..5u64 {
        inner
            .insert(
                format!("s{n}").as_bytes(),
                &(n + 10).to_le_bytes(),
                CellFlags::empty(),
            )
            .unwrap();
    }
    let utf8 = KeyOrder::ascending(Collation::Utf8);
    let mut text = LeanPage::new(LeanKind::Leaf, 0, None, None, 0, utf8).unwrap();
    for n in 1..10 {
        text.insert(format!("key-0{n}").as_bytes(), b"v", CellFlags::empty())
            .unwrap();
    }
    let fences = LeanPage::new(LeanKind::Leaf, 0, Some(b"k100"), Some(b"k200"), 0, binary).unwrap();
    let text_fences = LeanPage::new(
        LeanKind::Leaf,
        0,
        Some("aé".as_bytes()),
        Some(b"b"),
        0,
        utf8,
    )
    .unwrap();
    // Fences share the first byte 0xE0 of a 3-byte UTF-8 character, so prefix truncation splits
    // mid-character (`prefix = [0xE0]`).
    let mut mid_utf8 = LeanPage::new(
        LeanKind::Leaf,
        0,
        Some("\u{0800}".as_bytes()),
        Some("\u{0FFF}".as_bytes()),
        0,
        utf8,
    )
    .unwrap();
    assert_eq!(mid_utf8.prefix().unwrap(), &[0xE0]);
    mid_utf8
        .insert("\u{0900}".as_bytes(), b"v", CellFlags::empty())
        .unwrap();
    let nocase = KeyOrder::ascending(Collation::NoCase);
    let mut nocase_page = LeanPage::new(LeanKind::Leaf, 0, None, None, 0, nocase).unwrap();
    nocase_page
        .insert(b"abc", b"v", CellFlags::empty())
        .unwrap();
    let rtrim = KeyOrder::ascending(Collation::Rtrim);
    let mut rtrim_page = LeanPage::new(LeanKind::Leaf, 0, None, None, 0, rtrim).unwrap();
    rtrim_page.insert(b"abc", b"v", CellFlags::empty()).unwrap();
    for (page, order) in [
        (&leaf, binary),
        (&inner, binary),
        (&text, utf8),
        (&fences, binary),
        (&text_fences, utf8),
        (&mid_utf8, utf8),
        (&nocase_page, nocase),
        (&rtrim_page, rtrim),
    ] {
        LeanPage::from_bytes(page.as_bytes(), order).unwrap();
    }

    type Mutation = (&'static str, fn(&mut [u8]));
    let on_leaf: &[Mutation] = &[
        ("a hint", |b| b[offset_of!(LeanPageHeader, hints)] ^= 1),
        ("a key head", |b| b[slot_at(0)] ^= 1),
        ("two slots swapped", |b| {
            let (s0, s1) = (slot_at(0), slot_at(1));
            let first: [u8; 8] = b[s0..s0 + 8].try_into().unwrap();
            b.copy_within(s1..s1 + 8, s0);
            b[s1..s1 + 8].copy_from_slice(&first);
        }),
        ("two slots on one cell", |b| {
            let off = cell_of(b, 0) as u16;
            put16(b, slot_at(1) + 4, off);
        }),
        ("a cell over a fence", |b| {
            let off = get16(b, offset_of!(LeanPageHeader, lower_fence_off));
            put16(b, slot_at(8) + 4, off);
        }),
        ("a fence in the header", |b| {
            put16(b, offset_of!(LeanPageHeader, upper_fence_off), 0)
        }),
        ("fences over each other", |b| {
            let off = get16(b, offset_of!(LeanPageHeader, lower_fence_off));
            put16(b, offset_of!(LeanPageHeader, upper_fence_off), off - 2);
        }),
        ("a cell flag no version knows", |b| {
            put16(b, slot_at(0) + 6, 1 << 3)
        }),
        ("a free count one too many", |b| {
            let at = offset_of!(LeanPageHeader, free_bytes);
            put16(b, at, get16(b, at) + 1);
        }),
        ("a free count one too few", |b| {
            let at = offset_of!(LeanPageHeader, free_bytes);
            put16(b, at, get16(b, at) - 1);
        }),
        ("reserved bytes set", |b| {
            b[offset_of!(LeanPageHeader, reserved)] = 1
        }),
        ("a leaf above level 0", |b| {
            b[offset_of!(LeanPageHeader, level)] = 1
        }),
        ("a leaf with a first child", |b| {
            b[offset_of!(LeanPageHeader, first_child)] = 1
        }),
        ("a key below the lower fence", |b| {
            let at = cell_of(b, 0) + 4;
            b[at] = b'0';
        }),
        ("a key at the upper fence", |b| {
            let at = cell_of(b, 8) + 4;
            b[at] = b'2';
        }),
        ("data before the slots end", |b| {
            put16(b, offset_of!(LeanPageHeader, data_start), 110)
        }),
    ];
    let on_inner: &[Mutation] = &[
        ("an inner page at level 0", |b| {
            b[offset_of!(LeanPageHeader, level)] = 0
        }),
        ("an absent fence with an offset", |b| {
            put16(b, offset_of!(LeanPageHeader, upper_fence_off), 4000)
        }),
        ("an absent fence with a length", |b| {
            put16(b, offset_of!(LeanPageHeader, lower_fence_len), 1)
        }),
        ("a child of seven bytes", |b| {
            let at = cell_of(b, 0) + 2;
            put16(b, at, 7);
            let free = offset_of!(LeanPageHeader, free_bytes);
            put16(b, free, get16(b, free) + 1);
        }),
    ];
    let on_text: &[Mutation] = &[("a key that is not UTF-8", |b| {
        let at = cell_of(b, 8) + 4 + 5;
        b[at] = 0xFF;
    })];
    let on_fences: &[Mutation] = &[("an upper fence below the lower", |b| {
        let at = usize::from(get16(b, offset_of!(LeanPageHeader, upper_fence_off))) + 1;
        b[at] = b'0';
    })];
    let on_text_fences: &[Mutation] = &[("a fence that is not UTF-8", |b| {
        let off = usize::from(get16(b, offset_of!(LeanPageHeader, lower_fence_off)));
        let len = usize::from(get16(b, offset_of!(LeanPageHeader, lower_fence_len)));
        b[off + len - 1] = 0xFF;
    })];
    let on_mid_utf8: &[Mutation] = &[(
        "a mid-UTF-8-char prefix split whose suffix breaks UTF-8",
        |b| {
            // Rewritten suffix `[0xA4, 0x20]` stays strictly between `[0xA0, 0x80]` and
            // `[0xBF, 0xBF]`, with matching head and hints, so only full-key UTF-8 validation
            // rejects `[0xE0, 0xA4, 0x20]`.
            let at = cell_of(b, 0) + 4;
            b[at + 1] = 0x20;
            let head = u32::from_be_bytes([0xA4, 0x20, 0, 0]);
            b[slot_at(0)..slot_at(0) + 4].copy_from_slice(&head.to_le_bytes());
            let hints_off = offset_of!(LeanPageHeader, hints);
            for i in 0..HINT_COUNT {
                b[hints_off + i * 4..hints_off + i * 4 + 4].copy_from_slice(&head.to_le_bytes());
            }
        },
    )];
    let on_non_bytewise_head: &[Mutation] = &[("a non-zero key_head under NOCASE/RTRIM", |b| {
        b[slot_at(0)] = 1;
    })];
    for (page, order, mutations) in [
        (&leaf, binary, on_leaf),
        (&inner, binary, on_inner),
        (&text, utf8, on_text),
        (&fences, binary, on_fences),
        (&text_fences, utf8, on_text_fences),
        (&mid_utf8, utf8, on_mid_utf8),
        (&nocase_page, nocase, on_non_bytewise_head),
        (&rtrim_page, rtrim, on_non_bytewise_head),
    ] {
        for (what, mutate) in mutations {
            let mut b = page.as_bytes().to_vec();
            mutate(&mut b);
            assert!(
                matches!(LeanPage::from_bytes(&b, order), Err(LimboError::Corrupt(_))),
                "{what} was read back"
            );
        }
    }
}

/// S6.3.1 across levels: a key is capped at the size a fenceless inner page can post with its
/// child, whatever prefix the page taking it strips. A leaf whose fences share 500 bytes refuses
/// a 700-byte key that its prefix alone would let fit, takes keys at the cap until full, and its
/// split's separator posts into a root inner page.
#[test]
fn every_split_separator_posts_into_a_root_inner_page() {
    let order = KeyOrder::ascending(Collation::Binary);
    let max_key = lean_max_inline_cell(0) - size_of::<u64>();
    let shared = vec![b'p'; 500];
    let with = |tail: &[u8]| [shared.as_slice(), tail].concat();
    let mut leaf = LeanPage::new(
        LeanKind::Leaf,
        0,
        Some(&with(b"a")),
        Some(&with(b"z")),
        0,
        order,
    )
    .unwrap();
    let mut long = with(b"m");
    long.resize(700, b'x');
    assert!(matches!(
        leaf.insert(&long, b"v", CellFlags::empty()),
        Err(LimboError::TooBig)
    ));
    let key_at = |n: u32| {
        let mut k = with(format!("m{n:05}").as_bytes());
        k.resize(max_key, b'x');
        k
    };
    let mut over = key_at(0);
    over.push(b'x');
    assert!(matches!(
        leaf.insert(&over, b"", CellFlags::empty()),
        Err(LimboError::TooBig)
    ));
    let mut n = 0u32;
    while leaf.insert(&key_at(n), b"v", CellFlags::empty()).unwrap() == Put::Done {
        n += 1;
    }
    assert!(n > 2);
    let split = leaf.split(7, None).unwrap();
    assert_eq!(split.separator.len(), max_key);
    let mut root = LeanPage::new(LeanKind::Inner, 1, None, None, 2, order).unwrap();
    assert_eq!(
        root.insert(&split.separator, &7u64.to_le_bytes(), CellFlags::empty())
            .unwrap(),
        Put::Done
    );
    assert!(matches!(
        LeanPage::new(LeanKind::Leaf, 0, Some(&over), None, 0, order),
        Err(LimboError::TooBig)
    ));
}

/// SQLite's `NOCASE` (`sqlite3StrNICmp`, `translate/collate.rs`) stops at a NUL both keys share
/// there and orders them by length: `"a\0b"` and `"A\0c"` are one key, below `"a\0bb"`.
#[test]
fn nocase_stops_at_a_shared_nul_and_orders_by_length() {
    let order = KeyOrder::ascending(Collation::NoCase);
    assert_eq!(order.compare(b"a\0b", b"A\0c"), Ordering::Equal);
    assert_eq!(order.compare(b"a\0z", b"a\0bb"), Ordering::Less);
    assert_eq!(order.compare(b"a\0", b"a"), Ordering::Greater);
    assert_eq!(order.compare(b"a\0z", b"a\x01"), Ordering::Less);
    let mut p = LeanPage::new(LeanKind::Leaf, 0, None, None, 0, order).unwrap();
    assert_eq!(
        p.insert(b"a\0b", b"1", CellFlags::empty()).unwrap(),
        Put::Done
    );
    assert!(matches!(
        p.insert(b"A\0c", b"2", CellFlags::empty()),
        Err(LimboError::Constraint(_))
    ));
}

/// An inner page's values are children, eight bytes each; a leaf has no children to route to;
/// a leaf sits at level 0 without a first child, an inner page above it.
#[test]
fn inner_values_kinds_and_levels_are_checked() {
    let order = KeyOrder::ascending(Collation::Binary);
    let mut inner = LeanPage::new(LeanKind::Inner, 1, None, None, 1, order).unwrap();
    for bad in [&[1u8; 7][..], &[1u8; 9][..], &[][..]] {
        assert!(matches!(
            inner.insert(b"k", bad, CellFlags::empty()),
            Err(LimboError::InvalidArgument(_))
        ));
    }
    assert_eq!(
        inner
            .insert(b"k", &5u64.to_le_bytes(), CellFlags::empty())
            .unwrap(),
        Put::Done
    );
    assert!(matches!(
        inner.update(b"k", &[5u8; 4], CellFlags::empty()),
        Err(LimboError::InvalidArgument(_))
    ));
    assert_eq!(inner.child(0).unwrap(), 5);
    assert_eq!(inner.route(b"z").unwrap(), 5);

    let mut leaf = LeanPage::new(LeanKind::Leaf, 0, None, None, 0, order).unwrap();
    leaf.insert(b"k", &5u64.to_le_bytes(), CellFlags::empty())
        .unwrap();
    assert!(matches!(
        leaf.route(b"k"),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(leaf.child(0), Err(LimboError::InvalidArgument(_))));
    for (kind, level, first_child) in [
        (LeanKind::Leaf, 1, 0),
        (LeanKind::Leaf, 0, 3),
        (LeanKind::Inner, 0, 3),
    ] {
        assert!(
            matches!(
                LeanPage::new(kind, level, None, None, first_child, order),
                Err(LimboError::InvalidArgument(_))
            ),
            "{kind:?} at level {level} with first child {first_child}"
        );
    }
}

/// P1 regression: `LeanPage::update()` validates cell size against the stored key's length
/// (`prefix_len + suffix.len()`), not the incoming lookup key's length. Under `RTRIM`:
/// - updating a long-stored key (`"a"` + 500 spaces) via short `b"a"` + 100-byte value returns
///   `Err(TooBig)` without mutating the page (which still passes `from_bytes()` and `split()`);
/// - updating a short-stored key (`b"a"`) via padded `"a"` + 500 spaces + 100-byte value returns
///   `Ok(Put::Done)` and passes `from_bytes()`.
#[test]
fn rtrim_update_sizes_against_stored_key_not_lookup_key() {
    let order = KeyOrder::ascending(Collation::Rtrim);
    let mut padded = Vec::with_capacity(501);
    padded.push(b'a');
    padded.resize(501, b' ');

    // (a) Long-stored key updated via short lookup key + 100-byte value exceeds inline limit.
    let mut long_page = LeanPage::new(LeanKind::Leaf, 0, None, None, 0, order).unwrap();
    assert_eq!(
        long_page.insert(&padded, b"v", CellFlags::empty()).unwrap(),
        Put::Done
    );
    assert_eq!(
        long_page.insert(b"z", b"w", CellFlags::empty()).unwrap(),
        Put::Done
    );
    let before = *long_page.as_bytes();
    assert!(matches!(
        long_page.update(b"a", &[0xAB; 100], CellFlags::VERSIONED),
        Err(LimboError::TooBig)
    ));
    assert_eq!(*long_page.as_bytes(), before);
    LeanPage::from_bytes(long_page.as_bytes(), order).unwrap();
    let mut for_split = long_page.clone();
    let split = for_split.split(9, None).unwrap();
    LeanPage::from_bytes(for_split.as_bytes(), order).unwrap();
    LeanPage::from_bytes(split.right.as_bytes(), order).unwrap();

    // Exact boundary check on stored 501-byte key: 64-byte value fits (565), 65-byte refuses.
    let max_val = lean_max_inline_cell(0) - padded.len();
    assert!(matches!(
        long_page.update(b"a", &vec![0xCD; max_val + 1], CellFlags::VERSIONED),
        Err(LimboError::TooBig)
    ));
    assert_eq!(
        long_page
            .update(b"a", &vec![0xCD; max_val], CellFlags::VERSIONED)
            .unwrap(),
        Put::Done
    );
    LeanPage::from_bytes(long_page.as_bytes(), order).unwrap();

    // (b) Short-stored key updated via padded lookup key + 100-byte value fits inline limit.
    let mut short_page = LeanPage::new(LeanKind::Leaf, 0, None, None, 0, order).unwrap();
    assert_eq!(
        short_page.insert(b"a", b"v", CellFlags::empty()).unwrap(),
        Put::Done
    );
    assert_eq!(
        short_page
            .update(&padded, &[0xEF; 100], CellFlags::VERSIONED)
            .unwrap(),
        Put::Done
    );
    LeanPage::from_bytes(short_page.as_bytes(), order).unwrap();
    assert_eq!(short_page.key(0).unwrap(), b"a");
    assert_eq!(short_page.value(0).unwrap(), &[0xEF; 100]);
    assert_eq!(short_page.flags(0).unwrap(), CellFlags::VERSIONED);

    // Even a lookup key padded past LEAN_MAX_KEY updates the short stored key cleanly.
    let mut over_max = Vec::with_capacity(LEAN_MAX_KEY + 44);
    over_max.push(b'a');
    over_max.resize(LEAN_MAX_KEY + 44, b' ');
    assert_eq!(
        short_page
            .update(&over_max, &[0x11; 100], CellFlags::empty())
            .unwrap(),
        Put::Done
    );
    LeanPage::from_bytes(short_page.as_bytes(), order).unwrap();
    assert_eq!(short_page.key(0).unwrap(), b"a");
    assert_eq!(short_page.value(0).unwrap(), &[0x11; 100]);
}

/// P2 regression: `LeanKind::Inner` enforces `key > lower_fence` strictly in both `check_key()`
/// (`InvalidArgument`) and `validate()` (`Corrupt`), so `left.merge(&right)` pulling down the
/// shared separator fence can never produce duplicate separator keys.
#[test]
fn inner_page_rejects_key_at_lower_fence_and_merge_never_duplicates() {
    use std::mem::offset_of;
    let binary = KeyOrder::ascending(Collation::Binary);
    let mut inner =
        LeanPage::new(LeanKind::Inner, 1, Some(b"k100"), Some(b"k200"), 10, binary).unwrap();
    assert!(matches!(
        inner.insert(b"k100", &11u64.to_le_bytes(), CellFlags::empty()),
        Err(LimboError::InvalidArgument(_))
    ));
    assert_eq!(
        inner
            .insert(b"k101", &11u64.to_le_bytes(), CellFlags::empty())
            .unwrap(),
        Put::Done
    );
    assert!(matches!(
        inner.split(
            99,
            Some(NewCell {
                key: b"k100",
                value: &12u64.to_le_bytes(),
                flags: CellFlags::empty(),
            }),
        ),
        Err(LimboError::InvalidArgument(_))
    ));
    LeanPage::from_bytes(inner.as_bytes(), binary).unwrap();

    // Crafted image with cell 0's suffix mutated from "101" to "100" (equal to lower_fence "k100"),
    // with key_head and hints updated to match, must be refused as Corrupt by `from_bytes()`.
    let mut crafted = *inner.as_bytes();
    let suffix_at = cell_of(&crafted, 0) + 4;
    crafted[suffix_at..suffix_at + 3].copy_from_slice(b"100");
    let head = u32::from_be_bytes([b'1', b'0', b'0', 0]);
    crafted[slot_at(0)..slot_at(0) + 4].copy_from_slice(&head.to_le_bytes());
    let hints_off = offset_of!(LeanPageHeader, hints);
    for i in 0..HINT_COUNT {
        crafted[hints_off + i * 4..hints_off + i * 4 + 4].copy_from_slice(&head.to_le_bytes());
    }
    assert!(matches!(
        LeanPage::from_bytes(&crafted, binary),
        Err(LimboError::Corrupt(_))
    ));

    // Also strict under descending, NOCASE, and RTRIM orders.
    let desc = KeyOrder::descending(Collation::Binary);
    let mut inner_desc =
        LeanPage::new(LeanKind::Inner, 1, Some(b"k200"), Some(b"k100"), 10, desc).unwrap();
    assert!(matches!(
        inner_desc.insert(b"k200", &11u64.to_le_bytes(), CellFlags::empty()),
        Err(LimboError::InvalidArgument(_))
    ));
    let rtrim = KeyOrder::ascending(Collation::Rtrim);
    let mut inner_rtrim =
        LeanPage::new(LeanKind::Inner, 1, Some(b"k100"), Some(b"k200"), 10, rtrim).unwrap();
    assert!(matches!(
        inner_rtrim.insert(b"k100   ", &11u64.to_le_bytes(), CellFlags::empty()),
        Err(LimboError::InvalidArgument(_))
    ));
    let nocase = KeyOrder::ascending(Collation::NoCase);
    let mut inner_nocase =
        LeanPage::new(LeanKind::Inner, 1, Some(b"k100"), Some(b"k200"), 10, nocase).unwrap();
    assert!(matches!(
        inner_nocase.insert(b"K100", &11u64.to_le_bytes(), CellFlags::empty()),
        Err(LimboError::InvalidArgument(_))
    ));

    // Neighbouring inner pages: right cannot hold key == right.lower_fence == left.upper_fence,
    // so `left.merge(&right)` pulls down the separator once with zero duplicates and passes
    // `from_bytes()`.
    let mut left = LeanPage::new(LeanKind::Inner, 1, None, Some(b"k100"), 1, binary).unwrap();
    left.insert(b"k050", &2u64.to_le_bytes(), CellFlags::empty())
        .unwrap();
    let mut right =
        LeanPage::new(LeanKind::Inner, 1, Some(b"k100"), Some(b"k200"), 3, binary).unwrap();
    assert!(matches!(
        right.insert(b"k100", &99u64.to_le_bytes(), CellFlags::empty()),
        Err(LimboError::InvalidArgument(_))
    ));
    right
        .insert(b"k150", &4u64.to_le_bytes(), CellFlags::empty())
        .unwrap();
    assert!(left.merge(&right).unwrap());
    LeanPage::from_bytes(left.as_bytes(), binary).unwrap();
    let keys: Vec<Vec<u8>> = (0..left.count().unwrap())
        .map(|i| left.key(i).unwrap())
        .collect();
    assert_eq!(
        keys,
        vec![b"k050".to_vec(), b"k100".to_vec(), b"k150".to_vec()]
    );
    assert_eq!(left.route(b"k000").unwrap(), 1);
    assert_eq!(left.route(b"k050").unwrap(), 2);
    assert_eq!(left.route(b"k099").unwrap(), 2);
    assert_eq!(left.route(b"k100").unwrap(), 3);
    assert_eq!(left.route(b"k149").unwrap(), 3);
    assert_eq!(left.route(b"k150").unwrap(), 4);
}
