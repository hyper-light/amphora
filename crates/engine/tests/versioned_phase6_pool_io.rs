//! End-to-end Phase 6 integration tests (`docs/CONCURRENCY_DESIGN_PT2.md` Items 6.2 & 6.3):
//!
//! 1. Zero-lock, zero-allocation hot cache hits across BOTH `Pool` (`pool.rs`) and `SlabPool`
//!    (`seqlock_pool.rs`) under `EvictionPolicy::Sieve` and `EvictionPolicy::S3Fifo`.
//! 2. Scan-pollution immunity (`S6.3.2`): `>= 90%` hot hit ratio under 4 concurrent full-table
//!    cold scans over an 8x-RAM table (with an independent LRU oracle failing as non-vacuity).
//! 3. Bounded eviction scan steps (`<= 2 * frame_count`) when pinned (`§13.1 Risk #5`), dirty
//!    `KickDirtyWriteback` handling on BOTH pools, and reversible in-place policy toggling.
//! 4. Live `disk::Files` backed by registered-buffer `IoRingBackend` (0 steady-state heap allocs,
//!    multi-lane ACID commit/checkpoint/reopen, and `ProbeOverride` fallback `S6.2.1`).
//! 5. End-to-end `Database` + `Pool` + `disk::Simulated` (backed by `SimulatedIoRing`) proving
//!    NVMe FDP `WriteStreamHint` routing and crash/power-cut recovery across every `FaultStage`
//!    with 0 lost acknowledged commits and 0 corrupt pages.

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

use amphora_engine::storage::machine_profile::MachineProfile;
use amphora_engine::storage::versioned::blink::{Comparator, Descender};
use amphora_engine::storage::versioned::disk::{Disk, File, Files, Simulated};
use amphora_engine::storage::versioned::durable::Database;
use amphora_engine::storage::versioned::io_ring::{
    FaultStage, NativeProbeFailure, ProbeOverride, WriteStreamHint,
};
use amphora_engine::storage::versioned::page::PAGE_SIZE;
use amphora_engine::storage::versioned::pool::Pool;
use amphora_engine::storage::versioned::seqlock_pool::{
    OptimisticFrame, PageId, ReadRefused, SlabPool, PAGE_WORDS,
};
use amphora_engine::storage::versioned::sieve_page::EvictionPolicy;
use amphora_engine::LimboError;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Barrier};
use std::time::Duration;

struct CountingAlloc;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
}

// SAFETY: Delegates directly to `System`; const-initialized thread-locals never allocate.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = ALLOCS.try_with(|n| n.set(n.get() + 1));
            }
        });
        // SAFETY: Same contract as `GlobalAlloc::alloc`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` was allocated by `System.alloc(layout)`.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

fn count_allocs(work: impl FnOnce()) -> u64 {
    ALLOCS.with(|n| n.set(0));
    COUNTING.with(|on| on.set(true));
    work();
    COUNTING.with(|on| on.set(false));
    ALLOCS.with(Cell::get)
}

const FRAME_BYTES: u64 = std::mem::size_of::<OptimisticFrame>() as u64;

fn cmp() -> Comparator {
    Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
}

fn page_id(n: u64) -> PageId {
    PageId::new(n).unwrap()
}

fn slab_pool(frames: u64, policy: EvictionPolicy) -> SlabPool {
    SlabPool::new_with_policy(
        &MachineProfile::current().unwrap(),
        frames * FRAME_BYTES,
        policy,
    )
    .unwrap()
}

fn fill_pattern(page: u64, gen: u8, out: &mut [u8]) {
    for (idx, b) in out.iter_mut().enumerate() {
        *b =
            ((page.wrapping_mul(31) ^ (idx as u64).wrapping_mul(17) ^ u64::from(gen)) & 0xFF) as u8;
    }
}

fn matches_pattern(page: u64, gen: u8, data: &[u8]) -> bool {
    data.len() == PAGE_SIZE
        && data.iter().enumerate().all(|(idx, &b)| {
            b == ((page.wrapping_mul(31) ^ (idx as u64).wrapping_mul(17) ^ u64::from(gen)) & 0xFF)
                as u8
        })
}

fn page_words_pattern(page: u64, gen: u64) -> [u64; PAGE_WORDS] {
    std::array::from_fn(|i| {
        page.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ gen.wrapping_shl(40) ^ (i as u64)
    })
}

fn seeded_sim_disk(pages: u64, seed: u64) -> Arc<Simulated> {
    let sim = Arc::new(Simulated::new(seed, 1).unwrap());
    let mut buf = [0u8; PAGE_SIZE];
    for p in 1..=pages {
        fill_pattern(p, 1, &mut buf);
        sim.write_at(File::Data, p * (PAGE_SIZE as u64), &buf)
            .unwrap();
    }
    sim.sync(File::Data).unwrap();
    sim
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

fn zipf_cdf(n: usize) -> Vec<f64> {
    let mut sum = 0.0;
    (1..=n)
        .map(|k| {
            sum += 1.0 / (k as f64);
            sum
        })
        .collect()
}

fn sample_zipf(cdf: &[f64], rng: &mut Rng) -> usize {
    let u = (rng.next() >> 11) as f64 / (1u64 << 53) as f64 * cdf[cdf.len() - 1];
    cdf.partition_point(|c| *c < u).min(cdf.len() - 1)
}

/// Independent naive LRU oracle used as non-vacuity control for scan-pollution immunity.
struct NaiveLru {
    cap: usize,
    order: VecDeque<u64>,
}

impl NaiveLru {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            order: VecDeque::with_capacity(cap),
        }
    }

    fn access(&mut self, page: u64) -> bool {
        if let Some(pos) = self.order.iter().position(|&p| p == page) {
            self.order.remove(pos);
            self.order.push_back(page);
            return true;
        }
        if self.order.len() == self.cap {
            self.order.pop_front();
        }
        self.order.push_back(page);
        false
    }
}

fn db_rows(db: &Database) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut d = Descender::new();
    let snap = db.snapshot().unwrap();
    let rows = db.scan(&mut d, &snap, 0, None, usize::MAX).unwrap();
    db.close_snapshot(snap);
    rows.into_iter().collect()
}

/// Deliverable 1 & 3: Live `Pool` and `SlabPool` hot hits acquire ZERO eviction mutexes and
/// allocate ZERO heap objects under BOTH `EvictionPolicy::Sieve` and `EvictionPolicy::S3Fifo`,
/// and hot hits complete unobstructed while a slow cold load is actively in flight.
#[test]
fn p6_pool_and_slab_pool_hot_hits_take_zero_eviction_locks_and_zero_allocs() {
    for policy in [EvictionPolicy::Sieve, EvictionPolicy::S3Fifo] {
        // 1. Live `Pool`: hot optimistic hits & shared reads take 0 eviction locks and 0 allocs.
        const POOL_FRAMES: usize = 32;
        const HOT_PAGES: u64 = 16;
        let disk = seeded_sim_disk(64, 11);
        let pool = Pool::backed(POOL_FRAMES, disk, 64).unwrap();
        pool.set_eviction_policy(policy).unwrap();
        assert_eq!(pool.eviction_policy(), policy);
        pool.set_read_ahead(false);

        // Warm up hot set (load + 3 touches so visited=true and freq=FREQ_CAP).
        for round in 0..4 {
            for p in 1..=HOT_PAGES {
                let r = pool.read(p).unwrap();
                assert!(matches_pattern(p, 1, &r), "warmup round {round} page {p}");
            }
        }
        let locks_before = pool.eviction_lock_acquisitions();
        let scans_before = pool.eviction_stats().scans;
        let mut page_buf = [0u8; PAGE_SIZE];
        let mut head = [0u8; 16];

        let pool_allocs = count_allocs(|| {
            for iter in 0..10_000u64 {
                let p = (iter % HOT_PAGES) + 1;
                let got = pool
                    .try_read_optimistic(p, |snap| snap.read_bytes(0..16, &mut head))
                    .unwrap();
                assert!(got.is_some(), "hot page {p} must hit optimistically");
                let v = pool.try_read_page_optimistic(p, &mut page_buf).unwrap();
                assert!(v.is_some(), "hot page {p} full optimistic hit");
                assert!(matches_pattern(p, 1, &page_buf));
            }
        });
        assert_eq!(pool_allocs, 0, "{policy:?}: Pool hot hit allocated");
        assert_eq!(
            pool.eviction_lock_acquisitions(),
            locks_before,
            "{policy:?}: Pool optimistic hot hit acquired eviction lock"
        );
        assert_eq!(
            pool.eviction_stats().scans,
            scans_before,
            "{policy:?}: Pool hot hit ran eviction scan"
        );

        // Even `Pool::read` on resident pages takes 0 eviction locks.
        for iter in 0..2_000u64 {
            let p = (iter % HOT_PAGES) + 1;
            let r = pool.read(p).unwrap();
            assert!(matches_pattern(p, 1, &r));
        }
        assert_eq!(
            pool.eviction_lock_acquisitions(),
            locks_before,
            "{policy:?}: Pool::read hot hit acquired eviction lock"
        );

        // 2. Live `SlabPool`: hot `fix` hits AND `read_cell_words` take 0 eviction locks & 0 allocs.
        let slab = Arc::new(slab_pool(POOL_FRAMES as u64, policy));
        assert_eq!(slab.eviction_policy(), policy);
        let mut hot_frames = Vec::with_capacity(HOT_PAGES as usize);
        for p in 1..=HOT_PAGES {
            let words = page_words_pattern(p, 0);
            let pin = slab
                .fix(page_id(p), |wl| {
                    wl.write_words(0, &words).unwrap();
                    Ok(())
                })
                .unwrap();
            hot_frames.push((p, pin.frame_id()));
            drop(pin);
        }
        // Warm hits to saturate `visited` and `freq`.
        for _ in 0..3 {
            for &(p, _) in &hot_frames {
                let pin = slab
                    .fix(page_id(p), |_| panic!("unexpected reload on hot page {p}"))
                    .unwrap();
                drop(pin);
            }
        }

        let slab_locks_before = slab.eviction_lock_acquisitions();
        let slab_scans_before = slab.eviction_stats().scans;
        let mut cell = [0u64; 8];
        let slab_allocs = count_allocs(|| {
            for iter in 0..10_000usize {
                let (p, fid) = hot_frames[iter % hot_frames.len()];
                let pin = slab
                    .fix(page_id(p), |_| panic!("unexpected miss on hot page {p}"))
                    .unwrap();
                assert_eq!(pin.frame_id(), fid);
                slab.read_cell_words(fid, page_id(p), 0..8, &mut cell)
                    .unwrap();
                assert_eq!(cell[0], page_words_pattern(p, 0)[0]);
                drop(pin);
            }
        });
        assert_eq!(
            slab_allocs, 0,
            "{policy:?}: SlabPool hot fix/read allocated"
        );
        assert_eq!(
            slab.eviction_lock_acquisitions(),
            slab_locks_before,
            "{policy:?}: SlabPool hot fix/read acquired eviction lock"
        );
        assert_eq!(
            slab.eviction_stats().scans,
            slab_scans_before,
            "{policy:?}: SlabPool hot fix/read ran eviction scan"
        );

        // Behavioral concurrency check: while a cold `fix` is blocked inside `fill`, 4 reader
        // threads complete 4,000 hot `fix` hits with zero eviction locks and zero stalls.
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let slab_loader = Arc::clone(&slab);
        let cold_loader = std::thread::spawn(move || {
            slab_loader
                .fix(page_id(500), |wl| {
                    let _ = entered_tx.send(());
                    let _ = release_rx.recv();
                    wl.write_words(0, &page_words_pattern(500, 0)).unwrap();
                    Ok(())
                })
                .map(|p| p.frame_id())
        });
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("cold loader never entered fill");

        let locks_during_load = slab.eviction_lock_acquisitions();
        std::thread::scope(|s| {
            for tid in 0..4usize {
                let slab = &slab;
                let hot_frames = &hot_frames;
                s.spawn(move || {
                    for iter in 0..1_000usize {
                        let (p, fid) = hot_frames[(tid + iter) % hot_frames.len()];
                        let pin = slab
                            .fix(page_id(p), |_| panic!("hot page {p} reloaded"))
                            .unwrap();
                        assert_eq!(pin.frame_id(), fid);
                    }
                });
            }
        });
        assert_eq!(
            slab.eviction_lock_acquisitions(),
            locks_during_load,
            "{policy:?}: concurrent hot fix hits acquired eviction lock during cold fill"
        );
        release_tx.send(()).unwrap();
        cold_loader.join().unwrap().unwrap();
    }
}

/// Deliverable 3 (`S6.3.2`): Both `Pool` and `SlabPool` resist 4 concurrent full-table cold scans
/// over an 8x-RAM table, preserving `>= 90%` hot OLTP hit ratio under BOTH `EvictionPolicy::Sieve`
/// and `EvictionPolicy::S3Fifo` (with an independent LRU oracle failing as non-vacuity control).
#[test]
fn p6_pool_and_slab_pool_resist_four_concurrent_cold_scans_above_90_percent_hit_ratio() {
    const FRAMES: usize = 64;
    const HOT_PAGES: u64 = 24;
    const COLD_START: u64 = 100;
    const COLD_PAGES: u64 = (FRAMES as u64) * 8; // 512 cold pages = 8x pool RAM!
    const SCANNERS: usize = 4;
    const HOT_OPS_PER_READER: usize = 4_000;
    const HOT_READERS: usize = 4;

    // Non-vacuity control: interleave 4 cold scans with Zipfian hot reads on naive LRU -> < 90%.
    {
        let mut lru = NaiveLru::new(FRAMES);
        let cdf = zipf_cdf(HOT_PAGES as usize);
        let mut rng = Rng(0x6320_1234);
        for p in 1..=HOT_PAGES {
            lru.access(p);
            lru.access(p);
        }
        let mut lru_hits = 0usize;
        let mut lru_total = 0usize;
        for step in 0..(COLD_PAGES as usize) {
            for s in 0..SCANNERS {
                let cp = COLD_START + ((step + s * 128) as u64 % COLD_PAGES);
                lru.access(cp);
            }
            let hp = (sample_zipf(&cdf, &mut rng) as u64) + 1;
            if lru.access(hp) {
                lru_hits += 1;
            }
            lru_total += 1;
        }
        assert!(
            lru_hits * 100 < lru_total * 90,
            "non-vacuity: naive LRU unexpectedly hit {lru_hits}/{lru_total}"
        );
    }

    for policy in [EvictionPolicy::Sieve, EvictionPolicy::S3Fifo] {
        // Part A: Live `Pool` under 4 concurrent cold scanners + 4 hot OLTP readers.
        let total_disk_pages = COLD_START + COLD_PAGES;
        let disk = seeded_sim_disk(total_disk_pages, 632);
        let pool = Arc::new(Pool::backed(FRAMES, disk, total_disk_pages).unwrap());
        pool.set_eviction_policy(policy).unwrap();
        pool.set_read_ahead(false);

        // Warm up the hot working set so it is established before the cold scan storm arrives.
        for _ in 0..4 {
            for p in 1..=HOT_PAGES {
                let r = pool.read(p).unwrap();
                assert!(matches_pattern(p, 1, &r));
            }
        }

        let start = Barrier::new(SCANNERS + HOT_READERS);
        let scans_done = AtomicU64::new(0);
        let hot_hits = AtomicU64::new(0);
        let hot_total = AtomicU64::new(0);
        let cold_reads = AtomicU64::new(0);

        std::thread::scope(|s| {
            for scanner_id in 0..SCANNERS {
                let (pool, start, scans_done, cold_reads) =
                    (&pool, &start, &scans_done, &cold_reads);
                s.spawn(move || {
                    start.wait();
                    for round in 0..2u64 {
                        for off in 0..COLD_PAGES {
                            let p = COLD_START
                                + ((off + (scanner_id as u64) * 127 + round * 13) % COLD_PAGES);
                            let r = pool.read(p).unwrap();
                            assert!(matches_pattern(p, 1, &r), "corrupt cold page {p}");
                            cold_reads.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    scans_done.fetch_add(1, Ordering::Release);
                });
            }
            for reader_id in 0..HOT_READERS {
                let (pool, start, scans_done, hot_hits, hot_total) =
                    (&pool, &start, &scans_done, &hot_hits, &hot_total);
                s.spawn(move || {
                    let cdf = zipf_cdf(HOT_PAGES as usize);
                    let mut rng = Rng(0x000A_11CE_0000 + reader_id as u64);
                    let mut buf = [0u8; PAGE_SIZE];
                    start.wait();
                    let mut ops = 0usize;
                    while ops < HOT_OPS_PER_READER
                        || scans_done.load(Ordering::Acquire) < SCANNERS as u64
                    {
                        let p = (sample_zipf(&cdf, &mut rng) as u64) + 1;
                        if pool
                            .try_read_page_optimistic(p, &mut buf)
                            .unwrap()
                            .is_some()
                        {
                            assert!(matches_pattern(p, 1, &buf), "corrupt hot opt page {p}");
                            hot_hits.fetch_add(1, Ordering::Relaxed);
                        } else {
                            let r = pool.read(p).unwrap();
                            assert!(matches_pattern(p, 1, &r), "corrupt hot fallback page {p}");
                        }
                        hot_total.fetch_add(1, Ordering::Relaxed);
                        ops += 1;
                    }
                });
            }
        });

        let hits = hot_hits.load(Ordering::Relaxed);
        let total = hot_total.load(Ordering::Relaxed);
        let c = pool.counts();
        assert!(
            c.evictions >= COLD_PAGES * 2,
            "{policy:?} Pool non-vacuity: expected heavy cold-scan eviction, got {c:?}"
        );
        assert!(
            hits * 100 >= total * 90,
            "{policy:?} Pool hot hit ratio fell below 90%: {hits}/{total} ({:.2}%), cold_reads={}, counts={c:?}",
            (hits as f64) * 100.0 / (total as f64),
            cold_reads.load(Ordering::Relaxed)
        );
        assert!(
            pool.eviction_stats().max_scan_steps <= (2 * FRAMES) as u64,
            "{policy:?} Pool exceeded 2 * frame_count scan bound: {:?}",
            pool.eviction_stats()
        );

        // Part B: Live `SlabPool` under 4 concurrent cold scanners + 4 hot OLTP readers.
        let slab = Arc::new(slab_pool(FRAMES as u64, policy));
        for _ in 0..4 {
            for p in 1..=HOT_PAGES {
                let words = page_words_pattern(p, 1);
                let pin = slab
                    .fix(page_id(p), |wl| {
                        wl.write_words(0, &words).unwrap();
                        Ok(())
                    })
                    .unwrap();
                drop(pin);
            }
        }

        let start = Barrier::new(SCANNERS + HOT_READERS);
        let scans_done = AtomicU64::new(0);
        let slab_hot_hits = AtomicU64::new(0);
        let slab_hot_total = AtomicU64::new(0);

        std::thread::scope(|s| {
            for scanner_id in 0..SCANNERS {
                let (slab, start, scans_done) = (&slab, &start, &scans_done);
                s.spawn(move || {
                    start.wait();
                    for round in 0..2u64 {
                        for off in 0..COLD_PAGES {
                            let p = COLD_START
                                + ((off + (scanner_id as u64) * 127 + round * 13) % COLD_PAGES);
                            let words = page_words_pattern(p, 1);
                            let pin = slab
                                .fix(page_id(p), |wl| {
                                    wl.write_words(0, &words).unwrap();
                                    Ok(())
                                })
                                .unwrap();
                            let mut check = [0u64; 4];
                            loop {
                                match pin
                                    .frame()
                                    .try_read_cell_words(page_id(p), 0..4, &mut check)
                                {
                                    Ok(_) => break,
                                    Err(ReadRefused::Latched | ReadRefused::Changed) => {
                                        std::thread::yield_now();
                                    }
                                    Err(other) => panic!("unexpected cold read refusal {other:?}"),
                                }
                            }
                            assert_eq!(check, words[..4]);
                            drop(pin);
                        }
                    }
                    scans_done.fetch_add(1, Ordering::Release);
                });
            }
            for reader_id in 0..HOT_READERS {
                let (slab, start, scans_done, slab_hot_hits, slab_hot_total) =
                    (&slab, &start, &scans_done, &slab_hot_hits, &slab_hot_total);
                s.spawn(move || {
                    let cdf = zipf_cdf(HOT_PAGES as usize);
                    let mut rng = Rng(0xB0B0_0000 + reader_id as u64);
                    start.wait();
                    let mut ops = 0usize;
                    while ops < HOT_OPS_PER_READER
                        || scans_done.load(Ordering::Acquire) < SCANNERS as u64
                    {
                        let p = (sample_zipf(&cdf, &mut rng) as u64) + 1;
                        let missed = AtomicBool::new(false);
                        let words = page_words_pattern(p, 1);
                        let pin = slab
                            .fix(page_id(p), |wl| {
                                missed.store(true, Ordering::Relaxed);
                                wl.write_words(0, &words).unwrap();
                                Ok(())
                            })
                            .unwrap();
                        let mut check = [0u64; 4];
                        loop {
                            match pin
                                .frame()
                                .try_read_cell_words(page_id(p), 0..4, &mut check)
                            {
                                Ok(_) => break,
                                Err(ReadRefused::Latched | ReadRefused::Changed) => {
                                    std::thread::yield_now();
                                }
                                Err(other) => panic!("unexpected hot read refusal {other:?}"),
                            }
                        }
                        assert_eq!(check, words[..4]);
                        if !missed.load(Ordering::Relaxed) {
                            slab_hot_hits.fetch_add(1, Ordering::Relaxed);
                        }
                        slab_hot_total.fetch_add(1, Ordering::Relaxed);
                        ops += 1;
                    }
                });
            }
        });

        let sh = slab_hot_hits.load(Ordering::Relaxed);
        let st = slab_hot_total.load(Ordering::Relaxed);
        let sstats = slab.eviction_stats();
        assert!(
            sstats.evictions >= COLD_PAGES * 2,
            "{policy:?} SlabPool non-vacuity: expected evictions, got {sstats:?}"
        );
        assert!(
            sh * 100 >= st * 90,
            "{policy:?} SlabPool hot hit ratio fell below 90%: {sh}/{st} ({:.2}%), stats={sstats:?}",
            (sh as f64) * 100.0 / (st as f64)
        );
        assert!(
            sstats.max_scan_steps <= (2 * FRAMES) as u64,
            "{policy:?} SlabPool exceeded 2 * frame_count scan bound: {sstats:?}"
        );
    }
}

/// Deliverable 1 & 3 (`§13.1 Risk #5`): Pinned frames bound eviction scans to `<= 2 * frame_count`,
/// dirty frames trigger `KickDirtyWriteback` on BOTH `Pool` (spilling to `File::Spill`) and
/// `SlabPool` (`fix_with_writeback`, with `fix` failing closed on dirty-only pools), and in-place
/// `Sieve <-> S3Fifo` policy toggling preserves all resident pages.
#[test]
fn p6_pinned_pool_bounds_eviction_scan_steps_and_kicks_dirty_writeback() {
    const N: usize = 12;
    for policy in [EvictionPolicy::Sieve, EvictionPolicy::S3Fifo] {
        // 1. Live `Pool`.
        let disk = seeded_sim_disk(32, 99);
        let pool = Pool::backed(N, disk, 32).unwrap();
        pool.set_eviction_policy(policy).unwrap();
        pool.set_read_ahead(false);

        // Make page 5 dirty and keep all N pages resident + pinned.
        {
            let mut w = pool.write(5).unwrap();
            fill_pattern(5, 7, &mut w);
        }
        let mut pins: Vec<_> = (1..=N as u64)
            .map(|p| Some(pool.read(p).unwrap()))
            .collect();

        // All frames pinned -> MemoryBudget refusal in <= 2 * N steps.
        let before = pool.eviction_stats();
        assert!(
            matches!(pool.read(20), Err(LimboError::MemoryBudget(_))),
            "{policy:?} Pool must refuse when all frames pinned"
        );
        let after = pool.eviction_stats();
        assert!(
            after.steps - before.steps <= (2 * N) as u64,
            "{policy:?} Pool scan exceeded 2 * N: {before:?} -> {after:?}"
        );
        assert!(after.busy > before.busy);

        // Unpin ONLY dirty page 5 -> eviction must KickDirtyWriteback, spill page 5, and load 20!
        pins[4] = None;
        let kicks_before = pool.eviction_stats().dirty_kicks;
        let spills_before = pool.counts().spilled;
        let r20 = pool.read(20).unwrap();
        assert!(matches_pattern(20, 1, &r20));
        assert!(
            pool.eviction_stats().dirty_kicks > kicks_before,
            "{policy:?} Pool must kick dirty writeback for frame holding dirty page 5"
        );
        assert!(pool.counts().spilled > spills_before);
        assert!(pool.eviction_stats().max_scan_steps <= (2 * N) as u64);

        // Toggle policy in place while pages are resident, drop pins, verify dirty page 5 reloads
        // cleanly from the spill file with gen 7 bytes intact!
        let other = match policy {
            EvictionPolicy::Sieve => EvictionPolicy::S3Fifo,
            EvictionPolicy::S3Fifo => EvictionPolicy::Sieve,
        };
        pool.set_eviction_policy(other).unwrap();
        assert_eq!(pool.eviction_policy(), other);
        drop(r20);
        drop(pins);
        let reloaded_5 = pool.read(5).unwrap();
        assert!(
            matches_pattern(5, 7, &reloaded_5),
            "{policy:?} Pool spilled dirty page 5 bytes corrupted"
        );

        // 2. Live `SlabPool`.
        let slab = slab_pool(N as u64, policy);
        let mut slab_pins: Vec<_> = (1..=N as u64)
            .map(|p| {
                let words = page_words_pattern(p, 0);
                let pin = slab
                    .fix(page_id(p), |wl| {
                        wl.write_words(0, &words).unwrap();
                        Ok(())
                    })
                    .unwrap();
                Some(pin)
            })
            .collect();

        // Mark page 6 dirty with updated words.
        {
            let p6 = slab_pins[5].as_ref().unwrap();
            let wl = p6.try_write_lock().unwrap();
            wl.write_words(0, &page_words_pattern(6, 9)).unwrap();
            wl.write_unlock();
            p6.mark_dirty();
            assert!(p6.is_dirty());
        }

        // All N frames pinned -> MemoryBudget in <= 2 * N steps.
        let before = slab.eviction_stats();
        assert!(
            matches!(
                slab.fix(page_id(99), |_| Ok(())),
                Err(LimboError::MemoryBudget(_))
            ),
            "{policy:?} SlabPool must refuse when all frames pinned"
        );
        let after = slab.eviction_stats();
        assert!(
            after.steps - before.steps <= (2 * N) as u64,
            "{policy:?} SlabPool scan exceeded 2 * N: {before:?} -> {after:?}"
        );
        assert!(after.busy > before.busy);

        // Unpin ONLY dirty page 6: plain `fix` (no writeback handler) fails closed (`Busy`)
        // instead of silently discarding dirty data!
        slab_pins[5] = None;
        assert!(
            matches!(slab.fix(page_id(99), |_| Ok(())), Err(LimboError::Busy)),
            "{policy:?} SlabPool::fix without writeback handler must not drop dirty page 6"
        );
        assert!(slab.resident(page_id(6)).is_some());

        // Now `fix_with_writeback` receives dirty page 6 with exact gen-9 words, writes it back,
        // and admits page 99 cleanly!
        let mut written_back: Vec<(PageId, u64)> = Vec::new();
        let kicks_before = slab.eviction_stats().dirty_kicks;
        let pin99 = slab
            .fix_with_writeback(
                page_id(99),
                |wl| {
                    wl.write_words(0, &page_words_pattern(99, 2)).unwrap();
                    Ok(())
                },
                |dirty_page, frame| {
                    let mut w = [0u64; 4];
                    frame
                        .try_read_cell_words(dirty_page, 0..4, &mut w)
                        .map_err(|_| LimboError::Busy)?;
                    written_back.push((dirty_page, w[0]));
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(
            written_back,
            vec![(page_id(6), page_words_pattern(6, 9)[0])]
        );
        assert!(slab.eviction_stats().dirty_kicks > kicks_before);
        assert!(slab.eviction_stats().max_scan_steps <= (2 * N) as u64);
        assert_eq!(slab.resident(page_id(6)), None);
        assert_eq!(slab.resident(page_id(99)), Some(pin99.frame_id()));

        // Toggle SlabPool policy in place and confirm all remaining residents stay accessible.
        slab.set_eviction_policy(other).unwrap();
        assert_eq!(slab.eviction_policy(), other);
        for pin in slab_pins.iter().flatten() {
            assert_eq!(slab.resident(pin.page()), Some(pin.frame_id()));
        }
        drop(pin99);
        drop(slab_pins);
    }
}

/// Deliverable 2 & 3: Live `disk::Files` executes reads/writes/flushes through registered-buffer
/// `IoRingBackend` with 0 steady-state heap allocations, real ACID commit/checkpoint/reopen
/// persistence, automatic `ProbeOverride` fallback (`S6.2.1`), and on Linux `uring::Uring`
/// delegates cleanly to `IoRingBackend`.
#[test]
fn p6_live_disk_files_and_uring_persist_through_io_ring_with_fallback_and_zero_allocs() {
    // 1. Live `Files::open` + full `Database` multi-lane ACID commit, checkpoint, and reopen.
    let dir = tempfile::tempdir().unwrap();
    let mut oracle = BTreeMap::new();
    {
        let files = Arc::new(Files::open(dir.path(), 4).unwrap());
        let caps = files.capabilities();
        assert!(
            caps.native_ring || caps.fallback_reason.is_some(),
            "non-native backend must report typed fallback_reason: {caps:?}"
        );
        #[cfg(target_os = "macos")]
        {
            assert!(
                caps.native_ring,
                "macOS arm64 must use native ring: {caps:?}"
            );
            assert!(
                caps.registered_buffers,
                "macOS arm64 must use registered buffers: {caps:?}"
            );
            assert_eq!(caps.fallback_reason, None);
        }

        // Steady-state registered-slab I/O performs 0 heap allocations (including >bank_len payload).
        let big_payload = vec![0xA5u8; 70_000];
        let mut read_back = vec![0u8; 70_000];
        let spill = File::Spill;
        // Prime file length once, then measure steady-state read/write/write_sync/sync allocs.
        files.write_sync(spill, 0, &big_payload).unwrap();
        let allocs = count_allocs(|| {
            files.write_at(spill, 0, &big_payload).unwrap();
            files.sync(spill).unwrap();
            files.write_sync(spill, 0, &big_payload).unwrap();
            let n = files.read_at(spill, 0, &mut read_back).unwrap();
            assert_eq!(n, big_payload.len());
        });
        assert_eq!(
            allocs, 0,
            "steady-state Files IoRingBackend read/write/sync must perform 0 heap allocations"
        );
        assert_eq!(read_back, big_payload);
        files.truncate(spill, 0).unwrap();

        let db = Arc::new(Database::open(files, 32, 4, cmp).unwrap());
        // Exercise both SIEVE and S3-FIFO on the live Database pool!
        db.v.pool
            .set_eviction_policy(EvictionPolicy::S3Fifo)
            .unwrap();
        let mut d = Descender::new();
        for batch in 0..20u64 {
            let mut tx = db.begin().unwrap();
            for j in 0..10u64 {
                let k = format!("k-{batch:03}-{j:02}").into_bytes();
                let v = format!("val-{batch:03}-{j:02}-payload-{}", batch * 31 + j).into_bytes();
                db.put(&mut d, &mut tx, 0, &k, &v).unwrap();
                oracle.insert(k, v);
            }
            let lane = db.lane();
            db.commit(tx, &mut d, lane, true).unwrap();
            if batch == 9 {
                db.checkpoint().unwrap();
            }
        }
        assert_eq!(db_rows(&db), oracle);
    }

    // Reopen fresh `Files` + `Database` and prove 100% durable recovery (checkpoint + redo tail).
    {
        let reopened_files = Arc::new(Files::open(dir.path(), 1).unwrap());
        assert_eq!(reopened_files.lanes(), 4);
        let db = Database::open(reopened_files, 32, 1, cmp).unwrap();
        assert_eq!(db_rows(&db), oracle);
    }

    // 2. `ProbeOverride` fallback (`S6.2.1`): seccomp / pre-Win11 fallback keeps identical ACID.
    for failure in [
        NativeProbeFailure::LinuxEnosys,
        NativeProbeFailure::LinuxEperm,
        NativeProbeFailure::WindowsNotSupported,
    ] {
        let fb_dir = tempfile::tempdir().unwrap();
        let mut fb_oracle = BTreeMap::new();
        {
            let files = Arc::new(
                Files::open_with_probe(fb_dir.path(), 2, ProbeOverride::ForceFailure(failure))
                    .unwrap(),
            );
            let caps = files.capabilities();
            assert!(!caps.native_ring);
            assert_eq!(caps.fallback_reason, Some(failure.fallback_reason()));

            let db = Database::open(files, 16, 2, cmp).unwrap();
            let mut d = Descender::new();
            for i in 0..30u64 {
                let mut tx = db.begin().unwrap();
                let k = i.to_be_bytes().to_vec();
                let v = format!("fb-{failure:?}-{i}").into_bytes();
                db.put(&mut d, &mut tx, 0, &k, &v).unwrap();
                db.commit(tx, &mut d, db.lane(), true).unwrap();
                fb_oracle.insert(k, v);
            }
            db.checkpoint().unwrap();
            // Add post-checkpoint redo commits too.
            for i in 30..40u64 {
                let mut tx = db.begin().unwrap();
                let k = i.to_be_bytes().to_vec();
                let v = format!("fb-tail-{i}").into_bytes();
                db.put(&mut d, &mut tx, 0, &k, &v).unwrap();
                db.commit(tx, &mut d, db.lane(), true).unwrap();
                fb_oracle.insert(k, v);
            }
        }
        let reopen = Arc::new(
            Files::open_with_probe(fb_dir.path(), 2, ProbeOverride::ForceFailure(failure)).unwrap(),
        );
        let db = Database::open(reopen, 16, 2, cmp).unwrap();
        assert_eq!(db_rows(&db), fb_oracle);
    }

    // 3. Linux `uring::Uring` delegation smoke test.
    #[cfg(all(target_os = "linux", feature = "io_uring"))]
    {
        let u_dir = tempfile::tempdir().unwrap();
        match amphora_engine::storage::versioned::uring::Uring::open(u_dir.path(), 2) {
            Ok(uring_disk) => {
                let db = Database::open(Arc::new(uring_disk), 16, 2, cmp).unwrap();
                let mut d = Descender::new();
                let mut tx = db.begin().unwrap();
                db.put(&mut d, &mut tx, 0, b"uring-k", b"uring-v").unwrap();
                db.commit(tx, &mut d, db.lane(), true).unwrap();
                assert_eq!(
                    db_rows(&db).get(b"uring-k".as_slice()),
                    Some(&b"uring-v".to_vec())
                );
            }
            Err(LimboError::IoBackendUnavailable(_)) => {}
            Err(e) => panic!("unexpected Uring::open error: {e}"),
        }
    }
}

type CommitChanges = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

fn run_crash_workload(
    disk: &Arc<Simulated>,
    policy: EvictionPolicy,
    crash_at_op: Option<u64>,
    fault: Option<(u64, FaultStage)>,
) -> (Vec<CommitChanges>, usize) {
    const FRAMES: usize = 10;
    let db = Database::open(disk.clone(), FRAMES, 2, cmp).unwrap();
    db.v.pool.set_eviction_policy(policy).unwrap();
    if let Some(op) = crash_at_op {
        disk.crash_after(op);
    }
    if let Some((after, stage)) = fault {
        disk.inject_fault_after(after, stage);
    }

    let mut d = Descender::new();
    let mut commits = Vec::new();
    let mut acknowledged = 0usize;
    let mut seed = crash_at_op.unwrap_or(17) ^ 0x517C_C1B7;

    'outer: for step in 0..32u64 {
        let mut tx = db.begin().unwrap();
        let mut changes = BTreeMap::new();
        for _ in 0..10 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let k = ((seed >> 33) % 240).to_be_bytes().to_vec();
            if (seed >> 60).is_multiple_of(5) {
                if db.remove(&mut d, &mut tx, 0, &k).is_err() {
                    break 'outer;
                }
                changes.insert(k, None);
            } else {
                let len = 360 + ((seed >> 44) as usize % 280);
                let v = vec![((seed >> 24) & 0xFF) as u8; len];
                if db.put(&mut d, &mut tx, 0, &k, &v).is_err() {
                    break 'outer;
                }
                changes.insert(k, Some(v));
            }
        }
        commits.push(changes);
        let durable = step % 3 != 0;
        let lane = db.lane();
        match db.commit(tx, &mut d, lane, durable) {
            Ok(_) if durable => acknowledged = commits.len(),
            Ok(_) => {}
            Err(_) => break 'outer,
        }
        if step % 14 == 13 && db.checkpoint().is_err() {
            break 'outer;
        }
    }
    (commits, acknowledged)
}

fn verify_recovered_prefix(
    disk: &Arc<Simulated>,
    commits: &[CommitChanges],
    acknowledged: usize,
    label: &str,
) {
    let db = Database::open(disk.clone(), 20, 2, cmp)
        .unwrap_or_else(|e| panic!("{label}: reopen failed with corrupt/error: {e}"));
    let got = db_rows(&db);
    let mut state: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut prefixes = vec![state.clone()];
    for c in commits {
        for (k, v) in c {
            match v {
                Some(val) => {
                    state.insert(k.clone(), val.clone());
                }
                None => {
                    state.remove(k);
                }
            }
        }
        prefixes.push(state.clone());
    }
    let matched = prefixes
        .iter()
        .position(|p| p == &got)
        .unwrap_or_else(|| panic!("{label}: recovered state matches NO valid commit prefix"));
    assert!(
        matched >= acknowledged,
        "{label}: LOST ACKNOWLEDGED COMMITS: recovered {matched} < acknowledged {acknowledged}"
    );
}

/// Deliverable 2 & 3: End-to-end `Database` + `Pool` (`Sieve` & `S3Fifo`) + `disk::Simulated`
/// backed by `io_ring::SimulatedIoRing` verifies NVMe FDP stream routing (`VirtualLogAppend`,
/// `BufferSpill`, `CheckpointImage`) and deterministic crash + 512B torn-write power-cut recovery
/// across EVERY `FaultStage` and across operation crash points: 0 lost acknowledged commits,
/// 0 corrupt pages!
#[test]
fn p6_simulated_io_ring_disk_crash_injection_zero_lost_commits_zero_corrupt_pages() {
    // 1. Clean workload proves all three NVMe FDP stream classes and sync barriers are exercised.
    let probe = Arc::new(Simulated::new(7, 2).unwrap());
    assert!(probe.capabilities().native_ring);
    assert!(probe.capabilities().fdp_hints);
    let (clean_commits, clean_ack) = run_crash_workload(&probe, EvictionPolicy::S3Fifo, None, None);
    assert!(clean_ack >= 15);
    assert!(
        probe.stream_write_count(WriteStreamHint::VirtualLogAppend) > 0,
        "redo commits must tag WriteStreamHint::VirtualLogAppend"
    );
    assert!(
        probe.stream_write_count(WriteStreamHint::BufferSpill) > 0,
        "dirty pool evictions must tag WriteStreamHint::BufferSpill"
    );
    assert!(
        probe.stream_write_count(WriteStreamHint::CheckpointImage) > 0,
        "checkpoints must tag WriteStreamHint::CheckpointImage"
    );
    assert!(probe.sync_count() > 0);
    let total_ops = probe.operations();
    assert!(total_ops > 100);
    probe.power_cut().unwrap();
    verify_recovered_prefix(&probe, &clean_commits, clean_ack, "clean power_cut");

    // 2. Crash at every lifecycle `FaultStage` across both `Sieve` and `S3Fifo` + power cut.
    let mut stage_checks = 0usize;
    let mut total_torn = 0u64;
    for policy in [EvictionPolicy::Sieve, EvictionPolicy::S3Fifo] {
        for stage in [
            FaultStage::Submission,
            FaultStage::WriteBeforeSync,
            FaultStage::SyncBarrier,
            FaultStage::CompletionDelivery,
        ] {
            for after in [0u64, 1, 3, 7, 15, 31, 63] {
                let seed = 1000 + after * 17 + (stage as u64) * 3;
                let disk = Arc::new(Simulated::new(seed, 2).unwrap());
                let (commits, ack) = run_crash_workload(&disk, policy, None, Some((after, stage)));
                disk.power_cut().unwrap();
                total_torn += disk.torn_write_count();
                verify_recovered_prefix(
                    &disk,
                    &commits,
                    ack,
                    &format!("{policy:?} {stage:?} after={after}"),
                );
                stage_checks += 1;
            }
        }
    }
    assert_eq!(stage_checks, 2 * 4 * 7);

    // 3. Sweep Disk operation crash boundaries + power cut (including 512B torn writes).
    let step = (total_ops / 48).max(1);
    let mut op_checks = 0usize;
    let mut crash_op = 1u64;
    while crash_op < total_ops {
        let policy = if op_checks.is_multiple_of(2) {
            EvictionPolicy::Sieve
        } else {
            EvictionPolicy::S3Fifo
        };
        let disk = Arc::new(Simulated::new(crash_op.wrapping_mul(37) + 1, 2).unwrap());
        let (commits, ack) = run_crash_workload(&disk, policy, Some(crash_op), None);
        disk.power_cut().unwrap();
        total_torn += disk.torn_write_count();
        verify_recovered_prefix(&disk, &commits, ack, &format!("{policy:?} op={crash_op}"));
        op_checks += 1;
        crash_op += step;
    }
    assert!(op_checks >= 40);
    assert!(
        total_torn > 0,
        "non-vacuity: power cuts across crash sweeps must inject >= 1 torn sector write"
    );
}

/// Regression (`AC-T1.1.1`, `AC-T1.3.1`): `SlabPool::fix_with_writeback` never drops a concurrent
/// write made while writeback is in flight, and restores the frame's dirty bit if `writeback`
/// returns `Err` or unwinds via panic, under BOTH `EvictionPolicy::Sieve` and `S3Fifo`.
#[test]
fn p6_slab_writeback_preserves_concurrent_write_and_restores_dirty_on_error_or_panic() {
    use std::collections::HashMap;
    use std::sync::Mutex;

    fn write_word0(pool: &SlabPool, page: PageId, value: u64) {
        let pinned = pool
            .fix(page, |_| {
                panic!("page {} must already be resident", page.get())
            })
            .unwrap();
        let latch = pinned.try_write_lock().unwrap();
        latch.write_words(0, &[value]).unwrap();
        drop(latch);
        pinned.mark_dirty();
    }

    for policy in [EvictionPolicy::Sieve, EvictionPolicy::S3Fifo] {
        // Part A: concurrent write B while writeback is persisting A must never be lost.
        {
            let pool = slab_pool(1, policy);
            assert_eq!(pool.stats().capacity_frames, 1);
            let disk: Mutex<HashMap<u64, Vec<u64>>> = Mutex::new(HashMap::new());

            drop(pool.fix(page_id(1), |_| Ok(())).unwrap());
            write_word0(&pool, page_id(1), 0xA0A0);

            let (copied_tx, copied_rx) = mpsc::channel::<()>();
            let (written_tx, written_rx) = mpsc::channel::<()>();
            let writebacks = Mutex::new(0u32);
            std::thread::scope(|s| {
                let pool_ref = &pool;
                let writer = s.spawn(move || {
                    copied_rx.recv().unwrap();
                    write_word0(pool_ref, page_id(1), 0xB0B0);
                    written_tx.send(()).unwrap();
                });
                let mut first = true;
                let loaded = pool.fix_with_writeback(
                    page_id(2),
                    |_| Ok(()),
                    |victim, frame| {
                        let mut words = [0u64; PAGE_WORDS];
                        frame
                            .try_read_page_words(victim, &mut words)
                            .map_err(|e| LimboError::InternalError(format!("{e:?}")))?;
                        disk.lock().unwrap().insert(victim.get(), words.to_vec());
                        *writebacks.lock().unwrap() += 1;
                        if first {
                            first = false;
                            copied_tx.send(()).unwrap();
                            written_rx.recv().unwrap();
                        }
                        Ok(())
                    },
                );
                match loaded {
                    Ok(p2) => drop(p2),
                    Err(LimboError::Busy) => {}
                    Err(other) => panic!("{policy:?}: unexpected error {other:?}"),
                }
                writer.join().unwrap();
            });
            assert!(*writebacks.lock().unwrap() >= 1);

            let p1 = pool
                .fix_with_writeback(
                    page_id(1),
                    |latch| {
                        let words = disk.lock().unwrap().get(&1).cloned().ok_or_else(|| {
                            LimboError::InternalError("page 1 missing from disk".into())
                        })?;
                        latch
                            .write_words(0, &words)
                            .map_err(|e| LimboError::InternalError(format!("{e:?}")))
                    },
                    |victim, frame| {
                        let mut words = [0u64; PAGE_WORDS];
                        frame
                            .try_read_page_words(victim, &mut words)
                            .map_err(|e| LimboError::InternalError(format!("{e:?}")))?;
                        disk.lock().unwrap().insert(victim.get(), words.to_vec());
                        Ok(())
                    },
                )
                .unwrap();
            let mut words = [0u64; PAGE_WORDS];
            p1.frame()
                .try_read_page_words(page_id(1), &mut words)
                .unwrap();
            assert_eq!(words[0], 0xB0B0, "{policy:?}: concurrent write 0xB0B0 lost");
            drop(p1);

            // Evicting page 1 cleanly now must leave 0xB0B0 on disk.
            let p3 = pool
                .fix_with_writeback(
                    page_id(3),
                    |_| Ok(()),
                    |victim, frame| {
                        let mut words = [0u64; PAGE_WORDS];
                        frame
                            .try_read_page_words(victim, &mut words)
                            .map_err(|e| LimboError::InternalError(format!("{e:?}")))?;
                        disk.lock().unwrap().insert(victim.get(), words.to_vec());
                        Ok(())
                    },
                )
                .unwrap();
            drop(p3);
            assert_eq!(
                disk.lock().unwrap().get(&1).map(|w| w[0]),
                Some(0xB0B0),
                "{policy:?}: disk must hold 0xB0B0 after clean eviction"
            );
        }

        // Part B: writeback returning `Err` must restore `dirty = true`.
        {
            let pool = slab_pool(1, policy);
            drop(pool.fix(page_id(1), |_| Ok(())).unwrap());
            write_word0(&pool, page_id(1), 0xC0C0);

            let err = pool.fix_with_writeback(
                page_id(2),
                |_| Ok(()),
                |_, _| Err(LimboError::InternalError("simulated io failure".into())),
            );
            assert!(err.is_err(), "{policy:?}: writeback error must propagate");
            assert!(
                matches!(pool.fix(page_id(2), |_| Ok(())), Err(LimboError::Busy)),
                "{policy:?}: dirty bit must stay set after failed writeback"
            );
            let mut persisted = None;
            let p2 = pool
                .fix_with_writeback(
                    page_id(2),
                    |_| Ok(()),
                    |victim, frame| {
                        let mut w = [0u64; 1];
                        frame
                            .try_read_cell_words(victim, 0..1, &mut w)
                            .map_err(|_| LimboError::Busy)?;
                        persisted = Some((victim, w[0]));
                        Ok(())
                    },
                )
                .unwrap();
            drop(p2);
            assert_eq!(persisted, Some((page_id(1), 0xC0C0)));
        }

        // Part C: writeback panicking must unwind cleanly, restoring `dirty = true` and unpinning.
        {
            let pool = slab_pool(1, policy);
            drop(pool.fix(page_id(1), |_| Ok(())).unwrap());
            write_word0(&pool, page_id(1), 0xD0D0);

            let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = pool.fix_with_writeback(
                    page_id(2),
                    |_| Ok(()),
                    |_, _| panic!("simulated writeback panic"),
                );
            }));
            assert!(unwound.is_err(), "{policy:?}: expected simulated panic");
            assert!(
                matches!(pool.fix(page_id(2), |_| Ok(())), Err(LimboError::Busy)),
                "{policy:?}: panicked writeback must restore dirty bit and release pin"
            );
            let mut persisted = None;
            let p2 = pool
                .fix_with_writeback(
                    page_id(2),
                    |_| Ok(()),
                    |victim, frame| {
                        let mut w = [0u64; 1];
                        frame
                            .try_read_cell_words(victim, 0..1, &mut w)
                            .map_err(|_| LimboError::Busy)?;
                        persisted = Some((victim, w[0]));
                        Ok(())
                    },
                )
                .unwrap();
            drop(p2);
            assert_eq!(persisted, Some((page_id(1), 0xD0D0)));
        }
    }
}

/// Regression (`AC-T1.3.1`, `§13.1 Risk #5`): `SlabPool::fix` succeeds under BOTH `Sieve` and
/// `S3Fifo` whenever any clean evictable frame exists (unvisited or visited) beside dirty frames,
/// and refuses with `LimboError::Busy` only when no clean evictable frame remains.
#[test]
fn p6_slab_fix_evicts_clean_frame_before_kicking_dirty_under_both_policies() {
    for policy in [EvictionPolicy::Sieve, EvictionPolicy::S3Fifo] {
        // Case 1: dirty unvisited page 1 at tail, clean unvisited page 2 behind it.
        {
            let pool = slab_pool(2, policy);
            assert_eq!(pool.stats().capacity_frames, 2);
            {
                let p1 = pool.fix(page_id(1), |_| Ok(())).unwrap();
                let wl = p1.try_write_lock().unwrap();
                wl.write_words(0, &[0x1111]).unwrap();
                drop(wl);
                p1.mark_dirty();
            }
            drop(pool.fix(page_id(2), |_| Ok(())).unwrap());

            let p3 = pool
                .fix(page_id(3), |_| Ok(()))
                .unwrap_or_else(|e| panic!("{policy:?} case 1 refused with {e:?}"));
            assert_eq!(pool.resident(page_id(2)), None);
            assert!(pool.resident(page_id(1)).is_some());
            assert!(pool.eviction_stats().max_scan_steps <= 4);

            // Case 3: once page 3 is also marked dirty (dirty-only pool), plain `fix` refuses Busy.
            p3.mark_dirty();
            drop(p3);
            assert!(
                matches!(pool.fix(page_id(4), |_| Ok(())), Err(LimboError::Busy)),
                "{policy:?}: dirty-only pool must refuse plain fix with Busy"
            );
            assert!(pool.resident(page_id(1)).is_some());
            assert!(pool.resident(page_id(3)).is_some());
        }

        // Case 2: dirty unvisited page 1 at tail, clean VISITED page 2 behind it.
        {
            let pool = slab_pool(2, policy);
            {
                let p1 = pool.fix(page_id(1), |_| Ok(())).unwrap();
                let wl = p1.try_write_lock().unwrap();
                wl.write_words(0, &[0x2222]).unwrap();
                drop(wl);
                p1.mark_dirty();
            }
            // Load page 2 and touch it again so visited=true / freq>=1.
            drop(pool.fix(page_id(2), |_| Ok(())).unwrap());
            drop(pool.fix(page_id(2), |_| panic!("page 2 must hit")).unwrap());

            let p3 = pool
                .fix(page_id(3), |_| Ok(()))
                .unwrap_or_else(|e| panic!("{policy:?} case 2 refused with {e:?}"));
            drop(p3);
            assert_eq!(pool.resident(page_id(2)), None);
            assert!(pool.resident(page_id(1)).is_some());
            assert!(pool.eviction_stats().max_scan_steps <= 4);
        }
    }
}

/// Regression (`AC-T1.1.1`, `AC-T1.4.4`): concurrent `disk::Files::read_at` / `read_run` on
/// `File::Data` execute cleanly in parallel alongside `Journal` syncs and `Spill` writes with 0
/// steady-state heap allocations on `File::Data` reads.
#[test]
fn p6_live_disk_files_concurrent_data_reads_and_zero_allocs() {
    const PAGES: u64 = 64;
    const READERS: usize = 8;
    const READS_PER_THREAD: usize = 256;

    let dir = tempfile::tempdir().unwrap();
    let files = Arc::new(Files::open(dir.path(), 2).unwrap());
    let mut page_buf = [0u8; PAGE_SIZE];
    for p in 0..PAGES {
        fill_pattern(p + 1, 3, &mut page_buf);
        files
            .write_at(File::Data, p * (PAGE_SIZE as u64), &page_buf)
            .unwrap();
    }
    files.sync(File::Data).unwrap();

    // Prime one Data read so any lazy per-thread read shard (Windows) is active, then verify 0 allocs.
    let mut probe = [0u8; PAGE_SIZE];
    assert_eq!(files.read_at(File::Data, 0, &mut probe).unwrap(), PAGE_SIZE);
    assert!(matches_pattern(1, 3, &probe));
    let data_read_allocs = count_allocs(|| {
        for p in 0..PAGES {
            let n = files
                .read_at(File::Data, p * (PAGE_SIZE as u64), &mut probe)
                .unwrap();
            assert_eq!(n, PAGE_SIZE);
        }
    });
    assert_eq!(
        data_read_allocs, 0,
        "steady-state Files::read_at(File::Data) must perform 0 heap allocations"
    );

    let start = Barrier::new(READERS + 1);
    let readers_done = AtomicBool::new(false);
    let completed = AtomicU64::new(0);
    std::thread::scope(|s| {
        let f_writer = Arc::clone(&files);
        let start_w = &start;
        let done_w = &readers_done;
        let writer = s.spawn(move || {
            let mut jbuf = [0x5Au8; PAGE_SIZE];
            let mut sbuf = [0xC3u8; PAGE_SIZE];
            start_w.wait();
            let mut step = 0u64;
            while !done_w.load(Ordering::Acquire) || step < 4 {
                jbuf[0] = (step & 0xFF) as u8;
                sbuf[0] = ((step >> 1) & 0xFF) as u8;
                f_writer.write_sync(File::Journal, 0, &jbuf).unwrap();
                f_writer
                    .write_at(File::Spill, (step % 8) * (PAGE_SIZE as u64), &sbuf)
                    .unwrap();
                step += 1;
            }
            step
        });

        let handles: Vec<_> = (0..READERS)
            .map(|tid| {
                let f = Arc::clone(&files);
                let start_r = &start;
                let completed_r = &completed;
                s.spawn(move || {
                    let mut buf = [0u8; PAGE_SIZE];
                    let mut run_a = [0u8; PAGE_SIZE];
                    let mut run_b = [0u8; PAGE_SIZE];
                    start_r.wait();
                    for iter in 0..READS_PER_THREAD {
                        let p = ((tid * 17 + iter * 7) as u64) % PAGES;
                        let n = f
                            .read_at(File::Data, p * (PAGE_SIZE as u64), &mut buf)
                            .unwrap();
                        assert_eq!(n, PAGE_SIZE);
                        assert!(matches_pattern(p + 1, 3, &buf), "corrupt Data page {p}");
                        if f.reads_runs() && p + 1 < PAGES && iter % 8 == 0 {
                            let mut slices = [&mut run_a[..], &mut run_b[..]];
                            let got = f
                                .read_run(File::Data, p * (PAGE_SIZE as u64), &mut slices)
                                .unwrap();
                            assert_eq!(got, PAGE_SIZE * 2);
                            assert!(matches_pattern(p + 1, 3, &run_a));
                            assert!(matches_pattern(p + 2, 3, &run_b));
                        }
                        completed_r.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }
        readers_done.store(true, Ordering::Release);
        assert!(writer.join().unwrap() >= 4);
    });
    assert_eq!(
        completed.load(Ordering::Relaxed),
        (READERS * READS_PER_THREAD) as u64
    );
}

fn assert_read_only_latched_writeback_makes_progress(policy: EvictionPolicy) {
    let pool = slab_pool(1, policy);
    assert_eq!(pool.stats().capacity_frames, 1);
    let page = page_id(1);
    let incoming = page_id(2);
    let pin = pool
        .fix(page, |latch| {
            latch.write_words(0, &[37]).unwrap();
            Ok(())
        })
        .unwrap();
    pin.mark_dirty();
    drop(pin);

    let mut saves = Vec::new();
    let loaded = pool
        .fix_with_writeback(
            incoming,
            |_| Ok(()),
            |victim, frame| {
                assert_eq!(victim, page);
                let read = frame
                    .try_write_lock()
                    .ok_or_else(|| LimboError::InternalError("expected unlatched victim".into()))?;
                let mut bytes = [0u8; 8];
                read.read_bytes_locked(0..8, &mut bytes).unwrap();
                saves.push(u64::from_le_bytes(bytes));
                Ok(())
            },
        )
        .unwrap_or_else(|err| panic!("{policy:?}: read-only latched writeback failed: {err:?}"));

    assert_eq!(
        saves,
        vec![37],
        "{policy:?}: read-only latched writeback must persist once without spurious retries"
    );
    assert_eq!(loaded.page(), incoming);
    assert_eq!(pool.resident(page), None);
    assert!(pool.resident(incoming).is_some());
}

/// Regression (`AC-T1.1.1`, `AC-T1.3.1`): a `fix_with_writeback` callback that acquires
/// `OptimisticFrame::try_write_lock` purely to read a consistent copy (`read_bytes_locked`)
/// must persist the victim once and load the incoming page without returning `Err(LimboError::Busy)`
/// under `EvictionPolicy::Sieve`.
#[test]
fn p6_read_only_latched_writeback_makes_progress_sieve() {
    assert_read_only_latched_writeback_makes_progress(EvictionPolicy::Sieve);
}

/// Same as [`p6_read_only_latched_writeback_makes_progress_sieve`] under `EvictionPolicy::S3Fifo`.
#[test]
fn p6_read_only_latched_writeback_makes_progress_s3fifo() {
    assert_read_only_latched_writeback_makes_progress(EvictionPolicy::S3Fifo);
}

/// Regression (`AC-T1.1.1`, `AC-T1.3.1`): a concurrent `write_byte_range` mutation during a
/// read-only latched writeback still advances the frame's mutation epoch and prevents evicting
/// unwritten bytes under BOTH `Sieve` and `S3Fifo`.
#[test]
fn p6_latched_writeback_still_detects_concurrent_byte_range_mutation() {
    use std::collections::HashMap;
    use std::sync::Mutex;

    for policy in [EvictionPolicy::Sieve, EvictionPolicy::S3Fifo] {
        for call_mark_dirty in [true, false] {
            let pool = slab_pool(1, policy);
            let disk: Mutex<HashMap<u64, u64>> = Mutex::new(HashMap::new());
            {
                let p1 = pool
                    .fix(page_id(1), |latch| {
                        latch.write_words(0, &[0x1111]).unwrap();
                        Ok(())
                    })
                    .unwrap();
                p1.mark_dirty();
            }

            let (copied_tx, copied_rx) = mpsc::channel::<()>();
            let (written_tx, written_rx) = mpsc::channel::<()>();
            std::thread::scope(|s| {
                let pool_ref = &pool;
                let writer = s.spawn(move || {
                    copied_rx.recv().unwrap();
                    let p1 = pool_ref
                        .fix(page_id(1), |_| panic!("page 1 must remain resident"))
                        .unwrap();
                    let latch = p1.try_write_lock().unwrap();
                    latch.write_byte_range(0, &0x2222u64.to_le_bytes()).unwrap();
                    drop(latch);
                    if call_mark_dirty {
                        p1.mark_dirty();
                    }
                    drop(p1);
                    written_tx.send(()).unwrap();
                });
                let mut first = true;
                let loaded = pool.fix_with_writeback(
                    page_id(2),
                    |_| Ok(()),
                    |victim, frame| {
                        let read = frame.try_write_lock().ok_or(LimboError::Busy)?;
                        let mut bytes = [0u8; 8];
                        read.read_bytes_locked(0..8, &mut bytes).unwrap();
                        drop(read);
                        disk.lock()
                            .unwrap()
                            .insert(victim.get(), u64::from_le_bytes(bytes));
                        if first {
                            first = false;
                            copied_tx.send(()).unwrap();
                            written_rx.recv().unwrap();
                        }
                        Ok(())
                    },
                );
                match loaded {
                    Ok(p2) => drop(p2),
                    Err(LimboError::Busy) => {}
                    Err(other) => panic!(
                        "{policy:?} mark_dirty={call_mark_dirty}: unexpected error {other:?}"
                    ),
                }
                writer.join().unwrap();
            });

            let p1 = pool
                .fix_with_writeback(
                    page_id(1),
                    |latch| {
                        let val = *disk.lock().unwrap().get(&1).unwrap();
                        latch.write_words(0, &[val]).unwrap();
                        Ok(())
                    },
                    |victim, frame| {
                        let read = frame.try_write_lock().ok_or(LimboError::Busy)?;
                        let mut bytes = [0u8; 8];
                        read.read_bytes_locked(0..8, &mut bytes).unwrap();
                        drop(read);
                        disk.lock()
                            .unwrap()
                            .insert(victim.get(), u64::from_le_bytes(bytes));
                        Ok(())
                    },
                )
                .unwrap();
            let mut word = [0u64; 1];
            p1.frame()
                .try_read_cell_words(page_id(1), 0..1, &mut word)
                .unwrap();
            assert_eq!(
                word[0], 0x2222,
                "{policy:?} mark_dirty={call_mark_dirty}: concurrent write_byte_range mutation was lost"
            );
        }
    }
}
