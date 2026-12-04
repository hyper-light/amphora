//! `docs/CONCURRENCY_DESIGN.md` Phase 1 Item 1.4 (`storage::versioned::seqlock_pool`): frames read
//! under a sequence check without a lock (S1.4.1, S1.4.2), in segments grown on demand within a
//! byte budget, under SIEVE/S3-FIFO replacement that keeps pinned and twice-used pages and refuses
//! a new page with `LimboError::MemoryBudget` once every frame is pinned (S1.4.3).

use amphora_engine::storage::machine_profile::{DurabilityKind, MachineProfile};
use amphora_engine::storage::versioned::blink::{Change, Descender, Tree};
use amphora_engine::storage::versioned::disk::{Disk, File, Simulated};
use amphora_engine::storage::versioned::page::{self, Flags, PAGE_SIZE};
use amphora_engine::storage::versioned::pool::Pool;
use amphora_engine::storage::versioned::seqlock_pool::{
    FrameId, OptimisticFrame, OutOfFrame, PageId, Pinned, ReadRefused, SlabPool, WriteLatch,
    PAGE_WORDS,
};
use amphora_engine::LimboError;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Barrier};
use std::time::Duration;

/// Counts the allocations made on a thread while it has counting on.
struct Counting;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static COUNT: Cell<u64> = const { Cell::new(0) };
}

// SAFETY: every call is passed to `System` unchanged; the counter is a const-initialized
// thread-local without a destructor, so touching it never allocates.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = COUNT.try_with(|n| n.set(n.get() + 1));
            }
        });
        // SAFETY: the caller's contract for `alloc` is `System.alloc`'s.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` came from `System.alloc` with `layout` (above).
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Allocations `work` makes on this thread.
fn allocations_in(work: impl FnOnce()) -> u64 {
    COUNT.with(|n| n.set(0));
    COUNTING.with(|on| on.set(true));
    work();
    COUNTING.with(|on| on.set(false));
    COUNT.with(Cell::get)
}

/// A frame's bytes: `seq` and `tag` (16), the page (4096), pins and flag (5), padded to 128.
const FRAME: u64 = 4224;

fn page(n: u64) -> PageId {
    PageId::new(n).unwrap()
}

fn pool_of(frames: u64) -> SlabPool {
    SlabPool::new(&MachineProfile::current().unwrap(), frames * FRAME).unwrap()
}

/// A machine with one core and 1 GiB: its slab unit is the large page if it has one, else its
/// page.
fn machine(os_page_bytes: usize, large_page_bytes: Option<usize>) -> MachineProfile {
    MachineProfile {
        cores: 1,
        os_page_bytes,
        memory_limit_bytes: 1 << 30,
        l1d_bytes: None,
        l2_bytes: None,
        large_page_bytes: large_page_bytes.and_then(std::num::NonZeroUsize::new),
        durability_kind: DurabilityKind::PosixFdatasync,
    }
}

/// Word `i` of page `p`'s image at version `v`: a mix no two (p, v, i) share in these tests.
fn image_word(p: u64, v: u64, i: usize) -> u64 {
    p.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (v << 40) ^ (i as u64)
}

fn image(p: u64, v: u64) -> Vec<u64> {
    (0..PAGE_WORDS).map(|i| image_word(p, v, i)).collect()
}

/// A fill writing page `p`'s image at version 0, counted in `loads`.
fn loader(
    p: u64,
    loads: &Cell<u64>,
) -> impl FnOnce(&WriteLatch<'_>) -> amphora_engine::Result<()> + '_ {
    move |latch| {
        loads.set(loads.get() + 1);
        latch.write_words(0, &image(p, 0)).unwrap();
        Ok(())
    }
}

/// The whole page in frame `at`, read optimistically (retried while a writer holds it).
fn whole_page(pool: &SlabPool, at: FrameId, p: PageId) -> Vec<u64> {
    let mut out = [0u64; PAGE_WORDS];
    for _ in 0..1_000_000 {
        match pool.read_page_words(at, p, &mut out) {
            Ok(_) => return out.to_vec(),
            Err(ReadRefused::Latched | ReadRefused::Changed) => std::thread::yield_now(),
            Err(other) => panic!("page {} in frame {at:?}: {other:?}", p.get()),
        }
    }
    panic!("page {} never read whole", p.get());
}

/// The whole page a fix pinned, read through its pin: part of the fix's request, so not counted
/// as another use of the page.
fn pinned_page(pinned: &Pinned<'_>) -> Vec<u64> {
    let mut out = [0u64; PAGE_WORDS];
    for _ in 0..1_000_000 {
        match pinned.frame().try_read_page_words(pinned.page(), &mut out) {
            Ok(_) => return out.to_vec(),
            Err(ReadRefused::Latched | ReadRefused::Changed) => std::thread::yield_now(),
            Err(other) => panic!("pinned page {}: {other:?}", pinned.page().get()),
        }
    }
    panic!("pinned page {} never read whole", pinned.page().get());
}

/// splitmix64: every test's randomness from a fixed seed.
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
}

// S1.4.1's page: word 0 its number, word 1 its generation, then 63 cells of 8 words each:
// [generation, crc32c of (page, cell, generation, payload), payload x 6].
const CELLS_AT: usize = 8;
const CELL_WORDS: usize = 8;
const CELLS: usize = (PAGE_WORDS - CELLS_AT) / CELL_WORDS;

fn payload(p: u64, cell: usize, generation: u64) -> [u64; 6] {
    std::array::from_fn(|k| image_word(p, generation, cell * 8 + k))
}

fn cell_crc(p: u64, cell: usize, generation: u64, payload: &[u64]) -> u64 {
    let mut bytes = Vec::with_capacity(9 * 8);
    for word in [p, cell as u64, generation].iter().chain(payload) {
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    u64::from(crc32c::crc32c(&bytes))
}

fn cell_words(p: u64, cell: usize, generation: u64) -> [u64; CELL_WORDS] {
    let payload = payload(p, cell, generation);
    let mut words = [0u64; CELL_WORDS];
    words[0] = generation;
    words[1] = cell_crc(p, cell, generation, &payload);
    words[2..].copy_from_slice(&payload);
    words
}

/// Rewrites the whole page at `generation`, as a split rewrites a leaf.
fn write_generation(latch: &WriteLatch<'_>, p: u64, generation: u64) {
    latch.write_words(0, &[p, generation]).unwrap();
    for cell in 0..CELLS {
        latch
            .write_words(
                CELLS_AT + cell * CELL_WORDS,
                &cell_words(p, cell, generation),
            )
            .unwrap();
    }
}

/// Whether `words` are cell `cell` of page `p` whole at the generation they carry.
fn cell_is_whole(p: u64, cell: usize, words: &[u64]) -> bool {
    words.len() == CELL_WORDS && words == cell_words(p, cell, words[0])
}

/// S1.4.1 (`AC-T1.3.1`): 16 writers rewrite CRC-tagged pages under their latches (half their
/// rewrites on 16 hot pages, so readers meet them) while 32 readers read single cells and whole
/// pages without a lock. Expect 0 torn cells, 0 pages mixing generations, 0 reads older than an
/// update committed before they began, and every page's last generation in place at the end.
#[test]
fn s1_4_1_no_read_is_torn_or_misses_a_committed_update_under_concurrent_rewrites() {
    const PAGES: u64 = 4096;
    const HOT: u64 = 16;
    const WRITERS: u64 = 16;
    const READERS: u64 = 32;
    const REWRITES_PER_WRITER: u64 = 1_500;
    const READS_PER_READER: u64 = 6_000;
    const RETRY_HANG_GUARD: u64 = 50_000_000;

    let pool = pool_of(PAGES);
    let pinned: Vec<_> = (1..=PAGES)
        .map(|p| {
            pool.fix(page(p), |latch| {
                write_generation(latch, p, 0);
                Ok(())
            })
            .unwrap()
        })
        .collect();
    let committed: Vec<AtomicU64> = (0..PAGES).map(|_| AtomicU64::new(0)).collect();
    let pick = |rng: &mut Rng| {
        if rng.next() & 1 == 0 {
            rng.below(HOT)
        } else {
            rng.below(PAGES)
        }
    };
    let start = Barrier::new(usize::try_from(WRITERS + READERS).unwrap());
    let rewrites = AtomicU64::new(0);
    let reads = AtomicU64::new(0);
    let retries = AtomicU64::new(0);
    let torn = AtomicU64::new(0);
    let missed = AtomicU64::new(0);

    std::thread::scope(|s| {
        for w in 0..WRITERS {
            let (pinned, committed, start, rewrites) = (&pinned, &committed, &start, &rewrites);
            s.spawn(move || {
                let mut rng = Rng(0x5EED_0000 + w);
                start.wait();
                for _ in 0..REWRITES_PER_WRITER {
                    let at = usize::try_from(pick(&mut rng)).unwrap();
                    let Some(latch) = pinned[at].try_write_lock() else {
                        continue;
                    };
                    let p = pinned[at].page().get();
                    // Only this latch's holder writes the page: the last committed generation,
                    // published only by writers that held it, is the page's.
                    let generation = committed[at].load(Ordering::Acquire) + 1;
                    write_generation(&latch, p, generation);
                    latch.write_unlock();
                    committed[at].fetch_max(generation, Ordering::AcqRel);
                    rewrites.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        for r in 0..READERS {
            let (pool, pinned, committed, start) = (&pool, &pinned, &committed, &start);
            let (reads, retries, torn, missed) = (&reads, &retries, &torn, &missed);
            s.spawn(move || {
                let mut rng = Rng(0xFEED_0000 + r);
                let mut page_words = [0u64; PAGE_WORDS];
                let mut cell = [0u64; CELL_WORDS];
                start.wait();
                for i in 0..READS_PER_READER {
                    let at = usize::try_from(pick(&mut rng)).unwrap();
                    let (frame, p) = (pinned[at].frame_id(), pinned[at].page());
                    let floor = committed[at].load(Ordering::Acquire);
                    let whole_page = i % 16 == 0;
                    let which = usize::try_from(rng.below(CELLS as u64)).unwrap();
                    let at_cell = CELLS_AT + which * CELL_WORDS;
                    let mut attempts = 0u64;
                    loop {
                        let read = if whole_page {
                            pool.read_page_words(frame, p, &mut page_words)
                        } else {
                            pool.read_cell_words(frame, p, at_cell..at_cell + CELL_WORDS, &mut cell)
                        };
                        match read {
                            Ok(generation) => {
                                assert_eq!(generation % 2, 0, "a read under an odd sequence");
                                break;
                            }
                            Err(ReadRefused::Latched | ReadRefused::Changed) => {
                                attempts += 1;
                                assert!(attempts < RETRY_HANG_GUARD, "page {} never read", p.get());
                                retries.fetch_add(1, Ordering::Relaxed);
                                std::thread::yield_now();
                            }
                            Err(other) => panic!("page {} in a pinned frame: {other:?}", p.get()),
                        }
                    }
                    let generation = if whole_page {
                        let g = page_words[1];
                        let whole = page_words[0] == p.get()
                            && (0..CELLS).all(|c| {
                                let words = &page_words[CELLS_AT + c * CELL_WORDS..][..CELL_WORDS];
                                words[0] == g && cell_is_whole(p.get(), c, words)
                            });
                        if !whole {
                            torn.fetch_add(1, Ordering::Relaxed);
                        }
                        g
                    } else {
                        if !cell_is_whole(p.get(), which, &cell) {
                            torn.fetch_add(1, Ordering::Relaxed);
                        }
                        cell[0]
                    };
                    if generation < floor {
                        missed.fetch_add(1, Ordering::Relaxed);
                    }
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });

    assert_eq!(torn.load(Ordering::Relaxed), 0, "torn reads");
    assert_eq!(
        missed.load(Ordering::Relaxed),
        0,
        "reads older than a committed update"
    );
    assert_eq!(reads.load(Ordering::Relaxed), READERS * READS_PER_READER);
    assert!(
        rewrites.load(Ordering::Relaxed) > 0,
        "no page was rewritten"
    );
    eprintln!(
        "S1.4.1: {} rewrites, {} reads, {} retried reads",
        rewrites.load(Ordering::Relaxed),
        reads.load(Ordering::Relaxed),
        retries.load(Ordering::Relaxed)
    );
    for (at, pinned) in pinned.iter().enumerate() {
        let p = pinned.page().get();
        let words = whole_page(&pool, pinned.frame_id(), pinned.page());
        let last = committed[at].load(Ordering::Acquire);
        assert_eq!(
            &words[..2],
            &[p, last],
            "page {p}'s header after the last commit"
        );
        for c in 0..CELLS {
            let cell = &words[CELLS_AT + c * CELL_WORDS..][..CELL_WORDS];
            assert_eq!(cell, cell_words(p, c, last), "page {p} cell {c}");
        }
    }
}

/// S1.4.2 (`AC-T1.3.1`, §5.1 risk 2): a point read copies exactly the words asked for into the
/// front of its buffer and nothing past them, refuses words outside the page or past its buffer
/// without touching the buffer, and refuses a frame holding another page.
#[test]
fn s1_4_2_a_a_targeted_read_copies_only_the_words_asked_for() {
    const SENTINEL: u64 = 0xDEAD_BEEF_DEAD_BEEF;
    let pool = pool_of(4);
    let loads = Cell::new(0);
    let pinned = pool.fix(page(7), loader(7, &loads)).unwrap();
    let at = pinned.frame_id();

    let mut out = [SENTINEL; 64];
    let generation = pool.read_cell_words(at, page(7), 8..16, &mut out).unwrap();
    assert_eq!(generation % 2, 0);
    let expected: Vec<u64> = (8..16).map(|i| image_word(7, 0, i)).collect();
    assert_eq!(&out[..8], &expected[..]);
    assert!(
        out[8..].iter().all(|w| *w == SENTINEL),
        "words past the range were written"
    );

    let mut tail = [SENTINEL; 8];
    pool.read_cell_words(at, page(7), PAGE_WORDS - 8..PAGE_WORDS, &mut tail)
        .unwrap();
    let expected: Vec<u64> = (PAGE_WORDS - 8..PAGE_WORDS)
        .map(|i| image_word(7, 0, i))
        .collect();
    assert_eq!(&tail[..], &expected[..]);

    let mut untouched = [SENTINEL; 4];
    for range in [PAGE_WORDS - 2..PAGE_WORDS + 1, 0..5] {
        assert_eq!(
            pool.read_cell_words(at, page(7), range, &mut untouched),
            Err(ReadRefused::OutOfFrame)
        );
    }
    assert!(untouched.iter().all(|w| *w == SENTINEL));
    assert_eq!(
        pool.read_cell_words(at, page(8), 0..1, &mut untouched),
        Err(ReadRefused::NotResident)
    );
    assert_eq!(loads.get(), 1);
}

/// S1.4.2 (`AC-T1.3.1`): reads store nothing to the frame's sequence, allocate nothing, and take
/// no lock: they finish while the pool's lock is held by a miss being filled.
#[test]
fn s1_4_2_b_reads_store_no_sequence_allocate_nothing_and_take_no_lock() {
    let pool: &'static SlabPool = Box::leak(Box::new(pool_of(4)));
    let loads = Cell::new(0);
    let pinned = pool.fix(page(7), loader(7, &loads)).unwrap();
    let (at, before) = (pinned.frame_id(), pinned.frame().generation());

    let mut out = [0u64; 16];
    let allocations = allocations_in(|| {
        for i in 0..10_000 {
            let from = i % (PAGE_WORDS - 16);
            pool.read_cell_words(at, page(7), from..from + 16, &mut out)
                .unwrap();
        }
    });
    assert_eq!(allocations, 0, "allocations on the read path");
    assert_eq!(
        pinned.frame().generation(),
        before,
        "a read stored to the sequence"
    );

    let (done, finished) = mpsc::channel();
    pool.fix(page(9), |latch| {
        let done = done.clone();
        std::thread::spawn(move || {
            let mut out = [0u64; 4];
            let all = (0..1_000).all(|_| pool.read_cell_words(at, page(7), 0..4, &mut out).is_ok());
            let _ = done.send(all);
        });
        // A guard against a hang, not a measure of speed.
        let all = finished.recv_timeout(Duration::from_secs(60));
        assert_eq!(all, Ok(true), "reads waited on the pool's lock");
        latch.write_words(0, &image(9, 0)).unwrap();
        Ok(())
    })
    .unwrap();
}

/// S1.4.2 (`AC-T1.3.1`): a read while a writer holds the frame is refused as latched, one that a
/// write overlapped is refused as changed, and the next read sees the whole new image at a later
/// generation; a write past the page is refused and stores nothing; a latch dropped unreleased
/// gives the frame back.
#[test]
fn s1_4_2_c_a_read_racing_a_writer_is_refused_and_the_next_sees_the_new_image() {
    let pool = pool_of(4);
    let loads = Cell::new(0);
    let pinned = pool.fix(page(7), loader(7, &loads)).unwrap();
    let at = pinned.frame_id();
    let mut out = [0u64; 8];
    let first = pool.read_cell_words(at, page(7), 0..8, &mut out).unwrap();

    let latch = pinned.try_write_lock().unwrap();
    assert!(
        pinned.try_write_lock().is_none(),
        "a second writer took a held frame"
    );
    assert_eq!(
        pool.read_cell_words(at, page(7), 0..8, &mut out),
        Err(ReadRefused::Latched)
    );
    latch.write_words(0, &image(7, 1)).unwrap();
    assert_eq!(
        latch.write_words(PAGE_WORDS - 2, &[1, 2, 3]),
        Err(OutOfFrame {
            at: PAGE_WORDS - 2,
            len: 3
        })
    );
    let second = latch.write_unlock();
    assert!(second > first && second.is_multiple_of(2));
    assert_eq!(whole_page(&pool, at, page(7)), image(7, 1));

    let snapshot = pinned.frame().begin_read(page(7)).unwrap();
    snapshot.read_words(8..16, &mut out).unwrap();
    let latch = pinned.try_write_lock().unwrap();
    latch.write_words(0, &image(7, 2)).unwrap();
    let third = latch.write_unlock();
    assert_eq!(snapshot.finish(), Err(ReadRefused::Changed));
    assert_eq!(
        pool.read_cell_words(at, page(7), 8..16, &mut out),
        Ok(third)
    );
    let expected: Vec<u64> = (8..16).map(|i| image_word(7, 2, i)).collect();
    assert_eq!(&out[..], &expected[..]);

    {
        let _dropped = pinned.try_write_lock().unwrap();
    }
    let fourth = pool.read_cell_words(at, page(7), 0..8, &mut out).unwrap();
    assert!(fourth > third);
    assert_eq!(whole_page(&pool, at, page(7)), image(7, 2));
}

/// Zipf over `n` ranks with exponent 1: the cumulative weights to sample by.
fn zipf(n: usize) -> Vec<f64> {
    let mut total = 0.0;
    (1..=n)
        .map(|k| {
            total += 1.0 / k as f64;
            total
        })
        .collect()
}

fn sample(cdf: &[f64], rng: &mut Rng) -> usize {
    let u = (rng.next() >> 11) as f64 / (1u64 << 53) as f64 * cdf[cdf.len() - 1];
    cdf.partition_point(|c| *c < u).min(cdf.len() - 1)
}

/// S1.4.3 (`AC-T1.3.1`): 20,000 Zipfian fixes over 4x as many pages as the pool's 64 frames, with
/// a catalog page pinned throughout. Expect every page fixed to read back whole, the frames made
/// never past the budget, the pinned page in its first frame at the end, and the four hottest
/// pages resident and loaded once or twice.
#[test]
fn s1_4_3_a_a_zipfian_storm_keeps_pinned_and_hot_pages_and_every_image_whole() {
    const FRAMES: u64 = 64;
    const PAGES: usize = 256;
    let pool = pool_of(FRAMES);
    let root_loads = Cell::new(0);
    let root = pool.fix(page(1), loader(1, &root_loads)).unwrap();
    let rank_page = |rank: usize| rank as u64 + 2;
    let loads: Vec<Cell<u64>> = (0..PAGES).map(|_| Cell::new(0)).collect();
    let cdf = zipf(PAGES);
    let mut rng = Rng(0x2_1F);

    for _ in 0..20_000 {
        let rank = sample(&cdf, &mut rng);
        let p = rank_page(rank);
        let pinned = pool.fix(page(p), loader(p, &loads[rank])).unwrap();
        assert_eq!(pinned_page(&pinned), image(p, 0));
        let stats = pool.stats();
        assert!(stats.made_bytes <= FRAMES * FRAME && stats.resident_pages <= FRAMES as usize);
    }

    assert_eq!(pool.resident(page(1)), Some(root.frame_id()));
    assert_eq!(whole_page(&pool, root.frame_id(), page(1)), image(1, 0));
    assert_eq!(root_loads.get(), 1);
    for (rank, loaded) in loads.iter().enumerate().take(4) {
        assert!(
            pool.resident(page(rank_page(rank))).is_some(),
            "rank {rank} evicted"
        );
        assert!(
            loaded.get() <= 2,
            "rank {rank} loaded {} times",
            loaded.get()
        );
    }
    let stats = pool.stats();
    assert_eq!(stats.made_bytes, FRAMES * FRAME);
    assert_eq!(stats.resident_pages, FRAMES as usize);
    let total: u64 = loads.iter().map(Cell::get).sum();
    eprintln!("S1.4.3a: {total} loads for 20000 fixes of {PAGES} pages in {FRAMES} frames");
}

/// S1.4.3 (`AC-T1.3.1`): pages used twice survive a one-pass scan of 20x the pool's frames (an
/// LRU of 32 frames would hold only the scan's last 32 pages), and are never loaded again.
#[test]
fn s1_4_3_b_a_one_pass_scan_leaves_twice_used_pages_resident() {
    const FRAMES: u64 = 32;
    let pool = pool_of(FRAMES);
    let hot_loads: Vec<Cell<u64>> = (0..8).map(|_| Cell::new(0)).collect();
    for _ in 0..2 {
        for (i, loads) in hot_loads.iter().enumerate() {
            let p = i as u64 + 1;
            drop(pool.fix(page(p), loader(p, loads)).unwrap());
        }
    }
    let scan_loads = Cell::new(0);
    for p in 1_000..1_000 + 20 * FRAMES {
        drop(pool.fix(page(p), loader(p, &scan_loads)).unwrap());
    }
    assert_eq!(scan_loads.get(), 20 * FRAMES);
    for (i, loads) in hot_loads.iter().enumerate() {
        let p = i as u64 + 1;
        assert!(
            pool.resident(page(p)).is_some(),
            "page {p} evicted by the scan"
        );
        assert_eq!(loads.get(), 1, "page {p} loaded again");
    }
    assert!(
        pool.resident(page(1_000)).is_none(),
        "the scan's first page outlived it"
    );
}

/// S1.4.3 (`AC-T1.3.1`): with every frame pinned a new page is refused with `MemoryBudget`
/// naming the budget, without filling anything or moving a pinned page; unpinning one lets the
/// new page into that page's frame, with no frame made; a failed fill leaves its page out and its
/// frame free for the next.
#[test]
fn s1_4_3_c_every_frame_pinned_refuses_a_new_page_with_memory_budget() {
    const FRAMES: u64 = 8;
    let pool = pool_of(FRAMES);
    let loads = Cell::new(0);
    let mut pinned: Vec<_> = (1..=FRAMES)
        .map(|p| pool.fix(page(p), loader(p, &loads)).unwrap())
        .collect();
    let frames: Vec<FrameId> = pinned.iter().map(|p| p.frame_id()).collect();
    let held_latch = pinned[2].try_write_lock().unwrap();

    let refused = pool.fix(page(9), loader(9, &loads)).err().unwrap();
    let LimboError::MemoryBudget(full) = refused else {
        panic!("not a budget refusal: {refused:?}");
    };
    assert_eq!(
        (full.asked, full.held, full.limit),
        (FRAME, FRAMES * FRAME, FRAMES * FRAME)
    );
    assert_eq!(loads.get(), FRAMES, "a refused page was filled");
    assert_eq!(pool.resident(page(9)), None);
    for (p, frame) in (1..=FRAMES).zip(&frames) {
        assert_eq!(pool.resident(page(p)), Some(*frame));
    }
    drop(held_latch);

    let freed = pinned.remove(4);
    let (freed_page, freed_frame) = (freed.page(), freed.frame_id());
    drop(freed);
    let nine = pool.fix(page(9), loader(9, &loads)).unwrap();
    assert_eq!(nine.frame_id(), freed_frame);
    assert_eq!(pool.resident(freed_page), None);
    assert_eq!(whole_page(&pool, nine.frame_id(), page(9)), image(9, 0));
    assert_eq!(pool.stats().made_bytes, FRAMES * FRAME);

    drop(nine);
    let failed = pool.fix(page(10), |_| {
        Err(LimboError::InternalError("disk said no".into()))
    });
    assert!(matches!(failed, Err(LimboError::InternalError(_))));
    assert_eq!(pool.resident(page(10)), None);
    let mut word = [0u64; 1];
    for evicted in [page(9), page(10)] {
        assert_eq!(
            pool.read_cell_words(freed_frame, evicted, 0..1, &mut word),
            Err(ReadRefused::NotResident),
            "a free frame answered for page {}",
            evicted.get()
        );
    }
    let ten = pool.fix(page(10), loader(10, &loads)).unwrap();
    assert_eq!(ten.frame_id(), freed_frame);
    for pin in &pinned {
        assert_eq!(
            pool.resident(pin.page()),
            Some(pin.frame_id()),
            "a pinned page moved"
        );
    }
}

/// S1.4.3 (`AC-T1.3.1`): an idle pool makes no frames; its first segment is the largest power of
/// two of frames in the machine's slab unit (16 KiB pages: 2; a 2 MiB large page: 256), later
/// ones double, the last stops at the budget; a budget past the machine's memory holds only it,
/// and one under a frame is refused.
#[test]
fn s1_4_3_d_an_idle_pool_makes_no_frames_and_grows_by_slab_sized_segments() {
    assert_eq!(std::mem::size_of::<OptimisticFrame>() as u64, FRAME);
    assert_eq!(std::mem::align_of::<OptimisticFrame>(), 128);
    let loads = Cell::new(0);

    let pages_16k = SlabPool::new(&machine(16 << 10, None), 7 * FRAME).unwrap();
    let idle = pages_16k.stats();
    assert_eq!(
        (
            idle.capacity_frames,
            idle.made_frames,
            idle.made_bytes,
            idle.segments
        ),
        (7, 0, 0, 0)
    );
    let mut held = Vec::new();
    for (p, made) in [(1, 2), (2, 2), (3, 6), (6, 6), (7, 7)] {
        while held.len() < p {
            let n = held.len() as u64 + 1;
            held.push(pages_16k.fix(page(n), loader(n, &loads)).unwrap());
        }
        assert_eq!(
            pages_16k.stats().made_frames,
            made,
            "frames made for {p} pages"
        );
    }
    assert_eq!(pages_16k.stats().segments, 3);
    for (n, pin) in held.iter().enumerate() {
        let p = n as u64 + 1;
        assert_eq!(whole_page(&pages_16k, pin.frame_id(), page(p)), image(p, 0));
    }

    let large = SlabPool::new(&machine(4 << 10, Some(2 << 20)), 1 << 30).unwrap();
    assert_eq!(large.stats().made_bytes, 0);
    let one = large.fix(page(1), loader(1, &loads)).unwrap();
    assert_eq!(large.stats().made_frames, 256);
    assert!(large.stats().made_bytes <= 2 << 20);
    drop(one);

    let past = SlabPool::new(&machine(4 << 10, None), u64::MAX).unwrap();
    assert_eq!(
        u64::from(past.stats().capacity_frames),
        (1u64 << 30) / FRAME
    );
    assert_eq!(past.stats().made_bytes, 0);

    let Err(LimboError::MemoryBudget(full)) = SlabPool::new(&machine(4 << 10, None), FRAME - 1)
    else {
        panic!("a budget under one frame was taken");
    };
    assert_eq!((full.asked, full.held, full.limit), (FRAME, 0, FRAME - 1));
}

/// Phase 1 Item 1.4 (`AC-T1.3.1`): a `SlabPool::fix` blocked in `fill` never stalls concurrent
/// `fix` hits on other resident pages or concurrent `fix` misses on unrelated pages; a concurrent
/// `fix` for the same loading page wakes event-driven once `fill` finishes without running its own
/// `fill`, and retries cleanly if the first `fill` returns an error.
#[test]
fn s1_4_4_a_loading_fill_never_blocks_other_pages_and_deduplicates_same_page() {
    let pool = Arc::new(pool_of(8));
    let loads_1 = Cell::new(0);
    let _p1 = pool.fix(page(1), loader(1, &loads_1)).unwrap();
    drop(_p1);

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let pool_a = Arc::clone(&pool);
    let loader_a = std::thread::spawn(move || {
        pool_a
            .fix(page(2), |latch| {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
                latch.write_words(0, &image(2, 0)).unwrap();
                Ok(())
            })
            .map(|p| (p.frame_id(), pinned_page(&p)))
    });

    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("page 2 loader did not enter fill");

    // While page 2 is loading, checking residency and hitting resident page 1 must complete
    // without waiting on page 2's fill.
    let (hit_tx, hit_rx) = mpsc::channel();
    let pool_hit = Arc::clone(&pool);
    let hit_thread = std::thread::spawn(move || {
        let p2_res = pool_hit.resident(page(2));
        let res_count = pool_hit.stats().resident_pages;
        let called = AtomicU64::new(0);
        let res = pool_hit
            .fix(page(1), |_| {
                called.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
            .map(|p| {
                (
                    p2_res,
                    res_count,
                    pinned_page(&p),
                    called.load(Ordering::Relaxed),
                )
            });
        let _ = hit_tx.send(res);
    });
    let hit = hit_rx.recv_timeout(Duration::from_secs(5));
    if hit.is_err() {
        let _ = release_tx.send(());
        let _ = loader_a.join();
        let _ = hit_thread.join();
        panic!("concurrent fix hit on page 1 blocked behind page 2's fill");
    }
    let (p2_res, res_count, p1_words, p1_called) = hit.unwrap().unwrap();
    hit_thread.join().unwrap();
    assert_eq!(p2_res, None);
    assert_eq!(res_count, 1);
    assert_eq!(p1_called, 0, "hit on page 1 ran fill");
    assert_eq!(p1_words, image(1, 0));

    // A miss on unrelated page 3 must also complete without waiting on page 2's fill.
    let (miss_tx, miss_rx) = mpsc::channel();
    let pool_miss = Arc::clone(&pool);
    let miss_thread = std::thread::spawn(move || {
        let res = pool_miss
            .fix(page(3), |latch| {
                latch.write_words(0, &image(3, 0)).unwrap();
                Ok(())
            })
            .map(|p| pinned_page(&p));
        let _ = miss_tx.send(res);
    });
    let miss = miss_rx.recv_timeout(Duration::from_secs(5));
    if miss.is_err() {
        let _ = release_tx.send(());
        let _ = loader_a.join();
        let _ = miss_thread.join();
        panic!("concurrent fix miss on page 3 blocked behind page 2's fill");
    }
    let p3_words = miss.unwrap().unwrap();
    miss_thread.join().unwrap();
    assert_eq!(p3_words, image(3, 0));

    // A concurrent fix for the same loading page 2 must wait and reuse loader_a's frame.
    let dup_fills = Arc::new(AtomicU64::new(0));
    let dup_fills_b = Arc::clone(&dup_fills);
    let pool_b = Arc::clone(&pool);
    let (b_started_tx, b_started_rx) = mpsc::channel();
    let loader_b = std::thread::spawn(move || {
        let _ = b_started_tx.send(());
        pool_b
            .fix(page(2), |latch| {
                dup_fills_b.fetch_add(1, Ordering::AcqRel);
                latch.write_words(0, &image(2, 99)).unwrap();
                Ok(())
            })
            .map(|p| (p.frame_id(), pinned_page(&p)))
    });
    b_started_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("waiter B did not start");

    release_tx.send(()).unwrap();
    let (frame_a, words_a) = loader_a.join().unwrap().unwrap();
    let (frame_b, words_b) = loader_b.join().unwrap().unwrap();
    assert_eq!(frame_a, frame_b);
    assert_eq!(words_a, image(2, 0));
    assert_eq!(words_b, image(2, 0));
    assert_eq!(dup_fills.load(Ordering::Acquire), 0);

    // Failed fill must wake waiters cleanly so the next waiter loads the page.
    let (fail_entered_tx, fail_entered_rx) = mpsc::channel();
    let (fail_release_tx, fail_release_rx) = mpsc::channel::<()>();
    let pool_c = Arc::clone(&pool);
    let loader_c = std::thread::spawn(move || {
        pool_c
            .fix(page(4), |_| {
                let _ = fail_entered_tx.send(());
                let _ = fail_release_rx.recv();
                Err(LimboError::InternalError("injected read error".into()))
            })
            .map(|p| p.frame_id())
    });
    fail_entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("page 4 failing loader did not enter fill");

    let pool_d = Arc::clone(&pool);
    let loader_d = std::thread::spawn(move || {
        pool_d
            .fix(page(4), |latch| {
                latch.write_words(0, &image(4, 0)).unwrap();
                Ok(())
            })
            .map(|p| pinned_page(&p))
    });
    fail_release_tx.send(()).unwrap();
    assert!(matches!(
        loader_c.join().unwrap(),
        Err(LimboError::InternalError(_))
    ));
    assert_eq!(loader_d.join().unwrap().unwrap(), image(4, 0));
    assert!(pool.resident(page(4)).is_some());
}

fn fill_pool_page(page_no: u64, buf: &mut [u8]) {
    for (j, b) in buf.iter_mut().enumerate() {
        *b = (page_no as u8) ^ (j as u8) ^ 0x5A;
    }
}

fn pool_page_matches(page_no: u64, buf: &[u8]) -> bool {
    buf.len() == PAGE_SIZE
        && buf
            .iter()
            .enumerate()
            .all(|(j, b)| *b == ((page_no as u8) ^ (j as u8) ^ 0x5A))
}

fn seeded_disk(pages: u64) -> Arc<dyn Disk> {
    let sim = Arc::new(Simulated::new(3, 1).unwrap());
    let mut buf = vec![0u8; PAGE_SIZE];
    for p in 1..=pages {
        fill_pool_page(p, &mut buf);
        sim.write_at(File::Data, p * (PAGE_SIZE as u64), &buf)
            .unwrap();
    }
    sim
}

/// Phase 1 Item 1.4 (`AC-T1.3.1`): a backed `Pool` under SIEVE/S3-FIFO eviction keeps twice-used
/// hot pages resident across a one-pass cold scan 20x the pool's capacity (plain CLOCK evicts them
/// all).
#[test]
fn s1_4_4_b_pool_car_eviction_keeps_hot_working_set_across_cold_scan() {
    const FRAMES: usize = 32;
    const HOT: u64 = 8;
    const TOTAL_PAGES: u64 = 1_000;
    let pool = Pool::backed(FRAMES, seeded_disk(TOTAL_PAGES), TOTAL_PAGES).unwrap();
    pool.set_read_ahead(false);

    // Touch hot pages twice so replacement metadata marks them hot before the cold scan arrives.
    for _ in 0..2 {
        for p in 1..=HOT {
            let r = pool.read(p).unwrap();
            assert!(pool_page_matches(p, &r), "hot page {p}");
        }
    }
    assert_eq!(pool.counts().misses, HOT);

    // One-pass cold scan of 20x pool capacity.
    for p in 100..100 + 20 * (FRAMES as u64) {
        let r = pool.read(p).unwrap();
        assert!(pool_page_matches(p, &r), "cold page {p}");
    }
    let misses_after_scan = pool.counts().misses;

    // Every hot page must still be resident with zero additional misses.
    for p in 1..=HOT {
        let r = pool.read(p).unwrap();
        assert!(pool_page_matches(p, &r), "hot page {p} after scan");
    }
    assert_eq!(
        pool.counts().misses,
        misses_after_scan,
        "CAR must keep all {HOT} hot pages resident across a 20x cold scan"
    );
}

fn blink_cmp() -> amphora_engine::storage::versioned::blink::Comparator {
    Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
}

/// Phase 1 Item 1.4 (`AC-T1.3.1`): steady-state optimistic B-link point lookups (`Tree::read_with`)
/// on a multi-level resident tree perform 0 heap allocations per lookup (both with a warmed
/// `Descender` and with a fresh `Descender::new()`).
#[test]
fn s1_4_4_c_optimistic_blink_point_lookup_does_zero_heap_allocations() {
    let pool = Pool::new(4_000);
    let tree = Tree::create(&pool, blink_cmp()).unwrap();
    let mut d = Descender::new();
    const KEYS: u64 = 10_000;
    const VAL_LEN: usize = 120;
    for k in 0..KEYS {
        let kb = k.to_be_bytes();
        let vb = [(k & 0xff) as u8; VAL_LEN];
        tree.put(&pool, &mut d, &kb, &vb).unwrap();
    }
    let root_level = page::level(&pool.read(tree.root()).unwrap()).unwrap();
    assert!(
        root_level >= 2,
        "expected a multi-level B-link tree (level >= 2), got level {root_level}"
    );

    // Warm up Descender, then run 2,000 point lookups (present + absent) at 0 heap allocations.
    let mut hits = 0u64;
    let mut misses = 0u64;
    let warmed_allocs = allocations_in(|| {
        for i in 0..2_000u64 {
            let k = if i % 2 == 0 {
                (i.wrapping_mul(37) % KEYS).to_be_bytes()
            } else {
                (KEYS + i).to_be_bytes()
            };
            let matched = tree
                .read_with(&pool, &mut d, &k, |cell| match cell {
                    Some(c) => {
                        let expected_byte = (u64::from_be_bytes(k) & 0xff) as u8;
                        Ok(c.value.len() == VAL_LEN && c.value.iter().all(|&b| b == expected_byte))
                    }
                    None => Ok(false),
                })
                .unwrap();
            if i % 2 == 0 {
                assert!(matched, "missing present key {i}");
                hits += 1;
            } else {
                assert!(!matched, "found absent key {i}");
                misses += 1;
            }
        }
    });
    assert_eq!((hits, misses), (1_000, 1_000));
    assert_eq!(
        warmed_allocs, 0,
        "optimistic B-link point lookup must allocate 0 bytes in steady state"
    );

    // Even with a fresh Descender (no cached inner-page copies), optimistic targeted descent
    // performs 0 heap allocations on resident pages.
    let mut fresh = Descender::new();
    let fresh_allocs = allocations_in(|| {
        for i in 0..500u64 {
            let k = (i.wrapping_mul(19) % KEYS).to_be_bytes();
            let ok = tree
                .read_with(&pool, &mut fresh, &k, |cell| {
                    let c = cell.expect("present key");
                    let expected_byte = (u64::from_be_bytes(k) & 0xff) as u8;
                    Ok(c.value.len() == VAL_LEN && c.value.iter().all(|&b| b == expected_byte))
                })
                .unwrap();
            assert!(ok);
        }
    });
    assert_eq!(
        fresh_allocs, 0,
        "optimistic B-link point lookup with fresh Descender must allocate 0 bytes on resident pages"
    );

    // Direct Pool optimistic read contract: Ok(Some) when unlatched, Ok(None) while write-latched,
    // Ok(Some) with updated bytes and version + 1 once the write drops.
    let p = pool.allocate().unwrap();
    {
        let mut w = pool.write(p).unwrap();
        w[0..8].copy_from_slice(&0x1234_5678_9ABC_DEF0u64.to_le_bytes());
    }
    let mut head_bytes = [0u8; 8];
    let (_, v_before) = pool
        .try_read_optimistic(p, |snap| snap.read_bytes(0..8, &mut head_bytes))
        .unwrap()
        .expect("resident unlatched page must succeed optimistically");
    assert_eq!(u64::from_le_bytes(head_bytes), 0x1234_5678_9ABC_DEF0);

    {
        let mut w = pool.write(p).unwrap();
        assert!(
            pool.try_read_optimistic(p, |snap| snap.read_bytes(0..8, &mut head_bytes))
                .unwrap()
                .is_none(),
            "optimistic read must return Ok(None) while page is exclusively latched"
        );
        w[0..8].copy_from_slice(&0xCAFE_BABE_DEAD_BEEFu64.to_le_bytes());
    }
    let mut full = [0u8; PAGE_SIZE];
    let v_after = pool
        .try_read_page_optimistic(p, &mut full)
        .unwrap()
        .expect("page must be readable optimistically after write drops");
    assert_eq!(v_after, v_before + 1);
    assert_eq!(&full[0..8], &0xCAFE_BABE_DEAD_BEEFu64.to_le_bytes());
}

fn encode_crc_value(key: u64, gen: u64) -> [u8; 40] {
    let mut out = [0u8; 40];
    out[0..8].copy_from_slice(&key.to_le_bytes());
    out[8..16].copy_from_slice(&gen.to_le_bytes());
    let mut payload_bytes = [0u8; 20];
    for (idx, chunk) in payload_bytes.as_chunks_mut::<4>().0.iter_mut().enumerate() {
        let word =
            (key.wrapping_mul(0x9E37_79B9) ^ gen.wrapping_mul(0x517C_C1B7) ^ (idx as u64)) as u32;
        *chunk = word.to_le_bytes();
    }
    out[20..40].copy_from_slice(&payload_bytes);
    let crc = crc32c::crc32c(&out[0..16]);
    let crc = crc32c::crc32c_append(crc, &out[20..40]);
    out[16..20].copy_from_slice(&crc.to_le_bytes());
    out
}

fn verify_crc_value(key: u64, bytes: &[u8]) -> Option<u64> {
    if bytes.len() != 40 {
        return None;
    }
    let stored_key = u64::from_le_bytes(bytes[0..8].try_into().ok()?);
    let stored_gen = u64::from_le_bytes(bytes[8..16].try_into().ok()?);
    if stored_key != key {
        return None;
    }
    let expected = encode_crc_value(key, stored_gen);
    if bytes == expected {
        Some(stored_gen)
    } else {
        None
    }
}

/// Phase 1 Item 1.4 (`AC-T1.3.1`, S1.4.1/S1.4.3): concurrent B-link writers triggering leaf/inner/
/// root splits beside optimistic readers (both in-memory and on a small backed pool under heavy
/// SIEVE/S3-FIFO eviction and spilling) observe 0 torn reads and 0 lost updates.
#[test]
fn s1_4_4_d_concurrent_blink_splits_eviction_and_optimistic_readers_zero_torn_reads() {
    // Part 1: in-memory Pool with heavy concurrent inserts, overwrites, and splits.
    {
        const WRITERS: u64 = 12;
        const KEYS_PER_WRITER: u64 = 400;
        const TOTAL_KEYS: usize = (WRITERS * KEYS_PER_WRITER) as usize;
        const READERS: u64 = 12;

        let pool = Arc::new(Pool::new(8_000));
        let tree = Arc::new(Tree::create(&pool, blink_cmp()).unwrap());
        let committed: Vec<AtomicU64> = (0..TOTAL_KEYS).map(|_| AtomicU64::new(0)).collect();
        let remaining_writers = AtomicU64::new(WRITERS);
        let done = AtomicBool::new(false);
        let torn = AtomicU64::new(0);
        let lost = AtomicU64::new(0);
        let reads = AtomicU64::new(0);
        let start = Barrier::new((WRITERS + READERS) as usize);

        std::thread::scope(|s| {
            for w in 0..WRITERS {
                let (pool, tree, committed, remaining_writers, done, start) =
                    (&pool, &tree, &committed, &remaining_writers, &done, &start);
                s.spawn(move || {
                    let mut d = Descender::new();
                    start.wait();
                    for round in 1..=3u64 {
                        for i in 0..KEYS_PER_WRITER {
                            let k = i * WRITERS + w;
                            let val = encode_crc_value(k, round);
                            tree.put(pool, &mut d, &k.to_be_bytes(), &val).unwrap();
                            committed[k as usize].store(round, Ordering::Release);
                        }
                    }
                    if remaining_writers.fetch_sub(1, Ordering::AcqRel) == 1 {
                        done.store(true, Ordering::Release);
                    }
                });
            }
            for r in 0..READERS {
                let (pool, tree, committed, done, torn, lost, reads, start) = (
                    &pool, &tree, &committed, &done, &torn, &lost, &reads, &start,
                );
                s.spawn(move || {
                    let mut d = Descender::new();
                    let mut rng = Rng(0xB1_1A00 + r);
                    start.wait();
                    let mut iter = 0u64;
                    while iter < 4_000 || !done.load(Ordering::Acquire) {
                        if iter.is_multiple_of(512) {
                            d = Descender::new();
                        }
                        let k = rng.below(TOTAL_KEYS as u64);
                        let floor = committed[k as usize].load(Ordering::Acquire);
                        let res = tree
                            .read_with(pool, &mut d, &k.to_be_bytes(), |cell| match cell {
                                Some(c) => Ok(Some(verify_crc_value(k, c.value))),
                                None => Ok(None),
                            })
                            .unwrap();
                        match res {
                            Some(Some(gen)) => {
                                if gen < floor {
                                    lost.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            Some(None) => {
                                torn.fetch_add(1, Ordering::Relaxed);
                            }
                            None => {
                                if floor > 0 {
                                    lost.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        }
                        reads.fetch_add(1, Ordering::Relaxed);
                        iter += 1;
                    }
                });
            }
        });

        assert_eq!(torn.load(Ordering::Relaxed), 0, "in-memory torn reads");
        assert_eq!(lost.load(Ordering::Relaxed), 0, "in-memory lost updates");
        assert!(reads.load(Ordering::Relaxed) >= READERS * 4_000);
        let mut d = Descender::new();
        for k in 0..TOTAL_KEYS as u64 {
            let val = tree.get(&pool, &mut d, &k.to_be_bytes()).unwrap().unwrap();
            assert_eq!(verify_crc_value(k, &val), Some(3), "final key {k}");
        }
        let all = tree.scan(&pool, &mut d, None, usize::MAX).unwrap();
        assert_eq!(all.len(), TOTAL_KEYS);
        assert!(all.windows(2).all(|w| w[0].0 < w[1].0));
    }

    // Part 2: backed Pool with tight frame cap forcing heavy SIEVE/S3-FIFO eviction, spills, and
    // B-link splits beside concurrent optimistic readers.
    {
        const FRAMES: usize = 24;
        const WRITERS: u64 = 6;
        const KEYS_PER_WRITER: u64 = 350;
        const TOTAL_KEYS: usize = (WRITERS * KEYS_PER_WRITER) as usize;
        const READERS: u64 = 6;

        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(7, 1).unwrap());
        let pool = Arc::new(Pool::backed(FRAMES, disk, 0).unwrap());
        let tree = Arc::new(Tree::create(&pool, blink_cmp()).unwrap());
        let committed: Vec<AtomicU64> = (0..TOTAL_KEYS).map(|_| AtomicU64::new(0)).collect();
        let remaining_writers = AtomicU64::new(WRITERS);
        let done = AtomicBool::new(false);
        let torn = AtomicU64::new(0);
        let lost = AtomicU64::new(0);
        let reads = AtomicU64::new(0);
        let start = Barrier::new((WRITERS + READERS) as usize);

        std::thread::scope(|s| {
            for w in 0..WRITERS {
                let (pool, tree, committed, remaining_writers, done, start) =
                    (&pool, &tree, &committed, &remaining_writers, &done, &start);
                s.spawn(move || {
                    let mut d = Descender::new();
                    start.wait();
                    for round in 1..=2u64 {
                        for i in 0..KEYS_PER_WRITER {
                            let k = i * WRITERS + w;
                            let val = encode_crc_value(k, round);
                            loop {
                                match tree.put(pool, &mut d, &k.to_be_bytes(), &val) {
                                    Ok(_) => break,
                                    Err(LimboError::MemoryBudget(_)) => std::thread::yield_now(),
                                    Err(err) => panic!("backed put key {k}: {err}"),
                                }
                            }
                            committed[k as usize].store(round, Ordering::Release);
                        }
                    }
                    if remaining_writers.fetch_sub(1, Ordering::AcqRel) == 1 {
                        done.store(true, Ordering::Release);
                    }
                });
            }
            for r in 0..READERS {
                let (pool, tree, committed, done, torn, lost, reads, start) = (
                    &pool, &tree, &committed, &done, &torn, &lost, &reads, &start,
                );
                s.spawn(move || {
                    let mut d = Descender::new();
                    let mut rng = Rng(0xC0_FFEE + r);
                    start.wait();
                    let mut iter = 0u64;
                    while iter < 2_000 || !done.load(Ordering::Acquire) {
                        let k = rng.below(TOTAL_KEYS as u64);
                        let floor = committed[k as usize].load(Ordering::Acquire);
                        let res =
                            match tree.read_with(
                                pool,
                                &mut d,
                                &k.to_be_bytes(),
                                |cell| match cell {
                                    Some(c) => Ok(Some(verify_crc_value(k, c.value))),
                                    None => Ok(None),
                                },
                            ) {
                                Ok(res) => res,
                                Err(LimboError::MemoryBudget(_)) => {
                                    std::thread::yield_now();
                                    continue;
                                }
                                Err(err) => panic!("backed read key {k}: {err}"),
                            };
                        match res {
                            Some(Some(gen)) => {
                                if gen < floor {
                                    lost.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            Some(None) => {
                                torn.fetch_add(1, Ordering::Relaxed);
                            }
                            None => {
                                if floor > 0 {
                                    lost.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        }
                        reads.fetch_add(1, Ordering::Relaxed);
                        iter += 1;
                    }
                });
            }
        });

        assert_eq!(torn.load(Ordering::Relaxed), 0, "backed torn reads");
        assert_eq!(lost.load(Ordering::Relaxed), 0, "backed lost updates");
        assert!(reads.load(Ordering::Relaxed) >= READERS * 2_000);
        let counts = pool.counts();
        assert!(
            counts.evictions > 0 && counts.spilled > 0 && counts.misses > 0,
            "expected eviction pressure on backed pool: {counts:?}"
        );
        let mut d = Descender::new();
        for k in 0..TOTAL_KEYS as u64 {
            let val = tree.get(&pool, &mut d, &k.to_be_bytes()).unwrap().unwrap();
            assert_eq!(verify_crc_value(k, &val), Some(2), "backed final key {k}");
        }
        let all = tree.scan(&pool, &mut d, None, usize::MAX).unwrap();
        assert_eq!(all.len(), TOTAL_KEYS);
        assert!(all.windows(2).all(|w| w[0].0 < w[1].0));
    }
}

/// Byte-order concurrent B-link split + `FastInnerCache` + eviction stress test (`AC-NS.2.1`):
/// exercises `descend_leaf_u64`, `descend_fast_u64`, `optimistic_leaf_lookup_bytes_u64`, and
/// `inner_epoch` invalidation under concurrent pseudorandom leaf/inner/root splits using
/// long-lived reader `Descender`s (never reset mid-run), both in-memory and on a 24-frame backed
/// pool under heavy eviction/spilling.
#[test]
fn s1_4_4_e_byte_order_concurrent_splits_eviction_and_long_lived_descenders() {
    fn run_byte_order_race(
        evict_frames: Option<usize>,
        per_writer: u64,
        min_reads_per_reader: u64,
    ) {
        const WRITERS: u64 = 6;
        const READERS: u64 = 6;
        let total = (WRITERS * per_writer) as usize;
        let pool = match evict_frames {
            Some(frames) => {
                let disk: Arc<dyn Disk> = Arc::new(Simulated::new(7, 1).unwrap());
                Arc::new(Pool::backed(frames, disk, 0).unwrap())
            }
            None => Arc::new(Pool::new(16_000)),
        };
        let tree = Arc::new(Tree::create(&pool, blink_cmp()).unwrap());
        tree.mark_byte_order();
        let committed: Vec<AtomicU64> = (0..total).map(|_| AtomicU64::new(0)).collect();
        let last: Vec<AtomicU64> = (0..WRITERS).map(|_| AtomicU64::new(u64::MAX)).collect();
        let remaining = AtomicU64::new(WRITERS);
        let done = AtomicBool::new(false);
        let torn = AtomicU64::new(0);
        let lost = AtomicU64::new(0);
        let reads = AtomicU64::new(0);
        let checked = AtomicU64::new(0);
        let start = Barrier::new((WRITERS + READERS) as usize);

        std::thread::scope(|s| {
            for w in 0..WRITERS {
                let (pool, tree, committed, last, remaining, done, start) =
                    (&pool, &tree, &committed, &last, &remaining, &done, &start);
                s.spawn(move || {
                    let mut d = Descender::new();
                    start.wait();
                    // `per_writer` is prime: `i -> (i * 7919) % per_writer` permutes every slot so
                    // leaf, inner, and root splits land across the entire key range.
                    for i in 0..per_writer {
                        let j = (i.wrapping_mul(7_919)) % per_writer;
                        let k = j * WRITERS + w;
                        let val = encode_crc_value(k, 1);
                        loop {
                            match tree.put(pool, &mut d, &k.to_be_bytes(), &val) {
                                Ok(_) => break,
                                Err(LimboError::MemoryBudget(_)) => std::thread::yield_now(),
                                Err(err) => panic!("byte-order put key {k}: {err}"),
                            }
                        }
                        committed[k as usize].store(1, Ordering::Release);
                        last[w as usize].store(k, Ordering::Release);
                    }
                    if remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
                        done.store(true, Ordering::Release);
                    }
                });
            }
            for r in 0..READERS {
                let (pool, tree, committed, last, done, torn, lost, reads, checked, start) = (
                    &pool, &tree, &committed, &last, &done, &torn, &lost, &reads, &checked, &start,
                );
                s.spawn(move || {
                    // Long-lived Descender kept for the entire thread so `fast_inner` stays warm
                    // and tracks every `inner_epoch` bump across leaf, inner, and root splits.
                    let mut d = Descender::new();
                    let mut rng = Rng(0x5EED_FACE_0001 ^ (r + 1));
                    start.wait();
                    let mut iter = 0u64;
                    while !done.load(Ordering::Acquire) || iter < min_reads_per_reader {
                        let k = if iter.is_multiple_of(2) {
                            let w = rng.below(WRITERS);
                            let recent = last[w as usize].load(Ordering::Acquire);
                            if recent == u64::MAX {
                                rng.below(total as u64)
                            } else {
                                recent
                            }
                        } else {
                            rng.below(total as u64)
                        };
                        let floor = committed[k as usize].load(Ordering::Acquire);
                        let res =
                            match tree.read_with(
                                pool,
                                &mut d,
                                &k.to_be_bytes(),
                                |cell| match cell {
                                    Some(c) => Ok(Some(verify_crc_value(k, c.value))),
                                    None => Ok(None),
                                },
                            ) {
                                Ok(res) => res,
                                Err(LimboError::MemoryBudget(_)) => {
                                    std::thread::yield_now();
                                    continue;
                                }
                                Err(err) => panic!("byte-order read key {k}: {err}"),
                            };
                        reads.fetch_add(1, Ordering::Relaxed);
                        iter += 1;
                        if floor > 0 {
                            checked.fetch_add(1, Ordering::Relaxed);
                        }
                        match res {
                            Some(Some(gen)) => {
                                if gen < floor {
                                    lost.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            Some(None) => {
                                torn.fetch_add(1, Ordering::Relaxed);
                            }
                            None => {
                                if floor > 0 {
                                    lost.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        }
                    }
                });
            }
        });

        assert_eq!(
            torn.load(Ordering::Relaxed),
            0,
            "evict={evict_frames:?}: torn reads"
        );
        assert_eq!(
            lost.load(Ordering::Relaxed),
            0,
            "evict={evict_frames:?}: lost updates"
        );
        assert!(
            checked.load(Ordering::Relaxed) > 0,
            "evict={evict_frames:?}: checked > 0"
        );
        assert!(
            reads.load(Ordering::Relaxed) >= READERS * min_reads_per_reader,
            "evict={evict_frames:?}: sufficient reads"
        );
        if evict_frames.is_some() {
            let counts = pool.counts();
            assert!(
                counts.evictions > 0 && counts.spilled > 0 && counts.misses > 0,
                "expected eviction pressure on byte-order backed pool: {counts:?}"
            );
        }
        // Final full sweep through a long-lived Descender.
        let mut d = Descender::new();
        for k in 0..total as u64 {
            let val = tree.get(&pool, &mut d, &k.to_be_bytes()).unwrap().unwrap();
            assert_eq!(
                verify_crc_value(k, &val),
                Some(1),
                "final byte-order key {k}"
            );
        }
    }

    // Part 1: In-memory byte-order tree (prime keys_per_writer = 997 => 5,982 keys).
    run_byte_order_race(None, 997, 4_000);
    // Part 2: 24-frame backed Simulated pool forcing heavy eviction & spilling (prime 397 => 2,382 keys).
    run_byte_order_race(Some(24), 397, 2_000);
}

/// CC-1.INT-ZERO-ALLOC Deliverable 2: verifies dirty-range `PageWrite` (`write_range`/`dirty_range`/
/// `finish`) and zero-shadow-copy `DirectPageWrite` (`Pool::write_direct`) flush strictly the
/// modified bytes/words (e.g. 8 B / 1 word vs 4096 B / 512 words baseline, 0 B 4 KiB copy-in),
/// preserve surrounding bytes bit-for-bit across unaligned word boundaries, perform 0 heap
/// allocations on steady-state B-link in-place overwrites, and never expose torn writes to
/// concurrent optimistic readers.
#[test]
fn cc1_dirty_range_and_direct_page_write_eliminates_8kib_shadow_copy_with_concurrent_readers() {
    let pool = Pool::new(64);
    let p = pool.allocate().unwrap();

    // Seed the page with a recognizable non-zero pattern.
    let mut expected = [0u8; PAGE_SIZE];
    for (idx, b) in expected.iter_mut().enumerate() {
        *b = ((idx.wrapping_mul(37) ^ 0xA5) & 0xFF) as u8;
    }
    {
        let mut w = pool.write(p).unwrap();
        w.write_range(0, &expected).unwrap();
        let (bytes, words) = w.finish();
        assert_eq!(bytes, PAGE_SIZE);
        assert_eq!(words, PAGE_WORDS);
    }

    // 1. Untouched PageWrite flushes 0 bytes / 0 words.
    {
        let w = pool.write(p).unwrap();
        assert_eq!(w.dirty_range(), None);
        let (bytes, words) = w.finish();
        assert_eq!(bytes, 0);
        assert_eq!(words, 0);
    }

    // 2. Aligned 8-byte dirty-range write flushes strictly 8 B / 1 u64 word (vs 4096 B / 512 words).
    let aligned_patch = 0x1122_3344_5566_7788u64.to_le_bytes();
    expected[512..520].copy_from_slice(&aligned_patch);
    let (aligned_bytes, aligned_words) = {
        let mut w = pool.write(p).unwrap();
        w.write_range(512, &aligned_patch).unwrap();
        assert_eq!(w.dirty_range(), Some(512..520));
        w.finish()
    };
    assert_eq!(
        aligned_bytes, 8,
        "aligned 8B write must flush 8 bytes, not 4096"
    );
    assert_eq!(
        aligned_words, 1,
        "aligned 8B write must touch strictly 1 u64 word"
    );
    {
        let r = pool.read(p).unwrap();
        assert_eq!(&*r, &expected);
    }

    // 3. Unaligned 10-byte span crossing 3 u64 words (1007..1017 -> leading partial word 125,
    //    full middle word 126, trailing partial word 127) must flush strictly 10 B / 3 words and
    //    leave all surrounding bytes in words 125 & 127 bit-for-bit untouched.
    let unaligned_patch = [0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE, 0xBA, 0xBE, 0x42, 0x99];
    expected[1007..1017].copy_from_slice(&unaligned_patch);
    let (unaligned_bytes, unaligned_words) = {
        let mut w = pool.write(p).unwrap();
        w.write_range(1007, &unaligned_patch).unwrap();
        assert_eq!(w.dirty_range(), Some(1007..1017));
        w.finish()
    };
    assert_eq!(unaligned_bytes, 10);
    assert_eq!(unaligned_words, 3);
    {
        let r = pool.read(p).unwrap();
        assert_eq!(&*r, &expected);
    }

    // 4. Out-of-frame range must fail closed with `OutOfFrame` without mutating dirty range.
    {
        let mut w = pool.write(p).unwrap();
        assert!(w.write_range(PAGE_SIZE - 4, &[1, 2, 3, 4, 5]).is_err());
        assert_eq!(w.dirty_range(), None);
        let (bytes, words) = w.finish();
        assert_eq!((bytes, words), (0, 0));
    }

    // 5. DirectPageWrite (`Pool::write_direct`): 0 B 4 KiB copy-in, targeted read + 8 B write.
    let direct_patch = 0xFEED_FACE_CAFE_BABEu64.to_le_bytes();
    expected[2048..2056].copy_from_slice(&direct_patch);
    {
        let mut dw = pool.write_direct(p).unwrap();
        let mut before = [0u8; 8];
        dw.read_at(512..520, &mut before).unwrap();
        assert_eq!(before, aligned_patch);
        let words = dw.write_at(2048, &direct_patch).unwrap();
        assert_eq!(words, 1);
        assert_eq!(dw.bytes_written(), 8);
        assert_eq!(dw.words_written(), 1);
    }
    {
        let r = pool.read(p).unwrap();
        assert_eq!(&*r, &expected);
    }

    // 6. DirectPageWrite -> materialize() preserves prior direct writes and flushes new dirty span.
    let mat_patch = [0x77u8; 6];
    expected[3001..3007].copy_from_slice(&mat_patch);
    {
        let dw = pool.write_direct(p).unwrap();
        let mut check = [0u8; 8];
        dw.read_at(2048..2056, &mut check).unwrap();
        assert_eq!(check, direct_patch);
        let mut pw = dw.materialize();
        assert_eq!(pw.dirty_range(), None);
        pw.write_range(3001, &mat_patch).unwrap();
        let (bytes, words) = pw.finish();
        assert_eq!(bytes, 6);
        assert_eq!(words, 1);
    }
    {
        let r = pool.read(p).unwrap();
        assert_eq!(&*r, &expected);
    }

    // 7. B-link in-place same-length & shrinking overwrites allocate 0 heap objects!
    let tree = Tree::create(&pool, Box::new(|a: &[u8], b: &[u8]| a.cmp(b))).unwrap();
    let mut d = Descender::new();
    for k in 0..32u64 {
        tree.put(&pool, &mut d, &k.to_be_bytes(), &[0x11u8; 16])
            .unwrap();
    }
    let inplace_allocs = allocations_in(|| {
        for round in 0..200u64 {
            let mut val = [0u8; 16];
            val[..8].copy_from_slice(&round.to_le_bytes());
            val[8..].copy_from_slice(&(!round).to_le_bytes());
            tree.modify(&pool, &mut d, &7u64.to_be_bytes(), |_| {
                Ok((
                    Change::Put(std::borrow::Cow::Borrowed(val.as_slice()), Flags::default()),
                    (),
                ))
            })
            .unwrap();
        }
    });
    assert_eq!(
        inplace_allocs, 0,
        "steady-state B-link in-place leaf overwrite must allocate 0 heap objects"
    );
    let final_val = tree
        .get(&pool, &mut d, &7u64.to_be_bytes())
        .unwrap()
        .unwrap();
    assert_eq!(&final_val[..8], &199u64.to_le_bytes());
    assert_eq!(&final_val[8..], &(!199u64).to_le_bytes());

    // Shrinking and growing overwrites (triggering direct shrink & materialize fallback) work cleanly.
    tree.put(&pool, &mut d, &7u64.to_be_bytes(), b"tiny")
        .unwrap();
    assert_eq!(
        tree.get(&pool, &mut d, &7u64.to_be_bytes()).unwrap(),
        Some(b"tiny".to_vec())
    );
    let big = vec![0x5Au8; 256];
    tree.put(&pool, &mut d, &7u64.to_be_bytes(), &big).unwrap();
    assert_eq!(
        tree.get(&pool, &mut d, &7u64.to_be_bytes()).unwrap(),
        Some(big)
    );

    // 8. Concurrent dirty-range & direct writes under optimistic readers: 0 torn reads, 0 lost updates!
    const SLOTS: usize = 8;
    const WRITERS: usize = 4;
    const READERS: usize = 8;
    const UPDATES_PER_WRITER: u64 = 1_500;
    // Unaligned 24-byte slots: offset = 13 + slot * 32 (crosses u64 word boundaries every write!).
    let target_page = pool.allocate().unwrap();
    let slot_off = |slot: usize| 13 + slot * 32;
    let encode_slot = |slot: usize, gen: u64| -> [u8; 24] {
        let mut buf = [0u8; 24];
        let tag = (slot as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ gen;
        let check = tag.rotate_left(19) ^ 0xA5A5_5A5A_1234_5678;
        buf[0..8].copy_from_slice(&gen.to_le_bytes());
        buf[8..16].copy_from_slice(&tag.to_le_bytes());
        buf[16..24].copy_from_slice(&check.to_le_bytes());
        buf
    };
    let verify_slot = |slot: usize, raw: &[u8]| -> Option<u64> {
        let gen = u64::from_le_bytes(raw[0..8].try_into().ok()?);
        let tag = u64::from_le_bytes(raw[8..16].try_into().ok()?);
        let check = u64::from_le_bytes(raw[16..24].try_into().ok()?);
        let expected_tag = (slot as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ gen;
        let expected_check = expected_tag.rotate_left(19) ^ 0xA5A5_5A5A_1234_5678;
        if tag == expected_tag && check == expected_check {
            Some(gen)
        } else {
            None
        }
    };
    {
        let mut w = pool.write(target_page).unwrap();
        for s in 0..SLOTS {
            w.write_range(slot_off(s), &encode_slot(s, 0)).unwrap();
        }
        let _ = w.finish();
    }

    let committed: Vec<AtomicU64> = (0..SLOTS).map(|_| AtomicU64::new(0)).collect();
    let remaining = AtomicU64::new(WRITERS as u64);
    let done = AtomicBool::new(false);
    let torn = AtomicU64::new(0);
    let lost = AtomicU64::new(0);
    let reads = AtomicU64::new(0);
    let start = Barrier::new(WRITERS + READERS);

    std::thread::scope(|s| {
        for w_id in 0..WRITERS {
            let (pool, committed, remaining, done, start) =
                (&pool, &committed, &remaining, &done, &start);
            s.spawn(move || {
                start.wait();
                for step in 1..=UPDATES_PER_WRITER {
                    let slot = (w_id * 2) + ((step as usize) & 1);
                    let off = slot_off(slot);
                    let bytes = encode_slot(slot, step);
                    if step % 2 == 0 {
                        let mut dw = pool.write_direct(target_page).unwrap();
                        let words = dw.write_at(off, &bytes).unwrap();
                        assert_eq!(
                            words, 4,
                            "24B unaligned at off%8==5 spans strictly 4 u64 words"
                        );
                    } else {
                        let mut pw = pool.write(target_page).unwrap();
                        pw.write_range(off, &bytes).unwrap();
                        let (flushed_bytes, flushed_words) = pw.finish();
                        assert_eq!(flushed_bytes, 24);
                        assert_eq!(flushed_words, 4);
                    }
                    committed[slot].store(step, Ordering::Release);
                }
                if remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
                    done.store(true, Ordering::Release);
                }
            });
        }
        for r_id in 0..READERS {
            let (pool, committed, done, torn, lost, reads, start) =
                (&pool, &committed, &done, &torn, &lost, &reads, &start);
            s.spawn(move || {
                start.wait();
                let mut iter = 0u64;
                while iter < 4_000 || !done.load(Ordering::Acquire) {
                    let slot = ((r_id as u64 + iter) as usize) % SLOTS;
                    let off = slot_off(slot);
                    let floor = committed[slot].load(Ordering::Acquire);
                    let raw = loop {
                        match pool
                            .try_read_optimistic(target_page, |snap| {
                                let mut buf = [0u8; 24];
                                snap.read_bytes(off..off + 24, &mut buf)?;
                                Ok(buf)
                            })
                            .unwrap()
                        {
                            Some((buf, _)) => break buf,
                            None => std::thread::yield_now(),
                        }
                    };
                    match verify_slot(slot, &raw) {
                        Some(gen) => {
                            if gen < floor {
                                lost.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        None => {
                            torn.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    reads.fetch_add(1, Ordering::Relaxed);
                    iter += 1;
                }
            });
        }
    });

    assert_eq!(
        torn.load(Ordering::Relaxed),
        0,
        "optimistic readers observed torn dirty-range write"
    );
    assert_eq!(
        lost.load(Ordering::Relaxed),
        0,
        "optimistic readers observed stale generation"
    );
    assert!(reads.load(Ordering::Relaxed) >= (READERS as u64) * 4_000);
    eprintln!(
        "CC1_DIRTY_RANGE_WRITE: aligned_8b=({aligned_bytes}B, {aligned_words}w vs 4096B/512w) unaligned_10b=({unaligned_bytes}B, {unaligned_words}w) inplace_blink_allocs={inplace_allocs} concurrent_reads={} torn=0 lost=0",
        reads.load(Ordering::Relaxed),
    );
}

/// v1-gemini P1 #6 (CLAUDE.md rule 3): fill the root leaf of a tree in a two-page pool, then put
/// one row more, whose root split needs two pages more. Expect the put refused (`DatabaseFull`)
/// with that row absent, every earlier row read back, a row that fits still replaced and put
/// after a removal, and the refusal repeated cleanly.
#[test]
fn a_root_split_refused_for_want_of_pages_leaves_the_tree_whole() {
    let pool = Pool::new(2);
    let tree = Tree::create(&pool, blink_cmp()).unwrap();
    let mut d = Descender::new();
    let value = [7u8; 200];
    let key = |i: usize| format!("k{i:04}").into_bytes();
    let mut stored = 0usize;
    let refused = loop {
        assert!(
            stored < PAGE_SIZE / value.len(),
            "a page can't hold {stored} rows"
        );
        match tree.put(&pool, &mut d, &key(stored), &value) {
            Ok(prior) => {
                assert_eq!(prior, None);
                stored += 1;
            }
            Err(err) => break err,
        }
    };
    assert!(
        matches!(refused, LimboError::DatabaseFull),
        "split refused as {refused:?}"
    );
    assert_eq!(tree.get(&pool, &mut d, &key(stored)).unwrap(), None);
    for i in 0..stored {
        assert_eq!(
            tree.get(&pool, &mut d, &key(i)).unwrap().as_deref(),
            Some(&value[..])
        );
    }

    let replaced = [8u8; 200];
    assert_eq!(
        tree.put(&pool, &mut d, &key(0), &replaced)
            .unwrap()
            .as_deref(),
        Some(&value[..])
    );
    assert_eq!(
        tree.remove(&pool, &mut d, &key(1)).unwrap().as_deref(),
        Some(&value[..])
    );
    assert_eq!(tree.put(&pool, &mut d, &key(stored), &value).unwrap(), None);
    assert!(matches!(
        tree.put(&pool, &mut d, &key(stored + 1), &value),
        Err(LimboError::DatabaseFull)
    ));
    assert_eq!(tree.get(&pool, &mut d, &key(stored + 1)).unwrap(), None);
    assert_eq!(
        tree.get(&pool, &mut d, &key(0)).unwrap().as_deref(),
        Some(&replaced[..])
    );
    assert_eq!(tree.get(&pool, &mut d, &key(1)).unwrap(), None);
    for i in 2..=stored {
        assert_eq!(
            tree.get(&pool, &mut d, &key(i)).unwrap().as_deref(),
            Some(&value[..])
        );
    }
}
