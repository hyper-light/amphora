//! `docs/CONCURRENCY_DESIGN.md` Phase 1 Item 1.4 (`storage::versioned::seqlock_pool`): frames read
//! under a sequence check without a lock (S1.4.1, S1.4.2), in segments grown on demand within a
//! byte budget, under CAR replacement that keeps pinned and twice-used pages and refuses a new
//! page with `LimboError::MemoryBudget` once every frame is pinned (S1.4.3).

use amphora_engine::storage::machine_profile::{DurabilityKind, MachineProfile};
use amphora_engine::storage::versioned::seqlock_pool::{
    FrameId, OptimisticFrame, OutOfFrame, PageId, Pinned, ReadRefused, SlabPool, WriteLatch,
    PAGE_WORDS,
};
use amphora_engine::LimboError;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Barrier};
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
