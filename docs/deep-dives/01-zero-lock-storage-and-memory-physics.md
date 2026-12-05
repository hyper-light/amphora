# Deep Dive 01: Killing Every Lock, `Arc`, and Allocation on the Read Path

> **Engineering Monograph · Amphora Storage & Memory Physics**  
> *How a 32-client flamegraph showing 79.2% of CPU burned in one `RwLock` led us to 128-byte aligned reader slots, safe-Rust Boehm atomic seqlocks, LeanStore `Hints[16]` slotted pages, inline 8-byte `VersionHandle`s over `Box<[AtomicU8]>` undo slabs, asymmetric `SeqCst` GC barriers, and `CoroBase` stackless coroutines.*
>
> **Series Navigation:** **01 Zero-Lock Storage & Memory Physics** (you are here) · [02 Writes, Concurrency & The `fsync` Law](02-writes-concurrency-and-the-fsync-law.md) · [03 Planner, Copy-and-Patch JIT & `FastLanes`](03-query-planner-copy-and-patch-and-fastlanes.md) · [04 Raft, Lifeguard, Late Homework & Scale](04-raft-lifeguard-late-homework-and-scale.md)

---

## 1. The Crime Scene: What a 32-Client Read Profile Actually Looks Like

Every database engineer learns a comforting myth in school: *"Readers take a shared `RwLock::read()`, and multiple readers can hold a shared lock concurrently, so reads scale linearly with CPU cores."*

They do not. Not even close.

When we profiled Amphora's original engine under 32 concurrent read-only clients (`docs/research/read-path.md` and `bench/records/2026-11-24-adacachy2-perf-reads-q8.md`), the CPU flamegraph was brutal:

| Profiled Workload (32 Clients) | Hot Function / Symbol | Share of Total User CPU | What Was Actually Happening on Silicon |
|---|---|---|---|
| `table_count` (32 readers) | `find_frame` (`RwLock::read` on WAL state) | **79.2%** | Every single page read executed an atomic `fetch_add` / `fetch_sub` on the **exact same 64-byte lock word**, bouncing it across sockets in MESI `M` state (`HITM` stalls) |
| `point_pk` (32 readers) | `find_frame` + `wal_header` + `RawRwLock::lock_shared_slow` | **63.5%** (`26.9% + 23.4% + 13.2%`) | Two shared locks per point lookup turned a 200 ns B-tree lookup into a cross-core cache-coherence traffic jam |
| `table_count` (1 client!) | `Arc<Page>` drop (`atomic_sub`) + per-read XXH3 | **34.0%** (`19% + 15%`) | Even with **one** thread, cloning & dropping `Arc<Page>` + allocating boxed I/O completions on every page visit dominated execution |
| Mixed K0 (`adacachy2`, 997 Hz) | `page_frames` lock spin (`_mm_pause` / `spin_loop`) | **11.5% → 14.0%** (32 → 128 clients) | Waiters burned 16.4 seconds spinning inside `page_frames < begin_read_record < read_frame < read_page_uncached` |
| macOS Apple Silicon (K0) | `libmalloc` magazine fragmentation + `madvise(MADV_FREE_REUSE)` + `sysconf`/`sysctlbyname` | **39–49% RSS bloat; 15–16% CPU in `madvise`; 4.6–13.5% in `sysconf`** | Per-commit heap churn fragmented per-thread allocator magazines and hit kernel VM locks + TLB shootdowns |

The root cause was identical across all five findings. Viktor Leis stated it cleanly in the LeanStore paper (ICDE 2018):

> **LeanStore's Law:** *Programs that frequently write to memory locations accessed by multiple threads do not scale.*

An `RwLock::read()` is a **write**. An `Arc::clone()` is a **write**. Moving an LRU node to the head of a doubly-linked list is **four writes**. Even reading two unrelated variables that happen to share a 64-byte cache line (or a **128-byte cache-line pair** on x86-64's adjacent-line prefetcher and Apple Silicon's native 128-byte L1 lines!) causes **false sharing** that stalls every core touching that line.

We decided to hunt down and kill **every single shared cache-line write, every hot-path `Arc`, every hot-path `Mutex`/`RwLock`, every steady-state heap allocation, and every hot-path OS syscall** on Amphora's read path. Here is exactly how each layer works, down to the Rust code and byte offsets.

---

## 2. Step One: Cache-Line-Isolated Reader Checkout (`ReadCheckout::Slots`)

Before a query even touches a B-tree page, the store must hand the thread a reader handle. Originally, `Readers::with` locked a shared pool mutex, checked out a reader, acquired a shared `RwLock` gate for the duration of the query, and re-locked the pool mutex to return it: **three writes to globally shared cache lines per query**.

In [`crates/amphora/src/store/checkout.rs`](../../crates/amphora/src/store/checkout.rs), we replaced the shared pool with **`ReadCheckout::Slots`**:

```rust
/// A slot, alone on its cache line pair (the adjacent-line prefetcher pulls lines in pairs, so
/// 128 bytes, as crossbeam's `CachePadded` aligns on x86_64 and aarch64).
#[repr(align(128))]
struct Slot<R>(Mutex<Option<R>>);

pub(super) struct Slots<R> {
    slots: Box<[Slot<R>]>,
    /// Threads waiting for a slot: written by waiters alone, read by each read as it ends.
    waiting: AtomicUsize,
    wait: Mutex<()>,
    freed: Condvar,
}
```

Look closely at the subtle hardware sympathy here:
1. **Why `#[repr(align(128))]` instead of 64?** On Apple Silicon (`M1`–`M4`), L1/L2 cache lines are physically **128 bytes**. On modern Intel/AMD `x86_64`, lines are 64 bytes, *but the L2 spatial prefetcher fetches 128-byte aligned pairs*. Aligning to 64 bytes still leaves Thread 0 and Thread 1 fighting over the adjacent line; aligning to **128 bytes** guarantees complete hardware isolation on every supported architecture!
2. **Thread affinity to its own slot:** Each thread hashes its thread number directly to its own slot index (`slots[tid % N]`). When concurrency $\le$ slot count, Thread $k$ *only ever locks and unlocks its own private cache line* — staying permanently in CPU MESI `E`/`M` state on its local core with zero bus traffic!
3. **Zero-write wakeup check:** Notice `waiting: AtomicUsize` is *only written by threads that actually ran out of slots and had to sleep*. On the 99.99% fast path, dropping `Taken<'a, R>` executes a plain `Relaxed`/acquire load of `waiting == 0` — keeping `waiting` in MESI `S` (Shared) state across all 64 cores with **zero invalidations**!

---

## 3. Step Two: Lock-Free Epoch Pinning & The Asymmetric `SeqCst` GC Proof

Once a reader has a checkout slot, it needs an MVCC snapshot timestamp (`snap_ts`) and a guarantee that background garbage collection will **neither** reclaim a dropped B-tree (`TreeTable`) **nor** prune an undo version visible at `snap_ts`.

The naive way (what Amphora used to do in `version.rs`) kept `Clock::open: Mutex<Open>` and `Versioned::trees: RwLock<Vec<Option<Arc<VTree>>>>`. Every single `BEGIN` and `END` fought over `Clock::open`, and every table lookup cloned an `Arc<VTree>`.

In [`crates/engine/storage/versioned/epoch_slots.rs`](../../crates/engine/storage/versioned/epoch_slots.rs), we deleted every single one of those locks and replaced them with:
- **`TreeTable`:** An append-only table of doubling `OnceLock<Box<[OnceLock<VTree>]>>` buckets. Dropping a tree flips an `AtomicU8` state and retires its memory only once all worker epochs advance past the drop epoch. Readers borrow `&'g VTree` for the lifetime of their `EpochGuard` — **0 `RwLock`s, 0 `Arc::clone`s!**
- **`WorkerTable`:** A fixed array of 128-byte-aligned `WorkerSlot`s where each worker writes `(epoch, snap_ts)` strictly to its own cache line.

### The Subtle Memory-Ordering Bug — And Its Exact Proof (`publish_stable`)

Suppose a reader enters a snapshot concurrently with a commit and a background GC scan. Why isn't a plain `Relaxed` or even `Acquire`/`Release` store of `snap_ts` enough?

Consider **Store-Load reordering** on both x86-64 (TSO) and ARM64 (weakly ordered):
- Thread R (Reader) stores `slot.snap_ts = 10` (buffered in R's store buffer!), then loads `global_visible` (reads `11` because a commit just landed!).
- Thread G (GC) loads `global_visible` (`10`), then scans `slot.snap_ts` (reads `UNPINNED` because R's store hasn't drained out of R's store buffer yet!).

Now GC thinks **nobody** holds a snapshot at `10` or `11`, and computes `low_watermark = 11` — while Reader R holds `snap_ts = 10`! **Instant use-after-reclaim corruption!**

Here is the exact Dekker-style total-order proof implemented in `epoch_slots.rs`:

```mermaid
sequenceDiagram
    participant R as "Reader Core (EpochGuard::enter)"
    participant Mem as "Global SeqCst Total Order"
    participant G as "GC Core (WorkerTable::gc_snapshot)"

    Note over R,G: "Every interleaving MUST place either R's fence OR G's barrier first!"
    R->>R: "1. Store (slot.epoch, slot.snap_ts) = (e0, vis0)"
    R->>Mem: "2. fence(Ordering::SeqCst)"
    R->>R: "3. Load final (e1, vis1) from (global_epoch, visible)"
    Note over R: "publish_stable loop: repeat until stored vis == post-fence vis!"

    G->>G: "A. Load (gc_vis, gc_epoch) from (visible, global_epoch)"
    G->>Mem: "B. asymmetric_gc_barrier() [fence(SeqCst)]"
    G->>G: "C. Scan every WorkerSlot (slot.epoch, slot.snap_ts)"
```

Look at the two exhaustive cases in the global `SeqCst` total order:
1. **Case 1 — GC's barrier `B` precedes Reader's fence `2`:** Then GC's load `A` happened strictly before Reader's load `3`. Since `visible` and `global_epoch` are monotonically non-decreasing, `gc_vis <= guard.snap_ts` and `gc_epoch <= guard.epoch`. GC's watermark can never exceed Reader's snapshot!
2. **Case 2 — Reader's fence `2` precedes GC's barrier `B`:** Then Reader's store `1` happened strictly before GC's scan `C`. GC is mathematically guaranteed to observe Reader's pinned `(epoch, snap_ts)` in `slot`, clamping `gc.low_watermark <= guard.snap_ts`!

**And notice the extra subtlety for Steam interval pruning (`publish_stable`):** Steam doesn't just keep everything above a low watermark — Steam drops intermediate versions between *exact* active snapshot timestamps! That means `<=` isn't tight enough if Reader stored `10` before the fence and returned `11` after the fence (GC would protect `10`, not `11`!). `publish_stable` loops until the value stored *before* `fence(SeqCst)` equals the exact value `visible` holds *after* it — guaranteeing Steam protects the exact snapshot timestamp `guard.snap_ts` in every possible interleaving!

---

## 4. Step Three: Safe-Rust Boehm Atomic Seqlocks (`OptimisticFrame`)

Now our reader descends the B-link tree into the buffer pool ([`crates/engine/storage/versioned/seqlock_pool.rs`](../../crates/engine/storage/versioned/seqlock_pool.rs)).

Why couldn't we just copy LeanStore's C++ optimistic latch? Because in Rust (and C++11/C++20!), reading a plain `&[u8; 4096]` while another thread writes to it is **instant Undefined Behavior (a data race)** — even if you check a version counter afterward and discard the bytes! The compiler is legally allowed to hoist, tear, or miscompile a non-atomic data race in arbitrary ways.

Hans Boehm solved this cleanly in *"Can Seqlocks Get Along with Programming Language Memory Models?"* (MSPC 2012): **store the payload itself as atomic words (`[AtomicU64; 512]`) read with `Ordering::Relaxed`, bracketed by `Acquire` loads and a `fence(Ordering::Acquire)`!**

Look at the actual struct from `seqlock_pool.rs` — pay close attention to the field ordering:

```rust
#[repr(C, align(128))]
pub struct OptimisticFrame {
    seq: AtomicU64,                // Byte 0..8     \  LINE 0 (128 B):
    tag: AtomicU64,                // Byte 8..16     | Loaded by EVERY read anyway!
    words: [AtomicU64; PAGE_WORDS],// Byte 16..4112 /  (512 x 8B = 4,096 B page)
    pins: AtomicU32,               // Byte 4112..   \  LAST LINE (128 B):
    referenced: AtomicBool,        //                | Eviction & pin stores live HERE,
    freq: AtomicU8,                //                | physically isolated from seq, tag,
    dirty: AtomicBool,             //                | LeanPageHeader, and Hints[16]!
    mutation_epoch: AtomicU64,     //               /
}
```

**Look at what `#[repr(C, align(128))]` just accomplished:**
- Byte `0..128` holds `seq` (8 B), `tag` (8 B), and the first 112 bytes of the 4 KiB page (`LeanPageHeader` + `Hints[16]`!). A point lookup loads **ONE 128-byte cache line** and immediately gets the seqlock sequence, the page ID tag, the prefix length, AND all 16 search hints!
- `pins`, `referenced`, `freq`, `dirty`, and `mutation_epoch` sit **4,096 bytes away on the very last cache line**, so an evictor sweeping `referenced` or an I/O pin increment **never invalidates** the first cache line that 64 concurrent readers are hammering!

And look at the exact read & write synchronization in `seqlock_pool.rs` (**100% safe Rust, 0 `unsafe`**):

```rust
// READER (0 locks, 0 shared writes, loads ONLY the requested word_range!):
pub fn begin_read(&self, expected: PageId) -> Result<ReadSnapshot<'_>, ReadRefused> {
    let seq = self.seq.load(Ordering::Acquire);
    if seq & 1 == 1 {
        return Err(ReadRefused::Latched);
    }
    if self.tag.load(Ordering::Relaxed) != expected.get() {
        fence(Ordering::Acquire);
        return if self.seq.load(Ordering::Relaxed) == seq {
            Err(ReadRefused::NotResident)
        } else {
            Err(ReadRefused::Changed)
        };
    }
    Ok(ReadSnapshot { frame: self, seq })
}
// ReadSnapshot::read_words loads ONLY `word_range` with Ordering::Relaxed,
// then ReadSnapshot::finish() executes:
//   fence(Ordering::Acquire);
//   if self.frame.seq.load(Ordering::Relaxed) == self.seq { Ok(self.seq) } else { Err(Changed) }

// WRITER (odd sequence BEFORE any word store, Release fence, even sequence on drop):
pub fn try_write_lock(&self) -> Option<WriteLatch<'_>> {
    let even = self.seq.load(Ordering::Relaxed);
    if even & 1 == 1 { return None; }
    let begun = even.wrapping_add(1);
    self.seq.compare_exchange(even, begun, Ordering::Acquire, Ordering::Relaxed).ok()?;
    fence(Ordering::Release); // Boehm 2012: odd seq ordered strictly before any word store!
    Some(WriteLatch { frame: self, unlock_seq: begun.wrapping_add(1) })
}
```

**Why partial word reads (`try_read_cell_words`) matter hugely:** A naive seqlock copies all 4,096 bytes (`512 × u64`) out of the frame onto the stack before reading 1 cell. Amphora's `try_read_cell_words` loads **only the ~6–10 `AtomicU64` words** containing `LeanPageHeader`/`Hints[16]`, the winning `KeySlot`, and the target cell — touching ~80 bytes instead of 4,096 bytes (a **50× reduction** in L1 bandwidth per lookup)!

### Killing `libmalloc` & `madvise` Tail Bombs: Pre-Faulted Doubling `OnceLock` Segments

During macOS Apple Silicon profiling (`~/.astack/amphora/lessons/`), we discovered two silent tail-latency killers:
1. Per-thread `libmalloc` magazine fragmentation accounted for **39% to 49% of total RSS** under concurrent reader/writer pools.
2. Calling `madvise(MADV_FREE_REUSE)` + `mmap` churn burned **15%–16% of total CPU** and caused kernel VM-lock tail spikes, while repeated `sysconf`/`sysctlbyname` calls burned **4.6%–13.5% of CPU**!

Our fix across `seqlock_pool.rs` and `MachineProfile`:
- **Boot-once `MachineProfile`:** Reads core count, cache-line size, physical RAM, cgroup v2 limits, OS page size, and large-page alignment **once at process boot** (0 hot-path syscalls!).
- **Pre-faulted doubling `OnceLock` frame segments:** Every new frame segment doubles in size (starting at `MachineProfile::slab_align_bytes` so the kernel can back it with transparent huge/large pages), is **faulted in whole when created** (never taking a minor page fault on a read hit!), never moves, and is recycled by `u32` frame index with **zero `mmap`/`munmap`/`madvise` calls in steady state**.
- **Hot Resident Page Refresh on Commit:** When a write commits, refreshing dirty pages that are *already resident* in the shared pool cut WAL `pread` overhead **19.5× — from 56.1% down to 2.88%**!

---

## 5. Step Four: Inside a 4 KiB LeanStore Page (`Hints[16]` & Prefix Truncation)

Even with zero locks, binary searching 160 keys inside a classic SQLite-style page triggers 5–7 L1/L2 cache misses because every midpoint probe jumps to a random offset near the bottom of the 4 KiB page to decode a varint and compare variable-length bytes.

In [`crates/engine/storage/versioned/sieve_page.rs`](../../crates/engine/storage/versioned/sieve_page.rs), Amphora's LeanStore B-link page (kinds `3` leaf / `4` inner) packs all hot search metadata into **two contiguous cache lines**:

```text
Byte Offset   Size    Field (LeanPageHeader: 104 bytes, repr(C), little-endian)
─────────────────────────────────────────────────────────────────────────────────────────
0..104        104 B   LeanPageHeader:
                        • kind (3=Leaf, 4=Inner), level, cell_count, prefix_len (LCP!)
                        • lower_fence_off/len, upper_fence_off/len, right_sibling (u64)
                        • hints: [u32; 16]  <-- 64 BYTES = EXACTLY 1 CACHE LINE!
                                                16 evenly sampled 4-byte BE key heads!
─────────────────────────────────────────────────────────────────────────────────────────
104..104+8N   8N B    KeySlot[0..N] (sorted ascending, grows UP):
                        ┌──────────────────────┬────────────────┬────────────────┐
                        │  head: u32 (BE)      │  offset: u16   │  len: u16      │
                        │  (first 4 bytes      │  (cell start   │  (suffix+val   │
                        │   after LCP prefix!) │   in page)     │   byte length) │
                        └──────────────────────┴────────────────┴────────────────┘
─────────────────────────────────────────────────────────────────────────────────────────
...           FREE    Unallocated middle gap
─────────────────────────────────────────────────────────────────────────────────────────
down from     Cells   [suffix_len: u16 LE][val_len: u16 LE][suffix bytes][value bytes]
4096                  (LCP prefix stripped from EVERY key under KeyOrder::bytewise!)
```

### Byte-Level Walkthrough of a Point Lookup

Search key: `b"acct:us-west:2026:00048219"` on a 160-key leaf whose fences are:
- `lower_fence = b"acct:us-west:2026:00000000"`
- `upper_fence = b"acct:us-west:2026:00099999"`

1. **Prefix Check (`prefix_len = 21`):** Compare the first 21 bytes `b"acct:us-west:2026:000"` once. Every key on the page stripped those 21 bytes — saving `160 × 21 = 3,360 bytes` on a single 4 KiB page!
2. **4-Byte Big-Endian Head Pack:** Pack the first 4 suffix bytes `b"4821"` into `search_head = 0x3438_3231u32`.
3. **1-Cache-Line `Hints[16]` Scan:** Scan `header.hints[0..16]` (all 16 `u32`s sit in **1 cache line**). Find `hints[7] (0x3435_3030) <= 0x3438_3231 < hints[8] (0x3530_3030)`. Search interval collapses immediately from **`[0..160]` → `[70..80]` (10 slots)**!
4. **Integer-Only Binary Search on `KeySlot[70..80]`:** Those 10 slots span `80 bytes` (at most 2 adjacent cache lines). Compare `search_head` against `slot[mid].head` using single-cycle `u32` comparisons — **never touching the cell payload area** until the final exact suffix check on slot `76`!

And if the column uses a non-bytewise SQL collation (`NOCASE` or `RTRIM`), `KeyOrder::bytewise` is false and the page transparently stores full keys and searches using the exact SQL collation — zero wrong answers!

---

## 6. Step Five: Zero-Lock MVCC History (`VersionHandle` & `Box<[AtomicU8]>` Undo Slabs)

Once slot `76` is located, how does Amphora handle MVCC versions without touching a global hash map or cloning `Vec<u8>`?

In [`crates/engine/storage/versioned/undo_slab.rs`](../../crates/engine/storage/versioned/undo_slab.rs):
- **99% unversioned case:** Cell bit 14 (`FLAG_HAS_OLDER_VERSIONS`) is `0`. Zero MVCC bytes, zero lookups.
- **Versioned case:** Cell carries an inline 8-byte **`VersionHandle(u64)`**:

```text
VersionHandle (u64 — MSB to LSB):
  bits 63..52 (12 bits): worker_id   (0..4,095)
  bits 51..32 (20 bits): segment_id  (0..1,048,575 -> 21 doubling OnceLock buckets!)
  bits 31..0  (32 bits): byte_offset (0..4 GiB; ALWAYS >= 8!)
```

Look at that crisp invariant in `undo_slab.rs`:
- Every segment begins with an 8-byte magic header (`SEGMENT_MAGIC = *b"AUS1"` + `worker_and_flags: u32`). Because valid records always start at `byte_offset >= 8`, **even `(worker=0, segment=0)` can never produce raw bits `0`**, preserving `0` unambiguously for `VersionHandle::NONE`!
- Every undo record begins with a fixed **32-byte header**: `magic("UNDO": 4B) + flags(1B: REMOVED|DELTA) + reserved(3B) + payload_len(4B) + header_tag(4B) + commit_ts(8B) + prev: VersionHandle(8B)`.
- **Lock-free concurrent append + read in 100% safe Rust:** Active append segments are allocated as **`Box<[AtomicU8]>`**! The owning worker writes bytes at `[tail..tail+len]` and publishes the new tail with `Release`, while 63 concurrent reader cores decode older records at `[8..tail]` using `Relaxed` atomic byte loads — **zero mutexes, zero `Arc`, zero `Vec<u8>` clones, zero `unsafe`!**
- **1-Load Tombstone Bypass (`GraveyardIndex`):** Deleted rows are evicted from hot primary B-link leaves into `GraveyardIndex` with a monotonic `graveyard_max_ts: AtomicU64`. Any reader with `snap_ts >= graveyard_max_ts.load(Acquire)` skips the graveyard completely in **1 atomic load**.

---

## 7. Step Six: Hiding DRAM & NVMe Latency (`CoroBase` + `SIEVE`/`S3-FIFO`)

Even after killing every lock, allocation, and cache-line bounce, a 4-level B-link lookup on a 100 GB dataset still stalls ~90 ns per DRAM miss and ~50 µs per NVMe miss.

Two mechanisms eliminate those final stalls:
1. **Zero-Write `SIEVE` / `S3-FIFO` Eviction (`sieve_page.rs` + `seqlock_pool.rs`):**
   ```rust
   /// Zero-lock `SIEVE`/`S3-FIFO` touch: zero dirty cache-line stores once hot.
   #[inline]
   pub(crate) fn touch(&self) {
       touch_meta(&self.referenced, &self.freq);
   }
   ```
   Once a page is hot (`referenced == true`), `touch()` executes **only a read** — zero store instructions! And when switching eviction policy live in place (`EvictionRing::switch_policy`), `carry_to_sieve()` / `carry_to_s3fifo()` translate hot bits cleanly without flushing the cache. Dirty victims return `EvictDecision::KickDirtyWriteback` instead of blocking the evictor scan, and cold misses mark the frame `Loading` and **drop the residency lock before issuing disk I/O** so 50 concurrent readers hitting the same cold page coalesce onto **1 single NVMe read**!
2. **Cooperative Stackless Interleaving (`coro_sched.rs`):**
   `CoreCoroScheduler` multiplexes `K` flat `ProbeStep` state machines per core in a pre-allocated slot table. Before each probe touches a resident frame, it issues `prefetch_read` and yields (~5 ns) so another probe executes useful instructions while DRAM fetches the line; on a buffer miss, it parks on an `io_uring` / Windows `CreateIoRing` token (`io_ring.rs`). **Crucially:** when `runnable == 1`, `CoreCoroScheduler` skips prefetch and yield completely so single-client latency pays **0 ns** of coroutine tax!

---

## Summary: What Changed on Silicon

| Bottleneck Before | Amphora Mechanism | Measured / Structural Result |
|---|---|---|
| `find_frame` shared `RwLock` (**79.2%** of CPU at 32 clients) | `ReadCheckout::Slots` (128 B aligned per-thread slots) + `OptimisticFrame` Boehm seqlocks | **0 shared cache-line writes** on read hits |
| WAL `pread` on hot pages (**56.1%** of CPU) | Hot resident page refresh in place on commit | **19.5× reduction** (`56.1% → 2.88%`) |
| `Arc<Page>` drop (**19%** of 1-client CPU) & `VTree` `RwLock` | Doubling `OnceLock` `TreeTable` + `OptimisticFrame` `u32` indices | **0 `Arc::clone` / `Arc::drop`** on read path |
| macOS `libmalloc` (**39–49%** RSS) + `madvise` (**15–16%** CPU) + `sysconf` (**4.6–13.5%** CPU) | Boot-once `MachineProfile` + pre-faulted doubling slabs | **0 steady-state `mmap`/`madvise`/`sysconf`**, flat RSS |
| 5–7 intra-page cache misses per B-link leaf | LeanStore `Hints[16]` (64 B = 1 line) + LCP prefix truncation + 4 B `KeySlot.head` | **1–2 cache lines** per 160-key leaf lookup |

**Next in the Series:** [Deep Dive 02: The $A > F$ Queueing Law, 1-Flush Barriered WALs, and Adaptive Concurrency →](02-writes-concurrency-and-the-fsync-law.md)
