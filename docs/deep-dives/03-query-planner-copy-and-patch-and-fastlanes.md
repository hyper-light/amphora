# Deep Dive 03: Inside Amphora's Query Engine — Planner, `<50 µs` Copy-and-Patch Machine Code & 100% Safe-Rust `FastLanes` Auto-SIMD

> **Engineering Monograph · Amphora Query Optimizer, JIT & Columnar Vectorization**  
> *How one selectivity bug made a 20-row join 1,334× slower (and how fixing it jumped `join_pk` from 71 to 94,710 qps), how we stitch pre-assembled AArch64 `movz`/`movk` machine code in under 50 microseconds with exact PostgreSQL/SQLite deoptimization, how 1,024-bit `FastLanes` transposition lets LLVM emit AVX-512 and Apple Silicon NEON from 100% safe Rust, and how zero-copy Z-set algebra turns 10-million-row joins into sub-millisecond streaming push views.*
>
> **Series Navigation:** [01 Zero-Lock Storage & Memory Physics](01-zero-lock-storage-and-memory-physics.md) · [02 Writes, Concurrency & The `fsync` Law](02-writes-concurrency-and-the-fsync-law.md) · **03 Planner, Copy-and-Patch JIT & `FastLanes`** (you are here) · [04 Raft, Lifeguard, Late Homework & Scale](04-raft-lifeguard-late-homework-and-scale.md)

---

## 1. The 1,334× Query Planner Bug — And What Real Cost Modeling Takes

Every query engine developer eventually learns a humbling lesson: **a 10× faster storage engine cannot save a bad join order.**

Early in Amphora's benchmark suite (`docs/design/planner.md`, Decision 1), `join_pk` — a trivial join fetching **20 consecutive item IDs** (`WHERE items.id BETWEEN ? AND ?`) and looking up each item's owner across 4,000 owners — ran at a painful **71 statements per second** (while SQLite ran at **68,422/sec**!).

When we inspected `EXPLAIN QUERY PLAN`, the planner had chosen to:
1. Scan **all 4,000 owners** first,
2. For each owner, probe `items_owner` (walking **200,000 index entries**!),
3. Filter down to the **20 matching rows**!

**Why did the optimizer make such an awful choice?**
Because without `STAT4` histograms, it estimated a one-sided range (`id >= ?`) as `0.4` selectivity — and combined two bounds (`id >= ? AND id <= ?`) as `0.4 × 0.4 = 16%` (`32,000` estimated rows out of 200,000, cost `~71,000`!), making the 4,000-owner scan (`cost 14,334`) look 5× cheaper!

Fixing `range_selectivity` and `constraints_selectivity` so an unmeasured **closed range** on one column estimates `0.5%` (consistent with SQLite's `whereRangeScanEst`) flipped the estimated range from `32,000` down to `1,000` rows (`cost ~2,250`). Instantly:
- **`join_pk` jumped from 71 → 94,710 statements/sec (1,334× faster — beating SQLite's 68,422/sec by 38%!)**
- **`join_three` jumped from 56 → 1,598 statements/sec (28.5× faster!)**

That investigation kicked off a systematic, measurement-driven overhaul of Amphora's entire planner (`crates/engine/translate/optimizer/`, 30+ verified decisions in `docs/design/planner.md`).

### Inside Amphora's Six-Stage Adaptive Optimizer

```mermaid
flowchart TB
    Raw["SQL Text (SQLite OR PostgreSQL 19.0)"] --> Parse["1. Zero-Recursion Flat-Loop LR Parser\ncrates/pg-parser (gram_tables.rs / scan_tables.rs)\nExact PG 19.0 grammar on bounded heap stack"]
    Parse --> Unnest["2. Algebraic Normalization\n• Worklist Correlated Subquery Unnesting (PL.10)\n• Mirrored RIGHT JOIN -> LEFT JOIN\n• GLOB / LIKE UTF-8 Prefix Bounds (no BLOB match)\n• Row-Value Range Seeks & Equivalence Classes"]
    Unnest --> Card["3. Sample-Aware Cardinality & Cache Costing\n• ANALYZE distinct counts + real table samples\n• Joint multi-column filter eval on sample (else backoff)\n• Degree-sequence upper bounds (pl11)\n• Mackert-Lohman finite-buffer page fetch model"]
    Card --> Access["4. Access Path Enumeration\n• PK / WITHOUT ROWID covering scans\n• Index Skip-Scan (>= 18 rows/leading val, 1.375x seek cost)\n• Sort charged ONLY to unordered candidates on output rows"]
    Access --> Search["5. Two-Speed Connected-Subset Bushy DP\n• Immediate Fast Plan (budgeted DP / greedy)\n• Background Exact Bushy DP + Hardware Weights (pl7)\n• Held-Out Verified Plan Hints (g6s3)"]
    Search --> Runtime["6. Adaptive Runtime Execution\n• Custom -> Generic plan cache (pl12)\n• Mid-flight NLJ -> Hash Join switch past break-even (pl13)\n• Build-Sized Bloom Filters (qs5-9) + Star-Join Order (qs5-18)\n• Live Row-Count Drift Re-Plan (pl9)"]
```

### Five Planner Mechanisms Worth Knowing Cold

1. **Correlated Multi-Column Selectivity Without Histograms (Decisions 20 & 21):**
   Naive optimizers multiply filter selectivities independently: $P(\text{city}=\text{'Seattle'} \land \text{state}=\text{'WA'}) = 0.01 \times 0.02 = 0.0002$ — wrong by 50× because every Seattle is in WA! `ANALYZE` captures both per-column distinct counts **and a real sample of table rows**. Multi-column filters evaluate *jointly* on the actual row sample, catching real correlations directly, and guard every joined subset with **degree-sequence upper bounds (`pl11`)** so skew never produces catastrophic underestimates!
2. **Automatic Index Skip-Scan (Decision 4):**
   Given index `(a, b)` and `WHERE b = 42` with no predicate on `a`: if `ANALYZE` recorded $\ge 18$ rows per distinct value of `a` (SQLite's empirically proven break-even: *"scanning 17 rows is almost always quicker than an index seek"*), the planner costs a skip-scan at $1.375 \times \text{distinct}(a)$ seeks. In bytecode (`seek.rs`, `emit_skip_scan_start`), the cursor rewinds, copies the first `a` value into the key register, seeks `(a, 42)`, and when that sub-range finishes executes **`SeekGT` on `a` alone** to jump straight to the next distinct prefix — including `NULL` as a first-class prefix value!
3. **Mackert-Lohman Buffer-Aware Table Lookups (Decisions 5 & 6):**
   Rather than pricing every secondary-index-to-table lookup as 1 cold disk read, `cost.rs` reads `Pager::cached_page_capacity` at prepare time and applies Mackert & Lohman's finite-buffer equation to estimate true expected page misses — automatically adapting plans when RAM grows or shrinks!
4. **Sort Charged Strictly to Unordered Candidates on Output Rows (Decision 2):**
   When an ordered B-tree scan competed against an unordered covering index, crediting the sort penalty symmetrically on *output rows* (not full table rows!) lifted `offset_deep` from **25 → 64 qps** without sabotaging 50-row selective seeks.
5. **Worklist-Driven Correlated Subquery Unnesting (`PL.10`, Decision 22) + Adaptive Runtime Switches (`pl13`, `qs5-9`):**
   Dependent joins are decomposed iteratively from a flat worklist (zero recursion, `CLAUDE.md §11`). At runtime, if actual outer-loop row counts exceed the learned break-even against a nested loop, **`pl13`** switches execution into a **hash join** equipped with a **bounded Bloom filter sized from the build side's exact measured keys (`qs5-9`)** — rejecting non-matching probe rows in L1 cache!

---

## 2. Disassembling `<50 µs` Copy-and-Patch Machine Code (`copy_patch.rs` & `jit_mem.rs`)

Once your storage engine has zero locks and your planner picks the optimal join order, the next flamegraph wall is **bytecode interpreter dispatch**: fetching an opcode, branching through a giant `match`, boxing `Value` enums, and looping one row at a time.

Why not embed LLVM like PostgreSQL's `jit = on`? Because LLVM `-O3` takes **10 to 100 milliseconds** to compile a single query — 1,000× slower than running an OLTP query!

**Copy-and-Patch Compilation** (Xu & Kjolstad, OOPSLA 2021) solves this with zero runtime compiler: at **build time**, we compile tiny, register-allocated column-operation stencils (`iadd`, `isub`, `imul`, `idiv`, `fadd`, `icmp`, `fcmp`, `and`, `agg`, `imm`, `ret`) into raw machine code (`a64.s` / `x64.s`) and record the exact byte offsets of their operand holes. At **query time**, compiling a `KernelPlan` is literally **`memcpy` + patching 2–4 integer holes** — taking **under 50 microseconds and 0 heap allocations!**

### Look at the Real AArch64 Stencil Bytes in `crates/engine/vdbe/copy_patch.rs`

Here is the actual `A64_IMM` stencil verbatim from `crates/engine/vdbe/copy_patch.rs` (72 bytes of real Apple Silicon / ARM64 machine code):

```rust
const A64_IMM: StencilMeta = StencilMeta {
    bytes: &[
        0x03, 0x00, 0x40, 0xf9, // offset  0: ldr   x3, [x0]           ; batch row count `len`
        0x01, 0x20, 0x40, 0xf9, // offset  4: ldr   x1, [x0, #64]      ; base ptr to i64 value columns
        0x02, 0x24, 0x40, 0xf9, // offset  8: ldr   x2, [x0, #72]      ; base ptr to null-flag columns
        0x05, 0x00, 0x80, 0xd2, // offset 12: movz  x5, #0  <-- HOLE 0 (A64Imm16: dest column slot!)
        0xa5, 0x7c, 0x03, 0x9b, // offset 16: madd  x5, x5, x3, xzr    ; slot * row_count
        0x26, 0x0c, 0x05, 0x8b, // offset 20: add   x6, x1, x5, lsl #3 ; &values[dest_slot][0]
        0x47, 0x00, 0x05, 0x8b, // offset 24: add   x7, x2, x5         ; &nulls[dest_slot][0]
        0x0e, 0x00, 0x80, 0xd2, // offset 28: movz  x14, #0           \
        0x0e, 0x00, 0xa0, 0xf2, // offset 32: movk  x14, #0, lsl #16   | HOLE 1 (A64Imm64: 64-bit
        0x0e, 0x00, 0xc0, 0xf2, // offset 36: movk  x14, #0, lsl #32   | constant spliced into
        0x0e, 0x00, 0xe0, 0xf2, // offset 40: movk  x14, #0, lsl #48  /  4 x 16-bit immediate chunks!)
        0x04, 0x00, 0x80, 0xd2, // offset 44: movz  x4, #0             ; loop i = 0
        0x9f, 0x00, 0x03, 0xeb, // offset 48: cmp   x4, x3             ; i < len?
        0xa2, 0x00, 0x00, 0x54, // offset 52: b.hs  +20                ; exit -> fall into next stencil!
        0xce, 0x78, 0x24, 0xf8, // offset 56: str   x14, [x6, x4, lsl #3] ; values[dest][i] = imm
        0xff, 0x68, 0x24, 0x38, // offset 60: strb  wzr, [x7, x4]      ; nulls[dest][i] = 0 (non-null)
        0x84, 0x04, 0x00, 0x91, // offset 64: add   x4, x4, #1         ; i += 1
        0xfb, 0xff, 0xff, 0x17, // offset 68: b     -20                ; tight loop back to offset 48!
    ],
    holes: &[
        PatchHole { offset: 12, kind: HoleKind::A64Imm16, operand_slot: 0 },
        PatchHole { offset: 28, kind: HoleKind::A64Imm64, operand_slot: 3 },
    ],
};
```

**Pause and marvel at what happens at offset 52 (`b.hs +20`):**
When the loop finishes, it branches directly to **byte offset 72 — the exact byte where the next stitched stencil (`A64_IADD`, `A64_ICMP`, `A64_AGG`) begins!** No function-call prologue, no interpreter dispatch loop, no indirect jumps between operators — straight fall-through native machine code!

### Exact Safety, W^X & Dialect Deoptimization (`jit_mem.rs` & `copy_patch.rs`)

1. **Ski-Rental Promotion Gate:** Ad-hoc queries run immediately on Tier-0 safe-Rust vectorized VDBE (`0 µs` compile). Only once a query's cumulative interpreted time crosses the measured stitch latency (`cumulative_interp_ns >= measured_stitch_ns`) does Tier 1 stitch it.
2. **One `unsafe` File, Strict OS-Page W^X (`jit_mem.rs`):** `CodeArena` allocates a bounded mapping sliced into **exact OS-page slots** (`4 KiB` on Linux/Windows, `16 KiB` on Apple Silicon). Because `mprotect(2)` / `VirtualProtect` acts at page granularity, flipping Slot 7 from `RW` → `RX` + flushing the instruction cache **never disturbs Slot 6 or Slot 8 while other threads execute them!** Every execution pins its slot via `EpochSlotGuard` and validates `(arena_id, slot_generation)`, returning `Stale` if a slot was recycled.
3. **Deterministic Dialect-Exact Deoptimization:** Look closely at `A64_IADD` in `copy_patch.rs`: it performs ARM64 signed flag-setting addition (`adds`) followed by an overflow branch (`b.vs`). If *any* row overflows `i64`, divides by zero, produces `NaN`/`Infinity`, or hits an unordered float compare, the stencil aborts the batch immediately without overwriting inputs and returns `deopts` — so **Tier 0 re-executes the batch with 100% exact PostgreSQL (`22003`/`22012`) vs. SQLite (promotion to `REAL`/`NULL`) dialect rules!**
4. **Honest Architecture Gate (`Isa::native()`):** `aarch64` runs stitched stencils directly today; `x86_64` stencils are stitched and verified byte-for-byte in unit tests and transparently stay on Tier 0 until proved on real `x86_64` hardware (`CodeArenaError::ExecDenied` under SELinux/hardened sandboxes also stays cleanly on Tier 0).

---

## 3. ClickHouse-Grade Auto-SIMD in 100% Safe Rust: `FastLanes` + `BtrBlocks` + `FSST`

ClickHouse famously writes hand-tuned AVX2 / AVX-512 / NEON C++ intrinsics with runtime CPU dispatch (`__attribute__((target("avx512f")))`) to decompress and filter columnar integers at raw DRAM bandwidth.

Can you hit **40+ billion integers/sec/core** across AVX2, AVX-512, **and** Apple Silicon NEON in **100% safe Rust — with zero `unsafe` intrinsics**?

**Yes — using FastLanes (Afroozeh & Boncz, PVLDB 2023) in [`crates/columnar/src/pack.rs`](../../crates/columnar/src/pack.rs)!**

### Why Horizontal Bit-Packing Kills SIMD — And How 1,024-Bit Interleaving Unlocks It

Suppose you bit-pack 1,024 frame-of-reference (`val - base`) distances at `width = 10` bits each:
- **Horizontal Layout:** Value `i` starts at bit `i * 10`. Every value has a *different* shift offset (`0, 10, 20, 30, 40, 50, 60 (crosses word!), 6, 16, ...`). Even worse, with delta encoding, `val[i] = val[i-1] + delta[i]` creates a strict serial dependency chain — the CPU's 256-bit / 512-bit SIMD lanes sit 90% idle!
- **FastLanes Interleaved Layout (`Layout::Interleaved`):** Pack every 1,024 values into one **1,024-bit virtual SIMD register**:
  - For `u64`: **`LANES = 16` lanes × `ROWS_U64 = 64` rows** (`16 × 64 = 1,024`)
  - For `u32`: **`LANES_U32 = 32` lanes × `ROWS_U32 = 32` rows** (`32 × 32 = 1,024`)

```text
Memory Layout of One 1,024-Value FastLanes Vector (u64, width = 10 bits -> 10 x 16 = 160 u64 words):

  Word Group 0 (16 contiguous u64s = &[u64; 16]):
    lane 0   lane 1   lane 2   ...   lane 15
   [bits of  [bits of [bits of ...  [bits of    <-- Row 0: ALL 16 lanes share the EXACT SAME
    v[0],     v[1],    v[2],   ...   v[15],          bit shift (0) and bit mask (0x3FF)!
    v[16],    v[17],   v[18],  ...   v[31],     <-- Row 1: ALL 16 lanes share shift 10, mask 0x3FF!
    ...]      ...]     ...]          ...]
```

Now look at the two killer optimizations working together inside `crates/columnar/src/pack.rs`:

1. **Compile-Time Width Monomorphization + Fixed-Size Chunk Slices (`&[u64; 16]`, `&mut [u32; 32]`):**
   `dispatch_width_u64!` monomorphizes the unpack and fused filter kernels for every bit width `0..=64`. Inside each monomorphized loop:
   - Every shift amount and word offset is a **compile-time constant**,
   - Indexing a fixed `[u64; 16]` array has **zero Rust bounds checks**,
   - All 16 lanes (or 32 lanes for `u32`) are 100% data-independent!
   LLVM automatically unrolls and emits pure **AVX2 (4×4-lane)**, **AVX-512 (2×8-lane)**, or **Apple Silicon NEON (8×2-lane)** instructions from a single 100% safe-Rust source file!

2. **O(1) Whole-Vector Range Pruning + Fused Compressed Predicate Filtering (`filter_interleaved`):**
   Look directly at `filter_interleaved` in `crates/columnar/src/pack.rs`:
   ```rust
   match compile_filter(packed.base, packed.width, op) {
       CompiledFilter::None => Ok(0),                       // O(1): skip all 1,024 rows in 1 ns!
       CompiledFilter::All  => { out_indices.extend(0..n); Ok(n) } // O(1): match all 1,024!
       CompiledFilter::Scan { width, offset, span, invert } => {
           // Evaluates `(dist.wrapping_sub(offset) <= span) ^ invert`
           // DIRECTLY on unpacked lane registers — NEVER materializing uncompressed column!
           dispatch_width_u64!(width.get(), Ok(()), filter_interleaved_scan, ...)?;
           Ok(out_indices.len())
       }
   }
   ```
   Notice that range-check trick: any closed predicate `lo <= x <= hi` compiles to a **single unsigned wraparound comparison** `(dist.wrapping_sub(offset) <= span)` — cutting two comparisons + a branch down to **one single SIMD instruction per lane**, AND skipping entire 1,024-row blocks in **O(1)** whenever `[base, base + (1 << width) - 1]` lies completely outside or inside the predicate!

### `BtrBlocks` Sampling Cascade & `FSST` Strings (`cascade.rs`, `fsst.rs`)

For arbitrary mixed tables (integers, floats, strings, dates), `crates/columnar/src/cascade.rs` runs a **flat, non-recursive queue** sampling each column (and each child stream such as dictionary codes or RLE run lengths!) across 8 schemes (`One`, `Rle`, `Dict`, `Delta`, `Packed`, `Decimal` pseudodecimal for prices like `19.99`, `Fsst`, and `Raw`):
- **`FSST` (`fsst.rs`, Boncz et al. PVLDB 2020):** Trains a 255-entry symbol table mapping frequent 1-to-8-byte substrings (`"https://api."`, `"2026-12-"`, `"tenant_"`) to 1-byte codes `0..=254`, reserving `0xFF` (`ESCAPE_CODE`) to escape any single literal byte (`[0xFF, b] -> b`). Every string decompresses independently in random-access nanoseconds without decompressing a 64 KiB Zstd block — shrinking string columns 2×–4× while keeping point reads instant!

---

## 4. Zero-Copy Streaming `DBSP` (`crates/engine/incremental/dbsp.rs`)

When we first profiled Amphora's original DBSP engine (`docs/CONCURRENCY_DESIGN_PT2.md` §10.2), we found a huge hot-path tax: `Hash128::hash_values` formatted every integer via `to_string()`, allocated a heap `String`, and hashed it with **SHA-1 (`UUID v5`)** into heap-heavy `BTreeMap`s!

We ripped all of that out and rebuilt `crates/engine/incremental/dbsp.rs` around **zero-copy borrowed values and streaming XXH3-128**:

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BorrowedVal<'a> {
    Null,
    Integer(i64),
    /// Canonical IEEE-754 f64 bits (`-0.0` normalized to `+0.0`, NaN canonicalized).
    Float(u64),
    Text(&'a str),
    Blob(&'a [u8]),
}
```

Look at the exact engineering details:
1. **Canonical IEEE-754 Float Normalization:** `-0.0` and `+0.0` have different IEEE-754 bit patterns (`0x8000_0000_0000_0000` vs `0x0000_0000_0000_0000`), and `NaN` has millions of signaling/quiet payloads. `BorrowedVal::from_f64` canonicalizes both into single bit representations so SQL `GROUP BY` and `JOIN` keys hash and compare identically!
2. **Zero-Allocation Streaming XXH3-128:** Feeds `(arity: u16, tag: u8, scalar/len+slice)` directly from the borrowed `CommitEnvelope` slice into `twox_hash::xxhash3_128::RawHasher` into a reusable contiguous **`ZSetDeltaSlab`** — **0 heap allocations per row** and >10× faster than SHA-1!
3. **Bilinear Join Delta Identity in Action:** Every SQL view compiles into a Z-set circuit where inserts carry weight `+1`, deletes carry `-1`, and updates emit `{ (old, -1), (new, +1) }`. For a 10,000,000-row join `customers ⋈ orders`, inserting 1 order emits $\Delta\text{orders} = \{r \mapsto +1\}$ and $\Delta\text{customers} = \emptyset$, collapsing:
   $$\Delta(C \bowtie O) = (\underbrace{\Delta C}_{=\,\emptyset} \bowtie O) + (C \bowtie \Delta O) + (\underbrace{\Delta C}_{=\,\emptyset} \bowtie \Delta O) = C \bowtie \Delta O$$
   touching **1 customer row** instead of 10,000,000, updating `SUM`/`COUNT` in $O(1)$, and waking subscribed agents via `EventBell` → `WakeBatcher` in **`< 1 ms p99`**!

---

**Next in the Series:** [Deep Dive 04: Why Textbook Raft Fails on Real Disks and Real Networks — Lifeguard, NFD-E, the Late Homework Protocol, Quorum Patience, Write Slots & Global Scale →](04-raft-lifeguard-late-homework-and-scale.md)
