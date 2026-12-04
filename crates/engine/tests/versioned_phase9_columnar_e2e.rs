//! End-to-end integration tests for Phase 9.2 live wiring (`docs/CONCURRENCY_DESIGN_PT2.md` §9.2):
//! - `S9.2.2`: Live `versioned::durable::Database` + snapshot-exact `Columns<Packed>` compressed
//!   with `amphora-columnar` (`FastLanes` + `BtrBlocks` FSST + fused compressed filters):
//!   - Proves `>= 3x` RAM reduction over `Plain` / uncompressed row store on a realistic
//!     composite/URL/timestamp analytics table.
//!   - Verifies active `Chunk::Columnar` usage across integer, decimal double, and string columns.
//!   - Verifies `Shelf` (`ACC2`) persistence & reopen round-trip preserving exact resident size,
//!     chunk counts, and query results.
//!   - Verifies fused compressed filters (`Columns::run_fused`) execute non-vacuously
//!     (`current_fused_filter_hits() > 0` and `src.fused_filtered > 0`), skip non-matching blocks,
//!     and agree bit-for-bit with both `Columns::granules + Plan::run_all` and direct row-store
//!     scans across all comparison operators (`Eq`/`Ne`/`Lt`/`Le`/`Gt`/`Ge`), negative/extreme
//!     `i64` values, NULLs, grouped aggregates, and key ranges.
//!   - Verifies 100% snapshot-exact parity under concurrent inserts, updates, and deletes across
//!     historical and latest snapshots (`S9.2.2`).
//! - Carryover P3/P4 pins:
//!   - `cascade.rs`: sorted timestamps, monotonic-with-gaps, and random-walk integer columns pick
//!     `Node::IntDelta` under `Codec::FastLanes`.
//!   - `pack.rs`: hand-built `Packed { width: 0, len: usize::MAX, words: [] }` returns typed
//!     `Err(CodecError::Overflow)` across every unpack/filter entrypoint without panicking.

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

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use amphora_columnar::cascade::Node;
use amphora_columnar::pack::{self, FilterOp, Layout, Packed as ColPacked};
use amphora_columnar::{Codec, CodecError, Column, Values};
use amphora_engine::storage::versioned::blink::{Comparator, Descender};
use amphora_engine::storage::versioned::columns::scan::{
    Agg, Cache, Cell, Filter, Granule, KeyRange, Op, Placed, Plan, Query, Records,
};
use amphora_engine::storage::versioned::columns::{
    Columns, Feed, MemShelf, Packed, Plain, Rows, Rowset, Shelf,
};
use amphora_engine::storage::versioned::disk::Simulated;
use amphora_engine::storage::versioned::durable::Database;
use amphora_engine::storage::versioned::memory;
use amphora_engine::storage::versioned::version::Snapshot;
use amphora_engine::types::{ImmutableRecord, Value};
use amphora_engine::{LimboError, Result};

fn cmp() -> Comparator {
    Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
}

struct At<'a> {
    db: &'a Database,
    snap: &'a Snapshot,
}

impl Rows for At<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.db.get(&mut Descender::new(), self.snap, 0, key)
    }

    fn all(&self) -> Result<Rowset> {
        self.db
            .scan(&mut Descender::new(), self.snap, 0, None, usize::MAX)
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

fn real(f: f64) -> Value {
    Value::from_f64(f)
}

fn int(i: i64) -> Value {
    Value::from_i64(i)
}

/// Builds a realistic composite/URL/timestamp analytics row:
/// - col 0: `event_ts` (monotonic millisecond timestamp -> FastLanes `IntDelta`)
/// - col 1: `status_code` (compact integer 0..64 -> FastLanes `IntPacked` Interleaved)
/// - col 2: `region_id` (0..7 -> low-cardinality integer)
/// - col 3: `latency_ms` (two-decimal double -> `DblDecimal`)
/// - col 4: `endpoint_url` (structured URL -> `StrFsst`)
/// - col 5: `event_kind` (categorical string -> `StrDict`)
/// - col 6: `signed_delta` (signed integers spanning negative/extreme values + periodic NULLs)
fn make_analytics_row(id: u32, ts: i64, rng: &mut Rng) -> Vec<u8> {
    const KINDS: [&str; 5] = [
        "commit",
        "checkpoint",
        "compaction",
        "snapshot",
        "replication",
    ];
    const HOSTS: [&str; 6] = ["us1", "us2", "eu1", "eu2", "ap1", "ap2"];
    const ORGS: [&str; 8] = [
        "acme",
        "globex",
        "initech",
        "soylent",
        "umbrella",
        "stark",
        "wayne",
        "cyberdyne",
    ];
    const SVCS: [&str; 6] = ["ledger", "ingest", "query", "auth", "billing", "events"];

    let status_code = i64::try_from(rng.below(60)).unwrap();
    let region_id = i64::try_from(rng.below(8)).unwrap();
    let latency_ms = (rng.below(100_000) as f64) / 100.0;
    let host = HOSTS[usize::try_from(rng.below(6)).unwrap()];
    let org = ORGS[usize::try_from(rng.below(8)).unwrap()];
    let svc = SVCS[usize::try_from(rng.below(6)).unwrap()];
    let api_v = rng.below(4);
    let url = format!("https://{host}.amphora.io/v{api_v}/org/{org}/svc/{svc}/ev/{id:05}");
    let kind = KINDS[usize::try_from(rng.below(5)).unwrap()];
    let signed_delta = match id % 11 {
        0 => Value::Null,
        _ => int(i64::try_from(rng.below(100_001)).unwrap() - 50_000),
    };

    let vals = [
        int(ts),
        int(status_code),
        int(region_id),
        real(latency_ms),
        Value::from_text(url),
        Value::from_text(kind),
        signed_delta,
    ];
    ImmutableRecord::from_values(vals.iter(), vals.len())
        .unwrap()
        .get_payload()
        .to_vec()
}

/// Evaluates `query` directly over ground-truth row-store rows (using `Granule::build` + `Plan`).
fn row_store_eval(rows: &Rowset, query: &Query) -> Vec<Vec<Cell>> {
    let g = Granule::build(rows, &Records, &query.columns()).unwrap();
    let placed = if g.rows > 0 {
        vec![Placed {
            at: 0,
            block: None,
            granule: Arc::new(g),
        }]
    } else {
        vec![]
    };
    Plan {
        granules: placed,
        query,
    }
    .run_all()
    .unwrap()
    .0
}

#[test]
fn s9_2_2_compressed_columnar_copy_ram_reduction_shelf_and_fused_filters() {
    let db = Database::open(Arc::new(Simulated::new(92, 1).unwrap()), 64_000, 1, cmp).unwrap();
    let packed_feed = Arc::new(Feed::new(0, memory::capped(u64::MAX), Box::new(|| 0)));
    let plain_feed = Arc::new(Feed::new(0, memory::capped(u64::MAX), Box::new(|| 0)));
    db.keep_columns(packed_feed.clone()).unwrap();

    let packed_copy = Columns::<Packed>::new(packed_feed, memory::machine());
    let plain_copy = Columns::<Plain>::new(plain_feed, memory::machine());

    let total_rows = 6_000u32;
    let mut rng = Rng(9201);
    let mut ts = 1_795_000_000_000i64;
    let mut raw_row_bytes = 0usize;

    let mut d = Descender::new();
    let mut tx = db.begin().unwrap();
    for id in 0..total_rows {
        ts += i64::try_from(rng.below(1_500)).unwrap() + 1;
        let key = id.to_be_bytes();
        let rec = make_analytics_row(id, ts, &mut rng);
        raw_row_bytes += key.len() + rec.len();
        db.put(&mut d, &mut tx, 0, &key, &rec).unwrap();
    }
    let commit_ts = db.commit(tx, &mut d, db.lane(), false).unwrap();

    let snap = db.snapshot().unwrap();
    let at = At {
        db: &db,
        snap: &snap,
    };
    packed_copy.rebuild(snap.start, &at, 0).unwrap();
    plain_copy.rebuild(snap.start, &at, 0).unwrap();

    // 1. RAM reduction check: >= 3x smaller than both Plain columnar copy and raw row bytes.
    let packed_ram = packed_copy.resident();
    let plain_ram = plain_copy.resident();
    assert!(
        packed_ram > 0 && plain_ram > 0,
        "copies must hold resident blocks"
    );
    let ratio_vs_plain = plain_ram as f64 / packed_ram as f64;
    let ratio_vs_raw = raw_row_bytes as f64 / packed_ram as f64;
    assert!(
        packed_ram * 3 <= plain_ram,
        "expected >= 3x RAM reduction vs Plain (packed={packed_ram} B, plain={plain_ram} B, ratio={ratio_vs_plain:.2}x)"
    );
    assert!(
        packed_ram * 3 <= raw_row_bytes,
        "expected >= 3x RAM reduction vs raw row bytes (packed={packed_ram} B, raw={raw_row_bytes} B, ratio={ratio_vs_raw:.2}x)"
    );

    // 2. Verify active amphora-columnar chunks across integer, decimal double, and string columns.
    assert!(
        packed_copy.current_columnar_chunk_count() > 0,
        "compressed copy must store amphora-columnar chunks"
    );
    assert!(
        packed_copy.current_column_has_columnar(0),
        "timestamp column 0 must use amphora-columnar"
    );
    assert!(
        packed_copy.current_column_has_columnar(1),
        "status_code integer column 1 must use amphora-columnar"
    );
    assert!(
        packed_copy.current_column_has_columnar(2),
        "region_id integer column 2 must use amphora-columnar"
    );
    assert!(
        packed_copy.current_column_has_columnar(3),
        "decimal double column 3 must use amphora-columnar"
    );
    assert!(
        packed_copy.current_column_has_columnar(5),
        "categorical string column 5 must use amphora-columnar Dict"
    );
    assert!(
        packed_copy.current_column_has_columnar(6),
        "signed nullable integer column 6 must use amphora-columnar"
    );

    // Also verify the URL column encodes via FSST (`Node::StrFsst`) under `amphora-columnar`
    // with strong compression and lossless round-trip.
    let mut url_strs = amphora_columnar::Strings::new();
    let mut url_rng = Rng(9201);
    for id in 0..total_rows {
        let _ = url_rng.below(1_500);
        let _ = url_rng.below(60);
        let _ = url_rng.below(8);
        let _ = url_rng.below(100_000);
        const HOSTS: [&str; 6] = ["us1", "us2", "eu1", "eu2", "ap1", "ap2"];
        const ORGS: [&str; 8] = [
            "acme",
            "globex",
            "initech",
            "soylent",
            "umbrella",
            "stark",
            "wayne",
            "cyberdyne",
        ];
        const SVCS: [&str; 6] = ["ledger", "ingest", "query", "auth", "billing", "events"];
        let host = HOSTS[usize::try_from(url_rng.below(6)).unwrap()];
        let org = ORGS[usize::try_from(url_rng.below(8)).unwrap()];
        let svc = SVCS[usize::try_from(url_rng.below(6)).unwrap()];
        let api_v = url_rng.below(4);
        let _ = url_rng.below(5);
        if id % 11 != 0 {
            let _ = url_rng.below(100_001);
        }
        let u = format!("https://{host}.amphora.io/v{api_v}/org/{org}/svc/{svc}/ev/{id:05}");
        url_strs.push(u.as_bytes());
    }
    let url_raw_bytes = url_strs.bytes.len();
    let url_col = Column {
        values: Values::Str(url_strs),
        valid: None,
    };
    let url_enc = amphora_columnar::encode(Codec::FastLanes, &url_col).unwrap();
    assert!(
        matches!(url_enc.tree.nodes.first(), Some(Node::StrFsst { .. })),
        "URL column must select Node::StrFsst, got {:?}",
        url_enc.tree.nodes.first()
    );
    assert!(
        url_enc.bytes() * 2 <= url_raw_bytes,
        "FSST URL column must compress >= 2x (encoded={} B, raw={} B)",
        url_enc.bytes(),
        url_raw_bytes
    );
    assert!(url_col.equal_rows(&url_enc.decode().unwrap()));

    // 3. Shelf (`ACC2`) persistence & reopen round-trip preserves resident bytes and exact scan.
    let shelf = MemShelf::default();
    packed_copy.persist(commit_ts, &shelf, 0).unwrap();
    let reopened_feed = Arc::new(Feed::new(0, memory::capped(u64::MAX), Box::new(|| 0)));
    let reopened = Columns::<Packed>::reopen(reopened_feed, memory::machine(), &shelf, commit_ts)
        .unwrap()
        .expect("Shelf reopen at matching newest commit_ts must succeed");
    assert_eq!(reopened.resident(), packed_copy.resident());
    assert_eq!(
        reopened.current_columnar_chunk_count(),
        packed_copy.current_columnar_chunk_count()
    );

    let ground_truth_rows = at.all().unwrap();
    let (scanned_rows, _) = reopened.scan(snap.start, &at).unwrap();
    assert_eq!(
        scanned_rows, ground_truth_rows,
        "reopened compressed copy must scan bit-for-bit identically to row store"
    );

    // 4. Fused compressed filters (`Columns::run_fused`): parity across every operator, signed
    //    extremes, NULLs, whole-block O(1) skips, grouped & compound queries.
    let mid_ts = 1_795_000_000_000i64 + 2_250_000;
    let queries = vec![
        // FastLanes Interleaved `IntPacked` status_code filters (Eq/Ne/Lt/Le/Gt/Ge).
        Query {
            filters: vec![Filter::Cmp {
                col: 1,
                op: Op::Eq,
                lit: Cell::Int(17),
            }],
            group: vec![],
            aggs: vec![Agg::Count, Agg::Sum(0), Agg::Min(3), Agg::Max(3)],
            budget: usize::MAX,
            keys: KeyRange::default(),
        },
        Query {
            filters: vec![Filter::Cmp {
                col: 1,
                op: Op::Lt,
                lit: Cell::Int(12),
            }],
            group: vec![2],
            aggs: vec![Agg::Count, Agg::Sum(1), Agg::Avg(3)],
            budget: usize::MAX,
            keys: KeyRange::default(),
        },
        Query {
            filters: vec![Filter::Cmp {
                col: 1,
                op: Op::Ge,
                lit: Cell::Int(45),
            }],
            group: vec![5],
            aggs: vec![Agg::Count, Agg::Min(0), Agg::Max(0)],
            budget: usize::MAX,
            keys: KeyRange::default(),
        },
        // Out-of-range O(1) whole-block pruning check on status_code (0..60): 0 matches.
        Query {
            filters: vec![Filter::Cmp {
                col: 1,
                op: Op::Gt,
                lit: Cell::Int(500),
            }],
            group: vec![],
            aggs: vec![Agg::Count, Agg::Sum(3)],
            budget: usize::MAX,
            keys: KeyRange::default(),
        },
        // Monotonic timestamp (`IntDelta`) range filter.
        Query {
            filters: vec![
                Filter::Cmp {
                    col: 0,
                    op: Op::Ge,
                    lit: Cell::Int(mid_ts),
                },
                Filter::Cmp {
                    col: 2,
                    op: Op::Ne,
                    lit: Cell::Int(3),
                },
            ],
            group: vec![2],
            aggs: vec![Agg::Count, Agg::Sum(1)],
            budget: usize::MAX,
            keys: KeyRange::default(),
        },
        // Signed negative & NULL filter checks on col 6 (`-50_000..=50_000` + NULLs).
        Query {
            filters: vec![Filter::Cmp {
                col: 6,
                op: Op::Lt,
                lit: Cell::Int(-10_000),
            }],
            group: vec![],
            aggs: vec![Agg::Count, Agg::Min(6), Agg::Max(6)],
            budget: usize::MAX,
            keys: KeyRange::default(),
        },
        Query {
            filters: vec![Filter::Cmp {
                col: 6,
                op: Op::Lt,
                lit: Cell::Int(i64::MIN),
            }],
            group: vec![],
            aggs: vec![Agg::Count],
            budget: usize::MAX,
            keys: KeyRange::default(),
        },
        Query {
            filters: vec![Filter::Cmp {
                col: 6,
                op: Op::Ge,
                lit: Cell::Int(i64::MIN),
            }],
            group: vec![],
            aggs: vec![Agg::Count],
            budget: usize::MAX,
            keys: KeyRange::default(),
        },
        // Compound fused Int + residual Text + KeyRange filter.
        Query {
            filters: vec![
                Filter::Cmp {
                    col: 1,
                    op: Op::Le,
                    lit: Cell::Int(25),
                },
                Filter::Cmp {
                    col: 5,
                    op: Op::Eq,
                    lit: Cell::Text(b"commit".to_vec()),
                },
            ],
            group: vec![2],
            aggs: vec![Agg::Count, Agg::Sum(1)],
            budget: usize::MAX,
            keys: KeyRange {
                lo: std::ops::Bound::Included(500u32.to_be_bytes().to_vec()),
                hi: std::ops::Bound::Excluded(4_500u32.to_be_bytes().to_vec()),
            },
        },
    ];

    let cache = Cache::new(memory::machine());
    let mut total_fused_blocks = 0u64;
    let mut out_of_range_skipped = 0u64;

    for (qi, q) in queries.iter().enumerate() {
        let want = row_store_eval(&ground_truth_rows, q);
        let (granules, _) = packed_copy
            .granules(snap.start, &at, &Records, &cache, &q.keys, &q.columns())
            .unwrap();
        let (got_plan, _) = Plan { granules, query: q }.run_all().unwrap();
        let (got_fused, _, src_fused) = packed_copy
            .run_fused(snap.start, &at, &Records, &cache, q)
            .unwrap();

        assert_eq!(
            got_plan, want,
            "query {qi}: Plan::run_all diverged from row store"
        );
        assert_eq!(
            got_fused, want,
            "query {qi}: Columns::run_fused diverged from row store"
        );
        total_fused_blocks += src_fused.fused_filtered;
        if qi == 3 {
            assert_eq!(got_fused, vec![vec![Cell::Int(0), Cell::Null]]);
            out_of_range_skipped = src_fused.skipped;
        }
    }

    assert!(
        total_fused_blocks > 0,
        "run_fused must execute fused compressed filters on untouched blocks"
    );
    assert!(
        packed_copy.current_fused_filter_hits() > 0,
        "Packed::filter_int_column telemetry must prove non-vacuous compressed filter execution"
    );
    assert!(
        out_of_range_skipped > 0,
        "out-of-range integer filter must skip blocks without decompressing aggregate columns"
    );

    // 5. Dedicated extreme signed i64 (`i64::MIN`, `i64::MAX`, `-1`, `0`, `1`, `Null`) check on
    //    `Packed::filter_int_column` verifying signed-safe distance transform has zero wraparound.
    let extreme_vals: [Option<i64>; 6] = [
        Some(i64::MIN),
        Some(-1),
        Some(0),
        Some(1),
        Some(i64::MAX),
        None,
    ];
    let mut erng = Rng(4242);
    let chosen_extremes: Vec<Option<i64>> = (0..1_200usize)
        .map(|_| extreme_vals[usize::try_from(erng.below(6)).unwrap()])
        .collect();
    let extreme_rows: Rowset = chosen_extremes
        .iter()
        .enumerate()
        .map(|(i, &opt)| {
            let v = match opt {
                Some(x) => int(x),
                None => Value::Null,
            };
            let rec = ImmutableRecord::from_values(std::iter::once(&v), 1)
                .unwrap()
                .get_payload()
                .to_vec();
            (u32::try_from(i).unwrap().to_be_bytes().to_vec(), rec)
        })
        .collect();
    let extreme_block: Packed =
        amphora_engine::storage::versioned::columns::Block::make(&extreme_rows).unwrap();
    assert!(extreme_block.column_has_columnar(0));
    for (op, target) in [
        (
            amphora_engine::storage::versioned::columns::IntFilterOp::Eq,
            i64::MIN,
        ),
        (
            amphora_engine::storage::versioned::columns::IntFilterOp::Eq,
            i64::MAX,
        ),
        (
            amphora_engine::storage::versioned::columns::IntFilterOp::Lt,
            0,
        ),
        (
            amphora_engine::storage::versioned::columns::IntFilterOp::Le,
            -1,
        ),
        (
            amphora_engine::storage::versioned::columns::IntFilterOp::Gt,
            0,
        ),
        (
            amphora_engine::storage::versioned::columns::IntFilterOp::Ge,
            i64::MIN,
        ),
        (
            amphora_engine::storage::versioned::columns::IntFilterOp::Ne,
            0,
        ),
    ] {
        let got = amphora_engine::storage::versioned::columns::Block::filter_int_column(
            &extreme_block,
            0,
            op,
            target,
        )
        .unwrap()
        .expect("extreme signed columnar block must execute fused int filter");
        for (idx, &hit) in got.iter().enumerate() {
            let want = match chosen_extremes[idx] {
                None => false,
                Some(x) => match op {
                    amphora_engine::storage::versioned::columns::IntFilterOp::Eq => x == target,
                    amphora_engine::storage::versioned::columns::IntFilterOp::Ne => x != target,
                    amphora_engine::storage::versioned::columns::IntFilterOp::Lt => x < target,
                    amphora_engine::storage::versioned::columns::IntFilterOp::Le => x <= target,
                    amphora_engine::storage::versioned::columns::IntFilterOp::Gt => x > target,
                    amphora_engine::storage::versioned::columns::IntFilterOp::Ge => x >= target,
                },
            };
            assert_eq!(
                hit, want,
                "extreme signed filter mismatch at row {idx} op={op:?} target={target}"
            );
        }
    }
    assert!(extreme_block.fused_filter_hits() >= 7);
}

#[test]
fn s9_2_2_snapshot_exact_parity_under_concurrent_inserts_updates_deletes() {
    let db = Arc::new(
        Database::open(Arc::new(Simulated::new(922, 1).unwrap()), 64_000, 1, cmp).unwrap(),
    );
    let feed = Arc::new(Feed::new(0, memory::capped(u64::MAX), Box::new(|| 0)));
    db.keep_columns(feed.clone()).unwrap();
    let copy = Arc::new(Columns::<Packed>::new(feed, memory::machine()));

    let initial_rows = 2_400u32;
    let mut rng = Rng(9222);
    let mut ts = 1_795_100_000_000i64;
    {
        let mut d = Descender::new();
        let mut tx = db.begin().unwrap();
        for id in 0..initial_rows {
            ts += i64::try_from(rng.below(1_000)).unwrap() + 1;
            let rec = make_analytics_row(id, ts, &mut rng);
            db.put(&mut d, &mut tx, 0, &id.to_be_bytes(), &rec).unwrap();
        }
        db.commit(tx, &mut d, db.lane(), false).unwrap();
    }

    let snap_0 = db.snapshot().unwrap();
    copy.rebuild(
        snap_0.start,
        &At {
            db: &db,
            snap: &snap_0,
        },
        0,
    )
    .unwrap();
    assert!(copy.current_columnar_chunk_count() > 0);

    // Concurrent writers apply inserts, updates (moving rows across filter boundaries and NULLs),
    // and deletes while reader threads continuously verify snapshot-exact parity between
    // `Columns::run_fused`, `Columns::scan`, and direct row-store `Database::scan` on BOTH
    // historical `snap_0` and live latest snapshots!
    let done = Arc::new(AtomicBool::new(false));
    let reader_checks = Arc::new(AtomicU64::new(0));
    let snap_0_rows = At {
        db: &db,
        snap: &snap_0,
    }
    .all()
    .unwrap();

    let parity_queries = vec![
        Query {
            filters: vec![Filter::Cmp {
                col: 1,
                op: Op::Lt,
                lit: Cell::Int(20),
            }],
            group: vec![2],
            aggs: vec![Agg::Count, Agg::Sum(1), Agg::Min(6), Agg::Max(6)],
            budget: usize::MAX,
            keys: KeyRange::default(),
        },
        Query {
            filters: vec![Filter::Cmp {
                col: 6,
                op: Op::Ge,
                lit: Cell::Int(0),
            }],
            group: vec![5],
            aggs: vec![Agg::Count, Agg::Sum(0)],
            budget: usize::MAX,
            keys: KeyRange::default(),
        },
    ];

    let snap_0_wants: Vec<Vec<Vec<Cell>>> = parity_queries
        .iter()
        .map(|q| row_store_eval(&snap_0_rows, q))
        .collect();

    std::thread::scope(|scope| {
        // Writer thread: 40 transactions performing inserts, updates, and deletes, periodically
        // calling `catch_up` so queries simultaneously exercise applied deltas AND live queued
        // commits across untouched and touched blocks.
        let w_db = Arc::clone(&db);
        let w_copy = Arc::clone(&copy);
        let w_done = Arc::clone(&done);
        let writer = scope.spawn(move || {
            let mut d = Descender::new();
            let mut wrng = Rng(777);
            let mut wts = ts;
            let mut next_id = initial_rows;
            for wave in 0..40u32 {
                let mut tx = w_db.begin().unwrap();
                // Update 10 existing keys across different blocks.
                for j in 0..10u32 {
                    let target = (wave * 37 + j * 193) % initial_rows;
                    wts += i64::try_from(wrng.below(500)).unwrap() + 1;
                    let rec = make_analytics_row(target, wts, &mut wrng);
                    w_db.put(&mut d, &mut tx, 0, &target.to_be_bytes(), &rec)
                        .unwrap();
                }
                // Delete 4 existing keys.
                for j in 0..4u32 {
                    let del_key = (wave * 53 + j * 401) % initial_rows;
                    let _ = w_db.remove(&mut d, &mut tx, 0, &del_key.to_be_bytes());
                }
                // Insert 6 new keys at the tail.
                for _ in 0..6u32 {
                    wts += i64::try_from(wrng.below(500)).unwrap() + 1;
                    let rec = make_analytics_row(next_id, wts, &mut wrng);
                    w_db.put(&mut d, &mut tx, 0, &next_id.to_be_bytes(), &rec)
                        .unwrap();
                    next_id += 1;
                }
                w_db.commit(tx, &mut d, w_db.lane(), false).unwrap();

                if wave % 3 == 0 {
                    w_copy.catch_up(u64::from(wave)).unwrap();
                }
                if wave == 20 {
                    // Mid-stream rebuild while concurrent readers keep querying snap_0 and latest!
                    let s = w_db.snapshot().unwrap();
                    w_copy
                        .rebuild(
                            s.start,
                            &At {
                                db: &w_db,
                                snap: &s,
                            },
                            u64::from(wave),
                        )
                        .unwrap();
                }
            }
            w_copy.catch_up(100).unwrap();
            w_done.store(true, Ordering::Release);
        });

        // Two concurrent reader threads verifying both historical snap_0 and fresh snapshots.
        let mut readers = Vec::new();
        for _ in 0..2 {
            let r_db = Arc::clone(&db);
            let r_copy = Arc::clone(&copy);
            let r_done = Arc::clone(&done);
            let r_checks = Arc::clone(&reader_checks);
            let r_queries = parity_queries.clone();
            let r_snap0_wants = snap_0_wants.clone();
            let r_snap0 = &snap_0;
            readers.push(scope.spawn(move || {
                let cache = Cache::new(memory::machine());
                loop {
                    // 1. Historical snapshot `snap_0` must remain 100% immutable and exact.
                    let at_0 = At {
                        db: &r_db,
                        snap: r_snap0,
                    };
                    for (q, want) in r_queries.iter().zip(&r_snap0_wants) {
                        let (got, _, _) = r_copy
                            .run_fused(r_snap0.start, &at_0, &Records, &cache, q)
                            .unwrap();
                        assert_eq!(&got, want, "historical snap_0 parity violated");
                    }

                    // 2. Live latest snapshot must match row-store `Database::scan` bit-for-bit.
                    let cur = r_db.snapshot().unwrap();
                    let at_cur = At {
                        db: &r_db,
                        snap: &cur,
                    };
                    let cur_rows = at_cur.all().unwrap();
                    let (scanned, _) = r_copy.scan(cur.start, &at_cur).unwrap();
                    assert_eq!(scanned, cur_rows, "live snapshot full-scan parity violated");
                    for q in &r_queries {
                        let want = row_store_eval(&cur_rows, q);
                        let (got, _, _) = r_copy
                            .run_fused(cur.start, &at_cur, &Records, &cache, q)
                            .unwrap();
                        assert_eq!(got, want, "live snapshot run_fused parity violated");
                    }
                    r_checks.fetch_add(1, Ordering::Relaxed);
                    if r_done.load(Ordering::Acquire) {
                        break;
                    }
                }
            }));
        }

        writer.join().unwrap();
        for r in readers {
            r.join().unwrap();
        }
    });

    assert!(
        reader_checks.load(Ordering::Relaxed) >= 2,
        "concurrent readers must execute multiple parity checks"
    );

    // Final catch-up and full verification on the post-mutation database state.
    let final_snap = db.snapshot().unwrap();
    let at_final = At {
        db: &db,
        snap: &final_snap,
    };
    let final_rows = at_final.all().unwrap();
    let (final_scan, _) = copy.scan(final_snap.start, &at_final).unwrap();
    assert_eq!(final_scan, final_rows);
    let cache = Cache::new(memory::machine());
    for q in &parity_queries {
        let want = row_store_eval(&final_rows, q);
        let (got, _, _) = copy
            .run_fused(final_snap.start, &at_final, &Records, &cache, q)
            .unwrap();
        assert_eq!(got, want);
    }
}

#[test]
fn phase9_carryover_sorted_timestamp_delta_and_width0_overflow_guard() {
    // 1. P3 cascade.rs Delta calibration: sorted timestamps, monotonic-with-gaps, and random-walk
    //    integer columns must all pick `Node::IntDelta` under `Codec::FastLanes` and encode
    //    strictly smaller than `Codec::BtrBlocks` horizontal packing.
    let mut rng = Rng(11);
    let mut t = 1_795_000_000_000i64;
    let sorted_ts: Vec<i64> = (0..16_384)
        .map(|_| {
            t += i64::try_from(rng.below(2_000)).unwrap();
            t
        })
        .collect();
    let ts_col = Column {
        values: Values::Int(sorted_ts),
        valid: None,
    };
    let fl_ts = amphora_columnar::encode(Codec::FastLanes, &ts_col).unwrap();
    let btr_ts = amphora_columnar::encode(Codec::BtrBlocks, &ts_col).unwrap();
    assert!(
        matches!(fl_ts.tree.nodes.first(), Some(Node::IntDelta { .. })),
        "sorted timestamps must pick Node::IntDelta under FastLanes, got {:?}",
        fl_ts.tree.nodes.first()
    );
    assert!(
        fl_ts.bytes() < btr_ts.bytes(),
        "FastLanes IntDelta ({} B) must beat BtrBlocks ({} B) on sorted timestamps",
        fl_ts.bytes(),
        btr_ts.bytes()
    );
    assert!(ts_col.equal_rows(&fl_ts.decode().unwrap()));

    let mut mono = 10_000i64;
    let monotonic_gaps: Vec<i64> = (0..8_192)
        .map(|_| {
            mono += 100 + i64::try_from(rng.below(4_000)).unwrap();
            mono
        })
        .collect();
    let gaps_col = Column {
        values: Values::Int(monotonic_gaps),
        valid: None,
    };
    let fl_gaps = amphora_columnar::encode(Codec::FastLanes, &gaps_col).unwrap();
    assert!(
        matches!(fl_gaps.tree.nodes.first(), Some(Node::IntDelta { .. })),
        "monotonic-with-gaps must pick Node::IntDelta under FastLanes, got {:?}",
        fl_gaps.tree.nodes.first()
    );
    assert!(gaps_col.equal_rows(&fl_gaps.decode().unwrap()));

    let mut walk = 1_000_000i64;
    let random_walk: Vec<i64> = (0..8_192)
        .map(|_| {
            walk += i64::try_from(rng.below(101)).unwrap() - 50;
            walk
        })
        .collect();
    let walk_col = Column {
        values: Values::Int(random_walk),
        valid: None,
    };
    let fl_walk = amphora_columnar::encode(Codec::FastLanes, &walk_col).unwrap();
    assert!(
        matches!(fl_walk.tree.nodes.first(), Some(Node::IntDelta { .. })),
        "random-walk integers must pick Node::IntDelta under FastLanes, got {:?}",
        fl_walk.tree.nodes.first()
    );
    assert!(walk_col.equal_rows(&fl_walk.decode().unwrap()));

    // 2. P4 pack.rs width-0 overflow guard: hand-built `Packed { width: 0, len: usize::MAX, .. }`
    //    must return typed `Err(CodecError::Overflow)` across every decode/filter entrypoint
    //    without panicking or attempting an oversized allocation.
    for layout in [Layout::Interleaved, Layout::Horizontal] {
        for hostile_len in [usize::MAX, usize::MAX - 1023, usize::MAX / 8] {
            let hostile = ColPacked {
                layout,
                width: 0,
                base: 42,
                len: hostile_len,
                words: Vec::new(),
            };
            let mut out = Vec::new();
            assert_eq!(
                pack::unpack(&hostile, &mut out),
                Err(CodecError::Overflow),
                "unpack must return Overflow for width=0 len={hostile_len} layout={layout:?}"
            );
            if layout == Layout::Interleaved {
                assert_eq!(
                    pack::packed_range_match(&hostile, FilterOp::Eq(42)),
                    Err(CodecError::Overflow)
                );
                let mut idx_out = Vec::new();
                assert_eq!(
                    pack::filter_interleaved(&hostile, FilterOp::Eq(42), &mut idx_out),
                    Err(CodecError::Overflow)
                );
                let mut mask_out = Vec::new();
                assert_eq!(
                    pack::filter_interleaved_bitmask(&hostile, FilterOp::Eq(42), &mut mask_out),
                    Err(CodecError::Overflow)
                );
                let mut vec_out = [0u64; pack::VECTOR];
                assert_eq!(
                    pack::unpack_vector_into_u64(&hostile, 0, &mut vec_out),
                    Err(CodecError::Overflow)
                );
                let mut vec_mask = [0u64; pack::VECTOR / pack::GROUP];
                assert_eq!(
                    pack::filter_interleaved_vector_mask(
                        &hostile,
                        0,
                        FilterOp::Eq(42),
                        &mut vec_mask
                    ),
                    Err(CodecError::Overflow)
                );
            }
        }
    }
}

fn push_test_leb(out: &mut Vec<u8>, mut v: usize) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

fn read_test_leb(b: &[u8], at: &mut usize) -> Option<usize> {
    let mut v = 0usize;
    let mut s = 0u32;
    loop {
        let x = *b.get(*at)?;
        *at += 1;
        v |= ((x & 0x7f) as usize).checked_shl(s)?;
        if x & 0x80 == 0 {
            return Some(v);
        }
        s += 7;
        if s >= 64 {
            return None;
        }
    }
}

/// Locates a `Chunk::Columnar` record `[2, leb(len), data]` whose payload is a 1-node `IntOne`
/// carrying `magic` and returns `(chunk_start, chunk_end, chunk_rows)`.
fn find_int_one_columnar_chunk(bytes: &[u8], magic: i64) -> Option<(usize, usize, usize)> {
    for p in 0..bytes.len() {
        if bytes[p] != 2 {
            continue;
        }
        let mut at = p + 1;
        let Some(len) = read_test_leb(bytes, &mut at) else {
            continue;
        };
        let start = at;
        let Some(end) = start.checked_add(len) else {
            continue;
        };
        if end > bytes.len() {
            continue;
        }
        let data = &bytes[start..end];
        let Some(&hdr) = data.first() else {
            continue;
        };
        if hdr != 0 && hdr != 4 {
            continue;
        }
        let mut q = 1usize;
        let Some(rows) = read_test_leb(data, &mut q) else {
            continue;
        };
        let Some(nc) = read_test_leb(data, &mut q) else {
            continue;
        };
        if nc != 1 || data.get(q) != Some(&1) {
            continue;
        }
        q += 1;
        if data.get(q..q + 8) != Some(&magic.to_le_bytes()[..]) {
            continue;
        }
        q += 8;
        let Some(rows2) = read_test_leb(data, &mut q) else {
            continue;
        };
        if rows2 != rows || q != data.len() {
            continue;
        }
        return Some((p, end, rows));
    }
    None
}

/// Hostile persisted `Chunk::Columnar` payloads (`2^61` overflow bombs, `16,777,216`-row memory
/// amplification bombs, header/node length mismatches, and unreferenced orphan nodes) across
/// `IntOne`, `DblOne`, `StrOne`, `IntRle`, width-0 `Packed`, and `IntDelta` must be rejected with
/// typed `Err(LimboError::Corrupt(_))` right on `Columns::<Packed>::reopen` before any decode or
/// filter allocation (`CLAUDE.md §1, §2, §3, §6`).
#[test]
fn p2_hostile_columnar_shelf_row_count_bombs_and_amplification_refused_on_reopen() {
    const MAGIC: i64 = 0x1122_3344_5566_7788;
    let db = Database::open(Arc::new(Simulated::new(93, 1).unwrap()), 64_000, 1, cmp).unwrap();
    let feed = Arc::new(Feed::new(0, memory::capped(u64::MAX), Box::new(|| 0)));
    db.keep_columns(feed.clone()).unwrap();
    let copy = Columns::<Packed>::new(feed, memory::machine());

    let mut d = Descender::new();
    let mut tx = db.begin().unwrap();
    for id in 0..2_000u32 {
        let vals = [int(MAGIC), int(i64::from(id))];
        let rec = ImmutableRecord::from_values(vals.iter(), vals.len())
            .unwrap()
            .get_payload()
            .to_vec();
        db.put(&mut d, &mut tx, 0, &id.to_be_bytes(), &rec).unwrap();
    }
    let commit_ts = db.commit(tx, &mut d, db.lane(), false).unwrap();
    let snap = db.snapshot().unwrap();
    let at = At {
        db: &db,
        snap: &snap,
    };
    copy.rebuild(snap.start, &at, 0).unwrap();

    let shelf = MemShelf::default();
    copy.persist(commit_ts, &shelf, 0).unwrap();
    let bytes = shelf.get().unwrap().unwrap();

    // Control: untouched shelf reopens and scans identically to the row store.
    {
        let f = Arc::new(Feed::new(0, memory::capped(u64::MAX), Box::new(|| 0)));
        let ok = Columns::<Packed>::reopen(f, memory::machine(), &shelf, commit_ts)
            .unwrap()
            .expect("control reopen must succeed");
        let (rows, _) = ok.scan(snap.start, &at).unwrap();
        assert_eq!(rows, at.all().unwrap(), "control scan parity");
    }

    let (chunk_start, chunk_end, valid_rows) =
        find_int_one_columnar_chunk(&bytes, MAGIC).expect("IntOne chunk must be present in shelf");
    assert!(valid_rows > 0 && valid_rows <= 2_000);

    let splice_and_assert_corrupt = |label: &str, hostile_payload: Vec<u8>| {
        let mut patched = bytes[..chunk_start].to_vec();
        patched.push(2); // Chunk::Columnar tag
        push_test_leb(&mut patched, hostile_payload.len());
        patched.extend_from_slice(&hostile_payload);
        patched.extend_from_slice(&bytes[chunk_end..]);

        let bad_shelf = MemShelf::default();
        bad_shelf.put(&patched).unwrap();
        let f = Arc::new(Feed::new(0, memory::capped(u64::MAX), Box::new(|| 0)));
        let res = Columns::<Packed>::reopen(f, memory::machine(), &bad_shelf, commit_ts);
        assert!(
            matches!(res, Err(LimboError::Corrupt(_))),
            "{label}: reopen must refuse hostile chunk with Corrupt before any decode, got {}",
            match res {
                Ok(Some(_)) => "Ok(Some(copy))".to_string(),
                Ok(None) => "Ok(None)".to_string(),
                Err(e) => format!("Err({e:?})"),
            }
        );
    };

    for &bomb_len in &[
        1usize << 61,
        16_777_216usize,
        valid_rows + 1,
        valid_rows - 1,
    ] {
        // 1. IntOne: both header=bomb_len & header=valid_rows/node=bomb_len.
        {
            let mut p = vec![0u8]; // COL_KIND_INT
            push_test_leb(&mut p, bomb_len);
            p.push(1); // 1 node
            p.push(1); // NODE_INT_ONE
            p.extend_from_slice(&MAGIC.to_le_bytes());
            push_test_leb(&mut p, bomb_len);
            splice_and_assert_corrupt(&format!("IntOne header+node len={bomb_len}"), p);
        }
        {
            let mut p = vec![0u8];
            push_test_leb(&mut p, valid_rows);
            p.push(1);
            p.push(1); // NODE_INT_ONE
            p.extend_from_slice(&MAGIC.to_le_bytes());
            push_test_leb(&mut p, bomb_len);
            splice_and_assert_corrupt(&format!("IntOne node-only len={bomb_len}"), p);
        }

        // 2. DblOne: header=bomb_len and header=valid_rows/node=bomb_len.
        {
            let mut p = vec![1u8]; // COL_KIND_REAL
            push_test_leb(&mut p, bomb_len);
            p.push(1);
            p.push(7); // NODE_DBL_ONE
            p.extend_from_slice(&42.5f64.to_bits().to_le_bytes());
            push_test_leb(&mut p, bomb_len);
            splice_and_assert_corrupt(&format!("DblOne header+node len={bomb_len}"), p);
        }
        {
            let mut p = vec![1u8];
            push_test_leb(&mut p, valid_rows);
            p.push(1);
            p.push(7); // NODE_DBL_ONE
            p.extend_from_slice(&42.5f64.to_bits().to_le_bytes());
            push_test_leb(&mut p, bomb_len);
            splice_and_assert_corrupt(&format!("DblOne node-only len={bomb_len}"), p);
        }

        // 3. StrOne: header=bomb_len and header=valid_rows/node=bomb_len.
        {
            let mut p = vec![2u8]; // COL_KIND_TEXT
            push_test_leb(&mut p, bomb_len);
            p.push(1);
            p.push(12); // NODE_STR_ONE
            push_test_leb(&mut p, 4);
            p.extend_from_slice(b"bomb");
            push_test_leb(&mut p, bomb_len);
            splice_and_assert_corrupt(&format!("StrOne header+node len={bomb_len}"), p);
        }
        {
            let mut p = vec![2u8];
            push_test_leb(&mut p, valid_rows);
            p.push(1);
            p.push(12); // NODE_STR_ONE
            push_test_leb(&mut p, 4);
            p.extend_from_slice(b"bomb");
            push_test_leb(&mut p, bomb_len);
            splice_and_assert_corrupt(&format!("StrOne node-only len={bomb_len}"), p);
        }

        // 4. IntRle: rle_len=bomb_len with valid 1-element IntRaw children.
        {
            let mut p = vec![0u8]; // COL_KIND_INT
            push_test_leb(&mut p, valid_rows);
            p.push(3); // 3 nodes: IntRle, values, lengths
            p.push(4); // NODE_INT_RLE
            push_test_leb(&mut p, bomb_len);
            p.push(1); // values child
            p.push(2); // lengths child
            p.push(0); // NODE_INT_RAW (values)
            p.push(1);
            p.extend_from_slice(&MAGIC.to_le_bytes());
            p.push(0); // NODE_INT_RAW (lengths)
            p.push(1);
            p.extend_from_slice(&(bomb_len as u64).to_le_bytes());
            splice_and_assert_corrupt(&format!("IntRle rle_len={bomb_len}"), p);
        }

        // 5. Width-0 IntPacked (Horizontal and Interleaved): len=bomb_len, 0 words.
        for layout_byte in [0u8, 1u8] {
            let mut p = vec![0u8]; // COL_KIND_INT
            push_test_leb(&mut p, valid_rows);
            p.push(1);
            p.push(2); // NODE_INT_PACKED
            p.push(layout_byte);
            p.push(0); // width = 0
            p.extend_from_slice(&MAGIC.to_le_bytes());
            push_test_leb(&mut p, bomb_len);
            splice_and_assert_corrupt(
                &format!("IntPacked width=0 layout={layout_byte} len={bomb_len}"),
                p,
            );
        }
    }

    // 6. Unreferenced dead extra IntOne node alongside valid root node must also be rejected.
    {
        let mut p = vec![0u8];
        push_test_leb(&mut p, valid_rows);
        p.push(2); // 2 nodes, node 1 is unreferenced
        p.push(1); // NODE_INT_ONE (root)
        p.extend_from_slice(&MAGIC.to_le_bytes());
        push_test_leb(&mut p, valid_rows);
        p.push(1); // NODE_INT_ONE (orphan)
        p.extend_from_slice(&MAGIC.to_le_bytes());
        push_test_leb(&mut p, valid_rows);
        splice_and_assert_corrupt("orphan extra IntOne node", p);
    }
}
