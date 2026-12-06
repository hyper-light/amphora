//! The redo ring (`storage::versioned::redo_ring`; CP-T1.3, T-T1.3.1, AC-NS.2.1): a redo file
//! written in place across wraps, never cut, recovering exactly the frames a checkpoint has not
//! covered after a power cut, and a flush cohort sized from measured barrier costs. Also the
//! shipped two-turn layout's file channels (`docs/design/engine.md` §16.3): each turn file has its
//! own barrier channel, and a checkpoint's cut of the retired turn never holds up a flush to the
//! active one (AC-T1.3.3).

use amphora_engine::storage::versioned::disk::{Disk, File, Files, Simulated};
use amphora_engine::storage::versioned::io_ring::BarrierCounts;
use amphora_engine::storage::versioned::page::PAGE_SIZE;
use amphora_engine::storage::versioned::redo::{self, LaneId, Op, PreparedFrame, Redo};
use amphora_engine::storage::versioned::redo_ring::{
    AdaptiveCohortSizer, RecoveredFrame, RedoRing, RingError, RingGeometry, FRAME_HEADER_BYTES,
    FRAME_TRAILER_BYTES,
};
use amphora_engine::{CompletionError, LimboError, Result};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

const RING: File = File::Redo { lane: 0, turn: 0 };

/// A disk that counts every call able to change a file's length, delegating everything to
/// [`Simulated`].
struct Counting {
    inner: Simulated,
    truncates: AtomicU64,
    preallocates: AtomicU64,
}

impl Counting {
    fn new(seed: u64) -> Self {
        Self {
            inner: Simulated::new(seed, 1).unwrap(),
            truncates: AtomicU64::new(0),
            preallocates: AtomicU64::new(0),
        }
    }
}

impl Disk for Counting {
    fn lanes(&self) -> usize {
        self.inner.lanes()
    }
    fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.inner.read_at(file, offset, buf)
    }
    fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.inner.write_at(file, offset, data)
    }
    fn sync(&self, file: File) -> Result<()> {
        self.inner.sync(file)
    }
    fn len(&self, file: File) -> Result<u64> {
        self.inner.len(file)
    }
    fn truncate(&self, file: File, len: u64) -> Result<()> {
        self.truncates.fetch_add(1, Ordering::Relaxed);
        self.inner.truncate(file, len)
    }
    fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.inner.write_sync(file, offset, data)
    }
    fn write_vectored_sync(&self, file: File, offset: u64, slices: &[&[u8]]) -> Result<()> {
        self.inner.write_vectored_sync(file, offset, slices)
    }
    fn preallocate(&self, file: File, min_end: u64) -> Result<()> {
        self.preallocates.fetch_add(1, Ordering::Relaxed);
        self.inner.preallocate(file, min_end)
    }
    fn preallocate_materialized(&self, file: File, target_len: u64) -> Result<()> {
        self.preallocates.fetch_add(1, Ordering::Relaxed);
        self.inner.preallocate_materialized(file, target_len)
    }
    fn write_sync_in_place(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.inner.write_sync_in_place(file, offset, data)
    }
}

/// A payload naming its timestamp, `len` bytes long.
fn payload(ts: u64, len: usize) -> Vec<u8> {
    let seed = ts.to_le_bytes();
    (0..len).map(|i| seed[i % 8] ^ (i as u8)).collect()
}

/// Deterministic sizes from a fixed seed (SplitMix64).
struct Sizes(u64);

impl Sizes {
    fn next(&mut self, below: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % below
    }
}

fn ts_of(frames: &[RecoveredFrame]) -> Vec<u64> {
    frames.iter().map(|f| f.max_ts).collect()
}

/// T-T1.3.1: do 10+ full wraps of appends with a checkpoint reclaiming all but the newest two
/// frames whenever the ring refuses; expect every flush after the open to be an in-place data
/// sync, no cut or regrowth of the file, the file's length fixed, and a reopen recovering
/// exactly the frames no checkpoint covered, in order and byte for byte.
#[test]
fn ring_wraps_ten_times_in_place_without_a_truncate() {
    let disk = Counting::new(7);
    let probe = RingGeometry::for_host(1).unwrap();
    let geometry = RingGeometry::for_host(probe.align() * 8).unwrap();
    let (mut ring, recovered) = RedoRing::open(&disk, RING, geometry).unwrap();
    assert!(recovered.is_empty());
    let after_open = disk.inner.barrier_counts();
    assert_eq!(disk.preallocates.load(Ordering::Relaxed), 1);

    let mut sizes = Sizes(11);
    let mut live: Vec<(u64, Vec<u8>)> = Vec::new();
    let mut writes = 0u64;
    let mut wraps = 0u64;
    let mut refusals = 0u64;
    let mut ts = 0u64;
    let max_payload = (probe.align() * 3) - (FRAME_HEADER_BYTES + FRAME_TRAILER_BYTES) as u64;
    while ring.generation().unwrap() < 11 {
        ts += 1;
        let body = payload(ts, sizes.next(max_payload) as usize + 1);
        let appended = loop {
            match ring.append(&disk, &body, ts, ts) {
                Ok(a) => break a,
                Err(RingError::RingFull {
                    oldest_uncheckpointed_ts,
                    ..
                }) => {
                    refusals += 1;
                    assert_eq!(oldest_uncheckpointed_ts, live[0].0);
                    let keep_from = live.len().saturating_sub(2);
                    let through = if keep_from == 0 {
                        ts - 1
                    } else {
                        live[keep_from - 1].0
                    };
                    let freed = ring.reclaim_through(&disk, through).unwrap();
                    assert!(freed > 0);
                    writes += 1;
                    live.retain(|(t, _)| *t > through);
                }
                Err(e) => panic!("append {ts}: {e}"),
            }
        };
        writes += 1 + u64::from(appended.wrapped);
        wraps += u64::from(appended.wrapped);
        live.push((ts, body));
    }
    assert!(refusals > 10, "each wrap refused at least once: {refusals}");
    assert!(wraps > 0, "variable frames needed a wrap sentinel: {wraps}");

    let counts = disk.inner.barrier_counts();
    assert_eq!(
        counts.in_place_data_sync - after_open.in_place_data_sync,
        writes,
        "every frame, sentinel and superblock write is one in-place data sync"
    );
    assert_eq!(counts.full_metadata, after_open.full_metadata);
    assert_eq!(counts.whole_file_data, after_open.whole_file_data);
    assert_eq!(counts.fallbacks, after_open.fallbacks);
    assert_eq!(disk.truncates.load(Ordering::Relaxed), 0);
    assert_eq!(disk.preallocates.load(Ordering::Relaxed), 1);
    assert_eq!(disk.len(RING).unwrap(), geometry.file_len().unwrap());

    disk.inner.power_cut().unwrap();
    let scan = RedoRing::scan(&disk, RING, geometry).unwrap();
    let want: Vec<u64> = live.iter().map(|(t, _)| *t).collect();
    assert_eq!(ts_of(&scan.frames), want);
    for (frame, (_, body)) in scan.frames.iter().zip(&live) {
        assert_eq!(&frame.payload, body);
    }
    assert_eq!(scan.head_pos, ring.head_pos());
    assert_eq!(scan.tail_pos, ring.tail_pos());
}

/// T-T1.3.1: commit ts 1..=4 filling the ring, checkpoint through 3, wrap with ts 5..=7; expect
/// ts 8 refused with `RingFull { oldest_uncheckpointed_ts: 4 }` and ts 4's bytes untouched, and
/// after a power cut a reopen recovering ts 4..=7 in order: none lost, none of ts 1..=3 back.
#[test]
fn a_full_ring_never_overwrites_an_uncheckpointed_frame_across_a_power_cut() {
    let disk = Counting::new(3);
    let probe = RingGeometry::for_host(1).unwrap();
    let unit = probe.align();
    let geometry = RingGeometry::for_host(unit * 4).unwrap();
    let small = 64;
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    for ts in 1..=4 {
        let a = ring.append(&disk, &payload(ts, small), ts, ts).unwrap();
        assert_eq!(a.generation, 0);
        assert_eq!(a.frame_len, unit);
    }
    match ring.append(&disk, &payload(5, small), 5, 5) {
        Err(RingError::RingFull {
            oldest_uncheckpointed_ts: 1,
            needed_bytes,
            free_bytes: 0,
        }) => assert_eq!(needed_bytes, unit),
        other => panic!("expected RingFull at ts 1, got {other:?}"),
    }
    assert_eq!(ring.reclaim_through(&disk, 3).unwrap(), unit * 3);
    let ts4_at = geometry.ring_start().unwrap() + unit * 3;
    let mut ts4_bytes = vec![0u8; unit as usize];
    disk.read_at(RING, ts4_at, &mut ts4_bytes).unwrap();

    for ts in 5..=7 {
        let a = ring.append(&disk, &payload(ts, small), ts, ts).unwrap();
        assert_eq!(a.generation, 1, "ts {ts} starts the second lap");
    }
    match ring.append(&disk, &payload(8, small), 8, 8) {
        Err(RingError::RingFull {
            oldest_uncheckpointed_ts: 4,
            free_bytes: 0,
            ..
        }) => {}
        other => panic!("expected RingFull at ts 4, got {other:?}"),
    }
    let mut after = vec![0u8; unit as usize];
    disk.read_at(RING, ts4_at, &mut after).unwrap();
    assert_eq!(after, ts4_bytes, "the refused append touched ts 4's frame");

    disk.inner.power_cut().unwrap();
    let (mut reopened, frames) = RedoRing::open(&disk, RING, geometry).unwrap();
    assert_eq!(ts_of(&frames), vec![4, 5, 6, 7]);
    for f in &frames {
        assert_eq!(f.payload, payload(f.max_ts, small));
        assert_eq!(f.generation, u64::from(f.max_ts > 4));
    }
    assert!(matches!(
        reopened.append(&disk, &payload(8, small), 8, 8),
        Err(RingError::RingFull {
            oldest_uncheckpointed_ts: 4,
            ..
        })
    ));
    assert_eq!(reopened.reclaim_through(&disk, 4).unwrap(), unit);
    let a = reopened.append(&disk, &payload(8, small), 8, 8).unwrap();
    assert_eq!((a.generation, a.pos), (1, unit * 7));
    disk.inner.power_cut().unwrap();
    let scan = RedoRing::scan(&disk, RING, geometry).unwrap();
    assert_eq!(ts_of(&scan.frames), vec![5, 6, 7, 8]);
}

/// The live layout the corruption matrix attacks: ts 3 (one unit) at the end of lap 0, a wrap
/// sentinel after it, and ts 4 (three units) at the start of lap 1.
struct Layout {
    disk: Counting,
    geometry: RingGeometry,
    frames: Vec<(u64, u64, u64, usize)>,
    sentinel_at: u64,
}

fn layout() -> Layout {
    let disk = Counting::new(5);
    let unit = RingGeometry::for_host(1).unwrap().align();
    let geometry = RingGeometry::for_host(unit * 6).unwrap();
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    ring.append(&disk, &payload(1, 100), 1, 1).unwrap();
    let b = ring
        .append(&disk, &payload(2, unit as usize + 1), 2, 2)
        .unwrap();
    assert_eq!(b.frame_len, unit * 2);
    let c = ring.append(&disk, &payload(3, 100), 3, 3).unwrap();
    assert_eq!(c.pos, unit * 3);
    let d_len = unit as usize * 2 + 1;
    assert!(matches!(
        ring.append(&disk, &payload(4, d_len), 4, 4),
        Err(RingError::RingFull { .. })
    ));
    ring.reclaim_through(&disk, 2).unwrap();
    let d = ring.append(&disk, &payload(4, d_len), 4, 4).unwrap();
    assert!(d.wrapped);
    assert_eq!((d.generation, d.pos, d.frame_len), (1, unit * 6, unit * 3));
    let start = geometry.ring_start().unwrap();
    Layout {
        disk,
        geometry,
        frames: vec![
            (3, c.file_offset, c.frame_len, 100),
            (4, d.file_offset, d.frame_len, d_len),
        ],
        sentinel_at: start + unit * 4,
    }
}

/// One stretch the corruption matrix attacks: the frames intact before it, where it starts, its
/// length, and the byte ranges a checksum covers.
struct Region {
    before: Vec<u64>,
    at: u64,
    len: u64,
    ranges: Vec<(u64, u64)>,
}

/// The byte ranges inside a frame of `frame_len` with `payload_len` bytes of payload that a
/// checksum covers: header, payload, trailer.
fn covered(offset: u64, frame_len: u64, payload_len: usize) -> Vec<(u64, u64)> {
    let header_end = FRAME_HEADER_BYTES as u64;
    vec![
        (0, header_end),
        (header_end, header_end + payload_len as u64),
        (frame_len - FRAME_TRAILER_BYTES as u64, frame_len),
    ]
    .into_iter()
    .map(|(a, b)| (offset + a, offset + b))
    .collect()
}

fn is_covered(ranges: &[(u64, u64)], at: u64) -> bool {
    ranges.iter().any(|&(a, b)| a <= at && at < b)
}

/// Offsets to attack in `[start, end)`: every byte of each covered range's first and last 64
/// bytes, then every 509th byte (prime, so strides hit every residue of a sector) between.
fn attack_points(start: u64, end: u64, ranges: &[(u64, u64)]) -> Vec<u64> {
    let mut points: Vec<u64> = (start..end).step_by(509).collect();
    for &(a, b) in ranges {
        points.extend(a..(a + 64).min(b));
        points.extend(b.saturating_sub(64).max(a)..b);
    }
    points.sort_unstable();
    points.dedup();
    points
}

/// T-T1.3.1: do a one-bit flip at each attacked byte of ts 3, the wrap sentinel and ts 4, then a
/// torn write zeroing each frame from each attacked byte to its end; expect the scan to return
/// exactly the frames before the damaged one (all of them when only uncovered padding changed),
/// every returned frame byte-identical to what was appended.
#[test]
fn torn_and_flipped_bytes_end_the_scan_at_the_last_intact_frame() {
    let l = layout();
    let unit = l.geometry.align();
    let intact = RedoRing::scan(&l.disk, RING, l.geometry).unwrap();
    assert_eq!(ts_of(&intact.frames), vec![3, 4]);
    let sentinel_ranges = covered(l.sentinel_at, unit, 0);
    let mut regions: Vec<Region> = Vec::new();
    for &(ts, at, len, payload_len) in &l.frames {
        let before: Vec<u64> = l.frames.iter().map(|f| f.0).filter(|t| *t < ts).collect();
        regions.push(Region {
            before,
            at,
            len,
            ranges: covered(at, len, payload_len),
        });
    }
    regions.push(Region {
        before: vec![3],
        at: l.sentinel_at,
        len: unit,
        ranges: sentinel_ranges,
    });

    let mut checked = 0u64;
    for Region {
        before,
        at,
        len,
        ranges,
    } in &regions
    {
        let mut original = vec![0u8; *len as usize];
        l.disk.read_at(RING, *at, &mut original).unwrap();
        for point in attack_points(*at, at + len, ranges) {
            let idx = (point - at) as usize;
            let mut flipped = original.clone();
            flipped[idx] ^= 0x01;
            l.disk.write_at(RING, *at, &flipped).unwrap();
            let scan = RedoRing::scan(&l.disk, RING, l.geometry).unwrap();
            let want = if is_covered(ranges, point) {
                before.clone()
            } else {
                vec![3, 4]
            };
            assert_eq!(ts_of(&scan.frames), want, "bit flip at {point}");
            for f in &scan.frames {
                assert_eq!(f.payload, intact.frames[(f.max_ts - 3) as usize].payload);
            }

            let mut torn = original.clone();
            torn[idx..].fill(0);
            l.disk.write_at(RING, *at, &torn).unwrap();
            let scan = RedoRing::scan(&l.disk, RING, l.geometry).unwrap();
            assert_eq!(ts_of(&scan.frames), *before, "torn from {point}");

            let mut front_torn = original.clone();
            front_torn[..=idx].fill(0);
            l.disk.write_at(RING, *at, &front_torn).unwrap();
            let scan = RedoRing::scan(&l.disk, RING, l.geometry).unwrap();
            let want = if (*at..=point).any(|p| is_covered(ranges, p)) {
                before.clone()
            } else {
                vec![3, 4]
            };
            assert_eq!(ts_of(&scan.frames), want, "torn through {point}");
            checked += 3;
        }
        l.disk.write_at(RING, *at, &original).unwrap();
    }
    assert!(checked > 300, "matrix too small: {checked}");
    let healed = RedoRing::scan(&l.disk, RING, l.geometry).unwrap();
    assert_eq!(ts_of(&healed.frames), vec![3, 4]);
}

/// T-T1.3.1: reclaim twice so both superblock slots hold a tail, then tear the newest slot;
/// expect the scan to fall back to the older tail and return the frames from it on (ts 2, which
/// it still covers and nothing overwrote, then ts 3), never ts 1 from before it.
#[test]
fn a_torn_superblock_falls_back_to_the_older_tail() {
    let disk = Counting::new(13);
    let unit = RingGeometry::for_host(1).unwrap().align();
    let geometry = RingGeometry::for_host(unit * 6).unwrap();
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    for ts in 1..=3 {
        ring.append(&disk, &payload(ts, 100), ts, ts).unwrap();
    }
    ring.reclaim_through(&disk, 1).unwrap();
    ring.reclaim_through(&disk, 2).unwrap();
    let newest = RedoRing::scan(&disk, RING, geometry).unwrap();
    assert_eq!(
        (newest.tail_pos, ts_of(&newest.frames)),
        (unit * 2, vec![3])
    );
    let mut slot = vec![0u8; unit as usize];
    disk.read_at(RING, 0, &mut slot).unwrap();
    slot[20] ^= 0x10;
    disk.write_at(RING, 0, &slot).unwrap();
    let older = RedoRing::scan(&disk, RING, geometry).unwrap();
    assert_eq!((older.tail_pos, ts_of(&older.frames)), (unit, vec![2, 3]));
}

/// T-T1.3.1: a ring reopened with another capacity is refused, naming both geometries.
#[test]
fn reopening_with_another_geometry_is_refused() {
    let l = layout();
    let other = RingGeometry::for_host(l.geometry.capacity() * 2).unwrap();
    match RedoRing::scan(&l.disk, RING, other) {
        Err(RingError::GeometryMismatch { expected, found }) => {
            assert_eq!(expected, other);
            assert_eq!(found, l.geometry);
        }
        other => panic!("expected GeometryMismatch, got {other:?}"),
    }
}

/// T-T1.3.1: appends that can never fit, or carry `min_ts > max_ts`, are refused with typed
/// errors and write nothing.
#[test]
fn impossible_appends_are_refused_without_writing() {
    let disk = Counting::new(9);
    let unit = RingGeometry::for_host(1).unwrap().align();
    let geometry = RingGeometry::for_host(unit * 2).unwrap();
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    let before = disk.inner.barrier_counts();
    assert!(matches!(
        ring.append(&disk, &vec![0u8; unit as usize * 2], 1, 1),
        Err(RingError::FrameTooLarge { .. })
    ));
    assert!(matches!(
        ring.append(&disk, b"x", 5, 4),
        Err(RingError::InvalidTimestamps {
            min_ts: 5,
            max_ts: 4
        })
    ));
    assert_eq!(disk.inner.barrier_counts(), before);
    assert!(matches!(
        RingGeometry::new(3000, unit),
        Err(RingError::InvalidGeometry { .. })
    ));
}

/// Hand-worked oracle: a device costing `fixed + per_byte * bytes` has `n½ = fixed / per_byte`.
fn feed(sizer: &mut AdaptiveCohortSizer, fixed_ns: u64, ns_per_kib: u64, rounds: u64) {
    for i in 0..rounds {
        let bytes = 4096 * (1 + i % 64);
        sizer.observe(bytes, fixed_ns + bytes * ns_per_kib / 1024);
    }
}

/// T-T1.3.1: feed noiseless barriers from a fast NVMe (20 µs + 0.25 ns/B, n½ = 80,000 B) and a
/// slow SSD (2 ms + 2 ns/B, n½ = 1,000,000 B); expect each fit to recover its device, the slow
/// device's cohort larger and its wait longer, the target rising with the fixed cost and
/// falling with the per-byte cost, and a sizer moved from one device to the other converging on
/// the new one within its window.
#[test]
fn cohort_target_follows_the_measured_cost_slope() {
    let geometry = RingGeometry::for_host(64 << 20).unwrap();
    let mut empty = AdaptiveCohortSizer::for_ring(geometry).unwrap();
    assert_eq!(empty.target(), None);
    empty.observe(4096, 1000);
    empty.observe(4096, 1200);
    assert_eq!(empty.target(), None, "one size gives no slope");

    let mut nvme = AdaptiveCohortSizer::for_ring(geometry).unwrap();
    feed(&mut nvme, 20_000, 256, 128);
    let (fixed, per_byte) = nvme.model().unwrap();
    assert!((fixed - 20_000.0).abs() < 1e-3, "{fixed}");
    assert!((per_byte - 0.25).abs() < 1e-9, "{per_byte}");
    let fast = nvme.target().unwrap();
    assert!(fast.target_bytes.abs_diff(80_000) <= 1, "{fast:?}");
    assert!(fast.max_wait_ns.abs_diff(20_000) <= 1, "{fast:?}");

    let mut ssd = AdaptiveCohortSizer::for_ring(geometry).unwrap();
    feed(&mut ssd, 2_000_000, 2048, 128);
    let slow = ssd.target().unwrap();
    assert!(slow.target_bytes.abs_diff(1_000_000) <= 1, "{slow:?}");
    assert!(slow.max_wait_ns.abs_diff(2_000_000) <= 1, "{slow:?}");
    assert!(slow.target_bytes > fast.target_bytes);
    assert!(slow.max_wait_ns > fast.max_wait_ns);

    let mut previous = 0;
    for fixed_ns in [10_000, 20_000, 40_000, 80_000] {
        let mut s = AdaptiveCohortSizer::for_ring(geometry).unwrap();
        feed(&mut s, fixed_ns, 256, 128);
        let t = s.target().unwrap().target_bytes;
        assert!(t > previous, "fixed {fixed_ns}: {t} <= {previous}");
        previous = t;
    }
    let mut previous = u64::MAX;
    for ns_per_kib in [128, 256, 512, 1024] {
        let mut s = AdaptiveCohortSizer::for_ring(geometry).unwrap();
        feed(&mut s, 20_000, ns_per_kib, 128);
        let t = s.target().unwrap().target_bytes;
        assert!(t < previous, "per KiB {ns_per_kib}: {t} >= {previous}");
        previous = t;
    }

    let mut flat = AdaptiveCohortSizer::for_ring(geometry).unwrap();
    feed(&mut flat, 20_000, 0, 128);
    assert_eq!(flat.target().unwrap().target_bytes, geometry.capacity());

    let window = geometry.capacity() / geometry.align();
    let mut moved = nvme.clone();
    feed(&mut moved, 2_000_000, 2048, window * 8);
    let converged = moved.target().unwrap();
    assert!(
        converged.target_bytes.abs_diff(1_000_000) < 1_000,
        "{converged:?}"
    );
}

/// AC-NS.2.1, T-T1.3.1: on the host's real files, append ts 1..=10 to a four-unit ring,
/// checkpointing through two behind whenever it refuses, so it wraps twice; close the files and
/// reopen the directory. Expect ts 7..=10 back in order and byte for byte, and the file's length
/// exactly what the first open materialized.
#[test]
fn ring_on_real_files_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let unit = RingGeometry::for_host(1).unwrap().align();
    let geometry = RingGeometry::for_host(unit * 4).unwrap();
    let mut live: Vec<(u64, Vec<u8>)> = Vec::new();
    {
        let files = Files::open(dir.path(), 1).unwrap();
        let (mut ring, frames) = RedoRing::open(&files, RING, geometry).unwrap();
        assert!(frames.is_empty());
        for ts in 1..=10u64 {
            let body = payload(ts, 64);
            match ring.append(&files, &body, ts, ts) {
                Ok(_) => {}
                Err(RingError::RingFull { .. }) => {
                    ring.reclaim_through(&files, ts - 2).unwrap();
                    live.retain(|(t, _)| *t > ts - 2);
                    ring.append(&files, &body, ts, ts).unwrap();
                }
                Err(e) => panic!("append {ts}: {e}"),
            }
            live.push((ts, body));
        }
        assert_eq!(ring.generation().unwrap(), 2);
        assert_eq!(files.len(RING).unwrap(), geometry.file_len().unwrap());
    }
    let files = Files::open(dir.path(), 1).unwrap();
    let (_, frames) = RedoRing::open(&files, RING, geometry).unwrap();
    assert_eq!(ts_of(&frames), vec![7, 8, 9, 10]);
    for (frame, (_, body)) in frames.iter().zip(&live) {
        assert_eq!(&frame.payload, body);
    }
    assert_eq!(files.len(RING).unwrap(), geometry.file_len().unwrap());
}

/// Reads the whole of `file`'s first `len` bytes.
fn file_bytes(disk: &Counting, len: u64) -> Vec<u8> {
    let mut all = vec![0u8; len as usize];
    disk.read_at(RING, 0, &mut all).unwrap();
    all
}

/// REV-W2-3B1 P1 #1, REV-W2-3B1-R2 P2 #2, T-T1.3.1: in a 16 KiB ring of 4 KiB units, append two
/// one-unit frames (head at 8 KiB), reclaim both (8 KiB freed, never the 8 KiB rest of the lap
/// the tail skips), then append a 10,000-byte payload (a three-unit frame, more than the 8 KiB
/// left in the lap); expect it to land at the start of the next lap instead of `RingFull` on an
/// empty ring, and a reopen to recover exactly it.
#[test]
fn an_emptied_ring_mid_lap_takes_a_frame_longer_than_the_rest_of_its_lap() {
    let disk = Counting::new(21);
    let geometry = RingGeometry::new(4096, 16384).unwrap();
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    ring.append(&disk, &payload(1, 64), 1, 1).unwrap();
    ring.append(&disk, &payload(2, 64), 2, 2).unwrap();
    assert_eq!(ring.head_pos(), 8192);
    assert_eq!(ring.free_bytes().unwrap(), 8192);
    assert_eq!(ring.reclaim_through(&disk, 2).unwrap(), 8192);
    assert_eq!(ring.free_bytes().unwrap(), 16384);
    let big = payload(3, 10_000);
    let a = ring.append(&disk, &big, 3, 3).unwrap();
    assert_eq!((a.pos, a.generation, a.frame_len), (16384, 1, 12288));
    let (_, frames) = RedoRing::open(&disk, RING, geometry).unwrap();
    assert_eq!(ts_of(&frames), vec![3]);
    assert_eq!(frames[0].payload, big);
}

/// REV-W2-3B1 P1 #1, T-T1.3.1: leave a ring whose only live frame is torn, so a reopen finds it
/// empty with its tail 8 KiB into a 16 KiB lap; expect a three-unit frame to be taken (moving
/// the tail to the next lap's start with one superblock write, reported as a wrap), not
/// refused forever, and a second reopen to recover exactly it.
#[test]
fn a_reopened_empty_ring_mid_lap_takes_a_frame_longer_than_the_rest_of_its_lap() {
    let disk = Counting::new(22);
    let geometry = RingGeometry::new(4096, 16384).unwrap();
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    for ts in 1..=3 {
        ring.append(&disk, &payload(ts, 64), ts, ts).unwrap();
    }
    ring.reclaim_through(&disk, 2).unwrap();
    assert_eq!(ring.tail_pos(), 8192);
    let ts3_at = geometry.ring_start().unwrap() + 8192 + 100;
    let mut byte = [0u8; 1];
    disk.read_at(RING, ts3_at, &mut byte).unwrap();
    disk.write_at(RING, ts3_at, &[byte[0] ^ 1]).unwrap();
    let (mut reopened, frames) = RedoRing::open(&disk, RING, geometry).unwrap();
    assert!(frames.is_empty());
    assert_eq!((reopened.tail_pos(), reopened.head_pos()), (8192, 8192));
    let big = payload(4, 10_000);
    let a = reopened.append(&disk, &big, 4, 4).unwrap();
    assert!(a.wrapped);
    assert_eq!((a.pos, a.generation), (16384, 1));
    let (_, frames) = RedoRing::open(&disk, RING, geometry).unwrap();
    assert_eq!(ts_of(&frames), vec![4]);
    assert_eq!(frames[0].payload, big);
}

/// REV-W2-3B1 P1 #2, T-T1.3.1: write a ring with one alignment, after no reclaim and after one,
/// and reopen it with another (4 KiB and 16 KiB both ways); expect `GeometryMismatch` naming
/// both from `open` and `scan`, and the file's length and every byte, its preallocations and
/// its barriers exactly as before.
#[test]
fn reopening_with_another_alignment_is_refused_and_changes_nothing() {
    for (written, opened) in [(4096usize, 16384usize), (16384, 4096)] {
        for reclaims in 0..=1u64 {
            let disk = Counting::new(23);
            let g = RingGeometry::new(written, 65536).unwrap();
            let other = RingGeometry::new(opened, 65536).unwrap();
            let (mut ring, _) = RedoRing::open(&disk, RING, g).unwrap();
            ring.append(&disk, &payload(1, 64), 1, 1).unwrap();
            ring.append(&disk, &payload(2, 64), 2, 2).unwrap();
            if reclaims == 1 {
                ring.reclaim_through(&disk, 1).unwrap();
            }
            let len = disk.len(RING).unwrap();
            let before = file_bytes(&disk, len);
            let preallocates = disk.preallocates.load(Ordering::Relaxed);
            let barriers = disk.inner.barrier_counts();
            for result in [
                RedoRing::open(&disk, RING, other).map(|_| ()),
                RedoRing::scan(&disk, RING, other).map(|_| ()),
            ] {
                match result {
                    Err(RingError::GeometryMismatch { expected, found }) => {
                        assert_eq!((expected, found), (other, g));
                    }
                    other => panic!("{written}->{opened} after {reclaims}: {other:?}"),
                }
            }
            assert_eq!(disk.len(RING).unwrap(), len);
            assert_eq!(file_bytes(&disk, len), before);
            assert_eq!(disk.preallocates.load(Ordering::Relaxed), preallocates);
            assert_eq!(disk.inner.barrier_counts(), barriers);
        }
    }
}

/// REV-W2-3B1 P1 #2, T-T1.3.1: tear both superblock slots of a ring holding frames, or stamp
/// its only superblock with another format version (the earlier 2, a later 4); expect `Corrupt`
/// and `UnsupportedVersion` naming that version from `open` and `scan` (never an empty
/// recovery), and the file unchanged by the refused open.
#[test]
fn both_slots_torn_or_another_version_are_refused_without_writing() {
    let unit = 4096u64;
    let geometry = RingGeometry::new(4096, unit * 4).unwrap();

    let disk = Counting::new(24);
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    ring.append(&disk, &payload(1, 64), 1, 1).unwrap();
    ring.append(&disk, &payload(2, 64), 2, 2).unwrap();
    ring.reclaim_through(&disk, 1).unwrap();
    for slot in [0, unit] {
        let mut b = [0u8; 1];
        disk.read_at(RING, slot + 20, &mut b).unwrap();
        disk.write_at(RING, slot + 20, &[b[0] ^ 0x10]).unwrap();
    }
    let len = disk.len(RING).unwrap();
    let before = file_bytes(&disk, len);
    assert!(matches!(
        RedoRing::open(&disk, RING, geometry),
        Err(RingError::Corrupt)
    ));
    assert!(matches!(
        RedoRing::scan(&disk, RING, geometry),
        Err(RingError::Corrupt)
    ));
    assert_eq!(file_bytes(&disk, len), before);

    let disk = Counting::new(25);
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    ring.append(&disk, &payload(1, 64), 1, 1).unwrap();
    for version in [2u16, 4] {
        disk.write_at(RING, 4, &version.to_le_bytes()).unwrap();
        let before = file_bytes(&disk, len);
        assert!(matches!(
            RedoRing::open(&disk, RING, geometry),
            Err(RingError::UnsupportedVersion { found }) if found == version
        ));
        assert!(matches!(
            RedoRing::scan(&disk, RING, geometry),
            Err(RingError::UnsupportedVersion { found }) if found == version
        ));
        assert_eq!(file_bytes(&disk, len), before);
    }
}

/// A frame image in the ring's layout: hashes seeded with `salt`, chained to `prev`.
fn forged_frame(unit: usize, salt: u64, generation: u64, ts: u64, prev: u64) -> Vec<u8> {
    use twox_hash::XxHash3_64;
    let body = payload(ts, 64);
    let mut f = vec![0u8; unit];
    f[0..4].copy_from_slice(b"AMRF");
    f[4..6].copy_from_slice(&3u16.to_le_bytes());
    f[8..16].copy_from_slice(&generation.to_le_bytes());
    f[16..24].copy_from_slice(&ts.to_le_bytes());
    f[24..32].copy_from_slice(&ts.to_le_bytes());
    f[32..36].copy_from_slice(&(body.len() as u32).to_le_bytes());
    f[36..40].copy_from_slice(&(unit as u32).to_le_bytes());
    f[40..48].copy_from_slice(&prev.to_le_bytes());
    f[48..56].copy_from_slice(&XxHash3_64::oneshot_with_seed(salt, &body).to_le_bytes());
    f[56..64].copy_from_slice(&ts.to_le_bytes());
    let header_hash = XxHash3_64::oneshot_with_seed(salt, &f[..64]);
    f[64..72].copy_from_slice(&header_hash.to_le_bytes());
    f[72..72 + body.len()].copy_from_slice(&body);
    let mut both = [0u8; 16];
    both[..8].copy_from_slice(&header_hash.to_le_bytes());
    both[8..].copy_from_slice(&generation.to_le_bytes());
    let chain = XxHash3_64::oneshot_with_seed(salt, &both);
    f[unit - 16..unit - 8].copy_from_slice(&generation.to_le_bytes());
    f[unit - 8..].copy_from_slice(&chain.to_le_bytes());
    f
}

/// REV-W2-3B1 P1 #3, T-T1.3.1: commit a three-unit payload carrying, at its second unit, a
/// well-formed frame for the next lap (hashes seeded with a guessed salt), reclaim it, and write
/// the next lap's first frame; expect a scan to return only that frame, never the embedded one.
/// Non-vacuity: the same image forged with the ring's real salt and chain hash is recovered.
#[test]
fn a_frame_embedded_in_an_earlier_laps_payload_is_never_recovered() {
    let disk = Counting::new(26);
    let unit = 4096usize;
    let geometry = RingGeometry::new(unit, unit as u64 * 4).unwrap();
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    let mut blob = payload(1, unit * 3 - FRAME_HEADER_BYTES - FRAME_TRAILER_BYTES);
    let forged = forged_frame(unit, 0, 1, 99, 0);
    blob[unit - FRAME_HEADER_BYTES..2 * unit - FRAME_HEADER_BYTES].copy_from_slice(&forged);
    assert_eq!(
        ring.append(&disk, &blob, 1, 1).unwrap().frame_len,
        unit as u64 * 3
    );
    ring.append(&disk, &payload(2, 64), 2, 2).unwrap();
    ring.reclaim_through(&disk, 2).unwrap();
    let c = ring.append(&disk, &payload(3, 64), 3, 3).unwrap();
    assert_eq!((c.pos, c.generation), (unit as u64 * 4, 1));
    let scan = RedoRing::scan(&disk, RING, geometry).unwrap();
    assert_eq!(ts_of(&scan.frames), vec![3]);

    let mut salt = [0u8; 8];
    disk.read_at(RING, 48, &mut salt).unwrap();
    let mut c_hash = [0u8; 8];
    disk.read_at(RING, c.file_offset + unit as u64 - 8, &mut c_hash)
        .unwrap();
    let real = forged_frame(
        unit,
        u64::from_le_bytes(salt),
        1,
        99,
        u64::from_le_bytes(c_hash),
    );
    disk.write_at(RING, c.file_offset + unit as u64, &real)
        .unwrap();
    let scan = RedoRing::scan(&disk, RING, geometry).unwrap();
    assert_eq!(ts_of(&scan.frames), vec![3, 99]);
}

/// REV-W2-3B1 P1 #3, REV-W2-3B1-R2 P2 #1, T-T1.3.1: commit ts 1..=3, rot a byte of ts 2, reopen
/// (recovering ts 1), append where ts 2 was either a new ts 4 or ts 2 again with the same
/// payload (a retry resuming at the recovered timestamp), and reopen again; expect ts 1 and the
/// rewrite, never ts 3 resurrected behind it.
#[test]
fn a_frame_after_a_rewritten_one_is_never_resurrected() {
    for retried in [4, 2] {
        let disk = Counting::new(27);
        let geometry = RingGeometry::new(4096, 4096 * 4).unwrap();
        let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
        for ts in 1..=3 {
            ring.append(&disk, &payload(ts, 64), ts, ts).unwrap();
        }
        let rot = geometry.ring_start().unwrap() + 4096 + FRAME_HEADER_BYTES as u64 + 1;
        let mut b = [0u8; 1];
        disk.read_at(RING, rot, &mut b).unwrap();
        disk.write_at(RING, rot, &[b[0] ^ 0x01]).unwrap();
        let (mut reopened, frames) = RedoRing::open(&disk, RING, geometry).unwrap();
        assert_eq!(ts_of(&frames), vec![1]);
        let a = reopened
            .append(&disk, &payload(retried, 64), retried, retried)
            .unwrap();
        assert_eq!(a.pos, 4096);
        let (_, frames) = RedoRing::open(&disk, RING, geometry).unwrap();
        assert_eq!(ts_of(&frames), vec![1, retried], "retried ts {retried}");
    }
}

/// REV-W2-3B1-R2 P2 #1, T-T1.3.1: rot a byte of the wrap sentinel between ts 3 and ts 4, reopen
/// (recovering ts 3 alone), then crash an append of ts 9 after it rewrites the sentinel (two
/// simulated operations: the write and its sync) and before its frame lands, and cut the power;
/// expect a scan to recover ts 3 and the rewritten sentinel (the head at the next lap's start),
/// never ts 4 resurrected behind it.
#[test]
fn a_rewritten_wrap_sentinel_never_resurrects_the_frame_after_the_one_it_replaced() {
    let l = layout();
    let unit = l.geometry.align();
    let mut b = [0u8; 1];
    l.disk.read_at(RING, l.sentinel_at + 10, &mut b).unwrap();
    l.disk
        .write_at(RING, l.sentinel_at + 10, &[b[0] ^ 0x01])
        .unwrap();
    let (mut reopened, frames) = RedoRing::open(&l.disk, RING, l.geometry).unwrap();
    assert_eq!(ts_of(&frames), vec![3]);
    l.disk.inner.crash_after(2);
    assert!(matches!(
        reopened.append(&l.disk, &payload(9, unit as usize * 2 + 1), 9, 9),
        Err(RingError::Disk(_))
    ));
    l.disk.inner.power_cut().unwrap();
    let scan = RedoRing::scan(&l.disk, RING, l.geometry).unwrap();
    assert_eq!((scan.head_pos, ts_of(&scan.frames)), (unit * 6, vec![3]));
}

/// REV-W2-3B1-R2 P2 #2, T-T1.3.1: reclaim one 4 KiB frame from a 64 KiB ring, and a full 16 KiB
/// ring whose live bytes run from 4 KiB into its second lap; expect each reclaim to return
/// exactly the bytes `free_bytes` grows by (4 KiB, then 16 KiB: never the rest of the lap the
/// emptied ring's tail skips, never more than the capacity).
#[test]
fn reclaim_returns_exactly_the_bytes_it_frees() {
    let disk = Counting::new(28);
    let geometry = RingGeometry::new(4096, 65536).unwrap();
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    ring.append(&disk, &payload(1, 64), 1, 1).unwrap();
    assert_eq!(ring.free_bytes().unwrap(), 61440);
    assert_eq!(ring.reclaim_through(&disk, 1).unwrap(), 4096);
    assert_eq!(ring.free_bytes().unwrap(), 65536);

    let disk = Counting::new(29);
    let geometry = RingGeometry::new(4096, 16384).unwrap();
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    for ts in 1..=3 {
        ring.append(&disk, &payload(ts, 64), ts, ts).unwrap();
    }
    assert_eq!(ring.reclaim_through(&disk, 1).unwrap(), 4096);
    ring.append(&disk, &payload(4, 64), 4, 4).unwrap();
    let e = ring.append(&disk, &payload(5, 64), 5, 5).unwrap();
    assert_eq!((e.pos, e.generation), (16384, 1));
    assert_eq!(ring.free_bytes().unwrap(), 0);
    assert_eq!(ring.reclaim_through(&disk, 5).unwrap(), 16384);
    assert_eq!(ring.free_bytes().unwrap(), 16384);
}

/// REV-W2-3B1-R2 P3, T-T1.3.1: cut a ring file holding a frame short of the ring's length;
/// expect `Corrupt` from both `open` and `scan`, which agree on every file.
#[test]
fn a_ring_file_cut_short_is_refused_by_open_and_scan() {
    let disk = Counting::new(30);
    let geometry = RingGeometry::new(4096, 16384).unwrap();
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    ring.append(&disk, &payload(1, 64), 1, 1).unwrap();
    disk.truncate(RING, geometry.ring_start().unwrap() + 4096)
        .unwrap();
    assert!(matches!(
        RedoRing::scan(&disk, RING, geometry),
        Err(RingError::Corrupt)
    ));
    assert!(matches!(
        RedoRing::open(&disk, RING, geometry),
        Err(RingError::Corrupt)
    ));
}

/// REV-W2-3B1-R2 P4/P5, T-T1.3.1: reclaim twice so both superblock slots hold a tail, then
/// rewrite the newest slot with a correct hash over a geometry no ring has (an alignment not a
/// power of two, no capacity, a capacity of no whole number of units, a file length past
/// `u64`), or with its version zeroed as a torn write leaves it; expect each scan to fall back
/// to the older slot's tail and frames, as for any torn slot.
#[test]
fn a_superblock_naming_an_impossible_geometry_or_version_zero_falls_back_to_its_sibling() {
    use twox_hash::XxHash3_64;
    let disk = Counting::new(31);
    let unit = 4096u64;
    let geometry = RingGeometry::new(4096, unit * 6).unwrap();
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    for ts in 1..=3 {
        ring.append(&disk, &payload(ts, 100), ts, ts).unwrap();
    }
    ring.reclaim_through(&disk, 1).unwrap();
    ring.reclaim_through(&disk, 2).unwrap();
    let mut newest = [0u8; 64];
    disk.read_at(RING, 0, &mut newest).unwrap();
    let rehashed = |capacity: u64, align: u64| {
        let mut slot = newest;
        slot[32..40].copy_from_slice(&capacity.to_le_bytes());
        slot[40..48].copy_from_slice(&align.to_le_bytes());
        let hash = XxHash3_64::oneshot(&slot[..56]);
        slot[56..64].copy_from_slice(&hash.to_le_bytes());
        slot
    };
    let mut version_zero = newest;
    version_zero[4..6].copy_from_slice(&0u16.to_le_bytes());
    for slot in [
        rehashed(unit * 6, 3000),
        rehashed(0, unit),
        rehashed(unit * 6 + 1, unit),
        rehashed(u64::MAX / unit * unit, unit),
        version_zero,
    ] {
        disk.write_at(RING, 0, &slot).unwrap();
        let scan = RedoRing::scan(&disk, RING, geometry).unwrap();
        assert_eq!((scan.tail_pos, ts_of(&scan.frames)), (unit, vec![2, 3]));
    }
}

/// REV-W2-3B1 P2 #1, T-T1.3.1: fit a spread of sizes, then hold one size for 200,000 barriers
/// with jittered times; expect every target's wait at most the slowest barrier seen (no
/// explosion from a variance down to rounding noise).
#[test]
fn a_steady_size_never_inflates_the_wait_past_a_measured_flush() {
    let geometry = RingGeometry::new(4096, 1 << 20).unwrap();
    let mut s = AdaptiveCohortSizer::for_ring(geometry).unwrap();
    let mut slowest = 0u64;
    let mut sizes = Sizes(5);
    let mut targets = 0u64;
    for i in 0..200_512u64 {
        let bytes = if i < 512 { 4096 * (1 + i % 8) } else { 12_288 };
        let ns = 20_000 + bytes / 4 + sizes.next(1000);
        slowest = slowest.max(ns);
        s.observe(bytes, ns);
        if let Some(t) = s.target() {
            targets += 1;
            assert!(t.max_wait_ns <= slowest, "barrier {i}: {t:?} > {slowest}");
        }
    }
    assert!(targets > 0);
}

/// REV-W2-3B1 P2 #1, T-T1.3.1: feed noisy barriers whose time falls as their size rises (a
/// negative fitted slope); expect the largest cohort and a wait at most the mean flush time,
/// never the extrapolated intercept above every measured flush.
#[test]
fn a_negative_slope_waits_at_most_a_mean_flush() {
    let geometry = RingGeometry::new(4096, 1 << 20).unwrap();
    let mut s = AdaptiveCohortSizer::for_ring(geometry).unwrap();
    let mut jitter = Sizes(9);
    let mut total = 0u64;
    let mut slowest = 0u64;
    for i in 0..256u64 {
        let bytes = 4096 * (1 + i % 16);
        let ns = 200_000 - bytes + jitter.next(5_000);
        total += ns;
        slowest = slowest.max(ns);
        s.observe(bytes, ns);
    }
    let (_, per_byte) = s.model().unwrap();
    assert!(per_byte < 0.0, "{per_byte}");
    let t = s.target().unwrap();
    assert_eq!(t.target_bytes, geometry.capacity());
    assert!(
        t.max_wait_ns <= total / 256 + 1,
        "{t:?} mean {}",
        total / 256
    );
    assert!(t.max_wait_ns <= slowest);
}

/// REV-W2-3B1 P2 #1, T-T1.3.1: give the fit one rising pair, then hold the time constant while
/// sizes alternate, so the covariance decays through the subnormals while the variance holds;
/// expect, at every barrier where `fixed / per_byte` overflows to `+∞`, the largest cohort
/// (an unbounded `n½`), never the smallest. Non-vacuity: that barrier occurs.
#[test]
fn a_vanishing_slope_takes_the_largest_cohort() {
    let geometry = RingGeometry::new(4096, 8192).unwrap();
    let mut s = AdaptiveCohortSizer::for_ring(geometry).unwrap();
    s.observe(4096, 20_000);
    s.observe(8192, 20_002);
    let mut overflowed = 0u64;
    for i in 0..1200u64 {
        s.observe(if i % 2 == 0 { 4096 } else { 8192 }, 20_001);
        if let Some((fixed, per_byte)) = s.model() {
            if per_byte > 0.0 && fixed > 0.0 && (fixed / per_byte).is_infinite() {
                overflowed += 1;
                assert_eq!(s.target().unwrap().target_bytes, geometry.capacity());
            }
        }
    }
    assert!(
        overflowed > 0,
        "the covariance never reached the overflow band"
    );
}

/// REV-W2-3B1 P3 #2, T-T1.3.1: append a burst of frames so the live span index grows, reclaim
/// most of them so live entries drop below a quarter of capacity, then reclaim the rest; expect
/// `heap_bytes()` to rise on the burst, contract on the partial reclaim while leaving the
/// remaining frames intact on scan, return to the post-open baseline once empty, and accept
/// later appends cleanly.
#[test]
fn reclaiming_a_burst_contracts_retained_heap_bytes_back_to_baseline() {
    let disk = Counting::new(28);
    let unit = 4096u64;
    let geometry = RingGeometry::new(unit as usize, unit * 128).unwrap();
    let (mut ring, _) = RedoRing::open(&disk, RING, geometry).unwrap();
    let baseline = ring.heap_bytes();
    assert_eq!(baseline, unit as usize);

    for ts in 1..=100u64 {
        ring.append(&disk, &payload(ts, 64), ts, ts).unwrap();
    }
    let peak = ring.heap_bytes();
    assert!(
        peak > baseline,
        "burst of 100 frames must grow heap_bytes past baseline ({peak} <= {baseline})"
    );

    ring.reclaim_through(&disk, 90).unwrap();
    let after_partial = ring.heap_bytes();
    assert!(
        after_partial < peak && after_partial > baseline,
        "reclaiming 90/100 frames must contract spans without dropping below baseline: \
         baseline={baseline}, partial={after_partial}, peak={peak}"
    );
    let scan = RedoRing::scan(&disk, RING, geometry).unwrap();
    assert_eq!(ts_of(&scan.frames), (91..=100).collect::<Vec<u64>>());

    ring.reclaim_through(&disk, 100).unwrap();
    assert_eq!(
        ring.heap_bytes(),
        baseline,
        "reclaiming every frame must contract spans back to post-open baseline"
    );

    let after = ring.append(&disk, &payload(101, 64), 101, 101).unwrap();
    assert_eq!(after.generation, 1);
    let scan = RedoRing::scan(&disk, RING, geometry).unwrap();
    assert_eq!(ts_of(&scan.frames), vec![101]);
}

/// A one-shot latch: closed until opened, then open for good.
struct Latch {
    open: Mutex<bool>,
    cv: Condvar,
}

/// How long a test waits on a latch before calling the wait a hang. A hang guard only: every
/// latch here opens within microseconds when the behaviour holds, and never when it breaks.
const HANG_GUARD: Duration = Duration::from_secs(30);

impl Latch {
    fn new() -> Self {
        Self {
            open: Mutex::new(false),
            cv: Condvar::new(),
        }
    }
    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.cv.notify_all();
    }
    fn wait(&self) {
        let mut open = self.open.lock().unwrap();
        while !*open {
            open = self.cv.wait(open).unwrap();
        }
    }
    /// Whether it opened within [`HANG_GUARD`].
    fn opened(&self) -> bool {
        self.opened_within(HANG_GUARD)
    }
    fn opened_within(&self, wait: Duration) -> bool {
        let (open, _) = self
            .cv
            .wait_timeout_while(self.open.lock().unwrap(), wait, |open| !*open)
            .unwrap();
        *open
    }
}

/// How long a test gives a flush it expects to be held back to write anyway. A sensitivity bound
/// only, never the verdict: a correct flush cannot write ahead of a truncation however long the
/// wait, and a broken one writes within microseconds of starting.
const SETTLE: Duration = Duration::from_millis(100);

/// One cut's truncation, caught in the middle of its file I/O: it opens `entered`, then parks
/// until `release` opens.
struct Park {
    entered: Latch,
    release: Latch,
}

/// A disk whose first two truncations of `GATED` to nothing each park on their own [`Park`], then
/// fail with `fail` if set. It counts the writes to `GATED`, opens `ahead` on one landing while a
/// truncation of it is parked or running, and opens `probed` when `GATED`'s length is read then.
struct ParkedCut {
    inner: Simulated,
    parks: [Park; 2],
    fail: Option<CompletionError>,
    truncations: AtomicUsize,
    truncating: AtomicUsize,
    gated_writes: AtomicU64,
    ahead: Latch,
    probed: Latch,
}

const GATED: File = File::Redo { lane: 0, turn: 0 };

const FULL: CompletionError =
    CompletionError::IOError(std::io::ErrorKind::StorageFull, "a full disk");

impl ParkedCut {
    fn new(seed: u64, fail: Option<CompletionError>) -> Self {
        let park = || Park {
            entered: Latch::new(),
            release: Latch::new(),
        };
        Self {
            inner: Simulated::new(seed, 1).unwrap(),
            parks: [park(), park()],
            fail,
            truncations: AtomicUsize::new(0),
            truncating: AtomicUsize::new(0),
            gated_writes: AtomicU64::new(0),
            ahead: Latch::new(),
            probed: Latch::new(),
        }
    }

    fn writing(&self, file: File) {
        if file == GATED {
            self.gated_writes.fetch_add(1, Ordering::AcqRel);
            if self.truncating.load(Ordering::Acquire) > 0 {
                self.ahead.open();
            }
        }
    }
}

impl Disk for ParkedCut {
    fn lanes(&self) -> usize {
        self.inner.lanes()
    }
    fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.inner.read_at(file, offset, buf)
    }
    fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.writing(file);
        self.inner.write_at(file, offset, data)
    }
    fn sync(&self, file: File) -> Result<()> {
        self.inner.sync(file)
    }
    fn len(&self, file: File) -> Result<u64> {
        if file == GATED && self.truncating.load(Ordering::Acquire) > 0 {
            self.probed.open();
        }
        self.inner.len(file)
    }
    fn truncate(&self, file: File, len: u64) -> Result<()> {
        let park = (file == GATED && len == 0)
            .then(|| self.truncations.fetch_add(1, Ordering::AcqRel))
            .and_then(|n| self.parks.get(n));
        let Some(park) = park else {
            return self.inner.truncate(file, len);
        };
        self.truncating.fetch_add(1, Ordering::AcqRel);
        park.entered.open();
        park.release.wait();
        let done = match self.fail {
            Some(e) => Err(LimboError::CompletionError(e)),
            None => self.inner.truncate(file, len),
        };
        self.truncating.fetch_sub(1, Ordering::AcqRel);
        done
    }
    fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.writing(file);
        self.inner.write_sync(file, offset, data)
    }
    fn write_vectored_sync(&self, file: File, offset: u64, slices: &[&[u8]]) -> Result<()> {
        self.writing(file);
        self.inner.write_vectored_sync(file, offset, slices)
    }
}

fn push_put(redo: &Redo, lane: LaneId, ts: u64) {
    let op = Op::Put {
        tree: 0,
        key: ts.to_be_bytes().to_vec(),
        value: vec![u8::try_from(ts % 251).unwrap(); 48],
    };
    let mut payload = Vec::new();
    redo::encode_op_into(&mut payload, &op).unwrap();
    let frame = PreparedFrame::prepare_raw(&payload, 1).unwrap();
    let ready = redo.ready_framed(lane, ts, &frame, &payload).unwrap();
    redo.push_framed(ready).unwrap();
}

/// Every record's timestamp in `redo-0-<turn>`, as recovery reads it.
fn turn_timestamps(disk: &dyn Disk, turn: usize) -> Vec<u64> {
    let file = File::Redo { lane: 0, turn };
    let mut buf = vec![0u8; usize::try_from(disk.len(file).unwrap()).unwrap()];
    let n = disk.read_at(file, 0, &mut buf).unwrap();
    buf.truncate(n);
    let (records, _) = redo::decode_all(&buf).unwrap();
    records.into_iter().map(|r| r.ts).collect()
}

/// AC-T1.3.3, T-T1.3.1. Do: hold a checkpoint's cut inside its truncation of the retired turn 0,
/// and flush a commit on the active turn 1 of the same lane. Expect: the flush completes while the
/// truncation is still parked (the lane's flushes never wait on a cut's file I/O), the cut then
/// finishes, and the files hold exactly what recovery needs: turn 0 empty, turn 1 the commit.
#[test]
fn a_flush_to_the_active_turn_completes_while_a_cut_truncates_the_retired_one() {
    let disk = ParkedCut::new(31, None);
    let redo = Redo::new(vec![[0, 0]], 0, 0, 0).unwrap();
    let lane = redo.lane();
    push_put(&redo, lane, 1);
    redo.sync(&disk, lane, 1).unwrap();
    assert_eq!(turn_timestamps(&disk, 0), vec![1]);
    assert_eq!(redo.switch(1).unwrap(), 0);
    push_put(&redo, lane, 2);

    let flushed = Latch::new();
    let (overlapped, cut, flush) = std::thread::scope(|s| {
        let cut = s.spawn(|| redo.cut(&disk, 0, 1));
        assert!(
            disk.parks[0].entered.opened(),
            "the cut never truncated turn 0"
        );
        let flush = s.spawn(|| {
            let r = redo.sync(&disk, lane, 2);
            flushed.open();
            r
        });
        let overlapped = flushed.opened();
        disk.parks[0].release.open();
        (overlapped, cut.join().unwrap(), flush.join().unwrap())
    });
    cut.unwrap();
    flush.unwrap();
    assert!(
        overlapped,
        "a flush to turn 1 waited for the cut's truncation of turn 0"
    );
    assert_eq!(redo.durable(), 2);
    assert_eq!(turn_timestamps(&disk, 0), Vec::<u64>::new());
    assert_eq!(turn_timestamps(&disk, 1), vec![2]);
    assert_eq!(
        redo::read(&disk)
            .unwrap()
            .iter()
            .filter(|f| !f.is_empty())
            .map(|f| f.turn)
            .collect::<Vec<_>>(),
        vec![1]
    );
}

/// T-T1.3.1. Do: park a checkpoint's cut of turn 0 inside its truncation, flush commit 3 on turn 1
/// meanwhile, then stop the process before the truncation runs and cut the power, over many power
/// cut draws. Expect: recovery from the checkpoint at 1 replays exactly the acknowledged commits
/// after it, 2 and 3: the uncut turn 0 brings back only what the checkpoint holds.
#[test]
fn a_power_cut_between_a_cuts_bookkeeping_and_its_truncation_loses_nothing() {
    for seed in 0..16u64 {
        let disk = ParkedCut::new(seed, None);
        let redo = Redo::new(vec![[0, 0]], 0, 0, 0).unwrap();
        let lane = redo.lane();
        push_put(&redo, lane, 1);
        redo.sync(&disk, lane, 1).unwrap();
        assert_eq!(redo.switch(1).unwrap(), 0);
        push_put(&redo, lane, 2);
        redo.sync(&disk, lane, 2).unwrap();
        push_put(&redo, lane, 3);

        let flushed = Latch::new();
        let (overlapped, cut, flush) = std::thread::scope(|s| {
            let cut = s.spawn(|| redo.cut(&disk, 0, 1));
            assert!(
                disk.parks[0].entered.opened(),
                "seed {seed}: the cut never truncated turn 0"
            );
            let flush = s.spawn(|| {
                let r = redo.sync(&disk, lane, 3);
                flushed.open();
                r
            });
            let overlapped = flushed.opened();
            disk.inner.crash_after(0);
            disk.parks[0].release.open();
            (overlapped, cut.join().unwrap(), flush.join().unwrap())
        });
        assert!(
            overlapped,
            "seed {seed}: the flush of 3 waited for the cut's truncation"
        );
        flush.unwrap();
        assert!(
            cut.is_err(),
            "seed {seed}: the stopped process's truncation ran"
        );
        disk.inner.power_cut().unwrap();

        let replay = redo::merge(redo::read(&disk).unwrap(), 1, 1).unwrap();
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![2, 3],
            "seed {seed}"
        );
        assert_eq!(replay.newest, 3, "seed {seed}");
    }
}

/// Every record's timestamp recovery replays after the checkpoint at `checkpoint`.
fn replayed(disk: &dyn Disk, checkpoint: u64) -> (Vec<u64>, u64) {
    let replay = redo::merge(redo::read(disk).unwrap(), 1, checkpoint).unwrap();
    (replay.records.iter().map(|r| r.ts).collect(), replay.newest)
}

/// AC-T1.3.3, T-T1.3.1. Do: with commit 1 on turn 0's file, park a checkpoint's cut of turn 0
/// inside its truncation, make turn 0 active and flush commit 2 to it, then let the truncation
/// succeed, or fail with a full disk. Expect: the flush writes nothing to turn 0 while its
/// truncation is pending; on success commit 2 lands after it and recovery replays it; on failure
/// the cut and the flush both return the truncation's error and turn 0 takes no write.
#[test]
fn a_flush_to_the_turn_being_cut_waits_for_its_truncation() {
    for (seed, fail) in [(41, None), (42, Some(FULL))] {
        let disk = ParkedCut::new(seed, fail);
        let old = Redo::new(vec![[0, 0]], 0, 0, 0).unwrap();
        push_put(&old, old.lane(), 1);
        old.sync(&disk, old.lane(), 1).unwrap();
        let before = disk.gated_writes.load(Ordering::Acquire);

        let redo = Redo::new(vec![[0, 0]], 1, 1, 1).unwrap();
        let lane = redo.lane();
        let (cut, flush) = std::thread::scope(|s| {
            let cut = s.spawn(|| redo.cut(&disk, 0, 1));
            assert!(
                disk.parks[0].entered.opened(),
                "the cut never truncated turn 0"
            );
            assert_eq!(redo.switch(1).unwrap(), 1);
            push_put(&redo, lane, 2);
            let flush = s.spawn(|| redo.sync(&disk, lane, 2));
            disk.ahead.opened_within(SETTLE);
            disk.parks[0].release.open();
            (cut.join().unwrap(), flush.join().unwrap())
        });
        assert!(
            !disk.ahead.opened_within(Duration::ZERO),
            "fail {fail:?}: the flush wrote turn 0 ahead of its truncation"
        );
        match fail {
            None => {
                cut.unwrap();
                flush.unwrap();
                assert_eq!(replayed(&disk, 1), (vec![2], 2));
            }
            Some(full) => {
                assert!(matches!(cut, Err(LimboError::CompletionError(e)) if e == full));
                assert!(matches!(flush, Err(LimboError::CompletionError(e)) if e == full));
                assert_eq!(disk.gated_writes.load(Ordering::Acquire), before);
            }
        }
    }
}

/// T-T1.3.1. Do: park a checkpoint's cut of turn 0 inside its truncation; once a second cut of
/// turn 0 (the turn `switch` hands back while the first is unfinished) has seen turn 0's bytes, let
/// the first finish; with the second's truncation parked, make turn 0 active and flush commit 3 to
/// it. Expect: commit 3 is not written until the second truncation is done, and recovery from the
/// checkpoint at 2 replays it.
#[test]
fn a_second_cut_of_the_same_turn_never_truncates_an_acknowledged_commit() {
    let disk = ParkedCut::new(43, None);
    let redo = Redo::new(vec![[0, 0]], 0, 0, 0).unwrap();
    let lane = redo.lane();
    push_put(&redo, lane, 1);
    redo.sync(&disk, lane, 1).unwrap();
    assert_eq!(redo.switch(1).unwrap(), 0);
    push_put(&redo, lane, 2);
    redo.sync(&disk, lane, 2).unwrap();

    let (first, second, flush) = std::thread::scope(|s| {
        let first = s.spawn(|| redo.cut(&disk, 0, 1));
        assert!(
            disk.parks[0].entered.opened(),
            "the first cut never truncated turn 0"
        );
        assert_eq!(redo.switch(2).unwrap(), 0);
        let second = s.spawn(|| redo.cut(&disk, 0, 2));
        assert!(
            disk.probed.opened(),
            "the second cut never read turn 0's length"
        );
        disk.parks[0].release.open();
        let first = first.join().unwrap();
        assert!(
            disk.parks[1].entered.opened(),
            "the second cut never truncated turn 0"
        );
        assert_eq!(redo.switch(2).unwrap(), 1);
        push_put(&redo, lane, 3);
        let flush = s.spawn(|| redo.sync(&disk, lane, 3));
        disk.ahead.opened_within(SETTLE);
        disk.parks[1].release.open();
        (first, second.join().unwrap(), flush.join().unwrap())
    });
    first.unwrap();
    second.unwrap();
    flush.unwrap();
    assert!(
        !disk.ahead.opened_within(Duration::ZERO),
        "commit 3 was written ahead of the second cut's truncation"
    );
    assert_eq!(replayed(&disk, 2), (vec![3], 3));
}

/// AC-T1.3.3. Do: preallocate a turn file on real files, cut it to nothing, preallocate it again.
/// Expect: both preallocations extend the file to at least a page: the cut forgets the length the
/// file had been extended to.
#[test]
fn a_turn_file_cut_to_nothing_is_preallocated_again() {
    let (_dir, files) = one_lane_files();
    let file = File::Redo { lane: 0, turn: 0 };
    let page = u64::try_from(PAGE_SIZE).unwrap();
    files.preallocate(file, 100).unwrap();
    assert!(files.len(file).unwrap() >= page);
    files.truncate(file, 0).unwrap();
    assert_eq!(files.len(file).unwrap(), 0);
    files.preallocate(file, 100).unwrap();
    assert!(files.len(file).unwrap() >= page);
}

/// A fresh directory's files with one lane.
fn one_lane_files() -> (tempfile::TempDir, Files) {
    let dir = tempfile::tempdir().unwrap();
    let files = Files::open(dir.path(), 1).unwrap();
    (dir, files)
}

fn barriers(counts: BarrierCounts) -> u64 {
    counts.full_metadata + counts.whole_file_data + counts.in_place_data_sync
}

/// AC-T1.3.3. Do: flush turn 0 of a lane on real files, then turn 1. Expect: each turn file's
/// barriers run on its own channel: turn 0's flushes leave turn 1's channel with no barrier, and
/// turn 1's add none to turn 0's.
#[test]
fn each_turn_file_owns_its_barrier_channel() {
    let (_dir, files) = one_lane_files();
    let turn0 = File::Redo { lane: 0, turn: 0 };
    let turn1 = File::Redo { lane: 0, turn: 1 };
    for i in 0..4u64 {
        files.write_sync(turn0, i * 64, &[0xA5; 64]).unwrap();
    }
    let after_turn0 = barriers(files.barrier_counts(turn0).unwrap());
    assert!(after_turn0 >= 4, "{after_turn0} barriers for 4 flushes");
    assert_eq!(barriers(files.barrier_counts(turn1).unwrap()), 0);

    for i in 0..3u64 {
        files.write_sync(turn1, i * 64, &[0x5A; 64]).unwrap();
    }
    assert!(barriers(files.barrier_counts(turn1).unwrap()) >= 3);
    assert_eq!(barriers(files.barrier_counts(turn0).unwrap()), after_turn0);
}

/// AC-T1.3.3, T-T1.3.1. Do: flush both turn files of one lane from two threads at once, each
/// write a distinct pattern at its own offsets. Expect: every flush succeeds and each file reads
/// back exactly its own writes.
#[test]
fn concurrent_flushes_to_both_turns_keep_each_files_bytes() {
    let (_dir, files) = one_lane_files();
    let rounds = 64u64;
    let len = 512usize;
    std::thread::scope(|s| {
        for turn in 0..2usize {
            let files = &files;
            s.spawn(move || {
                let file = File::Redo { lane: 0, turn };
                for i in 0..rounds {
                    let fill =
                        u8::try_from(turn * 100 + usize::try_from(i % 100).unwrap()).unwrap();
                    files
                        .write_sync(file, i * len as u64, &vec![fill; len])
                        .unwrap();
                }
            });
        }
    });
    for turn in 0..2usize {
        let file = File::Redo { lane: 0, turn };
        assert_eq!(files.len(file).unwrap(), rounds * len as u64);
        let mut buf = vec![0u8; usize::try_from(rounds).unwrap() * len];
        assert_eq!(files.read_at(file, 0, &mut buf).unwrap(), buf.len());
        for (i, chunk) in buf.chunks(len).enumerate() {
            let fill = u8::try_from(turn * 100 + i % 100).unwrap();
            assert!(chunk.iter().all(|&b| b == fill), "turn {turn} write {i}");
        }
    }
}
