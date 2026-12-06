//! The redo ring (`storage::versioned::redo_ring`; CP-T1.3, T-T1.3.1, AC-NS.2.1): a redo file
//! written in place across wraps, never cut, recovering exactly the frames a checkpoint has not
//! covered after a power cut, and a flush cohort sized from measured barrier costs.

use amphora_engine::storage::versioned::disk::{Disk, File, Files, Simulated};
use amphora_engine::storage::versioned::redo_ring::{
    AdaptiveCohortSizer, RecoveredFrame, RedoRing, RingError, RingGeometry, FRAME_HEADER_BYTES,
    FRAME_TRAILER_BYTES,
};
use amphora_engine::Result;
use std::sync::atomic::{AtomicU64, Ordering};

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
