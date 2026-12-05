//! T1 of the `res-nvme-flush-floor` research (2026-12-05): measures this host's storage barrier
//! floor directly, so no flush design rests on a guessed `T_flush`.
//!
//! `cargo run --release -p amphora-engine --example nvme_flush_probe -- <dir> [json-out] [modes]`
//!
//! `modes` (default all) is a comma-separated list of mode ids (`M0,M3,M5f8,..`): a run of one
//! mode alone under `/usr/bin/time -l` counts its CPU and context switches per flush.
//!
//! Every mode times one durable unit, a write and the barrier that makes it durable, on files in a
//! fresh directory under `<dir>`, which should sit on the volume a database would use. After one
//! warm-up pass per mode, modes run in alternating rounds, each round in a rotated order, and every
//! round reads back each block it wrote and checks its CRC32C. M7 is a reference only: its barrier
//! does not survive a power cut.

use amphora_engine::storage::versioned::io_ring::{
    self, IoCompletion, IoRingBackend, IoRingConfig, NativeProbeFailure, ProbeOverride,
    RegisteredSlice, SyncMode, WriteStreamHint,
};
use amphora_engine::storage::versioned::memory::os_page_size;
use amphora_engine::storage::versioned::page::PAGE_SIZE;
use std::fs::{File, OpenOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Instant;

type Res<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// The brief's sampling plan for T1: `R = 5` rounds of `N = 200` units (1,000 measured barriers a
/// mode) after 50 warm-up units.
const ROUNDS: usize = 5;
const UNITS: usize = 200;
const WARMUP: usize = 50;
/// M0's record: the small unaligned commit today's redo log appends (REPORT, summary item 5).
const RECORD: usize = 128;
/// T1's M5 writer counts and M6 payload sweep.
const LANES: [usize; 4] = [1, 2, 4, 8];
const PAYLOADS: [usize; 4] = [4 << 10, 16 << 10, 64 << 10, 256 << 10];

#[cfg(target_os = "macos")]
const FULL_BARRIER: &str = "F_FULLFSYNC";
#[cfg(target_os = "linux")]
const FULL_BARRIER: &str = "fdatasync";
#[cfg(windows)]
const FULL_BARRIER: &str = "FlushFileBuffers";
#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
const FULL_BARRIER: &str = "sync_data";

/// The power-loss barrier each OS documents: `F_FULLFSYNC` (fcntl(2), macOS), `fdatasync(2)`
/// (Linux), `FlushFileBuffers` (std's `sync_data`, Windows).
fn full_barrier(f: &File) -> std::io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        rustix::fs::fcntl_fullfsync(f).map_err(Into::into)
    }
    #[cfg(target_os = "linux")]
    {
        rustix::fs::fdatasync(f).map_err(Into::into)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        f.sync_data()
    }
}

#[derive(Clone, Copy)]
enum Barrier {
    Full,
    /// `fsync(2)`: on macOS it orders nothing past the drive's cache (M7 reference only).
    #[cfg(unix)]
    Fsync,
}

impl Barrier {
    fn run(self, f: &File) -> std::io::Result<()> {
        match self {
            Barrier::Full => full_barrier(f),
            #[cfg(unix)]
            Barrier::Fsync => rustix::fs::fsync(f).map_err(Into::into),
        }
    }
}

fn write_all_at(f: &File, buf: &[u8], off: u64) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::write_all_at(f, buf, off)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut done = 0usize;
        while let Some(rest) = buf.get(done..).filter(|r| !r.is_empty()) {
            let at = off
                .checked_add(u64::try_from(done).map_err(std::io::Error::other)?)
                .ok_or_else(|| std::io::Error::other("offset overflow"))?;
            match f.seek_write(rest, at)? {
                0 => return Err(std::io::ErrorKind::WriteZero.into()),
                n => done = done.saturating_add(n),
            }
        }
        Ok(())
    }
}

fn read_exact_at(f: &File, buf: &mut [u8], off: u64) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::read_exact_at(f, buf, off)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut done = 0usize;
        while done < buf.len() {
            let at = off
                .checked_add(u64::try_from(done).map_err(std::io::Error::other)?)
                .ok_or_else(|| std::io::Error::other("offset overflow"))?;
            let rest = buf.get_mut(done..).unwrap_or_default();
            match f.seek_read(rest, at)? {
                0 => return Err(std::io::ErrorKind::UnexpectedEof.into()),
                n => done = done.saturating_add(n),
            }
        }
        Ok(())
    }
}

/// Allocated-but-unwritten extents: `F_PREALLOCATE` + `ftruncate` (rustix's `fallocate` on
/// macOS), `fallocate(0)` on Linux, `SetEndOfFile` on Windows (valid data length stays behind).
fn prealloc_uninit(f: &File, len: u64) -> std::io::Result<()> {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        rustix::fs::fallocate(f, rustix::fs::FallocateFlags::empty(), 0, len).map_err(Into::into)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        f.set_len(len)
    }
}

#[cfg(target_os = "macos")]
const PREALLOC: &str = "F_PREALLOCATE+ftruncate";
#[cfg(target_os = "linux")]
const PREALLOC: &str = "fallocate(0)";
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
const PREALLOC: &str = "SetEndOfFile";

/// Writes zeros over `[0, len)` in `chunk`-byte writes and makes them durable, so later overwrites
/// change no extent state and no file length.
fn materialize(f: &File, len: u64, chunk: usize) -> Res<()> {
    let zeros = vec![0u8; chunk];
    let step = u64::try_from(chunk)?;
    let mut at = 0u64;
    while at < len {
        write_all_at(f, &zeros, at)?;
        at = at.checked_add(step).ok_or("offset overflow")?;
    }
    full_barrier(f)?;
    Ok(())
}

/// SplitMix64 (Steele, Lea & Flood, OOPSLA 2014): a deterministic payload stream per seed.
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Fills `buf` from `seed` and returns its CRC32C.
fn fill(buf: &mut [u8], seed: u64) -> u32 {
    let mut state = seed;
    for chunk in buf.chunks_mut(8) {
        let word = splitmix64(&mut state).to_le_bytes();
        for (dst, src) in chunk.iter_mut().zip(word.iter()) {
            *dst = *src;
        }
    }
    crc32c::crc32c(buf)
}

fn seed(mode: usize, round: usize, lane: usize, slot: usize) -> u64 {
    let mut state = u64::try_from(mode).unwrap_or(u64::MAX);
    for part in [round, lane, slot] {
        state = splitmix64(&mut state) ^ u64::try_from(part).unwrap_or(u64::MAX);
    }
    state
}

/// A `len`-byte window of a heap buffer starting at an `align`-byte boundary (O_DIRECT and
/// FILE_FLAG_NO_BUFFERING need aligned memory), found with `align_offset` rather than `unsafe`.
struct Aligned {
    raw: Vec<u8>,
    off: usize,
    len: usize,
}

impl Aligned {
    fn new(len: usize, align: usize) -> Res<Self> {
        let raw = vec![0u8; len.checked_add(align).ok_or("buffer size overflow")?];
        let off = raw.as_ptr().align_offset(align);
        if off > align {
            return Err("no aligned window in the buffer".into());
        }
        Ok(Self { raw, off, len })
    }

    fn bytes(&self) -> &[u8] {
        self.raw
            .get(self.off..self.off + self.len)
            .unwrap_or_default()
    }

    fn bytes_mut(&mut self) -> &mut [u8] {
        self.raw
            .get_mut(self.off..self.off + self.len)
            .unwrap_or_default()
    }
}

/// One block written this round: read back after the round and its CRC32C compared.
struct Written {
    path_idx: usize,
    off: u64,
    len: usize,
    crc: u32,
}

fn verify(paths: &[PathBuf], written: &[Written]) -> Res<u64> {
    let files = paths
        .iter()
        .map(File::open)
        .collect::<Result<Vec<_>, _>>()?;
    let mut buf = Vec::new();
    for w in written {
        let f = files.get(w.path_idx).ok_or("missing verify file")?;
        buf.resize(w.len, 0);
        read_exact_at(f, &mut buf, w.off)?;
        let got = crc32c::crc32c(&buf);
        if got != w.crc {
            return Err(format!(
                "CRC32C mismatch at {}+{}: wrote {:08x}, read {got:08x}",
                w.off, w.len, w.crc
            )
            .into());
        }
    }
    Ok(u64::try_from(written.len())?)
}

/// The production ring backend (`io_ring::open_backend`) driven as `RingSlot::write_at` drives it:
/// copy into the registered slab, submit, wait for the one completion.
struct Ring {
    backend: Box<dyn IoRingBackend>,
    bank: u16,
    token: u32,
}

impl Ring {
    fn open(file: File, bank_len: usize, config: IoRingConfig, probe: ProbeOverride) -> Res<Self> {
        let mut backend = io_ring::open_backend_with_probe(vec![file], config, None, probe)?;
        let bank_len = bank_len.max(config.alignment_bytes);
        let bank = backend.register_slab_bank(bank_len)?;
        Ok(Self {
            backend,
            bank,
            token: 0,
        })
    }

    fn submit(&mut self, off: u64, len: usize, sync: bool) -> Res<()> {
        self.token = self.token.wrapping_add(1).max(1);
        let slice = RegisteredSlice {
            file_idx: 0,
            buf_idx: self.bank,
            buf_offset: 0,
            len: u32::try_from(len)?,
        };
        self.backend.submit_write_and_sync(
            self.token,
            off,
            slice,
            WriteStreamHint::VirtualLogAppend,
            sync,
        )?;
        let mut out = [IoCompletion::ok(0, 0); 1];
        let n = self.backend.flush_and_wait(1, &mut out)?;
        let done = out.first().filter(|_| n == 1).ok_or("no ring completion")?;
        if let Some(err) = done.err {
            return Err(err.into());
        }
        if done.token != self.token || usize::try_from(done.bytes)? != len {
            return Err("ring completion does not match its submission".into());
        }
        Ok(())
    }

    fn write(&mut self, data: &[u8], off: u64, trips: Trips) -> Res<()> {
        self.backend
            .slab_registry()
            .write_bytes(self.bank, 0, data)?;
        match trips {
            Trips::Linked => self.submit(off, data.len(), true),
            Trips::WriteThenSync => {
                self.submit(off, data.len(), false)?;
                self.submit(0, 0, true)
            }
        }
    }

    fn file(&self) -> Res<&File> {
        Ok(self
            .backend
            .registered_file(0)
            .ok_or("ring lost its file")?)
    }

    fn describe(&self) -> String {
        let caps = self.backend.capabilities();
        match caps.fallback_reason {
            Some(why) => format!("portable backend ({why})"),
            None if caps.native_ring => "native ring".into(),
            None => "portable backend".into(),
        }
    }
}

#[derive(Clone, Copy)]
enum Trips {
    /// `Disk::write_sync`: one linked write+barrier op.
    Linked,
    /// `Disk::write_at` then `Disk::sync`: a write op, then a 0-byte write+barrier op.
    WriteThenSync,
}

enum Unit {
    /// `pwrite` on the calling thread, then a barrier.
    Direct(Barrier),
    Ring(Ring, Trips),
    /// Linux: one `pwritev2(.., RWF_DSYNC)` on an `O_DIRECT` fd.
    #[cfg(target_os = "linux")]
    DirectDsync,
    /// Windows: one write on a `FILE_FLAG_NO_BUFFERING | FILE_FLAG_WRITE_THROUGH` handle.
    #[cfg(windows)]
    WriteThrough,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Prep {
    /// Zeros written and made durable once, before any round.
    Materialized,
    /// Each round: cut to 0, preallocate unwritten extents, barrier; `second_pass` then writes
    /// every slot once more untimed so the timed pass overwrites written blocks.
    Fresh { second_pass: bool },
}

/// `UNITS` slots of `payload` bytes in one file: each timed unit writes one slot and makes it
/// durable.
struct Slots {
    file: Option<File>,
    path: PathBuf,
    payload: usize,
    prep: Prep,
    unit: Unit,
    buf: Aligned,
}

impl Slots {
    fn len(&self) -> Res<u64> {
        Ok(u64::try_from(self.payload)?
            .checked_mul(u64::try_from(UNITS)?)
            .ok_or("file size overflow")?)
    }

    fn handle(&self) -> Res<&File> {
        match (&self.unit, &self.file) {
            (Unit::Ring(ring, _), _) => ring.file(),
            (_, Some(f)) => Ok(f),
            (_, None) => Err("slot file missing".into()),
        }
    }

    fn unit(&mut self, off: u64) -> Res<()> {
        match &mut self.unit {
            Unit::Direct(barrier) => {
                let f = self.file.as_ref().ok_or("slot file missing")?;
                write_all_at(f, self.buf.bytes(), off)?;
                barrier.run(f)?;
            }
            Unit::Ring(ring, trips) => ring.write(self.buf.bytes(), off, *trips)?,
            #[cfg(target_os = "linux")]
            Unit::DirectDsync => {
                let f = self.file.as_ref().ok_or("slot file missing")?;
                let mut done = 0usize;
                while let Some(rest) = self.buf.bytes().get(done..).filter(|r| !r.is_empty()) {
                    let at = off
                        .checked_add(u64::try_from(done)?)
                        .ok_or("offset overflow")?;
                    let n = rustix::io::pwritev2(
                        f,
                        &[std::io::IoSlice::new(rest)],
                        at,
                        rustix::io::ReadWriteFlags::DSYNC,
                    )?;
                    if n == 0 {
                        return Err("pwritev2 wrote nothing".into());
                    }
                    done = done.saturating_add(n);
                }
            }
            #[cfg(windows)]
            Unit::WriteThrough => {
                let f = self.file.as_ref().ok_or("slot file missing")?;
                write_all_at(f, self.buf.bytes(), off)?;
            }
        }
        Ok(())
    }

    fn round(&mut self, mode: usize, round: usize, n: usize, lat: &mut Vec<u64>) -> Res<u64> {
        let stride = u64::try_from(self.payload)?;
        if let Prep::Fresh { second_pass } = self.prep {
            let len = self.len()?;
            let f = self.handle()?;
            f.set_len(0)?;
            full_barrier(f)?;
            prealloc_uninit(f, len)?;
            full_barrier(f)?;
            if second_pass {
                let mut first = vec![0u8; self.payload];
                for slot in 0..n {
                    fill(&mut first, seed(mode, round, 1, slot));
                    write_all_at(
                        f,
                        &first,
                        stride.checked_mul(u64::try_from(slot)?).ok_or("offset")?,
                    )?;
                }
                full_barrier(f)?;
            }
        }
        let mut written = Vec::with_capacity(n);
        for slot in 0..n {
            let crc = fill(self.buf.bytes_mut(), seed(mode, round, 0, slot));
            let off = stride
                .checked_mul(u64::try_from(slot)?)
                .ok_or("offset overflow")?;
            let start = Instant::now();
            self.unit(off)?;
            lat.push(u64::try_from(start.elapsed().as_nanos())?);
            written.push(Written {
                path_idx: 0,
                off,
                len: self.payload,
                crc,
            });
        }
        verify(std::slice::from_ref(&self.path), &written)
    }
}

/// Today's redo flush, end to end: `Files::preallocate`'s sparse power-of-two `set_len` growth,
/// an unaligned `RECORD`-byte append through the production ring's linked write+barrier, and a
/// cut to 0 plus barrier at each round's start, as `Redo::cut` does at each checkpoint.
struct Append {
    ring: Ring,
    path: PathBuf,
    end: u64,
    allocated: u64,
    record: Vec<u8>,
    cuts: Vec<u64>,
}

impl Append {
    fn round(&mut self, mode: usize, round: usize, n: usize, lat: &mut Vec<u64>) -> Res<u64> {
        let start = Instant::now();
        {
            let f = self.ring.file()?;
            f.set_len(0)?;
            full_barrier(f)?;
        }
        self.cuts.push(u64::try_from(start.elapsed().as_nanos())?);
        self.end = 0;
        self.allocated = 0;
        let record_len = u64::try_from(RECORD)?;
        let page = u64::try_from(PAGE_SIZE)?;
        let mut written = Vec::with_capacity(n);
        for slot in 0..n {
            let crc = fill(&mut self.record, seed(mode, round, 0, slot));
            let end = self.end.checked_add(record_len).ok_or("offset overflow")?;
            let start = Instant::now();
            if end > self.allocated {
                let grown = end.checked_next_power_of_two().unwrap_or(end).max(page);
                self.ring.file()?.set_len(grown)?;
                self.allocated = grown;
            }
            self.ring.write(&self.record, self.end, Trips::Linked)?;
            lat.push(u64::try_from(start.elapsed().as_nanos())?);
            written.push(Written {
                path_idx: 0,
                off: self.end,
                len: RECORD,
                crc,
            });
            self.end = end;
        }
        verify(std::slice::from_ref(&self.path), &written)
    }
}

/// `lanes` writers each writing one aligned block per unit: to its own file with its own
/// barrier (`shared == false`), or to disjoint offsets of one file followed by one barrier.
struct Lanes {
    files: Vec<File>,
    paths: Vec<PathBuf>,
    lanes: usize,
    shared: bool,
    block: usize,
    bufs: Vec<Aligned>,
}

impl Lanes {
    fn round(&mut self, mode: usize, round: usize, n: usize, lat: &mut Vec<u64>) -> Res<u64> {
        let lanes = self.lanes;
        let shared = self.shared;
        let block = u64::try_from(self.block)?;
        let gate = std::sync::Barrier::new(lanes.checked_add(1).ok_or("lanes overflow")?);
        let files = &self.files;
        let mut crcs = vec![Vec::with_capacity(n); lanes];
        let outcome: Vec<Res<()>> = std::thread::scope(|s| {
            let mut handles = Vec::with_capacity(lanes);
            for ((lane, buf), crcs) in self.bufs.iter_mut().enumerate().zip(crcs.iter_mut()) {
                let gate = &gate;
                let file = if shared {
                    files.first()
                } else {
                    files.get(lane)
                };
                handles.push(s.spawn(move || -> Res<()> {
                    let file = file.ok_or("lane file missing");
                    let mut failed: Res<()> = Ok(());
                    for slot in 0..n {
                        gate.wait();
                        if failed.is_ok() {
                            failed = (|| -> Res<()> {
                                let f = file.map_err(
                                    |e| -> Box<dyn std::error::Error + Send + Sync> { e.into() },
                                )?;
                                crcs.push(fill(buf.bytes_mut(), seed(mode, round, lane, slot)));
                                let index = if shared { slot * lanes + lane } else { slot };
                                let off = block
                                    .checked_mul(u64::try_from(index)?)
                                    .ok_or("offset overflow")?;
                                write_all_at(f, buf.bytes(), off)?;
                                if !shared {
                                    full_barrier(f)?;
                                }
                                Ok(())
                            })();
                        }
                        gate.wait();
                    }
                    failed
                }));
            }
            let mut main: Res<()> = Ok(());
            for _ in 0..n {
                gate.wait();
                let start = Instant::now();
                gate.wait();
                if shared && main.is_ok() {
                    main = match files.first() {
                        Some(f) => full_barrier(f).map_err(Into::into),
                        None => Err("shared file missing".into()),
                    };
                }
                match u64::try_from(start.elapsed().as_nanos()) {
                    Ok(ns) => lat.push(ns),
                    Err(e) => main = Err(e.into()),
                }
            }
            let mut all = vec![main];
            for h in handles {
                all.push(
                    h.join()
                        .unwrap_or_else(|_| Err("lane thread panicked".into())),
                );
            }
            all
        });
        for r in outcome {
            r?;
        }
        let mut written = Vec::with_capacity(n.saturating_mul(lanes));
        for (lane, crcs) in crcs.iter().enumerate() {
            for (slot, crc) in crcs.iter().enumerate() {
                let index = if shared { slot * lanes + lane } else { slot };
                written.push(Written {
                    path_idx: if shared { 0 } else { lane },
                    off: block.checked_mul(u64::try_from(index)?).ok_or("offset")?,
                    len: self.block,
                    crc: *crc,
                });
            }
        }
        verify(&self.paths, &written)
    }
}

enum Body {
    Slots(Slots),
    Append(Append),
    Lanes(Lanes),
}

struct Mode {
    id: String,
    label: String,
    durable: bool,
    /// Barriers and bytes one timed unit makes durable.
    barriers: usize,
    bytes: usize,
    body: Result<Body, String>,
    lat: Vec<u64>,
    round_p50: Vec<u64>,
    verified: u64,
}

impl Mode {
    fn round(&mut self, mode: usize, round: usize, n: usize, keep: bool) -> Res<()> {
        let mut lat = Vec::with_capacity(n);
        let verified = match &mut self.body {
            Ok(Body::Slots(s)) => s.round(mode, round, n, &mut lat)?,
            Ok(Body::Append(a)) => a.round(mode, round, n, &mut lat)?,
            Ok(Body::Lanes(l)) => l.round(mode, round, n, &mut lat)?,
            Err(_) => return Ok(()),
        };
        self.verified = self.verified.saturating_add(verified);
        if keep {
            let mut sorted = lat.clone();
            sorted.sort_unstable();
            self.round_p50.push(percentile(&sorted, 50.0));
            self.lat.extend(lat);
        }
        Ok(())
    }
}

fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted
        .get(rank.saturating_sub(1).min(sorted.len() - 1))
        .copied()
        .unwrap_or(0)
}

struct Geometry {
    page: usize,
    fs_block: u64,
    dio: Option<(u32, u32)>,
    block: usize,
    fs: String,
}

fn geometry(dir: &Path) -> Res<Geometry> {
    let page = os_page_size().ok_or("the OS page size is unknown")?;
    let probe_path = dir.join("geometry.probe");
    let probe = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&probe_path)?;
    #[cfg(unix)]
    let fs_block = std::os::unix::fs::MetadataExt::blksize(&probe.metadata()?);
    #[cfg(not(unix))]
    let fs_block = u64::try_from(page)?;
    #[cfg(target_os = "linux")]
    let dio = {
        let flags = rustix::fs::StatxFlags::DIOALIGN;
        match rustix::fs::statx(
            rustix::fs::CWD,
            &probe_path,
            rustix::fs::AtFlags::empty(),
            flags,
        ) {
            Ok(st) if rustix::fs::StatxFlags::from_bits_retain(st.stx_mask).contains(flags) => {
                Some((st.stx_dio_mem_align, st.stx_dio_offset_align))
            }
            _ => None,
        }
    };
    #[cfg(not(target_os = "linux"))]
    let dio: Option<(u32, u32)> = None;
    #[cfg(target_os = "macos")]
    let fs = {
        let st = rustix::fs::fstatfs(&probe)?;
        st.f_fstypename
            .iter()
            .take_while(|c| **c != 0)
            .map(|c| char::from(*c as u8))
            .collect::<String>()
    };
    #[cfg(target_os = "linux")]
    let fs = {
        let st = rustix::fs::fstatfs(&probe)?;
        // statfs(2)'s f_type magic numbers, as linux/magic.h names them.
        match u64::try_from(st.f_type) {
            Ok(0xEF53) => "ext4".to_string(),
            Ok(0x5846_5342) => "xfs".to_string(),
            Ok(0x9123_683E) => "btrfs".to_string(),
            Ok(0x0102_1994) => "tmpfs".to_string(),
            Ok(0x794C_7630) => "overlayfs".to_string(),
            Ok(0x2FC1_2FC1) => "zfs".to_string(),
            Ok(other) => format!("statfs magic {other:#x}"),
            Err(_) => "statfs magic out of range".to_string(),
        }
    };
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let fs = "not queried (no safe volume query)".to_string();
    drop(probe);
    std::fs::remove_file(&probe_path)?;
    let mut block = page.max(usize::try_from(fs_block)?);
    if let Some((mem, off)) = dio {
        block = block.max(usize::try_from(mem)?).max(usize::try_from(off)?);
    }
    if !block.is_power_of_two() {
        return Err(format!("block {block} is not a power of two").into());
    }
    Ok(Geometry {
        page,
        fs_block,
        dio,
        block,
        fs,
    })
}

fn open_rw(path: &Path) -> std::io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
}

fn ring_config(sync_mode: SyncMode) -> Res<IoRingConfig> {
    Ok(IoRingConfig::for_host(2, 1, 1)?.with_sync_mode(sync_mode))
}

fn materialized(path: &Path, payload: usize) -> Res<File> {
    let f = open_rw(path)?;
    let len = u64::try_from(payload)?
        .checked_mul(u64::try_from(UNITS)?)
        .ok_or("size overflow")?;
    materialize(&f, len, payload)?;
    Ok(f)
}

fn slots(
    dir: &Path,
    name: &str,
    payload: usize,
    block: usize,
    prep: Prep,
    unit: Unit,
) -> Res<Body> {
    let path = dir.join(name);
    let file = match prep {
        Prep::Materialized => materialized(&path, payload)?,
        Prep::Fresh { .. } => open_rw(&path)?,
    };
    Ok(Body::Slots(Slots {
        file: Some(file),
        path,
        payload,
        prep,
        unit,
        buf: Aligned::new(payload, block)?,
    }))
}

fn ring_slots(
    dir: &Path,
    name: &str,
    block: usize,
    trips: Trips,
    sync: SyncMode,
    probe: ProbeOverride,
) -> Res<(Body, String)> {
    let path = dir.join(name);
    let file = materialized(&path, block)?;
    let ring = Ring::open(file, block, ring_config(sync)?, probe)?;
    let described = ring.describe();
    Ok((
        Body::Slots(Slots {
            file: None,
            path,
            payload: block,
            prep: Prep::Materialized,
            unit: Unit::Ring(ring, trips),
            buf: Aligned::new(block, block)?,
        }),
        described,
    ))
}

fn direct_slots(dir: &Path, block: usize) -> Res<(Body, &'static str)> {
    let path = dir.join("m4.direct");
    drop(materialized(&path, block)?);
    #[cfg(target_os = "macos")]
    {
        let f = OpenOptions::new().read(true).write(true).open(&path)?;
        rustix::fs::fcntl_nocache(&f, true)?;
        Ok((
            Body::Slots(Slots {
                file: Some(f),
                path,
                payload: block,
                prep: Prep::Materialized,
                unit: Unit::Direct(Barrier::Full),
                buf: Aligned::new(block, block)?,
            }),
            "F_NOCACHE + aligned pwrite + F_FULLFSYNC",
        ))
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(&path)?;
        let mut probe = Aligned::new(block, block)?;
        fill(probe.bytes_mut(), 0);
        let (unit, how) = match rustix::io::pwritev2(
            &f,
            &[std::io::IoSlice::new(probe.bytes())],
            0,
            rustix::io::ReadWriteFlags::DSYNC,
        ) {
            Ok(_) => (Unit::DirectDsync, "O_DIRECT + pwritev2(RWF_DSYNC)"),
            Err(rustix::io::Errno::NOSYS | rustix::io::Errno::OPNOTSUPP) => (
                Unit::Direct(Barrier::Full),
                "O_DIRECT + pwrite + fdatasync (pwritev2 RWF_DSYNC refused)",
            ),
            Err(e) => return Err(e.into()),
        };
        Ok((
            Body::Slots(Slots {
                file: Some(f),
                path,
                payload: block,
                prep: Prep::Materialized,
                unit,
                buf: Aligned::new(block, block)?,
            }),
            how,
        ))
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_NO_BUFFERING, FILE_FLAG_WRITE_THROUGH,
        };
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(FILE_FLAG_NO_BUFFERING | FILE_FLAG_WRITE_THROUGH)
            .open(&path)?;
        Ok((
            Body::Slots(Slots {
                file: Some(f),
                path,
                payload: block,
                prep: Prep::Materialized,
                unit: Unit::WriteThrough,
                buf: Aligned::new(block, block)?,
            }),
            "FILE_FLAG_NO_BUFFERING|FILE_FLAG_WRITE_THROUGH write (FUA; no FlushFileBuffers)",
        ))
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
    {
        let _ = (path, block);
        Err("no direct I/O path on this OS".into())
    }
}

fn lanes_body(dir: &Path, lanes: usize, shared: bool, block: usize) -> Res<Body> {
    let mut files = Vec::new();
    let mut paths = Vec::new();
    let count = if shared { 1 } else { lanes };
    let per_file = if shared {
        block.checked_mul(lanes).ok_or("size")?
    } else {
        block
    };
    for i in 0..count {
        let path = dir.join(format!(
            "m5.{}{lanes}.{i}",
            if shared { "shared" } else { "sep" }
        ));
        files.push(materialized(&path, per_file)?);
        paths.push(path);
    }
    let bufs = (0..lanes)
        .map(|_| Aligned::new(block, block))
        .collect::<Res<Vec<_>>>()?;
    Ok(Body::Lanes(Lanes {
        files,
        paths,
        lanes,
        shared,
        block,
        bufs,
    }))
}

fn modes(dir: &Path, geo: &Geometry, want: &dyn Fn(&str) -> bool) -> Vec<Mode> {
    let block = geo.block;
    let mut out = Vec::new();
    let mut push =
        |id: &str, label: String, durable: bool, barriers: usize, bytes: usize, body: Res<Body>| {
            out.push(Mode {
                id: id.to_string(),
                label,
                durable,
                barriers,
                bytes,
                body: body.map_err(|e| e.to_string()),
                lat: Vec::new(),
                round_p50: Vec::new(),
                verified: 0,
            });
        };

    if want("M0") {
        let m0 = (|| -> Res<(Body, String)> {
            let path = dir.join("m0.redo");
            let ring = Ring::open(
                open_rw(&path)?,
                PAGE_SIZE,
                ring_config(SyncMode::FullDurability)?,
                ProbeOverride::Auto,
            )?;
            let how = ring.describe();
            Ok((
                Body::Append(Append {
                    ring,
                    path,
                    end: 0,
                    allocated: 0,
                    record: vec![0u8; RECORD],
                    cuts: Vec::new(),
                }),
                how,
            ))
        })();
        let (m0, how) = split(m0);
        push("M0", format!("today: sparse set_len growth + unaligned {RECORD} B append + {FULL_BARRIER} via the production ring ({how}); cut to 0 + barrier each round"), true, 1, RECORD, m0);
    }

    for (id, trips, what) in [
        (
            "M1b",
            Trips::Linked,
            "linked write+barrier (`Disk::write_sync`)",
        ),
        (
            "M1c",
            Trips::WriteThenSync,
            "write, then 0-byte write+barrier (`Disk::write_at` + `Disk::sync`)",
        ),
    ] {
        if !want(id) {
            continue;
        }
        let (body, how) = split(ring_slots(
            dir,
            &format!("{id}.ring"),
            block,
            trips,
            SyncMode::FullDurability,
            ProbeOverride::Auto,
        ));
        push(id, format!("production ring ({how}): {what}, aligned {block} B in-place overwrite, {FULL_BARRIER}"), true, 1, block, body);
    }

    for (id, second_pass, which) in [("M2a", false, "first"), ("M2b", true, "second")] {
        if !want(id) {
            continue;
        }
        push(
            id,
            format!("{PREALLOC} unwritten extents, {which} pass: aligned {block} B write + {FULL_BARRIER}"),
            true,
            1,
            block,
            slots(dir, &format!("{id}.prealloc"), block, block, Prep::Fresh { second_pass }, Unit::Direct(Barrier::Full)),
        );
    }

    if want("M3") {
        push(
            "M3",
            format!("zero-materialized, aligned {block} B in-place overwrite + {FULL_BARRIER} on the calling thread (M1a: no ring hop)"),
            true,
            1,
            block,
            slots(dir, "m3.overwrite", block, block, Prep::Materialized, Unit::Direct(Barrier::Full)),
        );
    }

    if want("M4") {
        let (m4, how) = match direct_slots(dir, block) {
            Ok((body, how)) => (Ok(body), how.to_string()),
            Err(e) => (Err(e), "unavailable".to_string()),
        };
        push(
            "M4",
            format!("direct/uncached: {how}, aligned {block} B in-place overwrite"),
            true,
            1,
            block,
            m4,
        );
    }

    for shared in [false, true] {
        for lanes in LANES {
            let (id, label) = if shared {
                (
                    format!("M5s{lanes}"),
                    format!("{lanes} thread(s) write disjoint aligned {block} B blocks to 1 shared fd, then 1 {FULL_BARRIER}"),
                )
            } else {
                (
                    format!("M5f{lanes}"),
                    format!("{lanes} thread(s), each its own fd: aligned {block} B overwrite + {FULL_BARRIER}"),
                )
            };
            if !want(&id) {
                continue;
            }
            let barriers = if shared { 1 } else { lanes };
            push(
                &id,
                label,
                true,
                barriers,
                block.saturating_mul(lanes),
                lanes_body(dir, lanes, shared, block),
            );
        }
    }

    for payload in PAYLOADS {
        let id = format!("M6.{}K", payload >> 10);
        if !want(&id) {
            continue;
        }
        push(
            &id,
            format!(
                "zero-materialized, {} KiB in-place overwrite + {FULL_BARRIER}",
                payload >> 10
            ),
            true,
            1,
            payload,
            slots(
                dir,
                &format!("m6.{payload}"),
                payload,
                block,
                Prep::Materialized,
                Unit::Direct(Barrier::Full),
            ),
        );
    }

    #[cfg(target_os = "macos")]
    if want("M7b") {
        let (body, how) = split(ring_slots(
            dir,
            "m7.barrier",
            block,
            Trips::Linked,
            SyncMode::Barrier,
            ProbeOverride::ForceFailure(NativeProbeFailure::MacOsKqueueUnavailable),
        ));
        push("M7b", format!("REFERENCE ONLY, not power-loss durable: F_BARRIERFSYNC via the engine's synchronous {how}, aligned {block} B overwrite"), false, 1, block, body);
    }
    #[cfg(not(target_os = "macos"))]
    let _ = NativeProbeFailure::MacOsKqueueUnavailable;
    #[cfg(unix)]
    if want("M7f") {
        push(
            "M7f",
            format!(
                "REFERENCE{}: fsync(2), aligned {block} B overwrite",
                if cfg!(target_os = "macos") {
                    " ONLY, not power-loss durable on APFS"
                } else {
                    ""
                }
            ),
            !cfg!(target_os = "macos"),
            1,
            block,
            slots(
                dir,
                "m7.fsync",
                block,
                block,
                Prep::Materialized,
                Unit::Direct(Barrier::Fsync),
            ),
        );
    }
    out
}

fn split(r: Res<(Body, String)>) -> (Res<Body>, String) {
    match r {
        Ok((body, how)) => (Ok(body), how),
        Err(e) => (Err(e), "unavailable".into()),
    }
}

fn command(cmd: &str, args: &[&str]) -> String {
    std::process::Command::new(cmd)
        .args(args)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|| "unknown".into())
}

fn load_average() -> String {
    #[cfg(target_os = "macos")]
    {
        command("sysctl", &["-n", "vm.loadavg"])
    }
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string("/proc/loadavg")
            .map(|s| s.trim().to_string())
            .unwrap_or_else(|_| "unknown".into())
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        "not available".to_string()
    }
}

fn hardware() -> String {
    #[cfg(target_os = "macos")]
    {
        format!(
            "{} / {}",
            command("sysctl", &["-n", "hw.model"]),
            command("sysctl", &["-n", "machdep.cpu.brand_string"])
        )
    }
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string("/proc/cpuinfo")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("model name") || l.starts_with("Model"))
                    .and_then(|l| l.split(':').nth(1))
                    .map(|v| v.trim().to_string())
            })
            .unwrap_or_else(|| "unknown".into())
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        std::env::var("PROCESSOR_IDENTIFIER").unwrap_or_else(|_| "unknown".into())
    }
}

fn os_release() -> String {
    #[cfg(unix)]
    {
        command("uname", &["-srm"])
    }
    #[cfg(not(unix))]
    {
        command("cmd", &["/C", "ver"])
    }
}

fn us(ns: u64) -> f64 {
    ns as f64 / 1_000.0
}

fn main() -> Res<()> {
    let usage = "usage: nvme_flush_probe <dir> [json-out] [mode,mode,..]";
    let mut args = std::env::args_os().skip(1);
    let dir = PathBuf::from(args.next().ok_or(usage)?);
    let json_out = args.next().map(PathBuf::from);
    let only: Vec<String> = match args.next() {
        Some(list) => list
            .into_string()
            .map_err(|_| "the mode list is not Unicode")?
            .split(',')
            .map(str::to_string)
            .collect(),
        None => Vec::new(),
    };
    let want = |id: &str| only.is_empty() || only.iter().any(|o| o == id);
    std::fs::create_dir_all(&dir)?;
    let lab = tempfile::tempdir_in(&dir)?;
    let geo = geometry(lab.path())?;
    let load_start = load_average();
    let started = chrono::Utc::now();
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "# nvme_flush_probe\n")?;
    writeln!(stdout, "- date: {}", started.to_rfc3339())?;
    writeln!(stdout, "- host: {}", hardware())?;
    writeln!(
        stdout,
        "- os: {} ({}/{})",
        os_release(),
        std::env::consts::OS,
        std::env::consts::ARCH
    )?;
    writeln!(
        stdout,
        "- commit: {}",
        command("git", &["rev-parse", "--short=12", "HEAD"])
    )?;
    writeln!(stdout, "- lab dir: {}", lab.path().display())?;
    writeln!(stdout, "- filesystem: {}", geo.fs)?;
    writeln!(
        stdout,
        "- OS page {} B, fs block (st_blksize) {} B, DIO align (mem, offset) {:?}, B_file {} B",
        geo.page, geo.fs_block, geo.dio, geo.block
    )?;
    writeln!(
        stdout,
        "- full barrier: {FULL_BARRIER}; preallocation: {PREALLOC}"
    )?;
    writeln!(stdout, "- plan: {WARMUP} warm-up units, then {ROUNDS} rounds x {UNITS} units a mode, rotated order; CRC32C readback every round")?;
    writeln!(stdout, "- load average at start: {load_start}")?;
    stdout.flush()?;

    let mut modes = modes(lab.path(), &geo, &want);
    let unknown: Vec<&String> = only
        .iter()
        .filter(|o| !modes.iter().any(|m| &m.id == *o))
        .collect();
    if !unknown.is_empty() {
        return Err(format!("no such mode on this OS: {unknown:?}").into());
    }
    let count = modes.len();
    for (i, mode) in modes.iter_mut().enumerate() {
        if let Err(e) = mode.round(i, usize::MAX, WARMUP, false) {
            mode.body = Err(format!("warm-up failed: {e}"));
        }
    }
    for round in 0..ROUNDS {
        for k in 0..count {
            let i = (k + round) % count;
            if let Some(mode) = modes.get_mut(i) {
                if let Err(e) = mode.round(i, round, UNITS, true) {
                    mode.body = Err(format!("round {round} failed: {e}"));
                }
            }
        }
        writeln!(
            stdout,
            "- round {} of {ROUNDS} done, load {}",
            round + 1,
            load_average()
        )?;
        stdout.flush()?;
    }
    let load_end = load_average();
    writeln!(stdout, "- load average at end: {load_end}\n")?;

    writeln!(stdout, "| mode | durable | n | p50 us | p90 us | p99 us | p99.9 us | max us | mean us | sd us | CV | round p50s us | barriers/s | MB/s | CRC ok | what |")?;
    writeln!(
        stdout,
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"
    )?;
    let mut rows = Vec::new();
    for mode in &modes {
        if let Err(why) = &mode.body {
            writeln!(
                stdout,
                "| {} | {} | 0 | - | - | - | - | - | - | - | - | - | - | - | - | {}: **{}** |",
                mode.id, mode.durable, mode.label, why
            )?;
            rows.push(serde_json::json!({"mode": mode.id, "label": mode.label, "durable": mode.durable, "error": why}));
            continue;
        }
        let mut sorted = mode.lat.clone();
        sorted.sort_unstable();
        let n = sorted.len();
        let mean = sorted.iter().map(|&v| v as f64).sum::<f64>() / n.max(1) as f64;
        let var = sorted
            .iter()
            .map(|&v| (v as f64 - mean).powi(2))
            .sum::<f64>()
            / n.saturating_sub(1).max(1) as f64;
        let sd = var.sqrt();
        let units_per_s = if mean > 0.0 { 1e9 / mean } else { 0.0 };
        let barriers_per_s = units_per_s * mode.barriers as f64;
        let mb_per_s = units_per_s * mode.bytes as f64 / 1e6;
        let rp50: Vec<String> = mode
            .round_p50
            .iter()
            .map(|&v| format!("{:.0}", us(v)))
            .collect();
        let expected = u64::try_from(WARMUP + ROUNDS * UNITS).unwrap_or(0)
            * match &mode.body {
                Ok(Body::Lanes(l)) => u64::try_from(l.lanes).unwrap_or(0),
                _ => 1,
            };
        let crc_ok = mode.verified == expected;
        writeln!(
            stdout,
            "| {} | {} | {n} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.3} | {} | {:.0} | {:.2} | {}/{} {} | {} |",
            mode.id,
            mode.durable,
            us(percentile(&sorted, 50.0)),
            us(percentile(&sorted, 90.0)),
            us(percentile(&sorted, 99.0)),
            us(percentile(&sorted, 99.9)),
            us(sorted.last().copied().unwrap_or(0)),
            mean / 1e3,
            sd / 1e3,
            if mean > 0.0 { sd / mean } else { 0.0 },
            rp50.join("/"),
            barriers_per_s,
            mb_per_s,
            mode.verified,
            expected,
            if crc_ok { "ok" } else { "FAIL" },
            mode.label
        )?;
        let cuts = match &mode.body {
            Ok(Body::Append(a)) => a.cuts.clone(),
            _ => Vec::new(),
        };
        rows.push(serde_json::json!({
            "mode": mode.id, "label": mode.label, "durable": mode.durable,
            "barriers_per_unit": mode.barriers, "bytes_per_unit": mode.bytes,
            "n": n, "mean_ns": mean, "sd_ns": sd,
            "p50_ns": percentile(&sorted, 50.0), "p90_ns": percentile(&sorted, 90.0),
            "p99_ns": percentile(&sorted, 99.0), "p999_ns": percentile(&sorted, 99.9),
            "min_ns": sorted.first().copied().unwrap_or(0), "max_ns": sorted.last().copied().unwrap_or(0),
            "round_p50_ns": mode.round_p50, "barriers_per_s": barriers_per_s, "mb_per_s": mb_per_s,
            "crc_verified": mode.verified, "crc_expected": expected, "crc_ok": crc_ok,
            "cut_ns": cuts, "latencies_ns": mode.lat,
        }));
    }
    let report = serde_json::json!({
        "probe": "nvme_flush_probe",
        "date": started.to_rfc3339(),
        "host": hardware(), "os": os_release(),
        "target": format!("{}-{}", std::env::consts::ARCH, std::env::consts::OS),
        "commit": command("git", &["rev-parse", "HEAD"]),
        "filesystem": geo.fs, "os_page": geo.page, "fs_block": geo.fs_block,
        "dio_align_mem_offset": geo.dio, "b_file": geo.block,
        "full_barrier": FULL_BARRIER, "prealloc": PREALLOC,
        "rounds": ROUNDS, "units": UNITS, "warmup": WARMUP,
        "load_start": load_start, "load_end": load_end,
        "modes": rows,
    });
    let json_path = json_out.unwrap_or_else(|| dir.join("nvme_flush_probe.json"));
    std::fs::write(&json_path, serde_json::to_vec_pretty(&report)?)?;
    writeln!(stdout, "\n- JSON: {}", json_path.display())?;
    let failed = modes.iter().filter(|m| m.body.is_ok()).any(|m| {
        let lanes = match &m.body {
            Ok(Body::Lanes(l)) => l.lanes,
            _ => 1,
        };
        m.verified != u64::try_from((WARMUP + ROUNDS * UNITS) * lanes).unwrap_or(0)
    });
    if failed {
        return Err("a mode's CRC32C readback did not cover every block it wrote".into());
    }
    Ok(())
}
