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

use amphora_engine::storage::versioned::disk::{Disk, File as DiskFile, Files};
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

/// How a round reads back what it wrote.
#[derive(Clone, Copy)]
enum Readback {
    /// A plain handle, through the OS cache.
    Cached,
    /// Windows M4: a `FILE_FLAG_NO_BUFFERING` handle reading into an `align`-aligned buffer. A
    /// cached readback would leave NTFS a cache section to purge on each of the mode's unbuffered
    /// writes, inside their timed window.
    #[cfg(windows)]
    Unbuffered { align: usize },
}

impl Readback {
    fn open(self, path: &Path) -> std::io::Result<File> {
        match self {
            Readback::Cached => File::open(path),
            #[cfg(windows)]
            Readback::Unbuffered { .. } => {
                use std::os::windows::fs::OpenOptionsExt;
                use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_NO_BUFFERING;
                OpenOptions::new()
                    .read(true)
                    .custom_flags(FILE_FLAG_NO_BUFFERING)
                    .open(path)
            }
        }
    }

    fn align(self) -> usize {
        match self {
            Readback::Cached => 1,
            #[cfg(windows)]
            Readback::Unbuffered { align } => align,
        }
    }
}

fn verify(paths: &[PathBuf], written: &[Written], readback: Readback) -> Res<u64> {
    let files = paths
        .iter()
        .map(|p| readback.open(p))
        .collect::<Result<Vec<_>, _>>()?;
    let longest = written.iter().map(|w| w.len).max().unwrap_or(0);
    let mut buf = Aligned::new(longest, readback.align())?;
    for w in written {
        let f = files.get(w.path_idx).ok_or("missing verify file")?;
        let block = buf
            .bytes_mut()
            .get_mut(..w.len)
            .ok_or("verify buffer shorter than a block")?;
        read_exact_at(f, block, w.off)?;
        let got = crc32c::crc32c(block);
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
    /// `Disk::preallocate_materialized` + `Disk::write_sync_in_place` end-to-end on `Files`.
    DiskInPlace(Box<Files>),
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

/// One pass over a mode: the warm-up, whose samples are dropped, or a measured round.
#[derive(Clone, Copy)]
enum Pass {
    WarmUp,
    Round(usize),
}

impl Pass {
    /// The round its payload seeds come from: the warm-up's differ from every round's.
    fn seed_round(self) -> usize {
        match self {
            Pass::WarmUp => usize::MAX,
            Pass::Round(round) => round,
        }
    }

    fn units(self) -> usize {
        match self {
            Pass::WarmUp => WARMUP,
            Pass::Round(_) => UNITS,
        }
    }

    fn keep(self) -> bool {
        matches!(self, Pass::Round(_))
    }
}

impl std::fmt::Display for Pass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Pass::WarmUp => f.write_str("warm-up"),
            Pass::Round(round) => write!(f, "round {round}"),
        }
    }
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
    readback: Readback,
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
            Unit::DiskInPlace(files) => {
                files.write_sync_in_place(
                    DiskFile::Redo { lane: 0, turn: 0 },
                    off,
                    self.buf.bytes(),
                )?;
            }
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

    fn round(&mut self, mode: usize, pass: Pass, lat: &mut Vec<u64>) -> Res<u64> {
        let (round, n) = (pass.seed_round(), pass.units());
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
        verify(std::slice::from_ref(&self.path), &written, self.readback)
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
    fn round(&mut self, mode: usize, pass: Pass, lat: &mut Vec<u64>) -> Res<u64> {
        let (round, n) = (pass.seed_round(), pass.units());
        let start = Instant::now();
        {
            let f = self.ring.file()?;
            f.set_len(0)?;
            full_barrier(f)?;
        }
        let cut = u64::try_from(start.elapsed().as_nanos())?;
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
        let verified = verify(std::slice::from_ref(&self.path), &written, Readback::Cached)?;
        if pass.keep() {
            self.cuts.push(cut);
        }
        Ok(verified)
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
    /// Each measured wave's wall time: its first write's start to its last block's barrier end.
    waves: Vec<u64>,
}

/// One lane's unit in one wave: when its write started, and when a barrier it issued ended (its
/// own fd's, or the shared fd's when it was the lane that made the wave durable).
#[derive(Clone, Copy)]
struct LaneUnit {
    start: Instant,
    durable: Option<Instant>,
}

fn since(end: Instant, start: Instant) -> Res<u64> {
    let span = end
        .checked_duration_since(start)
        .ok_or("the monotonic clock ran backwards")?;
    Ok(u64::try_from(span.as_nanos())?)
}

impl Lanes {
    fn offset(&self, lane: usize, slot: usize) -> Res<u64> {
        let index = if self.shared {
            slot.checked_mul(self.lanes)
                .and_then(|i| i.checked_add(lane))
                .ok_or("block index overflow")?
        } else {
            slot
        };
        Ok(u64::try_from(self.block)?
            .checked_mul(u64::try_from(index)?)
            .ok_or("offset overflow")?)
    }

    /// Every wave each lane builds its payload and CRC32C, waits at the gate with the others, then
    /// times its write and barrier. With one shared fd, a second gate waits for every lane's write
    /// and its one leader issues the barrier. A failed lane stops its I/O but keeps its gate
    /// waits, so no lane waits on one that left.
    fn round(&mut self, mode: usize, pass: Pass, lat: &mut Vec<u64>) -> Res<u64> {
        let (round, n) = (pass.seed_round(), pass.units());
        let (lanes, shared) = (self.lanes, self.shared);
        let mut targets = Vec::with_capacity(lanes);
        for lane in 0..lanes {
            let file = if shared {
                self.files.first()
            } else {
                self.files.get(lane)
            };
            let offs = (0..n)
                .map(|slot| self.offset(lane, slot))
                .collect::<Res<Vec<u64>>>()?;
            targets.push((file.ok_or("lane file missing")?, offs));
        }
        let gate = std::sync::Barrier::new(lanes);
        let mut crcs = vec![Vec::with_capacity(n); lanes];
        let outcome: Vec<Res<Vec<LaneUnit>>> = std::thread::scope(|s| {
            let mut handles = Vec::with_capacity(lanes);
            for (((lane, buf), crcs), (file, offs)) in self
                .bufs
                .iter_mut()
                .enumerate()
                .zip(crcs.iter_mut())
                .zip(targets.iter())
            {
                let gate = &gate;
                handles.push(s.spawn(move || -> Res<Vec<LaneUnit>> {
                    let mut units = Vec::with_capacity(n);
                    let mut failed: Res<()> = Ok(());
                    for (slot, &off) in offs.iter().enumerate() {
                        crcs.push(fill(buf.bytes_mut(), seed(mode, round, lane, slot)));
                        gate.wait();
                        let start = Instant::now();
                        let mut durable = None;
                        if failed.is_ok() {
                            failed = write_all_at(file, buf.bytes(), off).map_err(Into::into);
                        }
                        if !shared && failed.is_ok() {
                            failed = full_barrier(file).map_err(Into::into);
                            durable = Some(Instant::now());
                        }
                        if shared && gate.wait().is_leader() && failed.is_ok() {
                            failed = full_barrier(file).map_err(Into::into);
                            durable = Some(Instant::now());
                        }
                        units.push(LaneUnit { start, durable });
                    }
                    failed.map(|()| units)
                }));
            }
            handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err("lane thread panicked".into()))
                })
                .collect()
        });
        let units = outcome.into_iter().collect::<Res<Vec<_>>>()?;
        let mut waves = Vec::with_capacity(n);
        for slot in 0..n {
            let wave = units
                .iter()
                .map(|lane| lane.get(slot).copied().ok_or("a lane lost a unit"))
                .collect::<Result<Vec<LaneUnit>, _>>()?;
            let first = wave
                .iter()
                .map(|u| u.start)
                .min()
                .ok_or("a wave with no lanes")?;
            let mut barrier_ends = wave.iter().filter_map(|u| u.durable);
            let shared_end = match (shared, barrier_ends.next(), barrier_ends.next()) {
                (false, _, _) => None,
                (true, Some(end), None) => Some(end),
                (true, _, _) => return Err("not exactly one lane made the wave durable".into()),
            };
            let mut last = first;
            for u in &wave {
                let end = shared_end
                    .or(u.durable)
                    .ok_or("a lane's unit never became durable")?;
                lat.push(since(end, u.start)?);
                last = last.max(end);
            }
            waves.push(since(last, first)?);
        }
        let mut written = Vec::with_capacity(n.saturating_mul(lanes));
        for (lane, crcs) in crcs.iter().enumerate() {
            for (slot, crc) in crcs.iter().enumerate() {
                written.push(Written {
                    path_idx: if shared { 0 } else { lane },
                    off: self.offset(lane, slot)?,
                    len: self.block,
                    crc: *crc,
                });
            }
        }
        let verified = verify(&self.paths, &written, Readback::Cached)?;
        if pass.keep() {
            self.waves.extend(waves);
        }
        Ok(verified)
    }
}

enum Body {
    Slots(Slots),
    Append(Append),
    Lanes(Lanes),
}

impl Body {
    /// Writers in one timed unit, each writing one block per unit.
    fn writers(&self) -> usize {
        match self {
            Body::Lanes(l) => l.lanes,
            Body::Slots(_) | Body::Append(_) => 1,
        }
    }

    /// Blocks every pass together reads back: `WARMUP + ROUNDS * UNITS` units per writer.
    fn expected(&self) -> Res<u64> {
        let blocks = ROUNDS
            .checked_mul(UNITS)
            .and_then(|units| units.checked_add(WARMUP))
            .and_then(|units| units.checked_mul(self.writers()))
            .ok_or("block count overflow")?;
        Ok(u64::try_from(blocks)?)
    }
}

/// Where a mode stands. `Unavailable` and `Failed` are final: no later pass runs the mode.
enum ModeState {
    /// Set up, and every pass so far wrote, made durable and read back what it should.
    Ready(Body),
    /// This host refused its setup: reported, and not a failure of the run.
    Unavailable(String),
    /// A pass failed: a write, a barrier or a CRC32C readback. The run exits non-zero.
    Failed(String),
}

struct Mode {
    id: String,
    label: String,
    durable: bool,
    /// Barriers and bytes one timed unit makes durable (one M5 wave: every lane's).
    barriers: usize,
    bytes: usize,
    state: ModeState,
    /// Each writer's unit latency, its write's start to the end of the barrier that made it
    /// durable: one per unit, `lanes` per M5 wave.
    lat: Vec<u64>,
    round_p50: Vec<u64>,
    verified: u64,
}

impl Mode {
    /// Runs one pass of a `Ready` mode; a failed pass moves it to `Failed`, where it stays.
    fn run(&mut self, mode: usize, pass: Pass) {
        if let Err(e) = self.pass(mode, pass) {
            self.state = ModeState::Failed(format!("{pass} failed: {e}"));
        }
    }

    fn pass(&mut self, mode: usize, pass: Pass) -> Res<()> {
        let ModeState::Ready(body) = &mut self.state else {
            return Ok(());
        };
        let mut lat = Vec::with_capacity(pass.units().saturating_mul(body.writers()));
        let verified = match body {
            Body::Slots(s) => s.round(mode, pass, &mut lat)?,
            Body::Append(a) => a.round(mode, pass, &mut lat)?,
            Body::Lanes(l) => l.round(mode, pass, &mut lat)?,
        };
        self.verified = self
            .verified
            .checked_add(verified)
            .ok_or("verified block count overflow")?;
        if pass.keep() {
            let mut sorted = lat.clone();
            sorted.sort_unstable();
            self.round_p50.push(percentile(&sorted, P50));
            self.lat.extend(lat);
        }
        Ok(())
    }
}

/// Percentiles in basis points (hundredths of a percent of `BASIS`), so a rank is exact integer
/// arithmetic: in floating point `99.9 / 100.0 * 1000.0` is `999.0000000000001`, whose ceiling
/// would rank the p99.9 of 1,000 samples as their maximum.
const BASIS: usize = 10_000;
const P50: usize = 5_000;
const P90: usize = 9_000;
const P99: usize = 9_900;
const P999: usize = 9_990;

/// The nearest-rank percentile's rank: the `⌈bp/BASIS · n⌉`-th smallest of `n` samples, for
/// `bp <= BASIS`, split so no product overflows.
fn rank(n: usize, bp: usize) -> usize {
    let (whole, part) = (n / BASIS, n % BASIS);
    whole * bp + (part * bp).div_ceil(BASIS)
}

fn percentile(sorted: &[u64], bp: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    sorted
        .get(
            rank(sorted.len(), bp)
                .saturating_sub(1)
                .min(sorted.len() - 1),
        )
        .copied()
        .unwrap_or(0)
}

/// Mean and sample standard deviation, in the samples' unit.
fn mean_sd(samples: &[u64]) -> (f64, f64) {
    let n = samples.len();
    let mean = samples.iter().map(|&v| v as f64).sum::<f64>() / n.max(1) as f64;
    let var = samples
        .iter()
        .map(|&v| (v as f64 - mean).powi(2))
        .sum::<f64>()
        / n.saturating_sub(1).max(1) as f64;
    (mean, var.sqrt())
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
        readback: Readback::Cached,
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
    drop(materialized(&path, block)?);
    let ring = Ring::open(
        io_ring::open_ring_file(&path, false)?,
        block,
        ring_config(sync)?,
        probe,
    )?;
    let described = ring.describe();
    Ok((
        Body::Slots(Slots {
            file: None,
            path,
            payload: block,
            prep: Prep::Materialized,
            unit: Unit::Ring(ring, trips),
            buf: Aligned::new(block, block)?,
            readback: Readback::Cached,
        }),
        described,
    ))
}

fn disk_in_place_slots(dir: &Path, block: usize) -> Res<(Body, String)> {
    let sub = dir.join("m1d_disk");
    std::fs::create_dir_all(&sub)?;
    let files = Files::open(&sub, 1)?;
    let redo = DiskFile::Redo { lane: 0, turn: 0 };
    let len = u64::try_from(block)?
        .checked_mul(u64::try_from(UNITS)?)
        .ok_or("size overflow")?;
    files.preallocate_materialized(redo, len)?;
    let st = files.file_sync_state(redo)?;
    if st.metadata_dirty || st.materialized_len < len {
        return Err(
            "metadata_dirty must clear and materialized_len cover len after preallocate_materialized"
                .into(),
        );
    }
    let caps = files.capabilities();
    let described = match caps.fallback_reason {
        Some(why) => format!("portable backend ({why})"),
        None if caps.native_ring => "native ring".into(),
        None => "portable backend".into(),
    };
    Ok((
        Body::Slots(Slots {
            file: None,
            path: sub.join("redo-0-0"),
            payload: block,
            prep: Prep::Materialized,
            unit: Unit::DiskInPlace(Box::new(files)),
            buf: Aligned::new(block, block)?,
            readback: Readback::Cached,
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
                readback: Readback::Cached,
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
        // A plain aligned O_DIRECT write first: once it lands, EINVAL from pwritev2 can only be
        // the kernel refusing RWF_DSYNC, not this volume refusing the alignment.
        write_all_at(&f, probe.bytes(), 0)?;
        let (unit, how) = match rustix::io::pwritev2(
            &f,
            &[std::io::IoSlice::new(probe.bytes())],
            0,
            rustix::io::ReadWriteFlags::DSYNC,
        ) {
            Ok(_) => (Unit::DirectDsync, "O_DIRECT + pwritev2(RWF_DSYNC)"),
            Err(
                rustix::io::Errno::NOSYS | rustix::io::Errno::OPNOTSUPP | rustix::io::Errno::INVAL,
            ) => (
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
                readback: Readback::Cached,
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
                readback: Readback::Unbuffered { align: block },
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
        waves: Vec::new(),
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
                state: match body {
                    Ok(body) => ModeState::Ready(body),
                    Err(e) => ModeState::Unavailable(e.to_string()),
                },
                lat: Vec::new(),
                round_p50: Vec::new(),
                verified: 0,
            });
        };

    if want("M0") {
        let m0 = (|| -> Res<(Body, String)> {
            let path = dir.join("m0.redo");
            let ring = Ring::open(
                io_ring::open_ring_file(&path, true)?,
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

    if want("M1d") {
        let (body, how) = split(disk_in_place_slots(dir, block));
        push(
            "M1d",
            format!("Disk::preallocate_materialized + Disk::write_sync_in_place ({how}): aligned {block} B in-place overwrite, {FULL_BARRIER}"),
            true,
            1,
            block,
            body,
        );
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

const USAGE: &str = "usage: nvme_flush_probe <dir> [json-out] [mode,mode,..]";
const ABOUT: &str =
    "Times a write and the barrier that makes it durable, per mode, on files in a fresh directory
under <dir> (on the volume a database would use). The report goes to stdout and, as JSON, to
[json-out] (default <dir>/nvme_flush_probe.json). [mode,mode,..] runs only the named modes,
the ids of the report's mode column (M0,M3,M5f8,..; default all). Exits non-zero when a mode
fails a write, a barrier or a readback, or when no named mode can run on this host.";

/// The command line, parsed before the probe touches the filesystem.
enum Cli {
    Help,
    Run(Args),
}

struct Args {
    dir: PathBuf,
    json_out: Option<PathBuf>,
    /// The modes to run, each named once; empty runs all.
    only: Vec<String>,
}

fn parse_args(raw: impl Iterator<Item = std::ffi::OsString>) -> Res<Cli> {
    let mut positional = Vec::new();
    for arg in raw {
        match arg.to_str() {
            Some("-h" | "--help") => return Ok(Cli::Help),
            Some(flag) if flag.starts_with('-') => {
                return Err(format!("unknown option {flag}; {USAGE}").into());
            }
            _ => positional.push(arg),
        }
    }
    let mut positional = positional.into_iter();
    let dir = PathBuf::from(positional.next().ok_or(USAGE)?);
    let json_out = positional.next().map(PathBuf::from);
    let only = match positional.next() {
        Some(list) => parse_modes(
            &list
                .into_string()
                .map_err(|_| "the mode list is not Unicode")?,
        )?,
        None => Vec::new(),
    };
    if let Some(extra) = positional.next() {
        return Err(format!("unexpected argument {extra:?}; {USAGE}").into());
    }
    Ok(Cli::Run(Args {
        dir,
        json_out,
        only,
    }))
}

fn parse_modes(list: &str) -> Res<Vec<String>> {
    let mut only: Vec<String> = Vec::new();
    for id in list.split(',') {
        if id.is_empty() {
            return Err(format!("empty mode id in {list:?}").into());
        }
        if only.iter().any(|o| o == id) {
            return Err(format!("mode {id} named twice in {list:?}").into());
        }
        only.push(id.to_string());
    }
    Ok(only)
}

fn main() -> Res<()> {
    let Args {
        dir,
        json_out,
        only,
    } = match parse_args(std::env::args_os().skip(1))? {
        Cli::Help => {
            writeln!(std::io::stdout().lock(), "{USAGE}\n\n{ABOUT}")?;
            return Ok(());
        }
        Cli::Run(args) => args,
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
    writeln!(stdout, "- latency is per writer: a write's start to the end of the barrier that made it durable; M5's barriers/s and MB/s come from its lockstep waves' wall time (first write's start to last barrier's end)")?;
    let measured = ROUNDS.saturating_mul(UNITS);
    writeln!(stdout, "- p99.9 (est.) is the ceil(0.999 n)-th smallest of n samples: at n = {measured} it has {} sample(s) past it, an outlier estimate to read beside max", measured.saturating_sub(rank(measured, P999)))?;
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
        mode.run(i, Pass::WarmUp);
    }
    for round in 0..ROUNDS {
        for k in 0..count {
            let i = (k + round) % count;
            if let Some(mode) = modes.get_mut(i) {
                mode.run(i, Pass::Round(round));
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

    writeln!(stdout, "| mode | durable | n | p50 us | p90 us | p99 us | p99.9 us (est.) | max us | mean us | sd us | CV | round p50s us | wave mean us | barriers/s | MB/s | CRC ok | what |")?;
    writeln!(
        stdout,
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"
    )?;
    let mut rows = Vec::new();
    let mut problems = Vec::new();
    let mut ready = 0usize;
    for mode in &modes {
        let body = match &mode.state {
            ModeState::Ready(body) => body,
            ModeState::Unavailable(why) | ModeState::Failed(why) => {
                let state = if let ModeState::Failed(_) = mode.state {
                    problems.push(format!("{} {why}", mode.id));
                    "failed"
                } else {
                    "unavailable"
                };
                writeln!(
                    stdout,
                    "| {} | {} | 0 | - | - | - | - | - | - | - | - | - | - | - | - | - | {}: **{state}: {why}** |",
                    mode.id, mode.durable, mode.label
                )?;
                rows.push(serde_json::json!({"mode": mode.id, "label": mode.label, "durable": mode.durable, "state": state, "error": why}));
                continue;
            }
        };
        ready = ready.saturating_add(1);
        let mut sorted = mode.lat.clone();
        sorted.sort_unstable();
        let n = sorted.len();
        let (mean, sd) = mean_sd(&sorted);
        let (wave_mean, waves) = match body {
            Body::Lanes(l) => (Some(mean_sd(&l.waves).0), l.waves.as_slice()),
            Body::Slots(_) | Body::Append(_) => (None, [].as_slice()),
        };
        let unit_wall = wave_mean.unwrap_or(mean);
        let units_per_s = if unit_wall > 0.0 {
            1e9 / unit_wall
        } else {
            0.0
        };
        let barriers_per_s = units_per_s * mode.barriers as f64;
        let mb_per_s = units_per_s * mode.bytes as f64 / 1e6;
        let rp50: Vec<String> = mode
            .round_p50
            .iter()
            .map(|&v| format!("{:.0}", us(v)))
            .collect();
        let expected = body.expected()?;
        let crc_ok = mode.verified == expected;
        if !crc_ok {
            problems.push(format!(
                "{} read back {} of the {expected} blocks it wrote",
                mode.id, mode.verified
            ));
        }
        let barrier_counts = match body {
            Body::Slots(s) => match &s.unit {
                Unit::DiskInPlace(files) => {
                    let counts = files.barrier_counts(DiskFile::Redo { lane: 0, turn: 0 })?;
                    let expected_writes = u64::try_from(WARMUP)?
                        .checked_add(u64::try_from(ROUNDS.saturating_mul(UNITS))?)
                        .ok_or("barrier count overflow")?;
                    let expected_total = expected_writes
                        .checked_add(1)
                        .ok_or("barrier count overflow")?;
                    if counts.total() != expected_total {
                        problems.push(format!(
                            "{} executed {} barriers, expected {expected_total} ({counts:?})",
                            mode.id,
                            counts.total()
                        ));
                    }
                    #[cfg(target_os = "macos")]
                    if counts.full_metadata != expected_total || counts.in_place_data_sync != 0 {
                        problems.push(format!(
                            "{} on macOS expected {expected_total} F_FULLFSYNC FullMetadata barriers, got {counts:?}",
                            mode.id
                        ));
                    }
                    #[cfg(not(target_os = "macos"))]
                    if counts.in_place_data_sync != expected_writes || counts.fallbacks != 0 {
                        problems.push(format!(
                            "{} fell back from InPlaceDataSync ({counts:?}; expected {expected_writes} in-place barriers with 0 fallbacks)",
                            mode.id
                        ));
                    }
                    Some(serde_json::json!({
                        "full_metadata": counts.full_metadata,
                        "whole_file_data": counts.whole_file_data,
                        "in_place_data_sync": counts.in_place_data_sync,
                        "fallbacks": counts.fallbacks,
                    }))
                }
                _ => None,
            },
            Body::Append(_) | Body::Lanes(_) => None,
        };
        writeln!(
            stdout,
            "| {} | {} | {n} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.3} | {} | {} | {:.0} | {:.2} | {}/{} {} | {} |",
            mode.id,
            mode.durable,
            us(percentile(&sorted, P50)),
            us(percentile(&sorted, P90)),
            us(percentile(&sorted, P99)),
            us(percentile(&sorted, P999)),
            us(sorted.last().copied().unwrap_or(0)),
            mean / 1e3,
            sd / 1e3,
            if mean > 0.0 { sd / mean } else { 0.0 },
            rp50.join("/"),
            wave_mean.map_or_else(|| "-".to_string(), |m| format!("{:.1}", m / 1e3)),
            barriers_per_s,
            mb_per_s,
            mode.verified,
            expected,
            if crc_ok { "ok" } else { "FAIL" },
            mode.label
        )?;
        let cuts = match body {
            Body::Append(a) => a.cuts.as_slice(),
            Body::Slots(_) | Body::Lanes(_) => [].as_slice(),
        };
        rows.push(serde_json::json!({
            "mode": mode.id, "label": mode.label, "durable": mode.durable, "state": "ready",
            "writers_per_unit": body.writers(),
            "barriers_per_unit": mode.barriers, "bytes_per_unit": mode.bytes,
            "n": n, "mean_ns": mean, "sd_ns": sd,
            "p50_ns": percentile(&sorted, P50), "p90_ns": percentile(&sorted, P90),
            "p99_ns": percentile(&sorted, P99), "p999_ns": percentile(&sorted, P999),
            "p999_samples_past": n.saturating_sub(rank(n, P999)),
            "min_ns": sorted.first().copied().unwrap_or(0), "max_ns": sorted.last().copied().unwrap_or(0),
            "round_p50_ns": mode.round_p50, "barriers_per_s": barriers_per_s, "mb_per_s": mb_per_s,
            "crc_verified": mode.verified, "crc_expected": expected, "crc_ok": crc_ok,
            "barrier_counts": barrier_counts,
            "cut_ns": cuts, "wave_mean_ns": wave_mean, "wave_ns": waves,
            "latencies_ns": mode.lat,
        }));
    }
    if ready == 0 && problems.is_empty() {
        problems.push("none of the requested modes could run on this host".to_string());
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
    if !problems.is_empty() {
        return Err(problems.join("; ").into());
    }
    Ok(())
}
