//! The memory a run's processes held at most, so an embedded database and a server are charged
//! alike (RULES 2026-11-30T19:39Z: total memory, against every competitor):
//! - this process's peak resident set (`rss_max_mb`: Linux's `VmHWM`, macOS's `getrusage`
//!   `ru_maxrss`) and, on macOS, its lifetime peak physical footprint (`footprint_peak_mb`, `proc_pid_rusage`'s
//!   `ri_lifetime_max_phys_footprint`: the memory charged to it, its compressed pages included,
//!   which the resident set leaves out);
//! - the same of the server processes a run measured (`--server-pids`), summed;
//! - this process's resident set now (`rss_now_mb`: macOS's `ri_resident_size`, Linux's `VmRSS`).

use std::collections::BTreeMap;
#[cfg(any(target_os = "macos", target_os = "linux", test))]
use std::collections::HashMap;
#[cfg(any(target_os = "linux", test))]
use std::collections::{HashSet, VecDeque};
use std::fmt;

/// A process, by its id (`pid_t`, a 32-bit `int` on macOS and Linux; `DWORD` on Windows).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Pid(i32);

impl Pid {
    /// This process.
    #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
    pub fn own() -> Option<Self> {
        i32::try_from(std::process::id()).ok().map(Self)
    }
}

impl fmt::Display for Pid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// `--server-pids` / `--server-tree`: the server processes a run measured, each a positive pid,
/// none twice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerPids(Vec<Pid>);

/// Which server processes [`Servers`] tracks over a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServerScope {
    /// Track only the exact PIDs listed via `--server-pids`.
    Exact(ServerPids),
    /// Track the root PID(s) listed via `--server-tree` plus all live descendant processes
    /// discovered at start, intermediate samples, and finish (excluding this process),
    /// deduplicating shared memory across the tree (e.g. PostgreSQL 19 postmaster + backends).
    Tree(ServerPids),
}

impl ServerScope {
    fn roots(&self) -> &[Pid] {
        match self {
            Self::Exact(p) | Self::Tree(p) => &p.0,
        }
    }

    fn is_tree(&self) -> bool {
        matches!(self, Self::Tree(_))
    }
}

/// Why `--server-pids` was refused.
#[derive(Debug, PartialEq, Eq)]
pub enum PidsError {
    /// An entry that isn't a positive 32-bit integer (an empty one included).
    NotAPid(String),
    /// A pid named twice: its memory would count twice.
    Repeated(Pid),
}

impl fmt::Display for PidsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotAPid(text) => write!(
                f,
                "--server-pids takes positive process ids separated by commas; {text:?} isn't one"
            ),
            Self::Repeated(pid) => write!(f, "--server-pids names {pid} twice"),
        }
    }
}

impl std::error::Error for PidsError {}

impl ServerPids {
    pub fn parse(text: &str) -> Result<Self, PidsError> {
        let mut pids: Vec<Pid> = Vec::new();
        for entry in text.split(',') {
            let pid = entry
                .trim()
                .parse::<i32>()
                .ok()
                .filter(|&n| n > 0)
                .map(Pid)
                .ok_or_else(|| PidsError::NotAPid(entry.to_owned()))?;
            if pids.contains(&pid) {
                return Err(PidsError::Repeated(pid));
            }
            pids.push(pid);
        }
        Ok(Self(pids))
    }
}

/// What the system says of a process's memory, in bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reading {
    /// Its resident set's high-water mark where the system keeps one for another process (Linux's
    /// `VmHWM`), else its resident set now (macOS's `ri_resident_size`).
    pub rss_bytes: u64,
    /// Its lifetime peak physical footprint (macOS's `ri_lifetime_max_phys_footprint`); none where
    /// the system keeps no such figure.
    pub footprint_peak_bytes: Option<u64>,
}

impl Reading {
    fn highest(self, other: Self) -> Self {
        Self {
            rss_bytes: self.rss_bytes.max(other.rss_bytes),
            footprint_peak_bytes: self.footprint_peak_bytes.max(other.footprint_peak_bytes),
        }
    }
}

/// Why a process's memory couldn't be read.
#[derive(Debug)]
pub enum ReadError {
    /// No such process: it never was, or it has ended.
    #[cfg(any(target_os = "macos", target_os = "linux", test))]
    NoProcess(Pid),
    /// The system refused the read (another user's process), failed it, gave an answer without the
    /// figure, or has no reading the bench knows (only macOS and Linux do).
    Refused { pid: Pid, why: String },
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            #[cfg(any(target_os = "macos", target_os = "linux", test))]
            Self::NoProcess(pid) => write!(f, "no process {pid}"),
            Self::Refused { pid, why } => write!(f, "process {pid}'s memory: {why}"),
        }
    }
}

impl std::error::Error for ReadError {}

/// MiB to a tenth, as every memory figure of the reports.
fn round_tenth(mb: f64) -> f64 {
    (mb * 10.0).round() / 10.0
}

fn mib(bytes: u64) -> f64 {
    round_tenth(bytes as f64 / f64::from(1u32 << 20))
}

/// OS-level peak memory of a process (or client + server combined), in MiB.
///
/// Unlike `heap_peak_mb` (Rust's global allocator only, which omits C `malloc` allocations such
/// as SQLite/DuckDB and external server processes), these figures put embedded and client/server
/// engines on the same apples-to-apples OS memory basis (RULES 2026-11-30T19:39Z).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ProcessMemory {
    pub rss_max_mb: Option<f64>,
    pub footprint_peak_mb: Option<f64>,
}

impl ProcessMemory {
    pub fn own() -> Self {
        Self {
            rss_max_mb: rss_max_mb(),
            footprint_peak_mb: footprint_peak_mb(),
        }
    }
}

/// Summarized OS memory sampled across `--server-pids` / `--server-tree`.
#[derive(Clone, Debug, PartialEq)]
pub struct ServerMemory {
    pub pids_sampled: Vec<i32>,
    pub rss_max_mb: Option<f64>,
    pub footprint_peak_mb: Option<f64>,
    pub unread_at_end: Vec<(i32, String)>,
    pub accounting: &'static str,
}

impl ServerMemory {
    pub fn to_json(&self) -> serde_json::Value {
        let unread: Vec<serde_json::Value> = self
            .unread_at_end
            .iter()
            .map(|(pid, error)| serde_json::json!({ "pid": pid, "error": error }))
            .collect();
        serde_json::json!({
            "server_pids_sampled": self.pids_sampled,
            "server_rss_max_mb": self.rss_max_mb,
            "server_footprint_peak_mb": self.footprint_peak_mb,
            "server_pids_unread_at_end": unread,
            "accounting": self.accounting,
        })
    }
}

/// Returns `true` for in-process targets whose engine runs inside `amphora-bench` itself; every
/// other target talks to an external server process.
pub fn is_embedded_target(target: &str) -> bool {
    matches!(
        target,
        "amphora" | "amphora-pg" | "turso" | "mvcc" | "sqlite" | "sqlite-tuned" | "duckdb" | "null"
    )
}

/// Server-side memory input for [`totals`].
///
/// Modeling locality explicitly prevents an external server run that omitted `--server-pids` from
/// being misreported as an embedded run's total memory.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ServerSide<'a> {
    /// In-process target with no separate server process: client memory is total memory.
    Embedded,
    /// External server target (or explicit `--server-pids` companion processes): `Some` sums
    /// client + server; `None` fails closed to `(None, None)`.
    External(Option<&'a ServerMemory>),
}

impl<'a> ServerSide<'a> {
    /// Classifies server-side memory from `target` and the optional `--server-pids` summary.
    ///
    /// Embedded targets without `--server-pids` yield `Embedded`; external targets without
    /// `--server-pids` yield `External(None)` (failing closed in [`totals`]); any run that
    /// explicitly supplied `--server-pids` yields `External(Some(server))` so those processes are
    /// summed.
    pub fn for_target(target: &str, server: Option<&'a ServerMemory>) -> Self {
        match (is_embedded_target(target), server) {
            (true, None) => Self::Embedded,
            (_, server) => Self::External(server),
        }
    }
}

/// Computes top-level total OS memory (`total_rss_max_mb` and `total_footprint_peak_mb`).
///
/// - [`ServerSide::Embedded`]: returns `client`'s own peak figures.
/// - [`ServerSide::External(Some(s))`]: sums `client + s` rounded to 0.1 MiB, returning `None`
///   for any metric missing on either side (e.g. `footprint_peak_mb` outside macOS).
/// - [`ServerSide::External(None)`]: fails closed to `(None, None)` so client-only memory is
///   never labeled as total memory for an external server target.
pub fn totals(client: ProcessMemory, server: ServerSide<'_>) -> ProcessMemory {
    match server {
        ServerSide::Embedded => client,
        ServerSide::External(None) => ProcessMemory {
            rss_max_mb: None,
            footprint_peak_mb: None,
        },
        ServerSide::External(Some(s)) => ProcessMemory {
            rss_max_mb: client
                .rss_max_mb
                .zip(s.rss_max_mb)
                .map(|(c, srv)| round_tenth(c + srv)),
            footprint_peak_mb: client
                .footprint_peak_mb
                .zip(s.footprint_peak_mb)
                .map(|(c, srv)| round_tenth(c + srv)),
        },
    }
}

/// `count` of a unit of `unit_bytes` bytes, in bytes: a peak as each system gives it.
#[cfg(any(target_os = "macos", target_os = "linux", test))]
fn to_bytes(count: u64, unit_bytes: u64) -> Option<u64> {
    count.checked_mul(unit_bytes)
}

/// The most memory this process held resident at once, in MiB, a high-water mark the kernel keeps
/// (no peak between samples missed); none where the system doesn't say.
/// - Linux: `VmHWM` (proc(5)), this program's image alone, which the suite's `forget_peaks` resets
///   (`clear_refs` 5). Not `getrusage`'s `ru_maxrss`: exec carries the launching image's
///   high-water mark into it (fs/exec.c, `exec_mmap`: `setmax_mm_hiwater_rss(&tsk->signal->maxrss,
///   old_mm)`), so a bench started by `cargo run` or a vfork'ing driver would report its launcher's
///   peak, and `clear_refs` doesn't reset it.
/// - macOS: `getrusage`'s `ru_maxrss` (exec gives the program a new address map, so the launcher's
///   isn't in it); it can't be reset, so it spans the process's life, load included.
pub fn rss_max_mb() -> Option<f64> {
    peak_rss_bytes().map(mib)
}

#[cfg(target_os = "linux")]
fn peak_rss_bytes() -> Option<u64> {
    read(Pid::own()?).ok().map(|r| r.rss_bytes)
}

#[cfg(target_os = "macos")]
fn peak_rss_bytes() -> Option<u64> {
    to_bytes(u64::try_from(rusage::max_rss()?).ok()?, rusage::UNIT_BYTES)
}

#[cfg(target_os = "windows")]
fn peak_rss_bytes() -> Option<u64> {
    platform::read_own().map(|s| s.peak_working_set_bytes)
}

#[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
fn peak_rss_bytes() -> Option<u64> {
    None
}

/// This process's lifetime peak physical footprint in MiB (macOS's
/// `ri_lifetime_max_phys_footprint`); none elsewhere.
#[cfg(target_os = "macos")]
pub fn footprint_peak_mb() -> Option<f64> {
    read(Pid::own()?).ok()?.footprint_peak_bytes.map(mib)
}

#[cfg(not(target_os = "macos"))]
pub fn footprint_peak_mb() -> Option<f64> {
    None
}

/// This process's resident set now, in MiB (macOS's `ri_resident_size`, Linux's `VmRSS`); none
/// where the system doesn't say.
pub fn rss_now_mb() -> Option<f64> {
    rss_now_bytes().map(mib)
}

#[cfg(target_os = "macos")]
fn rss_now_bytes() -> Option<u64> {
    read(Pid::own()?).ok().map(|r| r.rss_bytes)
}

#[cfg(target_os = "linux")]
fn rss_now_bytes() -> Option<u64> {
    let pid = Pid::own()?;
    let status = std::fs::read(format!("/proc/{pid}/status")).ok()?;
    linux_status_bytes(&status, pid, "VmRSS:").ok()
}

#[cfg(target_os = "windows")]
fn rss_now_bytes() -> Option<u64> {
    platform::read_own().map(|s| s.working_set_bytes)
}

#[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
fn rss_now_bytes() -> Option<u64> {
    None
}

#[cfg(target_os = "macos")]
mod rusage {
    use std::ffi::{c_int, c_long};

    /// The bytes of `ru_maxrss`'s unit on macOS (getrusage(2): "the maximum resident set size
    /// utilized (in bytes)"; Linux's counts kilobytes).
    pub const UNIT_BYTES: u64 = 1;

    /// `struct timeval` (`<sys/_types/_timeval.h>`: a `long`, then an `int32_t`).
    #[repr(C)]
    pub struct Timeval {
        _sec: c_long,
        _usec: i32,
    }

    /// `struct rusage` (`<sys/resource.h>`): two times, then fourteen `long`s, `ru_maxrss` first.
    #[repr(C)]
    pub struct Rusage {
        _utime: Timeval,
        _stime: Timeval,
        pub ru_maxrss: c_long,
        _rest: [c_long; 13],
    }

    /// `RUSAGE_SELF` (`<sys/resource.h>`).
    const RUSAGE_SELF: c_int = 0;

    unsafe extern "C" {
        fn getrusage(who: c_int, usage: *mut Rusage) -> c_int;
    }

    pub fn max_rss() -> Option<c_long> {
        let mut usage = Rusage {
            _utime: Timeval { _sec: 0, _usec: 0 },
            _stime: Timeval { _sec: 0, _usec: 0 },
            ru_maxrss: 0,
            _rest: [0; 13],
        };
        // SAFETY: `usage` is a live, writable `struct rusage` of `<sys/resource.h>`'s layout
        // (`rusage_layout_matches_the_system_headers` checks it against the C compiler's).
        let done = unsafe { getrusage(RUSAGE_SELF, &mut usage) };
        if done == 0 {
            Some(usage.ru_maxrss)
        } else {
            None
        }
    }
}

/// A process's memory: macOS's `proc_pid_rusage`, Linux's `/proc/<pid>/status`.
pub fn read(pid: Pid) -> Result<Reading, ReadError> {
    platform::read(pid)
}

/// Shared VM objects mapped by one macOS process (`PROC_PIDREGIONPATHINFO`), keyed by kernel
/// `pri_obj_id` with maximum resident bytes per object in that process.
#[cfg(any(target_os = "macos", test))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct MacSharedObjects {
    /// All shared regions (`SM_SHARED | SM_TRUESHARED | SM_SHARED_ALIASED`), both anonymous and
    /// file-backed — each is included in XNU's `ri_resident_size`.
    all_shared: HashMap<u64, u64>,
    /// Anonymous / unbacked shared regions (`vip_path[0] == 0`, e.g. PostgreSQL `MAP_SHARED |
    /// MAP_ANON` `shared_buffers`), which XNU charges to `ri_phys_footprint` and
    /// `ri_lifetime_max_phys_footprint` (clean file-backed `MAP_SHARED` is excluded).
    anon_shared: HashMap<u64, u64>,
}

/// Excess duplicate bytes counted across multiple processes sharing the same kernel `obj_id`:
/// for each object mapped by `k >= 2` processes with resident bytes `r_1..r_k`, returns
/// `sum(r_i) - max(r_i)`.
#[cfg(any(target_os = "macos", test))]
fn shared_duplicate_bytes<'a>(per_pid: impl Iterator<Item = &'a HashMap<u64, u64>>) -> u64 {
    let mut totals: HashMap<u64, (usize, u64, u64)> = HashMap::new();
    for map in per_pid {
        for (&obj_id, &bytes) in map {
            let entry = totals.entry(obj_id).or_insert((0, 0, 0));
            entry.0 = entry.0.saturating_add(1);
            entry.1 = entry.1.saturating_add(bytes);
            entry.2 = entry.2.max(bytes);
        }
    }
    totals
        .values()
        .filter(|(count, _, _)| *count >= 2)
        .fold(0u64, |acc, (_, sum, max)| {
            acc.saturating_add(sum.saturating_sub(*max))
        })
}

/// Aggregates macOS per-PID readings into one deduplicated group reading.
#[cfg(any(target_os = "macos", test))]
fn aggregate_macos_group(
    samples: &[(Reading, Option<MacSharedObjects>)],
) -> Option<(Reading, &'static str)> {
    if samples.is_empty() {
        return None;
    }
    if samples.len() == 1 {
        return Some((samples[0].0, "single_pid"));
    }
    let rss_sum = samples
        .iter()
        .try_fold(0u64, |sum, (r, _)| sum.checked_add(r.rss_bytes))?;
    let fp_sum = samples
        .iter()
        .try_fold(0u64, |sum, (r, _)| sum.checked_add(r.footprint_peak_bytes?));
    let with_regions = samples.iter().filter(|(_, m)| m.is_some()).count();
    if with_regions >= 2 {
        let rss_dup = shared_duplicate_bytes(
            samples
                .iter()
                .filter_map(|(_, m)| m.as_ref().map(|s| &s.all_shared)),
        );
        let fp_dup = shared_duplicate_bytes(
            samples
                .iter()
                .filter_map(|(_, m)| m.as_ref().map(|s| &s.anon_shared)),
        );
        return Some((
            Reading {
                rss_bytes: rss_sum.saturating_sub(rss_dup),
                footprint_peak_bytes: fp_sum.map(|s| s.saturating_sub(fp_dup)),
            },
            "macos_vm_regions_dedup",
        ));
    }
    Some((
        Reading {
            rss_bytes: rss_sum,
            footprint_peak_bytes: fp_sum,
        },
        "sum_fallback",
    ))
}

#[cfg(target_os = "macos")]
mod platform {
    use super::{MacSharedObjects, Pid, ReadError, Reading};
    use std::collections::{HashSet, VecDeque};
    use std::ffi::{c_int, c_long, c_void};

    /// `struct rusage_info_v4` (`<sys/resource.h>`): a 16-byte UUID, then 35 `uint64_t`s, of which
    /// the bench reads `ri_resident_size` (the 7th) and `ri_lifetime_max_phys_footprint` (the 29th).
    #[repr(C)]
    pub struct RusageInfoV4 {
        _ri_uuid: [u8; 16],
        /// `ri_user_time` to `ri_wired_size`.
        _before_resident: [u64; 6],
        pub ri_resident_size: u64,
        /// `ri_phys_footprint` to `ri_logical_writes`.
        _before_lifetime_max: [u64; 21],
        pub ri_lifetime_max_phys_footprint: u64,
        /// `ri_instructions` to `ri_runnable_time`.
        _after_lifetime_max: [u64; 6],
    }

    /// `struct proc_regioninfo` (`<sys/proc_info.h>`): 96 bytes, 8-byte aligned.
    #[repr(C)]
    pub struct ProcRegionInfo {
        pub pri_protection: u32,
        pub pri_max_protection: u32,
        pub pri_inheritance: u32,
        pub pri_flags: u32,
        pub pri_offset: u64,
        pub pri_behavior: u32,
        pub pri_user_wired_count: u32,
        pub pri_user_tag: u32,
        pub pri_pages_resident: u32,
        pub pri_pages_shared_now_private: u32,
        pub pri_pages_swapped_out: u32,
        pub pri_pages_dirtied: u32,
        pub pri_ref_count: u32,
        pub pri_shadow_depth: u32,
        pub pri_share_mode: u32,
        pub pri_private_pages_resident: u32,
        pub pri_shared_pages_resident: u32,
        pub pri_obj_id: u64,
        pub pri_address: u64,
        pub pri_size: u64,
    }

    /// `struct proc_regionwithpathinfo` (`<sys/proc_info.h>`): `proc_regioninfo` (96 bytes),
    /// `vnode_info` (152 bytes), then `vip_path` (`MAXPATHLEN = 1024` bytes) = 1272 bytes total.
    #[repr(C)]
    pub struct ProcRegionWithPathInfo {
        pub prp_prinfo: ProcRegionInfo,
        _prp_vi: [u8; 152],
        pub vip_path: [u8; 1024],
    }

    /// `RUSAGE_INFO_V4` (`<sys/resource.h>`).
    const RUSAGE_INFO_V4: c_int = 4;
    /// `PROC_PIDREGIONPATHINFO` (`<sys/proc_info.h>`).
    pub const PROC_PIDREGIONPATHINFO: c_int = 8;
    /// VM region share modes (`<mach/vm_region.h>`).
    pub const SM_SHARED: u32 = 4;
    pub const SM_TRUESHARED: u32 = 5;
    pub const SM_SHARED_ALIASED: u32 = 7;
    /// `_SC_PAGESIZE` on Darwin (`<unistd.h>`).
    const SC_PAGESIZE: c_int = 29;
    /// Darwin `PID_MAX` (`<sys/proc_internal.h>`): upper bound for iterative tree discovery.
    const DARWIN_PID_MAX: usize = 99_999;

    unsafe extern "C" {
        fn proc_pid_rusage(pid: c_int, flavor: c_int, buffer: *mut RusageInfoV4) -> c_int;
        fn proc_pidinfo(
            pid: c_int,
            flavor: c_int,
            arg: u64,
            buffer: *mut c_void,
            buffersize: c_int,
        ) -> c_int;
        fn proc_listchildpids(ppid: c_int, buffer: *mut c_void, buffersize: c_int) -> c_int;
        fn sysconf(name: c_int) -> c_long;
    }

    fn page_size_bytes() -> Option<u64> {
        // SAFETY: `sysconf(_SC_PAGESIZE)` has no pointer arguments and is thread-safe.
        let ps = unsafe { sysconf(SC_PAGESIZE) };
        u64::try_from(ps).ok().filter(|&n| n > 0)
    }

    pub fn read(pid: Pid) -> Result<Reading, ReadError> {
        let mut info = RusageInfoV4 {
            _ri_uuid: [0; 16],
            _before_resident: [0; 6],
            ri_resident_size: 0,
            _before_lifetime_max: [0; 21],
            ri_lifetime_max_phys_footprint: 0,
            _after_lifetime_max: [0; 6],
        };
        // SAFETY: `info` is a live, writable `struct rusage_info_v4` matching `<sys/resource.h>`
        // (verified against the C compiler in `rusage_layout_matches_the_system_headers`).
        let done = unsafe { proc_pid_rusage(pid.0, RUSAGE_INFO_V4, &mut info) };
        if done != 0 {
            let error = std::io::Error::last_os_error();
            return Err(if error.raw_os_error() == Some(super::ESRCH) {
                ReadError::NoProcess(pid)
            } else {
                ReadError::Refused {
                    pid,
                    why: error.to_string(),
                }
            });
        }
        Ok(Reading {
            rss_bytes: info.ri_resident_size,
            footprint_peak_bytes: Some(info.ri_lifetime_max_phys_footprint),
        })
    }

    pub fn read_shared_objects(pid: Pid) -> Option<MacSharedObjects> {
        let page_bytes = page_size_bytes()?;
        let buf_len = c_int::try_from(std::mem::size_of::<ProcRegionWithPathInfo>()).ok()?;
        let mut objects = MacSharedObjects::default();
        let mut addr: u64 = 0;
        let mut saw_any = false;
        loop {
            // SAFETY: `ProcRegionWithPathInfo` is plain integer/byte fields; all-zeroes is valid.
            let mut rpi: ProcRegionWithPathInfo = unsafe { std::mem::zeroed() };
            // SAFETY: `rpi` is a live, writable `struct proc_regionwithpathinfo` matching
            // `<sys/proc_info.h>` (verified against the C compiler in
            // `rusage_layout_matches_the_system_headers`).
            let ret = unsafe {
                proc_pidinfo(
                    pid.0,
                    PROC_PIDREGIONPATHINFO,
                    addr,
                    (&raw mut rpi).cast::<c_void>(),
                    buf_len,
                )
            };
            if ret <= 0 {
                break;
            }
            saw_any = true;
            let ri = &rpi.prp_prinfo;
            if matches!(
                ri.pri_share_mode,
                SM_SHARED | SM_TRUESHARED | SM_SHARED_ALIASED
            ) && ri.pri_pages_resident > 0
                && let Some(res_bytes) = u64::from(ri.pri_pages_resident).checked_mul(page_bytes)
            {
                let entry = objects.all_shared.entry(ri.pri_obj_id).or_insert(0);
                *entry = (*entry).max(res_bytes);
                if rpi.vip_path[0] == 0 {
                    let a_entry = objects.anon_shared.entry(ri.pri_obj_id).or_insert(0);
                    *a_entry = (*a_entry).max(res_bytes);
                }
            }
            let Some(next) = ri.pri_address.checked_add(ri.pri_size) else {
                break;
            };
            if next <= addr {
                break;
            }
            addr = next;
        }
        if saw_any { Some(objects) } else { None }
    }

    fn list_direct_children(ppid: Pid) -> Vec<Pid> {
        // SAFETY: NULL buffer with size 0 queries the current child PID count from libproc.
        let count = unsafe { proc_listchildpids(ppid.0, std::ptr::null_mut(), 0) };
        if count <= 0 {
            return Vec::new();
        }
        let Ok(cap) = usize::try_from(count).map(|n| n.saturating_mul(2).clamp(1, DARWIN_PID_MAX))
        else {
            return Vec::new();
        };
        let mut buf: Vec<c_int> = vec![0; cap];
        let Ok(byte_len) = c_int::try_from(cap.saturating_mul(std::mem::size_of::<c_int>())) else {
            return Vec::new();
        };
        // SAFETY: `buf` is a live writable slice of `cap` `c_int`s with byte length `byte_len`.
        let got =
            unsafe { proc_listchildpids(ppid.0, buf.as_mut_ptr().cast::<c_void>(), byte_len) };
        if got <= 0 {
            return Vec::new();
        }
        let n = usize::try_from(got).unwrap_or(0).min(buf.len());
        buf.into_iter()
            .take(n)
            .filter(|&p| p > 0)
            .map(Pid)
            .collect()
    }

    /// Iteratively discovers `roots` plus all live descendant PIDs (excluding `exclude`).
    pub fn discover_tree(roots: &[Pid], exclude: Option<Pid>) -> Vec<Pid> {
        let mut seen: HashSet<Pid> = HashSet::new();
        let mut queue: VecDeque<Pid> = VecDeque::new();
        let mut out: Vec<Pid> = Vec::new();
        for &root in roots {
            if seen.insert(root) {
                queue.push_back(root);
                if exclude != Some(root) {
                    out.push(root);
                }
            }
        }
        while let Some(ppid) = queue.pop_front() {
            if seen.len() >= DARWIN_PID_MAX {
                break;
            }
            for child in list_direct_children(ppid) {
                if seen.insert(child) {
                    queue.push_back(child);
                    if exclude != Some(child) {
                        out.push(child);
                    }
                }
            }
        }
        out
    }

    #[derive(Clone, Debug)]
    pub struct PidSample {
        pub reading: Reading,
        pub shared: Option<MacSharedObjects>,
    }

    pub fn sample_pid(pid: Pid, need_regions: bool) -> Result<PidSample, ReadError> {
        let reading = read(pid)?;
        let shared = if need_regions {
            read_shared_objects(pid)
        } else {
            None
        };
        Ok(PidSample { reading, shared })
    }

    pub fn aggregate_samples(samples: &[PidSample]) -> Option<(Reading, &'static str)> {
        let pairs: Vec<(Reading, Option<MacSharedObjects>)> = samples
            .iter()
            .map(|s| (s.reading, s.shared.clone()))
            .collect();
        super::aggregate_macos_group(&pairs)
    }
}

/// `ESRCH`, no such process: 3 on macOS (`<sys/errno.h>`) and Linux
/// (`include/uapi/asm-generic/errno-base.h`).
#[cfg(any(target_os = "macos", target_os = "linux", test))]
const ESRCH: i32 = 3;

/// The bytes of proc(5)'s "kB" (kibibytes: `fs/proc/task_mmu.c` shifts pages by
/// `PAGE_SHIFT - 10`).
#[cfg(any(target_os = "linux", test))]
const KB_BYTES: u64 = 1024;

/// Why `/proc/<pid>/status` couldn't be read: no process if there's no `/proc/<pid>` (`ENOENT`) or
/// the process ended while it was read (`ESRCH`); any other failure is a refusal.
#[cfg(any(target_os = "linux", test))]
fn linux_read_error(error: std::io::Error, pid: Pid) -> ReadError {
    if error.kind() == std::io::ErrorKind::NotFound || error.raw_os_error() == Some(ESRCH) {
        ReadError::NoProcess(pid)
    } else {
        ReadError::Refused {
            pid,
            why: error.to_string(),
        }
    }
}

/// A process's memory from its `/proc/<pid>/status` (proc(5)): `VmHWM`, its resident set's peak.
#[cfg(any(target_os = "linux", test))]
fn parse_linux_status(bytes: &[u8], pid: Pid) -> Result<Reading, ReadError> {
    Ok(Reading {
        rss_bytes: linux_status_bytes(bytes, pid, "VmHWM:")?,
        footprint_peak_bytes: None,
    })
}

/// The figure on `key`'s line of `/proc/<pid>/status`, in bytes. The text is read lossily, a
/// process's name being any bytes (prctl(2) `PR_SET_NAME`). `State:` Z (zombie) or X (dead) is a
/// process that has ended; a live one without the line (a kernel thread has no `Vm` lines) is
/// refused, as is a figure that isn't one count of "kB".
#[cfg(any(target_os = "linux", test))]
fn linux_status_bytes(bytes: &[u8], pid: Pid, key: &str) -> Result<u64, ReadError> {
    let status = String::from_utf8_lossy(bytes);
    let refused = |why: String| ReadError::Refused { pid, why };
    let state = status
        .lines()
        .find_map(|l| l.strip_prefix("State:"))
        .and_then(|s| s.trim_start().chars().next())
        .ok_or_else(|| refused("no State: line".to_owned()))?;
    if matches!(state, 'Z' | 'X') {
        return Err(ReadError::NoProcess(pid));
    }
    let line = status
        .lines()
        .find_map(|l| l.strip_prefix(key))
        .ok_or_else(|| refused(format!("no {key} line in state {state}")))?;
    line.trim()
        .strip_suffix("kB")
        .and_then(|kb| kb.trim_end().parse::<u64>().ok())
        .and_then(|kb| to_bytes(kb, KB_BYTES))
        .ok_or_else(|| refused(format!("unreadable {key}{line}")))
}

/// Detailed Linux per-PID memory snapshot parsed from `/proc/<pid>/status` and optional
/// `/proc/<pid>/smaps_rollup` (`Pss:`, Linux 4.14+).
#[cfg(any(target_os = "linux", test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LinuxSample {
    hwm_bytes: u64,
    pss_bytes: Option<u64>,
    anon_bytes: Option<u64>,
    file_bytes: Option<u64>,
    shmem_bytes: Option<u64>,
}

/// Parses one `<key> <N> kB` line from a `/proc/<pid>/*` text file.
#[cfg(any(target_os = "linux", test))]
fn parse_proc_kib_line(text: &str, pid: Pid, key: &str) -> Result<Option<u64>, ReadError> {
    let Some(line) = text.lines().find_map(|l| l.strip_prefix(key)) else {
        return Ok(None);
    };
    line.trim()
        .strip_suffix("kB")
        .and_then(|kb| kb.trim_end().parse::<u64>().ok())
        .and_then(|kb| to_bytes(kb, KB_BYTES))
        .map(Some)
        .ok_or_else(|| ReadError::Refused {
            pid,
            why: format!("unreadable {key}{line}"),
        })
}

/// Parses `Pss:` from `/proc/<pid>/smaps_rollup` (proc(5)), in bytes.
#[cfg(any(target_os = "linux", test))]
fn parse_linux_smaps_rollup(bytes: &[u8], pid: Pid) -> Result<u64, ReadError> {
    let text = String::from_utf8_lossy(bytes);
    parse_proc_kib_line(&text, pid, "Pss:")?.ok_or_else(|| ReadError::Refused {
        pid,
        why: "no Pss: line in smaps_rollup".to_owned(),
    })
}

#[cfg(any(target_os = "linux", test))]
fn parse_linux_status_sample(
    status_bytes: &[u8],
    smaps_rollup_bytes: Option<&[u8]>,
    pid: Pid,
) -> Result<LinuxSample, ReadError> {
    let hwm_bytes = linux_status_bytes(status_bytes, pid, "VmHWM:")?;
    let status = String::from_utf8_lossy(status_bytes);
    let anon_bytes = parse_proc_kib_line(&status, pid, "RssAnon:")?;
    let file_bytes = parse_proc_kib_line(&status, pid, "RssFile:")?;
    let shmem_bytes = parse_proc_kib_line(&status, pid, "RssShmem:")?;
    let pss_bytes = smaps_rollup_bytes.and_then(|b| parse_linux_smaps_rollup(b, pid).ok());
    Ok(LinuxSample {
        hwm_bytes,
        pss_bytes,
        anon_bytes,
        file_bytes,
        shmem_bytes,
    })
}

/// Aggregates Linux per-PID snapshots without double-counting shared buffers across worker
/// processes:
/// - 1 PID: `VmHWM` (`single_pid`).
/// - Multi-PID with `smaps_rollup` `Pss:` for every PID: sum of `Pss:` (`linux_smaps_rollup_pss`,
///   counting shared pages like PostgreSQL `shared_buffers` exactly once).
/// - Multi-PID fallback when `smaps_rollup` is unreadable but `RssAnon:` + `RssShmem:` exist:
///   `sum(RssAnon) + max(RssShmem) + max(RssFile)` (`linux_status_dedup_shmem`).
/// - Final fallback: `sum(VmHWM)` (`sum_fallback`).
#[cfg(any(target_os = "linux", test))]
fn aggregate_linux_group(samples: &[LinuxSample]) -> Option<(Reading, &'static str)> {
    if samples.is_empty() {
        return None;
    }
    if samples.len() == 1 {
        return Some((
            Reading {
                rss_bytes: samples[0].hwm_bytes,
                footprint_peak_bytes: None,
            },
            "single_pid",
        ));
    }
    if samples.iter().all(|s| s.pss_bytes.is_some()) {
        let total = samples
            .iter()
            .try_fold(0u64, |sum, s| sum.checked_add(s.pss_bytes?))?;
        return Some((
            Reading {
                rss_bytes: total,
                footprint_peak_bytes: None,
            },
            "linux_smaps_rollup_pss",
        ));
    }
    if samples
        .iter()
        .all(|s| s.anon_bytes.is_some() && s.shmem_bytes.is_some())
    {
        let anon_sum = samples
            .iter()
            .try_fold(0u64, |sum, s| sum.checked_add(s.anon_bytes?))?;
        let shmem_max = samples
            .iter()
            .filter_map(|s| s.shmem_bytes)
            .max()
            .unwrap_or(0);
        let file_max = samples
            .iter()
            .filter_map(|s| s.file_bytes)
            .max()
            .unwrap_or(0);
        let total = anon_sum.checked_add(shmem_max)?.checked_add(file_max)?;
        return Some((
            Reading {
                rss_bytes: total,
                footprint_peak_bytes: None,
            },
            "linux_status_dedup_shmem",
        ));
    }
    let hwm_sum = samples
        .iter()
        .try_fold(0u64, |sum, s| sum.checked_add(s.hwm_bytes))?;
    Some((
        Reading {
            rss_bytes: hwm_sum,
            footprint_peak_bytes: None,
        },
        "sum_fallback",
    ))
}

/// Pure iterative BFS process-tree expansion over `(pid, ppid)` entries (zero runtime recursion).
#[cfg(any(target_os = "linux", test))]
fn discover_linux_descendants_from(
    roots: &[Pid],
    pid_ppids: &[(Pid, Pid)],
    exclude: Option<Pid>,
) -> Vec<Pid> {
    let mut children: HashMap<Pid, Vec<Pid>> = HashMap::new();
    for &(pid, ppid) in pid_ppids {
        children.entry(ppid).or_default().push(pid);
    }
    let mut seen: HashSet<Pid> = HashSet::new();
    let mut queue: VecDeque<Pid> = VecDeque::new();
    let mut out: Vec<Pid> = Vec::new();
    for &root in roots {
        if seen.insert(root) {
            queue.push_back(root);
            if exclude != Some(root) {
                out.push(root);
            }
        }
    }
    while let Some(ppid) = queue.pop_front() {
        if let Some(kids) = children.get(&ppid) {
            for &child in kids {
                if seen.insert(child) {
                    queue.push_back(child);
                    if exclude != Some(child) {
                        out.push(child);
                    }
                }
            }
        }
    }
    out
}

/// Windows per-PID memory snapshot (`PROCESS_MEMORY_COUNTERS_EX`).
#[cfg(any(target_os = "windows", test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WindowsSample {
    peak_working_set_bytes: u64,
    working_set_bytes: u64,
    private_bytes: u64,
}

/// Aggregates Windows per-PID snapshots: single PID uses `PeakWorkingSetSize`; multi-PID sums
/// `PrivateUsage` across workers and adds `max(WorkingSetSize - PrivateUsage)` once so shared
/// sections are not multiplied across worker processes.
#[cfg(any(target_os = "windows", test))]
fn aggregate_windows_group(samples: &[WindowsSample]) -> Option<(Reading, &'static str)> {
    if samples.is_empty() {
        return None;
    }
    if samples.len() == 1 {
        return Some((
            Reading {
                rss_bytes: samples[0].peak_working_set_bytes,
                footprint_peak_bytes: None,
            },
            "single_pid",
        ));
    }
    let private_sum = samples
        .iter()
        .try_fold(0u64, |sum, s| sum.checked_add(s.private_bytes))?;
    let shared_max = samples
        .iter()
        .map(|s| s.working_set_bytes.saturating_sub(s.private_bytes))
        .max()
        .unwrap_or(0);
    Some((
        Reading {
            rss_bytes: private_sum.checked_add(shared_max)?,
            footprint_peak_bytes: None,
        },
        "windows_private_plus_max_shared",
    ))
}

#[cfg(target_os = "linux")]
mod platform {
    use super::{LinuxSample, Pid, ReadError, Reading};

    pub type PidSample = LinuxSample;

    pub fn read(pid: Pid) -> Result<Reading, ReadError> {
        let status = std::fs::read(format!("/proc/{pid}/status"))
            .map_err(|error| super::linux_read_error(error, pid))?;
        super::parse_linux_status(&status, pid)
    }

    pub fn sample_pid(pid: Pid, need_pss: bool) -> Result<PidSample, ReadError> {
        let status = std::fs::read(format!("/proc/{pid}/status"))
            .map_err(|error| super::linux_read_error(error, pid))?;
        let smaps = if need_pss {
            std::fs::read(format!("/proc/{pid}/smaps_rollup")).ok()
        } else {
            None
        };
        super::parse_linux_status_sample(&status, smaps.as_deref(), pid)
    }

    pub fn aggregate_samples(samples: &[PidSample]) -> Option<(Reading, &'static str)> {
        super::aggregate_linux_group(samples)
    }

    pub fn discover_tree(roots: &[Pid], exclude: Option<Pid>) -> Vec<Pid> {
        let mut pairs: Vec<(Pid, Pid)> = Vec::new();
        if let Ok(entries) = std::fs::read_dir("/proc") {
            for entry in entries.flatten() {
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                let Ok(pid) = name.parse::<i32>().filter(|&n| n > 0) else {
                    continue;
                };
                let Ok(status) = std::fs::read(format!("/proc/{pid}/status")) else {
                    continue;
                };
                let text = String::from_utf8_lossy(&status);
                if let Some(ppid) = text
                    .lines()
                    .find_map(|l| l.strip_prefix("PPid:"))
                    .and_then(|v| v.trim().parse::<i32>().ok())
                    .filter(|&n| n > 0)
                {
                    pairs.push((Pid(pid), Pid(ppid)));
                }
            }
        }
        super::discover_linux_descendants_from(roots, &pairs, exclude)
    }
}

#[cfg(target_os = "windows")]
mod platform {
    use super::{Pid, ReadError, Reading, WindowsSample};
    use std::ffi::c_void;

    pub type PidSample = WindowsSample;

    const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;

    #[repr(C)]
    struct ProcessMemoryCountersEx {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
        private_usage: usize,
    }

    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
        fn OpenProcess(access: u32, inherit: i32, pid: u32) -> *mut c_void;
        fn CloseHandle(handle: *mut c_void) -> i32;
        fn K32GetProcessMemoryInfo(
            process: *mut c_void,
            counters: *mut ProcessMemoryCountersEx,
            cb: u32,
        ) -> i32;
    }

    fn read_handle(handle: *mut c_void) -> Option<WindowsSample> {
        let cb = u32::try_from(std::mem::size_of::<ProcessMemoryCountersEx>()).ok()?;
        let mut counters = ProcessMemoryCountersEx {
            cb,
            page_fault_count: 0,
            peak_working_set_size: 0,
            working_set_size: 0,
            quota_peak_paged_pool_usage: 0,
            quota_paged_pool_usage: 0,
            quota_peak_non_paged_pool_usage: 0,
            quota_non_paged_pool_usage: 0,
            pagefile_usage: 0,
            peak_pagefile_usage: 0,
            private_usage: 0,
        };
        // SAFETY: `counters` is a live writable `PROCESS_MEMORY_COUNTERS_EX` with `cb` initialized.
        let ok = unsafe { K32GetProcessMemoryInfo(handle, &raw mut counters, cb) };
        if ok == 0 {
            return None;
        }
        Some(WindowsSample {
            peak_working_set_bytes: u64::try_from(counters.peak_working_set_size).ok()?,
            working_set_bytes: u64::try_from(counters.working_set_size).ok()?,
            private_bytes: u64::try_from(counters.private_usage).ok()?,
        })
    }

    pub fn read_own() -> Option<WindowsSample> {
        // SAFETY: `GetCurrentProcess()` returns the pseudo-handle for this process.
        let handle = unsafe { GetCurrentProcess() };
        read_handle(handle)
    }

    pub fn sample_pid(pid: Pid, _multi: bool) -> Result<PidSample, ReadError> {
        let raw_pid = u32::try_from(pid.0).map_err(|_| ReadError::Refused {
            pid,
            why: "invalid Windows PID".to_owned(),
        })?;
        // SAFETY: Win32 `OpenProcess` with read-only `PROCESS_QUERY_LIMITED_INFORMATION`.
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, raw_pid) };
        if handle.is_null() {
            let err = std::io::Error::last_os_error();
            return Err(ReadError::Refused {
                pid,
                why: err.to_string(),
            });
        }
        let sample = read_handle(handle);
        // SAFETY: `handle` was returned non-null by `OpenProcess` above.
        unsafe {
            CloseHandle(handle);
        }
        sample.ok_or_else(|| ReadError::Refused {
            pid,
            why: std::io::Error::last_os_error().to_string(),
        })
    }

    pub fn read(pid: Pid) -> Result<Reading, ReadError> {
        let s = sample_pid(pid, false)?;
        Ok(Reading {
            rss_bytes: s.peak_working_set_bytes,
            footprint_peak_bytes: None,
        })
    }

    pub fn aggregate_samples(samples: &[PidSample]) -> Option<(Reading, &'static str)> {
        super::aggregate_windows_group(samples)
    }

    pub fn discover_tree(roots: &[Pid], exclude: Option<Pid>) -> Vec<Pid> {
        roots
            .iter()
            .copied()
            .filter(|&p| exclude != Some(p))
            .collect()
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
mod platform {
    use super::{Pid, ReadError, Reading};

    #[derive(Clone, Copy)]
    pub struct PidSample(pub Reading);

    pub fn read(pid: Pid) -> Result<Reading, ReadError> {
        Err(ReadError::Refused {
            pid,
            why: "this platform has no reading (macOS, Linux, and Windows do)".to_owned(),
        })
    }

    pub fn sample_pid(pid: Pid, _multi: bool) -> Result<PidSample, ReadError> {
        read(pid).map(PidSample)
    }

    pub fn aggregate_samples(_samples: &[PidSample]) -> Option<(Reading, &'static str)> {
        None
    }

    pub fn discover_tree(roots: &[Pid], exclude: Option<Pid>) -> Vec<Pid> {
        roots
            .iter()
            .copied()
            .filter(|&p| exclude != Some(p))
            .collect()
    }
}

/// The servers' memory over a run (`--server-pids` / `--server-tree`): deduplicates shared
/// memory across multi-process servers (such as PostgreSQL 19 `shared_buffers`) on macOS
/// (`PROC_PIDREGIONPATHINFO`), Linux (`smaps_rollup` `Pss:` / `RssAnon + max(RssShmem)`), and
/// Windows (`PrivateUsage + max(shared)`), and tracks the peak group total across start,
/// intermediate [`Servers::sample`] calls, and finish.
pub struct Servers {
    scope: ServerScope,
    order: Vec<Pid>,
    snapshots: BTreeMap<Pid, platform::PidSample>,
    high_group: Reading,
    accounting: &'static str,
    unread_at_end: Vec<(i32, String)>,
}

impl Servers {
    /// Reads every server once via `--server-pids` (exact PID list).
    #[cfg(test)]
    pub fn start(pids: &ServerPids) -> Result<Self, ReadError> {
        Self::start_scope(&ServerScope::Exact(pids.clone()))
    }

    /// Reads every server once: an explicitly listed root/target pid that can't be read at start
    /// is refused, since a run naming a process it can't measure would report a total missing it.
    pub fn start_scope(scope: &ServerScope) -> Result<Self, ReadError> {
        let roots = scope.roots();
        let pids = if scope.is_tree() {
            #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
            let own = Pid::own();
            #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
            let own = None;
            platform::discover_tree(roots, own)
        } else {
            roots.to_vec()
        };
        let multi = pids.len() > 1;
        let mut order = Vec::with_capacity(pids.len());
        let mut snapshots = BTreeMap::new();
        for &pid in &pids {
            let is_root = roots.contains(&pid);
            match platform::sample_pid(pid, multi) {
                Ok(sample) => {
                    order.push(pid);
                    snapshots.insert(pid, sample);
                }
                Err(e) if is_root => return Err(e),
                Err(_) => {}
            }
        }
        let active: Vec<platform::PidSample> = order
            .iter()
            .filter_map(|p| snapshots.get(p).cloned())
            .collect();
        let (high_group, accounting) = platform::aggregate_samples(&active).unwrap_or((
            Reading {
                rss_bytes: 0,
                footprint_peak_bytes: None,
            },
            "sum_fallback",
        ));
        Ok(Self {
            scope: scope.clone(),
            order,
            snapshots,
            high_group,
            accounting,
            unread_at_end: Vec::new(),
        })
    }

    /// Refreshes all tracked server PIDs (discovering newly forked descendants in
    /// [`ServerScope::Tree`] mode) and updates the group high-water mark.
    pub fn sample(&mut self) {
        self.refresh(false);
    }

    fn refresh(&mut self, record_unread: bool) {
        if self.scope.is_tree() {
            #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
            let own = Pid::own();
            #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
            let own = None;
            for pid in platform::discover_tree(self.scope.roots(), own) {
                if !self.order.contains(&pid) {
                    self.order.push(pid);
                }
            }
        }
        let multi = self.order.len() > 1;
        if record_unread {
            self.unread_at_end.clear();
        }
        let mut current: Vec<platform::PidSample> = Vec::with_capacity(self.order.len());
        for &pid in &self.order {
            match platform::sample_pid(pid, multi) {
                Ok(sample) => {
                    self.snapshots.insert(pid, sample.clone());
                    current.push(sample);
                }
                Err(e) => {
                    if let Some(prev) = self.snapshots.get(&pid) {
                        current.push(prev.clone());
                        if record_unread {
                            self.unread_at_end.push((pid.0, e.to_string()));
                        }
                    }
                }
            }
        }
        if let Some((group_now, accounting)) = platform::aggregate_samples(&current) {
            self.high_group = self.high_group.highest(group_now);
            self.accounting = accounting;
        }
    }

    /// Reads every server again and returns the typed memory summary: a server that ended (or
    /// can't be read) since the start keeps its last snapshot in the group aggregate and is
    /// recorded in `unread_at_end`.
    pub fn finish_summary(mut self) -> ServerMemory {
        self.refresh(true);
        let pids_sampled: Vec<i32> = self
            .order
            .iter()
            .filter(|p| self.snapshots.contains_key(p))
            .map(|p| p.0)
            .collect();
        ServerMemory {
            pids_sampled,
            rss_max_mb: Some(mib(self.high_group.rss_bytes)),
            footprint_peak_mb: self.high_group.footprint_peak_bytes.map(mib),
            unread_at_end: self.unread_at_end,
            accounting: self.accounting,
        }
    }

    /// Reads every server again and reports the sums as JSON.
    #[cfg(test)]
    pub fn finish(self) -> serde_json::Value {
        self.finish_summary().to_json()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 3 MiB as each system writes its peak: Darwin's `ru_maxrss` in bytes, Linux's `VmHWM` in kB.
    #[test]
    fn peaks_read_bytes_on_darwin_and_kib_on_linux() {
        #[cfg(target_os = "macos")]
        assert_eq!(to_bytes(3_145_728, rusage::UNIT_BYTES), Some(3_145_728));
        assert_eq!(to_bytes(3072, KB_BYTES), Some(3_145_728));
        assert_eq!(to_bytes(3_145_728, 1), Some(3_145_728));
        assert_eq!(to_bytes(3072, 1024), Some(3_145_728));
        assert_eq!(mib(3_145_728), 3.0);
        assert_eq!(to_bytes(u64::MAX, 1024), None);
    }

    #[test]
    fn server_pids_parse_positive_distinct_ids_and_refuse_the_rest() {
        assert_eq!(
            ServerPids::parse("41, 7,1093"),
            Ok(ServerPids(vec![Pid(41), Pid(7), Pid(1093)]))
        );
        for bad in ["", "12,", "abc", "0", "-5", "4294967296", "3;4"] {
            assert!(
                matches!(ServerPids::parse(bad), Err(PidsError::NotAPid(_))),
                "{bad:?}"
            );
        }
        assert_eq!(ServerPids::parse("8,9,8"), Err(PidsError::Repeated(Pid(8))));
    }

    /// Boundaries of `--server-pids`: one past `pid_t`'s largest value, an empty entry at either
    /// end or between two, and an entry of blanks are each refused, never read as a pid.
    #[test]
    fn server_pids_refuse_out_of_range_empty_and_blank_entries() {
        assert_eq!(
            ServerPids::parse("2147483647"),
            Ok(ServerPids(vec![Pid(i32::MAX)]))
        );
        for (bad, entry) in [
            ("2147483648", "2147483648"),
            (",12", ""),
            ("12,,34", ""),
            ("   ", "   "),
        ] {
            assert_eq!(
                ServerPids::parse(bad),
                Err(PidsError::NotAPid(entry.to_owned())),
                "{bad:?}"
            );
        }
    }

    /// proc(5)'s `/proc/<pid>/status`, cut to the lines around the ones the bench reads.
    fn linux_status(name: &[u8], state: &str, hwm: Option<&str>) -> Vec<u8> {
        let mut text = b"Name:\t".to_vec();
        text.extend_from_slice(name);
        text.extend_from_slice(format!("\nUmask:\t0022\nState:\t{state}\nTgid:\t7\n").as_bytes());
        if let Some(hwm) = hwm {
            text.extend_from_slice(
                format!("VmPeak:\t   10240 kB\nVmHWM:\t{hwm}\nVmRSS:\t    1024 kB\n").as_bytes(),
            );
        }
        text.extend_from_slice(b"Threads:\t1\n");
        text
    }

    /// A process names itself any bytes (prctl(2) `PR_SET_NAME`), so a `Name:` that isn't UTF-8
    /// still reads: 2,048 kB is 2 MiB.
    #[test]
    fn a_linux_status_reads_vmhwm_in_kib_whatever_the_name() {
        assert_eq!(
            parse_linux_status(
                &linux_status(b"\xff\xfe-odd", "S (sleeping)", Some("    2048 kB")),
                Pid(7)
            )
            .unwrap(),
            Reading {
                rss_bytes: 2_097_152,
                footprint_peak_bytes: None
            }
        );
    }

    /// A `VmHWM:` figure without its one "kB", with two, negative or past `u64` bytes is refused.
    #[test]
    fn a_linux_status_refuses_a_figure_that_is_not_kib() {
        for bad in [
            "    12",
            "    12 kBkB",
            "    kB",
            "   -12 kB",
            "    18446744073709551615 kB",
        ] {
            assert!(
                matches!(
                    parse_linux_status(&linux_status(b"x", "R (running)", Some(bad)), Pid(7)),
                    Err(ReadError::Refused { pid: Pid(7), .. })
                ),
                "{bad:?}"
            );
        }
    }

    /// A zombie or a dead process has ended: no process. A kernel thread (kthreadd, pid 2) is alive
    /// with no memory of its own, so no `Vm` lines: refused, not taken for an ended process.
    #[test]
    fn a_linux_status_tells_an_ended_process_from_a_kernel_thread() {
        for ended in ["Z (zombie)", "X (dead)"] {
            assert!(
                matches!(
                    parse_linux_status(&linux_status(b"x", ended, None), Pid(7)),
                    Err(ReadError::NoProcess(Pid(7)))
                ),
                "{ended}"
            );
        }
        assert!(matches!(
            parse_linux_status(&linux_status(b"kthreadd", "S (sleeping)", None), Pid(2)),
            Err(ReadError::Refused { pid: Pid(2), .. })
        ));
    }

    /// A pid with no process fails the read with `ENOENT` (no `/proc/<pid>`) or, ending while it
    /// is read, `ESRCH`; both are no process. Any other failure is refused.
    #[test]
    fn a_linux_status_read_failure_tells_a_gone_process_from_a_refusal() {
        assert!(matches!(
            linux_read_error(std::io::ErrorKind::NotFound.into(), Pid(7)),
            ReadError::NoProcess(Pid(7))
        ));
        assert!(matches!(
            linux_read_error(std::io::Error::from_raw_os_error(3), Pid(7)),
            ReadError::NoProcess(Pid(7))
        ));
        assert!(matches!(
            linux_read_error(std::io::ErrorKind::PermissionDenied.into(), Pid(7)),
            ReadError::Refused { pid: Pid(7), .. }
        ));
    }

    /// A server that ends during the run keeps its start's reading in the sums and is named under
    /// `server_pids_unread_at_end`; the run isn't refused for it.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn a_server_that_ends_during_the_run_is_named_and_keeps_its_start_reading() {
        let mut child = std::process::Command::new("cat")
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let pid = Pid(i32::try_from(child.id()).unwrap());
        let servers = Servers::start(&ServerPids(vec![pid])).unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
        let report = servers.finish();
        assert_eq!(report["server_pids_sampled"], serde_json::json!([pid.0]));
        assert!(report["server_rss_max_mb"].as_f64().is_some());
        assert_eq!(
            report["server_pids_unread_at_end"],
            serde_json::json!([{ "pid": pid.0, "error": ReadError::NoProcess(pid).to_string() }])
        );
    }

    /// A live reading of this process rises when it touches a buffer bigger than its peak so far:
    /// both peaks are real, kernel-kept figures, not nulls or constants.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn own_peaks_are_positive_and_rise_with_a_touched_buffer() {
        let rss_before = rss_max_mb().unwrap();
        assert!(rss_before > 0.0);
        let footprint_before = footprint_peak_mb();
        assert_eq!(footprint_before.is_some(), cfg!(target_os = "macos"));
        let peak_before = rss_before.max(footprint_before.unwrap_or(0.0));
        // Bigger than either peak so far, so the peaks must rise past it once every page is dirty.
        let bytes = (peak_before as usize + 1) << 20;
        let mut buffer = vec![0u8; bytes];
        buffer.fill(1);
        std::hint::black_box(&buffer);
        let rss_after = rss_max_mb().unwrap();
        assert!(rss_after > rss_before, "{rss_after} > {rss_before}");
        assert!(rss_after >= mib(bytes as u64), "{rss_after} >= buffer");
        if let Some(before) = footprint_before {
            let after = footprint_peak_mb().unwrap();
            assert!(after > before, "{after} > {before}");
            assert!(after >= mib(bytes as u64), "{after} >= buffer");
        }
        drop(buffer);
    }

    /// This process's resident set now is a real figure: positive, no more than its peak, and
    /// holding a buffer just touched that is bigger than the whole resident set was before it.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn own_resident_set_now_holds_a_touched_buffer() {
        let before = rss_now_mb().unwrap();
        assert!(before > 0.0);
        let bytes = (before as usize + 1) << 20;
        let mut buffer = vec![0u8; bytes];
        buffer.fill(1);
        std::hint::black_box(&buffer);
        let now = rss_now_mb().unwrap();
        assert!(now >= mib(bytes as u64), "{now} >= buffer");
        assert!(now <= rss_max_mb().unwrap(), "{now} <= peak");
        drop(buffer);
    }

    /// `--server-pids` sampling on a live process (this one) gives positive figures; a pid no
    /// process has is refused with `NoProcess`.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn servers_sample_a_live_pid_and_refuse_one_without_a_process() {
        let own = Pid::own().unwrap();
        let servers = Servers::start(&ServerPids(vec![own])).unwrap();
        let report = servers.finish();
        assert_eq!(report["server_pids_sampled"], serde_json::json!([own.0]));
        assert!(report["server_rss_max_mb"].as_f64().unwrap() > 0.0);
        assert_eq!(
            report["server_footprint_peak_mb"]
                .as_f64()
                .is_some_and(|mb| mb > 0.0),
            cfg!(target_os = "macos")
        );
        assert_eq!(report["server_pids_unread_at_end"], serde_json::json!([]));
        // pid_max is at most 2^22 on Linux (proc(5)) and 99,999 on macOS (<sys/proc_internal.h>
        // PID_MAX): no process has i32::MAX.
        let none = Pid(i32::MAX);
        assert!(matches!(
            Servers::start(&ServerPids(vec![own, none])),
            Err(ReadError::NoProcess(pid)) if pid == none
        ));
    }

    /// The FFI structs match the C compiler's view of the system headers: sizes and the offsets of
    /// the fields the bench reads.
    #[cfg(target_os = "macos")]
    #[test]
    fn rusage_layout_matches_the_system_headers() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("layout.c");
        let bin = dir.path().join("layout");
        std::fs::write(
            &src,
            "#include <stdio.h>\n#include <stddef.h>\n#include <sys/resource.h>\n#include <sys/proc_info.h>\n\
             int main(void) { printf(\"%zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %d %d %d %d\\n\", \
             sizeof(struct rusage), offsetof(struct rusage, ru_maxrss), \
             sizeof(struct rusage_info_v4), _Alignof(struct rusage_info_v4), \
             offsetof(struct rusage_info_v4, ri_resident_size), \
             offsetof(struct rusage_info_v4, ri_lifetime_max_phys_footprint), \
             _Alignof(struct rusage), \
             sizeof(struct proc_regioninfo), _Alignof(struct proc_regioninfo), \
             offsetof(struct proc_regioninfo, pri_pages_resident), \
             offsetof(struct proc_regioninfo, pri_share_mode), \
             offsetof(struct proc_regioninfo, pri_obj_id), \
             offsetof(struct proc_regioninfo, pri_address), \
             offsetof(struct proc_regioninfo, pri_size), \
             sizeof(struct proc_regionwithpathinfo), _Alignof(struct proc_regionwithpathinfo), \
             offsetof(struct proc_regionwithpathinfo, prp_prinfo), \
             offsetof(struct proc_regionwithpathinfo, prp_vip.vip_path), \
             PROC_PIDREGIONPATHINFO, SM_SHARED, SM_TRUESHARED, SM_SHARED_ALIASED); return 0; }\n",
        )
        .unwrap();
        let built = std::process::Command::new("cc")
            .arg(&src)
            .arg("-o")
            .arg(&bin)
            .status()
            .unwrap();
        assert!(built.success());
        let out = std::process::Command::new(&bin).output().unwrap();
        let c: Vec<usize> = String::from_utf8(out.stdout)
            .unwrap()
            .split_whitespace()
            .map(|n| n.parse().unwrap())
            .collect();
        let rust = vec![
            std::mem::size_of::<rusage::Rusage>(),
            std::mem::offset_of!(rusage::Rusage, ru_maxrss),
            std::mem::size_of::<platform::RusageInfoV4>(),
            std::mem::align_of::<platform::RusageInfoV4>(),
            std::mem::offset_of!(platform::RusageInfoV4, ri_resident_size),
            std::mem::offset_of!(platform::RusageInfoV4, ri_lifetime_max_phys_footprint),
            std::mem::align_of::<rusage::Rusage>(),
            std::mem::size_of::<platform::ProcRegionInfo>(),
            std::mem::align_of::<platform::ProcRegionInfo>(),
            std::mem::offset_of!(platform::ProcRegionInfo, pri_pages_resident),
            std::mem::offset_of!(platform::ProcRegionInfo, pri_share_mode),
            std::mem::offset_of!(platform::ProcRegionInfo, pri_obj_id),
            std::mem::offset_of!(platform::ProcRegionInfo, pri_address),
            std::mem::offset_of!(platform::ProcRegionInfo, pri_size),
            std::mem::size_of::<platform::ProcRegionWithPathInfo>(),
            std::mem::align_of::<platform::ProcRegionWithPathInfo>(),
            std::mem::offset_of!(platform::ProcRegionWithPathInfo, prp_prinfo),
            std::mem::offset_of!(platform::ProcRegionWithPathInfo, vip_path),
            usize::try_from(platform::PROC_PIDREGIONPATHINFO).unwrap(),
            usize::try_from(platform::SM_SHARED).unwrap(),
            usize::try_from(platform::SM_TRUESHARED).unwrap(),
            usize::try_from(platform::SM_SHARED_ALIASED).unwrap(),
        ];
        assert_eq!(rust, c);
        assert_eq!(&rust[2..6], &[296, 8, 64, 240]);
    }

    #[test]
    fn totals_cover_embedded_external_missing_server_and_non_macos_cases() {
        let client_macos = ProcessMemory {
            rss_max_mb: Some(10.1),
            footprint_peak_mb: Some(8.2),
        };
        assert_eq!(totals(client_macos, ServerSide::Embedded), client_macos);

        let client_linux = ProcessMemory {
            rss_max_mb: Some(14.3),
            footprint_peak_mb: None,
        };
        assert_eq!(totals(client_linux, ServerSide::Embedded), client_linux);

        // External server without `--server-pids` fails closed to `(None, None)` instead of
        // misreporting client-only RAM as total RAM.
        let none_totals = ProcessMemory {
            rss_max_mb: None,
            footprint_peak_mb: None,
        };
        assert_eq!(
            totals(client_macos, ServerSide::External(None)),
            none_totals
        );
        assert_eq!(
            totals(client_linux, ServerSide::External(None)),
            none_totals
        );

        // JSON report fields for an external server target without `--server-pids` serialize to null.
        let pg_unmeasured = totals(client_macos, ServerSide::for_target("postgres", None));
        let json = serde_json::json!({
            "total_rss_max_mb": pg_unmeasured.rss_max_mb,
            "total_footprint_peak_mb": pg_unmeasured.footprint_peak_mb,
        });
        assert!(json["total_rss_max_mb"].is_null());
        assert!(json["total_footprint_peak_mb"].is_null());

        let server_macos = ServerMemory {
            pids_sampled: vec![42],
            rss_max_mb: Some(20.2),
            footprint_peak_mb: Some(100.1),
            unread_at_end: vec![],
            accounting: "single_pid",
        };
        assert_eq!(
            totals(client_macos, ServerSide::External(Some(&server_macos))),
            ProcessMemory {
                rss_max_mb: Some(30.3),
                footprint_peak_mb: Some(108.3),
            }
        );

        let server_linux = ServerMemory {
            pids_sampled: vec![42, 43],
            rss_max_mb: Some(120.4),
            footprint_peak_mb: None,
            unread_at_end: vec![],
            accounting: "linux_smaps_rollup_pss",
        };
        assert_eq!(
            totals(client_linux, ServerSide::External(Some(&server_linux))),
            ProcessMemory {
                rss_max_mb: Some(134.7),
                footprint_peak_mb: None,
            }
        );

        // Missing server figure fails closed instead of silently reporting client-only memory.
        let missing_server_rss = ServerMemory {
            pids_sampled: vec![42],
            rss_max_mb: None,
            footprint_peak_mb: Some(50.0),
            unread_at_end: vec![],
            accounting: "single_pid",
        };
        assert_eq!(
            totals(
                client_macos,
                ServerSide::External(Some(&missing_server_rss))
            ),
            ProcessMemory {
                rss_max_mb: None,
                footprint_peak_mb: Some(58.2),
            }
        );
    }

    #[test]
    fn target_locality_distinguishes_embedded_from_external_servers() {
        let embedded = [
            "amphora",
            "amphora-pg",
            "turso",
            "mvcc",
            "sqlite",
            "sqlite-tuned",
            "duckdb",
            "null",
        ];
        let external = [
            "postgres",
            "orioledb",
            "cedardb",
            "mysql",
            "vitess",
            "clickhouse",
            "clickhouse-durable",
            "clickhouse-tuned",
            "clickhouse-durable-tuned",
            "amphora-serve",
            "unknown-future-server",
        ];
        let server = ServerMemory {
            pids_sampled: vec![7],
            rss_max_mb: Some(50.0),
            footprint_peak_mb: Some(40.0),
            unread_at_end: vec![],
            accounting: "single_pid",
        };
        let client = ProcessMemory {
            rss_max_mb: Some(49.8),
            footprint_peak_mb: Some(13.7),
        };

        for target in embedded {
            assert!(is_embedded_target(target), "{target} must be embedded");
            assert_eq!(ServerSide::for_target(target, None), ServerSide::Embedded);
            assert_eq!(
                totals(client, ServerSide::for_target(target, None)),
                client,
                "{target}"
            );
            assert_eq!(
                ServerSide::for_target(target, Some(&server)),
                ServerSide::External(Some(&server)),
                "{target} with explicit --server-pids"
            );
        }

        for target in external {
            assert!(!is_embedded_target(target), "{target} must be external");
            assert_eq!(
                ServerSide::for_target(target, None),
                ServerSide::External(None)
            );
            assert_eq!(
                totals(client, ServerSide::for_target(target, None)),
                ProcessMemory {
                    rss_max_mb: None,
                    footprint_peak_mb: None,
                },
                "{target} without --server-pids must fail closed to None"
            );
            assert_eq!(
                totals(client, ServerSide::for_target(target, Some(&server))),
                ProcessMemory {
                    rss_max_mb: Some(99.8),
                    footprint_peak_mb: Some(53.7),
                },
                "{target} with --server-pids must sum client + server"
            );
        }
    }

    /// Multi-PID deduplication across macOS, Linux, and Windows: 4 PostgreSQL processes sharing a
    /// 128 MiB `shared_buffers` segment plus 4 MiB private memory each must report ~144 MiB (128 +
    /// 16), never 4 × 128 + 16 = 528 MiB, with graceful fallback when detailed metrics are absent.
    #[test]
    fn multi_pid_aggregation_deduplicates_shared_buffers_across_macos_linux_and_windows() {
        let mib_bytes = 1u64 << 20;
        let shm = 128 * mib_bytes;
        let file_mmap = 16 * mib_bytes;
        let priv_each = 4 * mib_bytes;

        // 1. macOS: anon shared (128 MiB) deduplicates from both RSS and phys_footprint;
        //    clean file-backed MAP_SHARED (16 MiB) deduplicates ONLY from RSS (never in footprint).
        let mac_samples: Vec<(Reading, Option<MacSharedObjects>)> = (0..4)
            .map(|_| {
                let mut all_shared = HashMap::new();
                all_shared.insert(0xDEAD_BEEF, shm);
                all_shared.insert(0xF11E_CAFE, file_mmap);
                let mut anon_shared = HashMap::new();
                anon_shared.insert(0xDEAD_BEEF, shm);
                (
                    Reading {
                        rss_bytes: priv_each + shm + file_mmap,
                        footprint_peak_bytes: Some(priv_each + shm),
                    },
                    Some(MacSharedObjects {
                        all_shared,
                        anon_shared,
                    }),
                )
            })
            .collect();
        let (mac_tot, mac_mode) = aggregate_macos_group(&mac_samples).unwrap();
        assert_eq!(mac_mode, "macos_vm_regions_dedup");
        assert_eq!(mac_tot.rss_bytes, 4 * priv_each + shm + file_mmap);
        assert_eq!(mac_tot.footprint_peak_bytes, Some(4 * priv_each + shm));

        // Fallback when VM regions unavailable.
        let mac_fallback: Vec<(Reading, Option<MacSharedObjects>)> =
            mac_samples.iter().map(|(r, _)| (*r, None)).collect();
        let (_, fb_mode) = aggregate_macos_group(&mac_fallback).unwrap();
        assert_eq!(fb_mode, "sum_fallback");

        // 2. Linux: smaps_rollup Pss (each of 4 procs holds 32 MiB PSS of shared_buffers + 4 MiB priv).
        let linux_status_full = b"Name:\tpostgres\nState:\tS (sleeping)\nVmHWM:\t  135168 kB\nVmRSS:\t  135168 kB\nRssAnon:\t    4096 kB\nRssFile:\t       0 kB\nRssShmem:\t  131072 kB\n";
        let linux_smaps = b"00400000-7fff0000 ---p 00000000 00:00 0 [rollup]\nRss:              135168 kB\nPss:               36864 kB\n";
        let parsed: Vec<LinuxSample> = (0..4)
            .map(|i| {
                parse_linux_status_sample(linux_status_full, Some(linux_smaps), Pid(10 + i))
                    .unwrap()
            })
            .collect();
        let (lin_pss, lin_pss_mode) = aggregate_linux_group(&parsed).unwrap();
        assert_eq!(lin_pss_mode, "linux_smaps_rollup_pss");
        assert_eq!(lin_pss.rss_bytes, 4 * priv_each + shm);

        // Linux fallback when smaps_rollup is unreadable: sum(RssAnon) + max(RssShmem) + max(RssFile).
        let parsed_no_smaps: Vec<LinuxSample> = (0..4)
            .map(|i| parse_linux_status_sample(linux_status_full, None, Pid(10 + i)).unwrap())
            .collect();
        let (lin_shmem, lin_shmem_mode) = aggregate_linux_group(&parsed_no_smaps).unwrap();
        assert_eq!(lin_shmem_mode, "linux_status_dedup_shmem");
        assert_eq!(lin_shmem.rss_bytes, 4 * priv_each + shm);

        // Linux single PID preserves VmHWM directly.
        let (lin_one, lin_one_mode) = aggregate_linux_group(&parsed_no_smaps[..1]).unwrap();
        assert_eq!(lin_one_mode, "single_pid");
        assert_eq!(lin_one.rss_bytes, priv_each + shm);

        // Linux iterative process-tree expansion (postmaster -> workers -> backends, cyclic-safe).
        let pairs = vec![
            (Pid(101), Pid(100)),
            (Pid(102), Pid(100)),
            (Pid(201), Pid(101)),
            (Pid(999), Pid(1)),
            (Pid(100), Pid(201)), // cycle guard
        ];
        assert_eq!(
            discover_linux_descendants_from(&[Pid(100)], &pairs, Some(Pid(102))),
            vec![Pid(100), Pid(101), Pid(201)]
        );

        // 3. Windows: sum(PrivateUsage) + max(WorkingSet - PrivateUsage).
        let win_samples: Vec<WindowsSample> = (0..4)
            .map(|_| WindowsSample {
                peak_working_set_bytes: priv_each + shm,
                working_set_bytes: priv_each + shm,
                private_bytes: priv_each,
            })
            .collect();
        let (win_tot, win_mode) = aggregate_windows_group(&win_samples).unwrap();
        assert_eq!(win_mode, "windows_private_plus_max_shared");
        assert_eq!(win_tot.rss_bytes, 4 * priv_each + shm);
    }

    /// Live macOS proof: two real processes sharing a 32 MiB `MAP_SHARED | MAP_ANON` segment
    /// (PostgreSQL `shared_buffers` equivalent) count that 32 MiB segment ONCE — never 2× (64 MiB) —
    /// under both `--server-pids` (`ServerScope::Exact`) and `--server-tree` (`ServerScope::Tree`).
    #[cfg(target_os = "macos")]
    #[test]
    fn macos_live_shared_mmap_is_deduplicated_across_processes() {
        use std::io::{BufRead, BufReader};
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("shm_pair.c");
        let bin = dir.path().join("shm_pair");
        std::fs::write(
            &src,
            "#include <stdio.h>\n#include <unistd.h>\n#include <sys/mman.h>\n#include <sys/wait.h>\n\
             int main(void) {\n\
               size_t sz = 32 * 1024 * 1024;\n\
               volatile char *shm = mmap(NULL, sz, PROT_READ|PROT_WRITE, MAP_SHARED|MAP_ANON, -1, 0);\n\
               if (shm == MAP_FAILED) return 1;\n\
               for (size_t i = 0; i < sz; i += 4096) shm[i] = 1;\n\
               int p2c[2], c2p[2]; pipe(p2c); pipe(c2p);\n\
               pid_t child = fork();\n\
               if (child == 0) {\n\
                 close(p2c[1]); close(c2p[0]);\n\
                 unsigned long s = 0;\n\
                 for (size_t i = 0; i < sz; i += 4096) s += (unsigned char)shm[i];\n\
                 char b = (char)s; write(c2p[1], &b, 1); read(p2c[0], &b, 1); _exit(0);\n\
               }\n\
               close(p2c[0]); close(c2p[1]);\n\
               char b; read(c2p[0], &b, 1);\n\
               printf(\"%d %d\\n\", getpid(), child); fflush(stdout);\n\
               read(0, &b, 1);\n\
               write(p2c[1], &b, 1); waitpid(child, NULL, 0); return 0;\n\
             }\n",
        )
        .unwrap();
        assert!(
            std::process::Command::new("cc")
                .args(["-O2", src.to_str().unwrap(), "-o", bin.to_str().unwrap()])
                .status()
                .unwrap()
                .success()
        );
        let mut proc = std::process::Command::new(&bin)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(proc.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let pids: Vec<i32> = line
            .split_whitespace()
            .map(|s| s.parse::<i32>().unwrap())
            .collect();
        assert_eq!(pids.len(), 2);
        let (parent_pid, child_pid) = (Pid(pids[0]), Pid(pids[1]));

        let exact =
            Servers::start_scope(&ServerScope::Exact(ServerPids(vec![parent_pid, child_pid])))
                .unwrap()
                .finish_summary();
        assert_eq!(exact.accounting, "macos_vm_regions_dedup");
        let fp = exact.footprint_peak_mb.unwrap();
        let rss = exact.rss_max_mb.unwrap();
        assert!(
            (31.0..52.0).contains(&fp),
            "32 MiB shared anon across 2 PIDs must deduplicate to ~34 MiB, got footprint={fp} MiB"
        );
        assert!(
            (31.0..56.0).contains(&rss),
            "32 MiB shared anon across 2 PIDs must deduplicate to ~35 MiB, got rss={rss} MiB"
        );

        let tree = Servers::start_scope(&ServerScope::Tree(ServerPids(vec![parent_pid])))
            .unwrap()
            .finish_summary();
        assert_eq!(tree.accounting, "macos_vm_regions_dedup");
        assert!(tree.pids_sampled.contains(&parent_pid.0));
        assert!(tree.pids_sampled.contains(&child_pid.0));
        assert!(
            (31.0..52.0).contains(&tree.footprint_peak_mb.unwrap()),
            "tree footprint={:?}",
            tree.footprint_peak_mb
        );

        drop(proc.stdin.take());
        let _ = proc.wait();
    }
}
