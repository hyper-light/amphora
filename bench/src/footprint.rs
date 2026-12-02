//! The memory a run's processes held at most, so an embedded database and a server are charged
//! alike (RULES 2026-11-30T19:39Z: total memory, against every competitor):
//! - this process's peak resident set (`rss_max_mb`: Linux's `VmHWM`, macOS's `getrusage`
//!   `ru_maxrss`, Windows's `PeakWorkingSetSize`) and, on macOS, its lifetime peak physical
//!   footprint (`footprint_peak_mb`, `proc_pid_rusage`'s `ri_lifetime_max_phys_footprint`: the
//!   memory charged to it, its compressed pages included, which the resident set leaves out);
//! - simultaneous live snapshots of external server processes (`--server-pids` / `--server-tree`),
//!   deduplicating overlapping shared mappings across live PIDs, retiring exited processes so dead
//!   workers never combine with replacements, and sampling continuously through the run at an
//!   adaptive cadence derived from the OS clock tick, hardware parallelism, and measured probe cost;
//! - this process's resident set now (`rss_now_mb`: macOS's `ri_resident_size`, Linux's `VmRSS`,
//!   Windows's `WorkingSetSize`).

use std::collections::BTreeMap;
#[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows", test))]
use std::collections::HashMap;
#[cfg(any(target_os = "linux", target_os = "windows", test))]
use std::collections::{HashSet, VecDeque};
use std::fmt;
use std::hash::Hash;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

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
    /// Track only the exact PIDs listed via `--server-pids` (excluding this process).
    Exact(ServerPids),
    /// Track the root PID(s) listed via `--server-tree` plus all live descendant processes
    /// discovered over the run (excluding this process), deduplicating overlapping shared memory
    /// across the live tree (e.g. PostgreSQL 19 postmaster + backends).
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

    fn label(&self) -> &'static str {
        match self {
            Self::Exact(_) => "exact_pids_timed_window",
            Self::Tree(_) => "process_tree_timed_window",
        }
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
        self.fmt_with_flag("--server-pids", f)
    }
}

impl PidsError {
    fn fmt_with_flag(&self, flag: &str, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotAPid(text) => write!(
                f,
                "{flag} takes positive process ids separated by commas; {text:?} isn't one"
            ),
            Self::Repeated(pid) => write!(f, "{flag} names {pid} twice"),
        }
    }
}

impl std::error::Error for PidsError {}

/// CLI-flag-attributed PID list parsing error (`--server-pids` vs `--server-tree`).
#[derive(Debug, PartialEq, Eq)]
pub struct FlagPidsError {
    pub flag: &'static str,
    pub error: PidsError,
}

impl fmt::Display for FlagPidsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt_with_flag(self.flag, f)
    }
}

impl std::error::Error for FlagPidsError {}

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

    pub fn parse_flag(flag: &'static str, text: &str) -> Result<Self, FlagPidsError> {
        Self::parse(text).map_err(|error| FlagPidsError { flag, error })
    }
}

/// What the system says of a process's memory, in bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reading {
    /// Resident bytes (current resident set for simultaneous group snapshots, or high-water mark
    /// where [`read`] queries a single process's lifetime peak).
    pub rss_bytes: u64,
    /// Physical footprint bytes on macOS (`ri_phys_footprint` for simultaneous snapshots,
    /// `ri_lifetime_max_phys_footprint` for own-process lifetime peak); none elsewhere.
    pub footprint_peak_bytes: Option<u64>,
}

impl Reading {
    fn highest(self, other: Self) -> Self {
        Self {
            rss_bytes: self.rss_bytes.max(other.rss_bytes),
            footprint_peak_bytes: self.footprint_peak_bytes.max(other.footprint_peak_bytes),
        }
    }

    fn zero_for_platform() -> Self {
        Self {
            rss_bytes: 0,
            footprint_peak_bytes: if cfg!(target_os = "macos") {
                Some(0)
            } else {
                None
            },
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
    /// figure, or has no reading the bench knows.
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
    /// Separate private committed bytes on Windows (`PrivateUsage`), never conflated with RSS.
    pub private_commit_mb: Option<f64>,
    /// Maximum simultaneous `client_current + live_server_group` RSS observed across snapshots.
    pub simultaneous_total_rss_max_mb: Option<f64>,
    /// Maximum simultaneous `client_current + live_server_group` physical footprint on macOS.
    pub simultaneous_total_footprint_peak_mb: Option<f64>,
    pub unread_at_end: Vec<(i32, String)>,
    pub accounting: &'static str,
    pub sample_scope: &'static str,
    pub samples_taken: u64,
    pub sample_interval_ms: Option<f64>,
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
            "server_private_commit_mb": self.private_commit_mb,
            "simultaneous_total_rss_max_mb": self.simultaneous_total_rss_max_mb,
            "simultaneous_total_footprint_peak_mb": self.simultaneous_total_footprint_peak_mb,
            "server_pids_unread_at_end": unread,
            "accounting": self.accounting,
            "sample_scope": self.sample_scope,
            "samples_taken": self.samples_taken,
            "sample_interval_ms": self.sample_interval_ms,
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
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ServerSide<'a> {
    /// In-process target with no separate server process: client memory is total memory.
    Embedded,
    /// External server target (or explicit `--server-pids` companion processes): `Some` sums
    /// client + server; `None` fails closed to `(None, None)`.
    External(Option<&'a ServerMemory>),
}

impl<'a> ServerSide<'a> {
    pub fn for_target(target: &str, server: Option<&'a ServerMemory>) -> Self {
        match (is_embedded_target(target), server) {
            (true, None) => Self::Embedded,
            (_, server) => Self::External(server),
        }
    }
}

/// Computes top-level total OS memory (`total_rss_max_mb` and `total_footprint_peak_mb`).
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

/// The most memory this process held resident at once, in MiB.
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

/// This process's resident set now, in MiB (macOS's `ri_resident_size`, Linux's `VmRSS`,
/// Windows's `WorkingSetSize`); none where the system doesn't say.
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

/// Current OS memory of this benchmark client process for simultaneous client + server snapshots.
fn client_current_reading() -> Option<Reading> {
    #[cfg(target_os = "macos")]
    {
        platform::read_current(Pid::own()?).ok()
    }
    #[cfg(target_os = "linux")]
    {
        Some(Reading {
            rss_bytes: rss_now_bytes()?,
            footprint_peak_bytes: None,
        })
    }
    #[cfg(target_os = "windows")]
    {
        Some(Reading {
            rss_bytes: rss_now_bytes()?,
            footprint_peak_bytes: None,
        })
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
    {
        None
    }
}

#[cfg(target_os = "macos")]
mod rusage {
    use std::ffi::{c_int, c_long};

    /// The bytes of `ru_maxrss`'s unit on macOS (getrusage(2): bytes; Linux counts kilobytes).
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
        // SAFETY: `usage` is a live, writable `struct rusage` matching `<sys/resource.h>`
        // (verified against the C compiler in `rusage_layout_matches_the_system_headers`).
        let done = unsafe { getrusage(RUSAGE_SELF, &mut usage) };
        if done == 0 {
            Some(usage.ru_maxrss)
        } else {
            None
        }
    }
}

/// A process's memory: macOS's `proc_pid_rusage`, Linux's `/proc/<pid>/status`, Windows's
/// `K32GetProcessMemoryInfo`.
pub fn read(pid: Pid) -> Result<Reading, ReadError> {
    platform::read(pid)
}

/// One shared VM region mapping `[offset, offset + size)` of backing `object` with
/// `resident_bytes` resident in one process.
#[cfg(any(target_os = "macos", target_os = "linux", test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SharedRegion<K> {
    object: K,
    offset: u64,
    size: u64,
    resident_bytes: u64,
}

/// Excess duplicate resident bytes across multiple processes mapping overlapping `[offset,
/// offset + size)` sub-ranges of the same VM object `K`.
///
/// Sweeps elementary sub-intervals `[a, b)` of width `w = b - a` per object:
/// - Disjoint sub-ranges of the same file (e.g. `[0, 64 MiB)` and `[64 MiB, 128 MiB)`) never
///   overlap, contributing `0` duplicate bytes so both resident sets are counted in full.
/// - Identical mappings (`size == w`) contribute their full `resident_bytes` on `[a, b)`.
/// - Partial overlaps use the pigeonhole lower bound `res.saturating_sub(size - w)` inside
///   `[a, b)`, which is exact when fully resident and mathematically bounded (`sum_j <= res`) so
///   disjoint resident pages in partially overlapping sparse mappings are never falsely deducted.
#[cfg(any(target_os = "macos", target_os = "linux", test))]
fn shared_region_duplicate_bytes<'a, K>(per_pid: impl Iterator<Item = &'a [SharedRegion<K>]>) -> u64
where
    K: Eq + Hash + Copy + 'a,
{
    let mut by_object: HashMap<K, Vec<(usize, SharedRegion<K>)>> = HashMap::new();
    for (proc_idx, regions) in per_pid.enumerate() {
        for &reg in regions {
            if reg.size == 0 || reg.resident_bytes == 0 {
                continue;
            }
            by_object
                .entry(reg.object)
                .or_default()
                .push((proc_idx, reg));
        }
    }

    let mut total_dup = 0u64;
    let mut coords: Vec<u64> = Vec::new();
    let mut per_proc: HashMap<usize, u64> = HashMap::new();

    for entries in by_object.values() {
        // Skip objects mapped by only one process.
        let Some(&(first_proc, _)) = entries.first() else {
            continue;
        };
        if entries.iter().all(|&(p, _)| p == first_proc) {
            continue;
        }

        coords.clear();
        for &(_, reg) in entries {
            let end = reg.offset.saturating_add(reg.size);
            if end > reg.offset {
                coords.push(reg.offset);
                coords.push(end);
            }
        }
        coords.sort_unstable();
        coords.dedup();

        for pair in coords.windows(2) {
            let a = pair[0];
            let b = pair[1];
            let width = b.saturating_sub(a);
            if width == 0 {
                continue;
            }
            per_proc.clear();
            for &(proc_idx, reg) in entries {
                let end = reg.offset.saturating_add(reg.size);
                if reg.offset <= a && end >= b {
                    let clamped_res = reg.resident_bytes.min(reg.size);
                    let outside = reg.size.saturating_sub(width);
                    let guaranteed_in = clamped_res.saturating_sub(outside);
                    if guaranteed_in > 0 {
                        let slot = per_proc.entry(proc_idx).or_insert(0);
                        *slot = (*slot).max(guaranteed_in);
                    }
                }
            }
            if per_proc.len() >= 2 {
                let mut sum = 0u64;
                let mut max_in = 0u64;
                for &bytes in per_proc.values() {
                    sum = sum.saturating_add(bytes);
                    max_in = max_in.max(bytes);
                }
                total_dup = total_dup.saturating_add(sum.saturating_sub(max_in));
            }
        }
    }
    total_dup
}

/// Shared VM regions mapped by one macOS process (`PROC_PIDREGIONPATHINFO`), keyed by 32-bit
/// kernel `pri_obj_id` with `(pri_offset, pri_size, resident_bytes)` intervals.
#[cfg(any(target_os = "macos", test))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct MacSharedObjects {
    /// All shared regions (`SM_SHARED | SM_TRUESHARED | SM_SHARED_ALIASED`), both anonymous and
    /// file-backed — each is included in XNU's `ri_resident_size`.
    all_shared: Vec<SharedRegion<u32>>,
    /// Anonymous / unbacked shared regions (`vip_path[0] == 0`, e.g. PostgreSQL `MAP_SHARED |
    /// MAP_ANON` `shared_buffers`), which XNU charges to `ri_phys_footprint`.
    anon_shared: Vec<SharedRegion<u32>>,
}

/// Aggregates simultaneous macOS per-PID current readings into one deduplicated group reading.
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
        let rss_dup = shared_region_duplicate_bytes(
            samples
                .iter()
                .filter_map(|(_, m)| m.as_ref().map(|s| s.all_shared.as_slice())),
        );
        let fp_dup = shared_region_duplicate_bytes(
            samples
                .iter()
                .filter_map(|(_, m)| m.as_ref().map(|s| s.anon_shared.as_slice())),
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
    use super::{MacSharedObjects, Pid, ReadError, Reading, SharedRegion};
    use std::collections::{HashSet, VecDeque};
    use std::ffi::{c_int, c_long, c_void};
    use std::time::Duration;

    /// `struct rusage_info_v4` (`<sys/resource.h>`): a 16-byte UUID, then 35 `uint64_t`s, of which
    /// the bench reads `ri_resident_size` (7th), `ri_phys_footprint` (8th), and
    /// `ri_lifetime_max_phys_footprint` (29th).
    #[repr(C)]
    pub struct RusageInfoV4 {
        _ri_uuid: [u8; 16],
        /// `ri_user_time` to `ri_wired_size`.
        _before_resident: [u64; 6],
        pub ri_resident_size: u64,
        pub ri_phys_footprint: u64,
        /// `ri_proc_start_abstime` to `ri_logical_writes`.
        _before_lifetime_max: [u64; 20],
        pub ri_lifetime_max_phys_footprint: u64,
        /// `ri_instructions` to `ri_runnable_time`.
        _after_lifetime_max: [u64; 6],
    }

    /// `struct proc_regioninfo` (`<sys/proc_info.h>`): 96 bytes, 8-byte aligned.
    /// `pri_obj_id` (`uint32_t`) and `pri_depth` (`uint32_t`) are two adjacent 32-bit fields.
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
        pub pri_obj_id: u32,
        pub pri_depth: u32,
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
    /// `_SC_CLK_TCK` on Darwin (`<unistd.h>`).
    const SC_CLK_TCK: c_int = 3;
    /// `_SC_PAGESIZE` on Darwin (`<unistd.h>`).
    const SC_PAGESIZE: c_int = 29;
    /// Darwin `PID_MAX` (`<sys/proc_internal.h>`): upper bound for iterative tree discovery.
    const DARWIN_PID_MAX: usize = 99_999;

    #[repr(C)]
    struct MachTimebaseInfo {
        numer: u32,
        denom: u32,
    }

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
        fn mach_timebase_info(info: *mut MachTimebaseInfo) -> c_int;
        fn mach_absolute_time() -> u64;
        fn mach_wait_until(deadline: u64) -> c_int;
    }

    /// Waits for `wait` using Mach's uncoalesced absolute-time timer (`mach_wait_until`) so macOS
    /// `pthread_cond_timedwait` timer coalescing (up to ~12 ms leeway) cannot skip sub-5 ms memory
    /// spikes, then returns whether sampling was asked to stop.
    pub fn wait_cadence(
        wait: Duration,
        stop: &(std::sync::Mutex<bool>, std::sync::Condvar),
    ) -> bool {
        let mut tb = MachTimebaseInfo { numer: 1, denom: 1 };
        // SAFETY: `tb` is a live writable `mach_timebase_info_data_t`.
        let _ = unsafe { mach_timebase_info(&raw mut tb) };
        let numer = u128::from(tb.numer.max(1));
        let denom = u128::from(tb.denom.max(1));
        let ticks = wait.as_nanos().saturating_mul(denom) / numer;
        let ticks_u64 = u64::try_from(ticks).unwrap_or(u64::MAX);
        // SAFETY: `mach_absolute_time` and `mach_wait_until` take no pointers and are thread-safe.
        let deadline = unsafe { mach_absolute_time() }.saturating_add(ticks_u64);
        // SAFETY: `mach_wait_until` sleeps until `deadline` in Mach absolute-time ticks.
        let _ = unsafe { mach_wait_until(deadline) };
        *stop
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn page_size_bytes() -> Option<u64> {
        // SAFETY: `sysconf(_SC_PAGESIZE)` takes no pointers and is thread-safe.
        let ps = unsafe { sysconf(SC_PAGESIZE) };
        u64::try_from(ps).ok().filter(|&n| n > 0)
    }

    pub fn os_clock_tick() -> Duration {
        // SAFETY: `sysconf(_SC_CLK_TCK)` takes no pointers and is thread-safe.
        let hz = unsafe { sysconf(SC_CLK_TCK) };
        u32::try_from(hz)
            .ok()
            .filter(|&n| n > 0)
            .map_or(Duration::from_millis(10), |n| Duration::from_secs(1) / n)
    }

    fn read_rusage_v4(pid: Pid) -> Result<RusageInfoV4, ReadError> {
        let mut info = RusageInfoV4 {
            _ri_uuid: [0; 16],
            _before_resident: [0; 6],
            ri_resident_size: 0,
            ri_phys_footprint: 0,
            _before_lifetime_max: [0; 20],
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
        Ok(info)
    }

    /// Reads own-process lifetime footprint peak (`ri_lifetime_max_phys_footprint`) and current RSS.
    pub fn read(pid: Pid) -> Result<Reading, ReadError> {
        let info = read_rusage_v4(pid)?;
        Ok(Reading {
            rss_bytes: info.ri_resident_size,
            footprint_peak_bytes: Some(info.ri_lifetime_max_phys_footprint),
        })
    }

    /// Reads simultaneous current RSS (`ri_resident_size`) and current physical footprint
    /// (`ri_phys_footprint`), never mixing pre-run lifetime maxima into a timed-window snapshot.
    pub fn read_current(pid: Pid) -> Result<Reading, ReadError> {
        let info = read_rusage_v4(pid)?;
        Ok(Reading {
            rss_bytes: info.ri_resident_size,
            footprint_peak_bytes: Some(info.ri_phys_footprint),
        })
    }

    pub fn read_shared_objects(pid: Pid) -> Option<MacSharedObjects> {
        let page_bytes = page_size_bytes()?;
        let buf_len = c_int::try_from(std::mem::size_of::<ProcRegionWithPathInfo>()).ok()?;
        let mut objects = MacSharedObjects::default();
        let mut addr: u64 = 0;
        let mut saw_any = false;
        loop {
            // SAFETY: `ProcRegionWithPathInfo` contains only integer/byte fields; all-zeroes is valid.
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
            if ri.pri_obj_id != 0
                && ri.pri_size > 0
                && matches!(
                    ri.pri_share_mode,
                    SM_SHARED | SM_TRUESHARED | SM_SHARED_ALIASED
                )
                && ri.pri_pages_resident > 0
                && let Some(res_bytes) = u64::from(ri.pri_pages_resident).checked_mul(page_bytes)
            {
                let reg = SharedRegion {
                    object: ri.pri_obj_id,
                    offset: ri.pri_offset,
                    size: ri.pri_size,
                    resident_bytes: res_bytes.min(ri.pri_size),
                };
                objects.all_shared.push(reg);
                if rpi.vip_path[0] == 0 {
                    objects.anon_shared.push(reg);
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
        /// True when `reading` changed while no other live PID had (or could have) shared regions,
        /// allowing us to defer `PROC_PIDREGIONPATHINFO` without losing exactness until another
        /// PID changes or has shared regions.
        pub shared_dirty: bool,
    }

    pub fn sample_pid(
        pid: Pid,
        need_regions: bool,
        cached: Option<&PidSample>,
        force_regions: bool,
    ) -> Result<PidSample, ReadError> {
        let reading = read_current(pid)?;
        let shared = if !need_regions {
            None
        } else if !force_regions
            && let Some(prev) = cached
            && !prev.shared_dirty
            && prev.reading == reading
            && prev.shared.is_some()
        {
            prev.shared.clone()
        } else {
            read_shared_objects(pid)
        };
        Ok(PidSample {
            reading,
            shared,
            shared_dirty: false,
        })
    }

    pub type PidOutcome = (Pid, Result<PidSample, ReadError>);

    pub struct GroupSnapshot {
        pub outcomes: Vec<PidOutcome>,
        pub rising: bool,
    }

    /// Two-phase simultaneous macOS snapshot across `live_pids`:
    /// 1. Reads `proc_pid_rusage` (`~0.8 µs/PID`) for every live PID first so the per-PID
    ///    `(rss, footprint)` snapshot has microsecond skew across the group.
    /// 2. Scans `PROC_PIDREGIONPATHINFO` (`~0.9 ms/PID`) ONLY when `force_regions` is set or the
    ///    raw upper bound can beat the recorded peak AND overlap with another live PID is
    ///    possible (i.e. more than one PID changed/is dirty, or another live PID has non-empty
    ///    shared regions). When a single PID changes while every other live PID is cleanly scanned
    ///    with zero shared regions, cross-process overlap is provably zero: we skip the region
    ///    scan (`~1.6 µs` total) and mark that PID `shared_dirty = true` so if any second PID
    ///    later changes, both are scanned before computing overlap.
    /// 3. Peeks `read_current` on freshly region-scanned PIDs to detect active growth (`rising`)
    ///    so the caller rides fast transient allocation ramps without sleeping across them.
    pub fn sample_live_group(
        live_pids: &[Pid],
        cached: &std::collections::BTreeMap<Pid, PidSample>,
        force_regions: bool,
        high_group: Option<Reading>,
        high_combined: Option<Reading>,
        client_now: Option<Reading>,
    ) -> GroupSnapshot {
        let multi = live_pids.len() > 1;
        let mut raw_rows: Vec<(Pid, Result<Reading, ReadError>)> =
            Vec::with_capacity(live_pids.len());
        let mut raw_rss_sum: u64 = 0;
        let mut raw_fp_sum: u64 = 0;
        let mut missing_cached_regions = false;
        let mut dirty_indices: Vec<usize> = Vec::new();
        for &pid in live_pids {
            match read_current(pid) {
                Ok(reading) => {
                    let row_idx = raw_rows.len();
                    raw_rss_sum = raw_rss_sum.saturating_add(reading.rss_bytes);
                    raw_fp_sum =
                        raw_fp_sum.saturating_add(reading.footprint_peak_bytes.unwrap_or(0));
                    let prev = cached.get(&pid);
                    if multi && prev.and_then(|c| c.shared.as_ref()).is_none() {
                        missing_cached_regions = true;
                    }
                    if prev.is_none_or(|p| p.shared_dirty || p.reading != reading) {
                        dirty_indices.push(row_idx);
                    }
                    raw_rows.push((pid, Ok(reading)));
                }
                Err(e) => raw_rows.push((pid, Err(e))),
            }
        }
        let beats_group = high_group.is_none_or(|g| {
            raw_rss_sum > g.rss_bytes || raw_fp_sum > g.footprint_peak_bytes.unwrap_or(0)
        });
        let beats_combined = match (client_now, high_combined) {
            (Some(c), Some(h)) => {
                c.rss_bytes.saturating_add(raw_rss_sum) > h.rss_bytes
                    || c.footprint_peak_bytes
                        .unwrap_or(0)
                        .saturating_add(raw_fp_sum)
                        > h.footprint_peak_bytes.unwrap_or(0)
            }
            (Some(_), None) => true,
            _ => false,
        };
        // Exact overlap-saturation check: when only ONE live PID changed (and grew) while every
        // other live PID is cleanly scanned, any NEW cross-process duplicate bytes from that PID
        // are upper-bounded by `(others_unique - already_deduped_by_prev)`. When that bound is 0
        // for both `all_shared` and `anon_shared` (e.g. idle peer Python workers or Postgres
        // backends already sharing `shared_buffers`), skipping `PROC_PIDREGIONPATHINFO` is
        // mathematically exact while keeping per-snapshot cost at ~1.6 µs.
        let single_changed_saturated =
            if !force_regions && !missing_cached_regions && dirty_indices.len() == 1 {
                let idx = dirty_indices[0];
                if let (pid, Ok(cur)) = raw_rows[idx]
                    && let Some(prev_p) = cached.get(&pid)
                    && cur.rss_bytes >= prev_p.reading.rss_bytes
                    && cur.footprint_peak_bytes >= prev_p.reading.footprint_peak_bytes
                {
                    let live_shared: Vec<(usize, &MacSharedObjects)> = raw_rows
                        .iter()
                        .enumerate()
                        .filter_map(|(i, &(p, ref res))| {
                            res.is_ok()
                                .then(|| cached.get(&p).and_then(|c| c.shared.as_ref()))
                                .flatten()
                                .map(|s| (i, s))
                        })
                        .collect();
                    let is_saturated =
                        |extract: fn(&MacSharedObjects) -> &[super::SharedRegion<u32>]| {
                            let others_sum: u64 = live_shared
                                .iter()
                                .filter(|&&(i, _)| i != idx)
                                .flat_map(|&(_, s)| extract(s))
                                .fold(0u64, |acc, r| {
                                    acc.saturating_add(r.resident_bytes.min(r.size))
                                });
                            let others_dup = super::shared_region_duplicate_bytes(
                                live_shared
                                    .iter()
                                    .filter(|&&(i, _)| i != idx)
                                    .map(|&(_, s)| extract(s)),
                            );
                            let others_unique = others_sum.saturating_sub(others_dup);
                            let all_dup = super::shared_region_duplicate_bytes(
                                live_shared.iter().map(|&(_, s)| extract(s)),
                            );
                            let already_deduped = all_dup.saturating_sub(others_dup);
                            already_deduped >= others_unique
                        };
                    is_saturated(|s| &s.all_shared) && is_saturated(|s| &s.anon_shared)
                } else {
                    false
                }
            } else {
                false
            };
        let need_exact_regions = multi
            && (force_regions
                || missing_cached_regions
                || ((beats_group || beats_combined) && !single_changed_saturated));

        let mut out: Vec<(Pid, Result<PidSample, ReadError>)> = Vec::with_capacity(raw_rows.len());
        let mut refreshed: Vec<(Pid, Reading)> = Vec::new();
        let mut any_grew = false;
        for (pid, res) in raw_rows {
            match res {
                Ok(reading) => {
                    let prev = cached.get(&pid);
                    if prev.is_some_and(|p| {
                        reading.rss_bytes > p.reading.rss_bytes
                            || reading.footprint_peak_bytes > p.reading.footprint_peak_bytes
                    }) {
                        any_grew = true;
                    }
                    let (shared, shared_dirty) = if !multi {
                        (None, false)
                    } else if !need_exact_regions {
                        let dirty = prev.is_none_or(|p| p.shared_dirty || p.reading != reading);
                        (prev.and_then(|p| p.shared.clone()), dirty)
                    } else if !force_regions
                        && let Some(p) = prev
                        && !p.shared_dirty
                        && p.reading == reading
                        && p.shared.is_some()
                    {
                        (p.shared.clone(), false)
                    } else {
                        refreshed.push((pid, reading));
                        (read_shared_objects(pid), false)
                    };
                    out.push((
                        pid,
                        Ok(PidSample {
                            reading,
                            shared,
                            shared_dirty,
                        }),
                    ));
                }
                Err(e) => out.push((pid, Err(e))),
            }
        }

        let rising = any_grew
            || refreshed.iter().any(|&(pid, before)| {
                read_current(pid).is_ok_and(|after| {
                    after.rss_bytes > before.rss_bytes
                        || after.footprint_peak_bytes > before.footprint_peak_bytes
                })
            });
        GroupSnapshot {
            outcomes: out,
            rising,
        }
    }

    pub fn aggregate_samples(
        samples: &[PidSample],
    ) -> Option<(Reading, Option<u64>, &'static str)> {
        let pairs: Vec<(Reading, Option<MacSharedObjects>)> = samples
            .iter()
            .map(|s| (s.reading, s.shared.clone()))
            .collect();
        super::aggregate_macos_group(&pairs).map(|(r, how)| (r, None, how))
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

/// A process's lifetime peak memory from its `/proc/<pid>/status` (proc(5)): `VmHWM`.
#[cfg(any(target_os = "linux", test))]
fn parse_linux_status(bytes: &[u8], pid: Pid) -> Result<Reading, ReadError> {
    Ok(Reading {
        rss_bytes: linux_status_bytes(bytes, pid, "VmHWM:")?,
        footprint_peak_bytes: None,
    })
}

/// The figure on `key`'s line of `/proc/<pid>/status`, in bytes.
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

/// Backing-file identity `(dev_major, dev_minor, inode)` for a `/proc/<pid>/smaps` VMA.
#[cfg(any(target_os = "linux", test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct LinuxFileKey {
    dev_major: u32,
    dev_minor: u32,
    inode: u64,
}

/// Simultaneous Linux per-PID memory snapshot parsed from `/proc/<pid>/status` (`VmRSS:`) and
/// optional `/proc/<pid>/smaps_rollup` (`Pss:`) or `/proc/<pid>/smaps` (per-VMA `Pss:` or
/// `(dev, inode, offset, size, Rss:)` intervals).
#[cfg(any(target_os = "linux", test))]
#[derive(Clone, Debug, PartialEq, Eq)]
struct LinuxSample {
    rss_bytes: u64,
    pss_bytes: Option<u64>,
    shared_vmas: Option<Vec<SharedRegion<LinuxFileKey>>>,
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

/// Parses `/proc/<pid>/smaps` into summed `Pss:` (when every VMA reports `Pss:`) and file-backed
/// shared VMA intervals `(dev, inode, offset, size, rss_bytes)` for overlap deduplication.
#[cfg(any(target_os = "linux", test))]
fn parse_linux_smaps(bytes: &[u8]) -> Option<(Option<u64>, Vec<SharedRegion<LinuxFileKey>>)> {
    let text = String::from_utf8_lossy(bytes);
    let mut saw_vma = false;
    let mut pss_sum = Some(0u64);
    let mut saw_pss = false;
    let mut vmas: Vec<SharedRegion<LinuxFileKey>> = Vec::new();
    let mut cur_header: Option<(LinuxFileKey, u64, u64, bool)> = None;
    let mut cur_rss: u64 = 0;

    let flush = |hdr: &mut Option<(LinuxFileKey, u64, u64, bool)>,
                 rss: &mut u64,
                 out: &mut Vec<SharedRegion<LinuxFileKey>>| {
        if let Some((key, offset, size, shared)) = hdr.take()
            && shared
            && key.inode != 0
            && *rss > 0
            && size > 0
        {
            out.push(SharedRegion {
                object: key,
                offset,
                size,
                resident_bytes: (*rss).min(size),
            });
        }
        *rss = 0;
    };

    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("Pss:") {
            saw_pss = true;
            let val = rest
                .trim()
                .strip_suffix("kB")
                .and_then(|kb| kb.trim_end().parse::<u64>().ok())
                .and_then(|kb| to_bytes(kb, KB_BYTES));
            pss_sum = pss_sum.and_then(|s| s.checked_add(val?));
            continue;
        }
        if let Some(rest) = line.strip_prefix("Rss:") {
            if let Some(val) = rest
                .trim()
                .strip_suffix("kB")
                .and_then(|kb| kb.trim_end().parse::<u64>().ok())
                .and_then(|kb| to_bytes(kb, KB_BYTES))
            {
                cur_rss = val;
            }
            continue;
        }
        // VMA header line: `<start>-<end> <perms> <offset> <major>:<minor> <inode> [path]`
        let mut parts = line.split_whitespace();
        let (Some(range), Some(perms), Some(off_hex), Some(dev), Some(ino_str)) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        ) else {
            continue;
        };
        let Some((start_hex, end_hex)) = range.split_once('-') else {
            continue;
        };
        let Some((maj_hex, min_hex)) = dev.split_once(':') else {
            continue;
        };
        let (Ok(start), Ok(end), Ok(offset), Ok(dev_major), Ok(dev_minor), Ok(inode)) = (
            u64::from_str_radix(start_hex, 16),
            u64::from_str_radix(end_hex, 16),
            u64::from_str_radix(off_hex, 16),
            u32::from_str_radix(maj_hex, 16),
            u32::from_str_radix(min_hex, 16),
            ino_str.parse::<u64>(),
        ) else {
            continue;
        };
        flush(&mut cur_header, &mut cur_rss, &mut vmas);
        saw_vma = true;
        let size = end.saturating_sub(start);
        let is_shared = perms.contains('s');
        cur_header = Some((
            LinuxFileKey {
                dev_major,
                dev_minor,
                inode,
            },
            offset,
            size,
            is_shared,
        ));
    }
    flush(&mut cur_header, &mut cur_rss, &mut vmas);
    if !saw_vma {
        return None;
    }
    Some((if saw_pss { pss_sum } else { None }, vmas))
}

#[cfg(any(target_os = "linux", test))]
fn parse_linux_status_sample(
    status_bytes: &[u8],
    smaps_rollup_bytes: Option<&[u8]>,
    smaps_bytes: Option<&[u8]>,
    pid: Pid,
) -> Result<LinuxSample, ReadError> {
    let rss_bytes = linux_status_bytes(status_bytes, pid, "VmRSS:")?;
    let mut pss_bytes = smaps_rollup_bytes.and_then(|b| parse_linux_smaps_rollup(b, pid).ok());
    let mut shared_vmas = None;
    if pss_bytes.is_none()
        && let Some(raw_smaps) = smaps_bytes
        && let Some((smaps_pss, vmas)) = parse_linux_smaps(raw_smaps)
    {
        pss_bytes = smaps_pss;
        shared_vmas = Some(vmas);
    }
    Ok(LinuxSample {
        rss_bytes,
        pss_bytes,
        shared_vmas,
    })
}

/// Aggregates simultaneous Linux per-PID snapshots without discounting unrelated file mappings:
/// - 1 PID: current `VmRSS` (`single_pid`).
/// - Multi-PID with `Pss:` (`smaps_rollup` or `smaps`) for every PID: sum of `Pss:`
///   (`linux_smaps_rollup_pss`), counting shared pages once and disjoint pages in full.
/// - Multi-PID with `/proc/<pid>/smaps` VMA intervals for every PID: deduplicates ONLY overlapping
///   `[offset, offset + size)` ranges on identical `(dev, inode)` (`linux_smaps_vma_dedup`).
/// - Multi-PID when mapping overlap cannot be established: returns `None` (unavailable) rather
///   than guessing from process-level `RssFile`/`RssShmem` counters.
#[cfg(any(target_os = "linux", test))]
fn aggregate_linux_group(samples: &[LinuxSample]) -> Option<(Reading, &'static str)> {
    if samples.is_empty() {
        return None;
    }
    if samples.len() == 1 {
        return Some((
            Reading {
                rss_bytes: samples[0].rss_bytes,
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
    if samples.iter().all(|s| s.shared_vmas.is_some()) {
        let rss_sum = samples
            .iter()
            .try_fold(0u64, |sum, s| sum.checked_add(s.rss_bytes))?;
        let dup =
            shared_region_duplicate_bytes(samples.iter().filter_map(|s| s.shared_vmas.as_deref()));
        return Some((
            Reading {
                rss_bytes: rss_sum.saturating_sub(dup),
                footprint_peak_bytes: None,
            },
            "linux_smaps_vma_dedup",
        ));
    }
    None
}

/// Pure iterative BFS process-tree expansion over `(pid, ppid)` entries (zero runtime recursion),
/// shared by Linux (`/proc`) and Windows (`CreateToolhelp32Snapshot`).
#[cfg(any(target_os = "linux", target_os = "windows", test))]
fn discover_descendants_from_edges(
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

/// Aggregates simultaneous Windows per-PID snapshots using resident working-set counters
/// (`WorkingSetSize`) for RSS, NEVER substituting nonresident private commit (`PrivateUsage`) for
/// RSS. Private commit is summed separately via [`windows_private_commit_bytes`].
#[cfg(any(target_os = "windows", test))]
fn aggregate_windows_group(samples: &[WindowsSample]) -> Option<(Reading, &'static str)> {
    if samples.is_empty() {
        return None;
    }
    if samples.len() == 1 {
        return Some((
            Reading {
                rss_bytes: samples[0].working_set_bytes,
                footprint_peak_bytes: None,
            },
            "single_pid",
        ));
    }
    let ws_sum = samples
        .iter()
        .try_fold(0u64, |sum, s| sum.checked_add(s.working_set_bytes))?;
    Some((
        Reading {
            rss_bytes: ws_sum,
            footprint_peak_bytes: None,
        },
        "windows_working_set_sum",
    ))
}

#[cfg(any(target_os = "windows", test))]
fn windows_private_commit_bytes(samples: &[WindowsSample]) -> Option<u64> {
    if samples.is_empty() {
        return None;
    }
    samples
        .iter()
        .try_fold(0u64, |sum, s| sum.checked_add(s.private_bytes))
}

/// `PROCESSENTRY32W` (`<tlhelp32.h>`) layout on 64-bit Windows (`x86_64` and `aarch64`): 568 bytes.
#[cfg(any(target_os = "windows", test))]
#[repr(C)]
struct ProcessEntry32W {
    dw_size: u32,
    cnt_usage: u32,
    th32_process_id: u32,
    th32_default_heap_id: usize,
    th32_module_id: u32,
    cnt_threads: u32,
    th32_parent_process_id: u32,
    pc_pri_class_base: i32,
    dw_flags: u32,
    sz_exe_file: [u16; 260],
}

#[cfg(target_os = "linux")]
mod platform {
    use super::{LinuxSample, Pid, ReadError, Reading};
    use std::ffi::{c_int, c_long};
    use std::time::Duration;

    pub type PidSample = LinuxSample;

    /// `_SC_CLK_TCK` on Linux (`<unistd.h>`).
    const SC_CLK_TCK: c_int = 2;

    unsafe extern "C" {
        fn sysconf(name: c_int) -> c_long;
    }

    pub fn os_clock_tick() -> Duration {
        // SAFETY: `sysconf(_SC_CLK_TCK)` takes no pointers and is thread-safe.
        let hz = unsafe { sysconf(SC_CLK_TCK) };
        u32::try_from(hz)
            .ok()
            .filter(|&n| n > 0)
            .map_or(Duration::from_millis(10), |n| Duration::from_secs(1) / n)
    }

    pub fn read(pid: Pid) -> Result<Reading, ReadError> {
        let status = std::fs::read(format!("/proc/{pid}/status"))
            .map_err(|error| super::linux_read_error(error, pid))?;
        super::parse_linux_status(&status, pid)
    }

    pub fn sample_pid(
        pid: Pid,
        need_pss: bool,
        _cached: Option<&PidSample>,
        _force_regions: bool,
    ) -> Result<PidSample, ReadError> {
        let status = std::fs::read(format!("/proc/{pid}/status"))
            .map_err(|error| super::linux_read_error(error, pid))?;
        let rollup = if need_pss {
            std::fs::read(format!("/proc/{pid}/smaps_rollup")).ok()
        } else {
            None
        };
        let smaps = if need_pss && rollup.is_none() {
            std::fs::read(format!("/proc/{pid}/smaps")).ok()
        } else {
            None
        };
        super::parse_linux_status_sample(&status, rollup.as_deref(), smaps.as_deref(), pid)
    }

    pub fn aggregate_samples(
        samples: &[PidSample],
    ) -> Option<(Reading, Option<u64>, &'static str)> {
        super::aggregate_linux_group(samples).map(|(r, how)| (r, None, how))
    }

    pub fn discover_tree(roots: &[Pid], exclude: Option<Pid>) -> Vec<Pid> {
        let mut pairs: Vec<(Pid, Pid)> = Vec::new();
        if let Ok(entries) = std::fs::read_dir("/proc") {
            for entry in entries.flatten() {
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                let Some(pid) = name.parse::<i32>().ok().filter(|&n| n > 0) else {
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
        super::discover_descendants_from_edges(roots, &pairs, exclude)
    }
}

#[cfg(target_os = "windows")]
mod platform {
    use super::{Pid, ProcessEntry32W, ReadError, Reading, WindowsSample};
    use std::ffi::c_void;
    use std::time::Duration;

    pub type PidSample = WindowsSample;

    const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
    const TH32CS_SNAPPROCESS: u32 = 0x0000_0002;
    const INVALID_HANDLE_VALUE: *mut c_void = (-1isize) as *mut c_void;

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
        fn CreateToolhelp32Snapshot(flags: u32, th32_process_id: u32) -> *mut c_void;
        fn Process32FirstW(snapshot: *mut c_void, entry: *mut ProcessEntry32W) -> i32;
        fn Process32NextW(snapshot: *mut c_void, entry: *mut ProcessEntry32W) -> i32;
        fn GetSystemTimeAdjustment(
            time_adjustment: *mut u32,
            time_increment: *mut u32,
            time_adjustment_disabled: *mut i32,
        ) -> i32;
    }

    pub fn os_clock_tick() -> Duration {
        let mut adj: u32 = 0;
        let mut inc_100ns: u32 = 0;
        let mut disabled: i32 = 0;
        // SAFETY: All three out-pointers reference live stack variables.
        let ok =
            unsafe { GetSystemTimeAdjustment(&raw mut adj, &raw mut inc_100ns, &raw mut disabled) };
        if ok != 0 && inc_100ns > 0 {
            Duration::from_nanos(u64::from(inc_100ns).saturating_mul(100))
        } else {
            // Standard 64 Hz Windows timer tick fallback when query fails.
            Duration::from_secs(1) / 64
        }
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

    pub fn sample_pid(
        pid: Pid,
        _multi: bool,
        _cached: Option<&PidSample>,
        _force_regions: bool,
    ) -> Result<PidSample, ReadError> {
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
        let s = sample_pid(pid, false, None, false)?;
        Ok(Reading {
            rss_bytes: s.peak_working_set_bytes,
            footprint_peak_bytes: None,
        })
    }

    pub fn aggregate_samples(
        samples: &[PidSample],
    ) -> Option<(Reading, Option<u64>, &'static str)> {
        let (reading, how) = super::aggregate_windows_group(samples)?;
        let priv_commit = super::windows_private_commit_bytes(samples);
        Some((reading, priv_commit, how))
    }

    pub fn discover_tree(roots: &[Pid], exclude: Option<Pid>) -> Vec<Pid> {
        // SAFETY: `CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)` takes a read-only snapshot of
        // all live processes on the system.
        let snap = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
        if snap.is_null() || snap == INVALID_HANDLE_VALUE {
            return super::discover_descendants_from_edges(roots, &[], exclude);
        }
        let mut pairs: Vec<(Pid, Pid)> = Vec::new();
        let Ok(dw_size) = u32::try_from(std::mem::size_of::<ProcessEntry32W>()) else {
            // SAFETY: `snap` is a valid non-null Toolhelp snapshot handle.
            unsafe {
                CloseHandle(snap);
            }
            return super::discover_descendants_from_edges(roots, &[], exclude);
        };
        let mut entry = ProcessEntry32W {
            dw_size,
            cnt_usage: 0,
            th32_process_id: 0,
            th32_default_heap_id: 0,
            th32_module_id: 0,
            cnt_threads: 0,
            th32_parent_process_id: 0,
            pc_pri_class_base: 0,
            dw_flags: 0,
            sz_exe_file: [0; 260],
        };
        // SAFETY: `snap` is a valid snapshot handle and `entry` has `dw_size` set to
        // `sizeof(PROCESSENTRY32W)`.
        let mut has_row = unsafe { Process32FirstW(snap, &raw mut entry) } != 0;
        while has_row {
            if let (Ok(pid), Ok(ppid)) = (
                i32::try_from(entry.th32_process_id),
                i32::try_from(entry.th32_parent_process_id),
            ) && pid > 0
                && ppid > 0
            {
                pairs.push((Pid(pid), Pid(ppid)));
            }
            // SAFETY: `snap` and `entry` remain valid for `Process32NextW`.
            has_row = unsafe { Process32NextW(snap, &raw mut entry) } != 0;
        }
        // SAFETY: `snap` was returned valid by `CreateToolhelp32Snapshot` above.
        unsafe {
            CloseHandle(snap);
        }
        super::discover_descendants_from_edges(roots, &pairs, exclude)
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
mod platform {
    use super::{Pid, ReadError, Reading};
    use std::time::Duration;

    #[derive(Clone, Copy)]
    pub struct PidSample(pub Reading);

    pub fn os_clock_tick() -> Duration {
        Duration::from_millis(10)
    }

    pub fn read(pid: Pid) -> Result<Reading, ReadError> {
        Err(ReadError::Refused {
            pid,
            why: "this platform has no reading (macOS, Linux, and Windows do)".to_owned(),
        })
    }

    pub fn sample_pid(
        pid: Pid,
        _multi: bool,
        _cached: Option<&PidSample>,
        _force_regions: bool,
    ) -> Result<PidSample, ReadError> {
        read(pid).map(PidSample)
    }

    pub fn aggregate_samples(
        _samples: &[PidSample],
    ) -> Option<(Reading, Option<u64>, &'static str)> {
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

/// Adaptive wait between simultaneous memory snapshots, derived from the OS clock tick
/// (`1 / _SC_CLK_TCK` or Win32 `GetSystemTimeAdjustment`), hardware parallelism, and the measured
/// cost of the last probe:
/// - Lower-bounded by `one_tick / cores` so multi-core hosts achieve sub-millisecond transient
///   capture while single-core hosts stay at one OS tick.
/// - Lower-bounded by `probe_cost` so expensive probes on large process trees automatically back
///   off, capping sampler CPU below 50% of a single core (and `<= 1 / (2 * cores)` of host CPU)
///   without introducing multi-tick blind windows when one PID changes and triggers a region scan.
fn adaptive_sample_wait(one_tick: Duration, cores: u32, probe_cost: Duration) -> Duration {
    let cores = cores.max(1);
    let tick_slice = one_tick / cores;
    tick_slice.max(probe_cost)
}

struct SamplerState {
    scope: ServerScope,
    /// Ordered list of every non-self PID ever successfully sampled.
    ever_sampled: Vec<Pid>,
    /// Currently live tracked PIDs (retired PIDs are removed immediately upon exit so dead workers
    /// never combine with replacements in a simultaneous snapshot).
    live_pids: Vec<Pid>,
    /// Last per-PID sample (for macOS unchanged-`(rss, fp)` region-scan cache ONLY; never mixed
    /// back into `current` after a process exits).
    cached: BTreeMap<Pid, platform::PidSample>,
    /// Retired/unreadable PIDs recorded with their failure reason for `server_pids_unread_at_end`.
    retired_errors: BTreeMap<Pid, String>,
    high_group: Option<Reading>,
    high_private_commit: Option<u64>,
    high_combined: Option<Reading>,
    accounting: &'static str,
    samples_taken: u64,
    first_sample_at: Option<Instant>,
    last_sample_at: Option<Instant>,
}

impl SamplerState {
    fn own_pid() -> Option<Pid> {
        #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
        {
            Pid::own()
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
        {
            None
        }
    }

    fn refresh(&mut self, discover_tree_now: bool, force_regions: bool) -> bool {
        let own = Self::own_pid();
        if self.scope.is_tree() && discover_tree_now {
            for pid in platform::discover_tree(self.scope.roots(), own) {
                if !self.live_pids.contains(&pid) && !self.retired_errors.contains_key(&pid) {
                    self.live_pids.push(pid);
                }
            }
        }
        if self.live_pids.is_empty() {
            return false;
        }
        let client_now = client_current_reading();
        let (batch, rising) = {
            #[cfg(target_os = "macos")]
            {
                let snap = platform::sample_live_group(
                    &self.live_pids,
                    &self.cached,
                    force_regions,
                    self.high_group,
                    self.high_combined,
                    client_now,
                );
                (snap.outcomes, snap.rising)
            }
            #[cfg(not(target_os = "macos"))]
            {
                let multi = self.live_pids.len() > 1;
                let rows: Vec<_> = self
                    .live_pids
                    .iter()
                    .map(|&pid| {
                        let prev = self.cached.get(&pid);
                        (pid, platform::sample_pid(pid, multi, prev, force_regions))
                    })
                    .collect();
                (rows, false)
            }
        };
        let mut still_live: Vec<Pid> = Vec::with_capacity(self.live_pids.len());
        let mut current: Vec<platform::PidSample> = Vec::with_capacity(self.live_pids.len());
        for (pid, outcome) in batch {
            match outcome {
                Ok(sample) => {
                    if !self.ever_sampled.contains(&pid) {
                        self.ever_sampled.push(pid);
                    }
                    self.cached.insert(pid, sample.clone());
                    still_live.push(pid);
                    current.push(sample);
                }
                Err(e) => {
                    // Retire exited/unreadable PID immediately so its stale memory can never sum
                    // with a replacement worker's memory in any simultaneous snapshot.
                    self.cached.remove(&pid);
                    if self.ever_sampled.contains(&pid) || self.scope.roots().contains(&pid) {
                        self.retired_errors
                            .entry(pid)
                            .or_insert_with(|| e.to_string());
                    }
                }
            }
        }
        self.live_pids = still_live;

        let now = Instant::now();
        self.samples_taken = self.samples_taken.saturating_add(1);
        if self.first_sample_at.is_none() {
            self.first_sample_at = Some(now);
        }
        self.last_sample_at = Some(now);

        if let Some((group_now, priv_commit, accounting)) = platform::aggregate_samples(&current) {
            self.high_group = Some(match self.high_group {
                Some(prev) => prev.highest(group_now),
                None => group_now,
            });
            if let Some(pc) = priv_commit {
                self.high_private_commit =
                    Some(self.high_private_commit.map_or(pc, |prev| prev.max(pc)));
            }
            self.accounting = accounting;

            if let Some(client_now) = client_now {
                let combined_now = Reading {
                    rss_bytes: client_now.rss_bytes.saturating_add(group_now.rss_bytes),
                    footprint_peak_bytes: client_now
                        .footprint_peak_bytes
                        .zip(group_now.footprint_peak_bytes)
                        .map(|(c, s)| c.saturating_add(s)),
                };
                self.high_combined = Some(match self.high_combined {
                    Some(prev) => prev.highest(combined_now),
                    None => combined_now,
                });
            }
        }
        rising
    }
}

/// The servers' memory over a run (`--server-pids` / `--server-tree`): collects simultaneous
/// current snapshots of all live tracked server processes (retiring exited workers immediately,
/// deduplicating overlapping shared regions across processes, and excluding this benchmark client
/// in both `--server-pids` and `--server-tree` modes).
pub struct Servers {
    state: Arc<Mutex<SamplerState>>,
    stop: Arc<(Mutex<bool>, Condvar)>,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl Servers {
    /// Reads every server once via `--server-pids` (exact PID list).
    #[cfg(test)]
    pub fn start(pids: &ServerPids) -> Result<Self, ReadError> {
        Self::start_scope(&ServerScope::Exact(pids.clone()))
    }

    /// Reads every non-self server once and starts the adaptive background sampler for the run.
    /// An explicitly listed non-self root PID that cannot be read at start is refused.
    pub fn start_scope(scope: &ServerScope) -> Result<Self, ReadError> {
        let own = SamplerState::own_pid();
        let roots = scope.roots();
        let initial_pids: Vec<Pid> = if scope.is_tree() {
            platform::discover_tree(roots, own)
        } else {
            roots.iter().copied().filter(|&p| own != Some(p)).collect()
        };

        // Self-only invocation (`--server-pids $$` or `--server-tree $$`): exclude this client so
        // it is never charged twice.
        if initial_pids.is_empty() && roots.iter().all(|&r| own == Some(r)) {
            let state = SamplerState {
                scope: scope.clone(),
                ever_sampled: Vec::new(),
                live_pids: Vec::new(),
                cached: BTreeMap::new(),
                retired_errors: BTreeMap::new(),
                high_group: Some(Reading::zero_for_platform()),
                high_private_commit: None,
                high_combined: client_current_reading(),
                accounting: "self_excluded",
                samples_taken: 1,
                first_sample_at: Some(Instant::now()),
                last_sample_at: Some(Instant::now()),
            };
            return Ok(Self {
                state: Arc::new(Mutex::new(state)),
                stop: Arc::new((Mutex::new(false), Condvar::new())),
                worker: None,
            });
        }

        let multi = initial_pids.len() > 1;
        let mut ever_sampled = Vec::with_capacity(initial_pids.len());
        let mut live_pids = Vec::with_capacity(initial_pids.len());
        let mut cached = BTreeMap::new();
        let mut active = Vec::with_capacity(initial_pids.len());
        for &pid in &initial_pids {
            let is_root = roots.contains(&pid);
            match platform::sample_pid(pid, multi, None, true) {
                Ok(sample) => {
                    ever_sampled.push(pid);
                    live_pids.push(pid);
                    cached.insert(pid, sample.clone());
                    active.push(sample);
                }
                Err(e) if is_root => return Err(e),
                Err(_) => {}
            }
        }
        let now = Instant::now();
        let (high_group, high_private_commit, accounting) =
            match platform::aggregate_samples(&active) {
                Some((reading, priv_commit, how)) => (Some(reading), priv_commit, how),
                None => (None, None, "unavailable"),
            };
        let high_combined = high_group.and_then(|g| {
            let c = client_current_reading()?;
            Some(Reading {
                rss_bytes: c.rss_bytes.saturating_add(g.rss_bytes),
                footprint_peak_bytes: c
                    .footprint_peak_bytes
                    .zip(g.footprint_peak_bytes)
                    .map(|(a, b)| a.saturating_add(b)),
            })
        });

        let state = Arc::new(Mutex::new(SamplerState {
            scope: scope.clone(),
            ever_sampled,
            live_pids,
            cached,
            retired_errors: BTreeMap::new(),
            high_group,
            high_private_commit,
            high_combined,
            accounting,
            samples_taken: 1,
            first_sample_at: Some(now),
            last_sample_at: Some(now),
        }));
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let bg_state = Arc::clone(&state);
        let bg_stop = Arc::clone(&stop);
        let worker = std::thread::Builder::new()
            .name("bench-mem-sampler".into())
            .spawn(move || {
                let one_tick = platform::os_clock_tick();
                let cores = u32::try_from(
                    std::thread::available_parallelism().map_or(1, std::num::NonZero::get),
                )
                .unwrap_or(1)
                .max(1);
                let mut last_full = Instant::now();
                let mut last_growth: Option<Instant> = None;
                let tick_slice = one_tick / cores;
                loop {
                    let probe_start = Instant::now();
                    let do_full = probe_start.saturating_duration_since(last_full) >= one_tick;
                    if do_full {
                        last_full = probe_start;
                    }
                    let (has_live, rising) = {
                        let mut guard = bg_state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        // Re-discover process-tree children once per OS tick; per-PID shared
                        // regions refresh automatically whenever `(rss, footprint)` changes and
                        // can beat the recorded peak, plus unconditionally at start, explicit phase
                        // `sample()`, and `finish_summary()`.
                        let rising = guard.refresh(do_full, false);
                        (!guard.live_pids.is_empty() || guard.scope.is_tree(), rising)
                    };
                    if !has_live {
                        break;
                    }
                    let now = Instant::now();
                    if rising {
                        last_growth = Some(now);
                    }
                    let (lock, _cv) = &*bg_stop;
                    let held = lock
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if *held {
                        break;
                    }
                    // Stay hot through one `tick_slice` after any observed growth so brief gaps
                    // between individual page faults never put the sampler to sleep before an
                    // active allocation ramp reaches its peak.
                    let tracking_ramp =
                        last_growth.is_some_and(|t| now.saturating_duration_since(t) < tick_slice);
                    if tracking_ramp {
                        drop(held);
                        std::thread::yield_now();
                        continue;
                    }
                    let wait = adaptive_sample_wait(one_tick, cores, probe_start.elapsed());
                    #[cfg(target_os = "macos")]
                    {
                        drop(held);
                        if platform::wait_cadence(wait, &bg_stop) {
                            break;
                        }
                    }
                    #[cfg(not(target_os = "macos"))]
                    {
                        let (held, _) = _cv
                            .wait_timeout_while(held, wait, |stopped| !*stopped)
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if *held {
                            break;
                        }
                    }
                }
            })
            .ok();

        Ok(Self {
            state,
            stop,
            worker,
        })
    }

    /// Takes an immediate synchronous simultaneous snapshot (e.g. at a phase boundary).
    pub fn sample(&mut self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.refresh(true, true);
    }

    fn stop_worker(&mut self) {
        {
            let (lock, cv) = &*self.stop;
            let mut stopped = lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *stopped = true;
            cv.notify_all();
        }
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }

    /// Stops background sampling, takes one final uncached simultaneous snapshot, and returns the
    /// typed memory summary.
    pub fn finish_summary(mut self) -> ServerMemory {
        self.stop_worker();
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.refresh(true, true);
        let pids_sampled: Vec<i32> = guard.ever_sampled.iter().map(|p| p.0).collect();
        let unread_at_end: Vec<(i32, String)> = guard
            .retired_errors
            .iter()
            .map(|(p, err)| (p.0, err.clone()))
            .collect();
        let sample_interval_ms = match (guard.first_sample_at, guard.last_sample_at) {
            (Some(first), Some(last)) if guard.samples_taken >= 2 => {
                let elapsed_ms = last.saturating_duration_since(first).as_secs_f64() * 1000.0;
                Some(round_tenth(elapsed_ms / (guard.samples_taken - 1) as f64))
            }
            _ => None,
        };
        ServerMemory {
            pids_sampled,
            rss_max_mb: guard.high_group.map(|g| mib(g.rss_bytes)),
            footprint_peak_mb: guard
                .high_group
                .and_then(|g| g.footprint_peak_bytes.map(mib)),
            private_commit_mb: guard.high_private_commit.map(mib),
            simultaneous_total_rss_max_mb: guard.high_combined.map(|g| mib(g.rss_bytes)),
            simultaneous_total_footprint_peak_mb: guard
                .high_combined
                .and_then(|g| g.footprint_peak_bytes.map(mib)),
            unread_at_end,
            accounting: guard.accounting,
            sample_scope: guard.scope.label(),
            samples_taken: guard.samples_taken,
            sample_interval_ms,
        }
    }

    /// Reads every server again and reports the summary as JSON.
    #[cfg(test)]
    pub fn finish(self) -> serde_json::Value {
        self.finish_summary().to_json()
    }
}

impl Drop for Servers {
    fn drop(&mut self) {
        self.stop_worker();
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
        let tree_err = ServerPids::parse_flag("--server-tree", "root")
            .unwrap_err()
            .to_string();
        assert!(tree_err.contains("--server-tree"), "{tree_err}");
        assert!(!tree_err.contains("--server-pids"), "{tree_err}");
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

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn own_peaks_are_positive_and_rise_with_a_touched_buffer() {
        let rss_before = rss_max_mb().unwrap();
        assert!(rss_before > 0.0);
        let footprint_before = footprint_peak_mb();
        assert_eq!(footprint_before.is_some(), cfg!(target_os = "macos"));
        let peak_before = rss_before.max(footprint_before.unwrap_or(0.0));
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

    /// `--server-pids` sampling on a live process gives positive figures; a pid no process has is
    /// refused with `NoProcess`.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn servers_sample_a_live_pid_and_refuse_one_without_a_process() {
        let mut child = std::process::Command::new("cat")
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let pid = Pid(i32::try_from(child.id()).unwrap());
        let servers = Servers::start(&ServerPids(vec![pid])).unwrap();
        let report = servers.finish();
        assert_eq!(report["server_pids_sampled"], serde_json::json!([pid.0]));
        assert!(report["server_rss_max_mb"].as_f64().unwrap() > 0.0);
        assert_eq!(
            report["server_footprint_peak_mb"]
                .as_f64()
                .is_some_and(|mb| mb > 0.0),
            cfg!(target_os = "macos")
        );
        assert_eq!(report["server_pids_unread_at_end"], serde_json::json!([]));
        let none = Pid(i32::MAX);
        assert!(matches!(
            Servers::start(&ServerPids(vec![pid, none])),
            Err(ReadError::NoProcess(missing)) if missing == none
        ));
        drop(child.stdin.take());
        let _ = child.wait();
    }

    /// Supplying this benchmark client's own PID via `--server-pids` or `--server-tree` excludes
    /// self consistently so the client is never double-counted in combined totals.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn servers_exclude_own_pid_in_both_exact_and_tree_scopes() {
        let own = Pid::own().unwrap();
        let exact_self = Servers::start_scope(&ServerScope::Exact(ServerPids(vec![own])))
            .unwrap()
            .finish_summary();
        assert_eq!(exact_self.pids_sampled, Vec::<i32>::new());
        assert_eq!(exact_self.rss_max_mb, Some(0.0));
        assert_eq!(exact_self.accounting, "self_excluded");
        if cfg!(target_os = "macos") {
            assert_eq!(exact_self.footprint_peak_mb, Some(0.0));
        }
        let client = ProcessMemory::own();
        let total = totals(client, ServerSide::External(Some(&exact_self)));
        assert_eq!(total.rss_max_mb, client.rss_max_mb);
        assert_eq!(total.footprint_peak_mb, client.footprint_peak_mb);

        // Exact list with `[own, child]` excludes `own` and still samples `child`.
        let mut child = std::process::Command::new("cat")
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let child_pid = Pid(i32::try_from(child.id()).unwrap());
        let exact_mixed =
            Servers::start_scope(&ServerScope::Exact(ServerPids(vec![own, child_pid])))
                .unwrap()
                .finish_summary();
        assert_eq!(exact_mixed.pids_sampled, vec![child_pid.0]);
        assert!(!exact_mixed.pids_sampled.contains(&own.0));

        // Tree rooted at `own` excludes `own` while discovering live descendants (including `child`).
        let tree_self = Servers::start_scope(&ServerScope::Tree(ServerPids(vec![own])))
            .unwrap()
            .finish_summary();
        assert!(!tree_self.pids_sampled.contains(&own.0));
        assert!(tree_self.pids_sampled.contains(&child_pid.0));

        drop(child.stdin.take());
        let _ = child.wait();
    }

    /// The FFI structs match the C compiler's view of the system headers: struct sizes, alignments,
    /// field byte offsets, AND exact field widths for every field read by the collector.
    #[cfg(target_os = "macos")]
    #[test]
    fn rusage_layout_matches_the_system_headers() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("layout.c");
        let bin = dir.path().join("layout");
        std::fs::write(
            &src,
            "#include <stdio.h>\n#include <stddef.h>\n#include <sys/resource.h>\n#include <sys/proc_info.h>\n\
             int main(void) {\n\
               struct rusage_info_v4 ri;\n\
               struct proc_regioninfo pri;\n\
               printf(\"%zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %d %d %d %d\\n\",\n\
                 sizeof(struct rusage), offsetof(struct rusage, ru_maxrss), _Alignof(struct rusage),\n\
                 sizeof(struct rusage_info_v4), _Alignof(struct rusage_info_v4),\n\
                 offsetof(struct rusage_info_v4, ri_resident_size), sizeof(ri.ri_resident_size),\n\
                 offsetof(struct rusage_info_v4, ri_phys_footprint), sizeof(ri.ri_phys_footprint),\n\
                 offsetof(struct rusage_info_v4, ri_lifetime_max_phys_footprint), sizeof(ri.ri_lifetime_max_phys_footprint),\n\
                 sizeof(struct proc_regioninfo), _Alignof(struct proc_regioninfo),\n\
                 offsetof(struct proc_regioninfo, pri_offset), sizeof(pri.pri_offset),\n\
                 offsetof(struct proc_regioninfo, pri_pages_resident), sizeof(pri.pri_pages_resident),\n\
                 offsetof(struct proc_regioninfo, pri_share_mode), sizeof(pri.pri_share_mode),\n\
                 offsetof(struct proc_regioninfo, pri_obj_id), sizeof(pri.pri_obj_id),\n\
                 offsetof(struct proc_regioninfo, pri_depth), sizeof(pri.pri_depth),\n\
                 offsetof(struct proc_regioninfo, pri_address), sizeof(pri.pri_address),\n\
                 offsetof(struct proc_regioninfo, pri_size), sizeof(pri.pri_size),\n\
                 sizeof(struct proc_regionwithpathinfo), _Alignof(struct proc_regionwithpathinfo),\n\
                 offsetof(struct proc_regionwithpathinfo, prp_prinfo),\n\
                 offsetof(struct proc_regionwithpathinfo, prp_vip.vip_path),\n\
                 PROC_PIDREGIONPATHINFO, SM_SHARED, SM_TRUESHARED, SM_SHARED_ALIASED);\n\
               return 0;\n\
             }\n",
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
        let ri_zero: platform::RusageInfoV4 = unsafe { std::mem::zeroed() };
        let pri_zero: platform::ProcRegionInfo = unsafe { std::mem::zeroed() };
        let rust = vec![
            std::mem::size_of::<rusage::Rusage>(),
            std::mem::offset_of!(rusage::Rusage, ru_maxrss),
            std::mem::align_of::<rusage::Rusage>(),
            std::mem::size_of::<platform::RusageInfoV4>(),
            std::mem::align_of::<platform::RusageInfoV4>(),
            std::mem::offset_of!(platform::RusageInfoV4, ri_resident_size),
            std::mem::size_of_val(&ri_zero.ri_resident_size),
            std::mem::offset_of!(platform::RusageInfoV4, ri_phys_footprint),
            std::mem::size_of_val(&ri_zero.ri_phys_footprint),
            std::mem::offset_of!(platform::RusageInfoV4, ri_lifetime_max_phys_footprint),
            std::mem::size_of_val(&ri_zero.ri_lifetime_max_phys_footprint),
            std::mem::size_of::<platform::ProcRegionInfo>(),
            std::mem::align_of::<platform::ProcRegionInfo>(),
            std::mem::offset_of!(platform::ProcRegionInfo, pri_offset),
            std::mem::size_of_val(&pri_zero.pri_offset),
            std::mem::offset_of!(platform::ProcRegionInfo, pri_pages_resident),
            std::mem::size_of_val(&pri_zero.pri_pages_resident),
            std::mem::offset_of!(platform::ProcRegionInfo, pri_share_mode),
            std::mem::size_of_val(&pri_zero.pri_share_mode),
            std::mem::offset_of!(platform::ProcRegionInfo, pri_obj_id),
            std::mem::size_of_val(&pri_zero.pri_obj_id),
            std::mem::offset_of!(platform::ProcRegionInfo, pri_depth),
            std::mem::size_of_val(&pri_zero.pri_depth),
            std::mem::offset_of!(platform::ProcRegionInfo, pri_address),
            std::mem::size_of_val(&pri_zero.pri_address),
            std::mem::offset_of!(platform::ProcRegionInfo, pri_size),
            std::mem::size_of_val(&pri_zero.pri_size),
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
        assert_eq!(std::mem::size_of_val(&pri_zero.pri_obj_id), 4);
        assert_eq!(std::mem::size_of_val(&pri_zero.pri_depth), 4);
    }

    #[test]
    fn windows_process_entry_layout_matches_win32_64bit_abi() {
        if std::mem::size_of::<usize>() == 8 {
            assert_eq!(std::mem::size_of::<ProcessEntry32W>(), 568);
            assert_eq!(std::mem::offset_of!(ProcessEntry32W, dw_size), 0);
            assert_eq!(std::mem::offset_of!(ProcessEntry32W, th32_process_id), 8);
            assert_eq!(
                std::mem::offset_of!(ProcessEntry32W, th32_default_heap_id),
                16
            );
            assert_eq!(
                std::mem::offset_of!(ProcessEntry32W, th32_parent_process_id),
                32
            );
            assert_eq!(std::mem::offset_of!(ProcessEntry32W, sz_exe_file), 44);
        }
    }

    fn mk_server_mem(rss: Option<f64>, fp: Option<f64>, accounting: &'static str) -> ServerMemory {
        ServerMemory {
            pids_sampled: vec![42],
            rss_max_mb: rss,
            footprint_peak_mb: fp,
            private_commit_mb: None,
            simultaneous_total_rss_max_mb: None,
            simultaneous_total_footprint_peak_mb: None,
            unread_at_end: vec![],
            accounting,
            sample_scope: "exact_pids_timed_window",
            samples_taken: 1,
            sample_interval_ms: None,
        }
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

        let pg_unmeasured = totals(client_macos, ServerSide::for_target("postgres", None));
        let json = serde_json::json!({
            "total_rss_max_mb": pg_unmeasured.rss_max_mb,
            "total_footprint_peak_mb": pg_unmeasured.footprint_peak_mb,
        });
        assert!(json["total_rss_max_mb"].is_null());
        assert!(json["total_footprint_peak_mb"].is_null());

        let server_macos = mk_server_mem(Some(20.2), Some(100.1), "single_pid");
        assert_eq!(
            totals(client_macos, ServerSide::External(Some(&server_macos))),
            ProcessMemory {
                rss_max_mb: Some(30.3),
                footprint_peak_mb: Some(108.3),
            }
        );

        let server_linux = mk_server_mem(Some(120.4), None, "linux_smaps_rollup_pss");
        assert_eq!(
            totals(client_linux, ServerSide::External(Some(&server_linux))),
            ProcessMemory {
                rss_max_mb: Some(134.7),
                footprint_peak_mb: None,
            }
        );

        let missing_server_rss = mk_server_mem(None, Some(50.0), "single_pid");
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
        let server = mk_server_mem(Some(50.0), Some(40.0), "single_pid");
        let client = ProcessMemory {
            rss_max_mb: Some(49.8),
            footprint_peak_mb: Some(13.7),
        };

        for target in embedded {
            assert!(is_embedded_target(target), "{target} must be embedded");
            assert_eq!(ServerSide::for_target(target, None), ServerSide::Embedded);
            assert_eq!(totals(client, ServerSide::for_target(target, None)), client);
            assert_eq!(
                ServerSide::for_target(target, Some(&server)),
                ServerSide::External(Some(&server))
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
                }
            );
            assert_eq!(
                totals(client, ServerSide::for_target(target, Some(&server))),
                ProcessMemory {
                    rss_max_mb: Some(99.8),
                    footprint_peak_mb: Some(53.7),
                }
            );
        }
    }

    /// Multi-PID deduplication and fail-closed controls across macOS, Linux, and Windows:
    /// - macOS identical mappings deduplicate, disjoint ranges of the SAME `obj_id` count BOTH
    ///   (128 MiB), partial overlaps deduplicate ONLY the overlap (96 MiB).
    /// - Linux `smaps_rollup` PSS and `smaps` VMA intervals count disjoint files in full (128 MiB)
    ///   and deduplicate shared pages; missing mapping evidence returns `None` (never discounts
    ///   unrelated files).
    /// - Windows RSS uses `WorkingSetSize` (8 MiB for two 4 MiB working sets with 128 MiB private
    ///   commit each) and reports private commit separately (256 MiB).
    #[test]
    fn multi_pid_aggregation_deduplicates_shared_buffers_across_macos_linux_and_windows() {
        let mib_bytes = 1u64 << 20;
        let shm = 128 * mib_bytes;
        let file_mmap = 16 * mib_bytes;
        let priv_each = 4 * mib_bytes;

        // 1a. macOS identical shared anon + shared file across 4 PG processes.
        let mac_samples: Vec<(Reading, Option<MacSharedObjects>)> = (0..4)
            .map(|_| {
                let shm_reg = SharedRegion {
                    object: 0xDEAD_BEEFu32,
                    offset: 0,
                    size: shm,
                    resident_bytes: shm,
                };
                let file_reg = SharedRegion {
                    object: 0xF11E_CAFEu32,
                    offset: 0,
                    size: file_mmap,
                    resident_bytes: file_mmap,
                };
                (
                    Reading {
                        rss_bytes: priv_each + shm + file_mmap,
                        footprint_peak_bytes: Some(priv_each + shm),
                    },
                    Some(MacSharedObjects {
                        all_shared: vec![shm_reg, file_reg],
                        anon_shared: vec![shm_reg],
                    }),
                )
            })
            .collect();
        let (mac_tot, mac_mode) = aggregate_macos_group(&mac_samples).unwrap();
        assert_eq!(mac_mode, "macos_vm_regions_dedup");
        assert_eq!(mac_tot.rss_bytes, 4 * priv_each + shm + file_mmap);
        assert_eq!(mac_tot.footprint_peak_bytes, Some(4 * priv_each + shm));

        // 1b. macOS DISJOINT 64 MiB ranges of the SAME kernel object ID must count BOTH (128 MiB).
        let disjoint_64 = 64 * mib_bytes;
        let mac_disjoint = vec![
            (
                Reading {
                    rss_bytes: disjoint_64,
                    footprint_peak_bytes: Some(0),
                },
                Some(MacSharedObjects {
                    all_shared: vec![SharedRegion {
                        object: 17,
                        offset: 0,
                        size: disjoint_64,
                        resident_bytes: disjoint_64,
                    }],
                    anon_shared: vec![],
                }),
            ),
            (
                Reading {
                    rss_bytes: disjoint_64,
                    footprint_peak_bytes: Some(0),
                },
                Some(MacSharedObjects {
                    all_shared: vec![SharedRegion {
                        object: 17,
                        offset: disjoint_64,
                        size: disjoint_64,
                        resident_bytes: disjoint_64,
                    }],
                    anon_shared: vec![],
                }),
            ),
        ];
        let (disjoint_tot, disjoint_mode) = aggregate_macos_group(&mac_disjoint).unwrap();
        assert_eq!(disjoint_mode, "macos_vm_regions_dedup");
        assert_eq!(disjoint_tot.rss_bytes, 2 * disjoint_64);

        // 1c. macOS PARTIAL overlap [0, 64 MiB) and [32 MiB, 96 MiB) of same object -> 96 MiB.
        let mac_partial = vec![
            (
                Reading {
                    rss_bytes: disjoint_64,
                    footprint_peak_bytes: Some(0),
                },
                Some(MacSharedObjects {
                    all_shared: vec![SharedRegion {
                        object: 17,
                        offset: 0,
                        size: disjoint_64,
                        resident_bytes: disjoint_64,
                    }],
                    anon_shared: vec![],
                }),
            ),
            (
                Reading {
                    rss_bytes: disjoint_64,
                    footprint_peak_bytes: Some(0),
                },
                Some(MacSharedObjects {
                    all_shared: vec![SharedRegion {
                        object: 17,
                        offset: 32 * mib_bytes,
                        size: disjoint_64,
                        resident_bytes: disjoint_64,
                    }],
                    anon_shared: vec![],
                }),
            ),
        ];
        let (partial_tot, _) = aggregate_macos_group(&mac_partial).unwrap();
        assert_eq!(partial_tot.rss_bytes, 96 * mib_bytes);

        // Fallback when VM regions unavailable.
        let mac_fallback: Vec<(Reading, Option<MacSharedObjects>)> =
            mac_samples.iter().map(|(r, _)| (*r, None)).collect();
        let (_, fb_mode) = aggregate_macos_group(&mac_fallback).unwrap();
        assert_eq!(fb_mode, "sum_fallback");

        // 2a. Linux smaps_rollup Pss across 4 PG processes.
        let linux_status_full =
            b"Name:\tpostgres\nState:\tS (sleeping)\nVmHWM:\t  135168 kB\nVmRSS:\t  135168 kB\n";
        let linux_smaps_rollup =
            b"00400000-7fff0000 ---p 00000000 00:00 0 [rollup]\nRss:              135168 kB\nPss:               36864 kB\n";
        let parsed: Vec<LinuxSample> = (0..4)
            .map(|i| {
                parse_linux_status_sample(
                    linux_status_full,
                    Some(linux_smaps_rollup),
                    None,
                    Pid(10 + i),
                )
                .unwrap()
            })
            .collect();
        let (lin_pss, lin_pss_mode) = aggregate_linux_group(&parsed).unwrap();
        assert_eq!(lin_pss_mode, "linux_smaps_rollup_pss");
        assert_eq!(lin_pss.rss_bytes, 4 * priv_each + shm);

        // 2b. Linux without smaps_rollup or smaps MUST return None (unavailable) for multi-PID,
        //     never discounting disjoint file mappings under a status heuristic.
        let parsed_no_smaps: Vec<LinuxSample> = (0..2)
            .map(|i| parse_linux_status_sample(linux_status_full, None, None, Pid(10 + i)).unwrap())
            .collect();
        assert_eq!(aggregate_linux_group(&parsed_no_smaps), None);

        // 2c. Linux smaps VMA fallback (without Pss:) distinguishes disjoint vs identical file
        //     mappings cleanly.
        let status_64 =
            b"Name:\tworker\nState:\tS (sleeping)\nVmHWM:\t   65536 kB\nVmRSS:\t   65536 kB\n";
        let smaps_range_0 = b"7f0000000000-7f0004000000 rw-s 00000000 08:01 999 /tmp/a.bin\nSize:              65536 kB\nRss:               65536 kB\n";
        let smaps_range_1 = b"7f0000000000-7f0004000000 rw-s 04000000 08:01 999 /tmp/a.bin\nSize:              65536 kB\nRss:               65536 kB\n";
        let lin_disjoint_vma = vec![
            parse_linux_status_sample(status_64, None, Some(smaps_range_0), Pid(1)).unwrap(),
            parse_linux_status_sample(status_64, None, Some(smaps_range_1), Pid(2)).unwrap(),
        ];
        let (lin_disj_res, lin_disj_mode) = aggregate_linux_group(&lin_disjoint_vma).unwrap();
        assert_eq!(lin_disj_mode, "linux_smaps_vma_dedup");
        assert_eq!(lin_disj_res.rss_bytes, 128 * mib_bytes);

        let lin_same_vma = vec![
            parse_linux_status_sample(status_64, None, Some(smaps_range_0), Pid(1)).unwrap(),
            parse_linux_status_sample(status_64, None, Some(smaps_range_0), Pid(2)).unwrap(),
        ];
        let (lin_same_res, _) = aggregate_linux_group(&lin_same_vma).unwrap();
        assert_eq!(lin_same_res.rss_bytes, 64 * mib_bytes);

        // 2d. Linux single PID uses current VmRSS (not pre-run VmHWM).
        let status_released =
            b"Name:\tworker\nState:\tS (sleeping)\nVmHWM:\t  131072 kB\nVmRSS:\t    4096 kB\n";
        let one_lin = parse_linux_status_sample(status_released, None, None, Pid(1)).unwrap();
        let (lin_one, lin_one_mode) = aggregate_linux_group(&[one_lin]).unwrap();
        assert_eq!(lin_one_mode, "single_pid");
        assert_eq!(lin_one.rss_bytes, 4 * mib_bytes);

        // 2e. Shared Linux/Windows iterative process-tree expansion (cyclic-safe, excludes self).
        let pairs = vec![
            (Pid(101), Pid(100)),
            (Pid(102), Pid(100)),
            (Pid(201), Pid(101)),
            (Pid(999), Pid(1)),
            (Pid(100), Pid(201)),
        ];
        assert_eq!(
            discover_descendants_from_edges(&[Pid(100)], &pairs, Some(Pid(102))),
            vec![Pid(100), Pid(101), Pid(201)]
        );

        // 3. Windows: two processes each with 128 MiB private commit and 4 MiB working set MUST
        //    report 8 MiB RSS (working set sum) and 256 MiB separate private commit, NEVER 256 MiB
        //    RSS!
        let win_private_nonresident = vec![
            WindowsSample {
                peak_working_set_bytes: 4 * mib_bytes,
                working_set_bytes: 4 * mib_bytes,
                private_bytes: 128 * mib_bytes,
            },
            WindowsSample {
                peak_working_set_bytes: 4 * mib_bytes,
                working_set_bytes: 4 * mib_bytes,
                private_bytes: 128 * mib_bytes,
            },
        ];
        let (win_tot, win_mode) = aggregate_windows_group(&win_private_nonresident).unwrap();
        assert_eq!(win_mode, "windows_working_set_sum");
        assert_eq!(win_tot.rss_bytes, 8 * mib_bytes);
        assert_eq!(
            windows_private_commit_bytes(&win_private_nonresident),
            Some(256 * mib_bytes)
        );
    }

    /// Live macOS proof: two real processes sharing a 32 MiB `MAP_SHARED | MAP_ANON` segment
    /// count that 32 MiB segment ONCE under both `--server-pids` and `--server-tree`.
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

    /// Live macOS proof of `shared-regions.py`: two processes mapping IDENTICAL 32 MiB file
    /// ranges count ~32 MiB, while two processes mapping DISJOINT 32 MiB ranges of the SAME file
    /// count ~64 MiB (never deduplicated to 32 MiB!).
    #[cfg(target_os = "macos")]
    #[test]
    fn macos_live_disjoint_same_file_regions_are_not_deduplicated() {
        use std::io::{BufRead, BufReader};
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("shared.bin");
        let sz = 32usize << 20;
        std::fs::File::create(&file)
            .unwrap()
            .set_len((sz * 2) as u64)
            .unwrap();
        let src = dir.path().join("file_map.c");
        let bin = dir.path().join("file_map");
        std::fs::write(
            &src,
            "#include <fcntl.h>\n#include <stdio.h>\n#include <stdlib.h>\n#include <sys/mman.h>\n#include <unistd.h>\n\
             int main(int argc, char **argv) {\n\
               int fd = open(argv[1], O_RDWR);\n\
               off_t off = atoll(argv[2]);\n\
               size_t sz = 32 * 1024 * 1024;\n\
               volatile char *p = mmap(NULL, sz, PROT_READ|PROT_WRITE, MAP_SHARED, fd, off);\n\
               if (p == MAP_FAILED) return 1;\n\
               for (size_t i = 0; i < sz; i += 4096) p[i] = 1;\n\
               printf(\"%d\\n\", getpid()); fflush(stdout);\n\
               char b; read(0, &b, 1); return 0;\n\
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
        let spawn = |off: usize| {
            let mut p = std::process::Command::new(&bin)
                .args([file.to_str().unwrap(), &off.to_string()])
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            let mut line = String::new();
            BufReader::new(p.stdout.take().unwrap())
                .read_line(&mut line)
                .unwrap();
            let pid = Pid(line.trim().parse::<i32>().unwrap());
            (p, pid)
        };

        let (mut a1, pid_a1) = spawn(0);
        let (mut a2, pid_a2) = spawn(0);
        let identical = Servers::start_scope(&ServerScope::Exact(ServerPids(vec![pid_a1, pid_a2])))
            .unwrap()
            .finish_summary();
        drop(a1.stdin.take());
        drop(a2.stdin.take());
        let _ = a1.wait();
        let _ = a2.wait();

        let (mut b1, pid_b1) = spawn(0);
        let (mut b2, pid_b2) = spawn(sz);
        let disjoint = Servers::start_scope(&ServerScope::Exact(ServerPids(vec![pid_b1, pid_b2])))
            .unwrap()
            .finish_summary();
        drop(b1.stdin.take());
        drop(b2.stdin.take());
        let _ = b1.wait();
        let _ = b2.wait();

        let id_rss = identical.rss_max_mb.unwrap();
        let disj_rss = disjoint.rss_max_mb.unwrap();
        assert!(
            (30.0..48.0).contains(&id_rss),
            "identical 32 MiB file mappings must deduplicate to ~32-36 MiB, got {id_rss} MiB"
        );
        assert!(
            (60.0..80.0).contains(&disj_rss),
            "disjoint 32 MiB ranges of same file must count BOTH (~64-68 MiB), got {disj_rss} MiB"
        );
        assert!(
            disj_rss - id_rss >= 26.0,
            "disjoint ({disj_rss} MiB) must exceed identical ({id_rss} MiB) by ~32 MiB"
        );
    }
}
