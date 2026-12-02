//! The memory a run's processes held at most, so an embedded database and a server are charged
//! alike (RULES 2026-11-30T19:39Z: total memory, against every competitor):
//! - this process's peak resident set (`rss_max_mb`: Linux's `VmHWM`, macOS's `getrusage`
//!   `ru_maxrss`, Windows's `PeakWorkingSetSize`) and, on macOS, its lifetime peak physical
//!   footprint (`footprint_peak_mb`, `proc_pid_rusage`'s `ri_lifetime_max_phys_footprint`: the
//!   memory charged to it, its compressed pages included, which the resident set leaves out);
//! - simultaneous live snapshots of external server processes (`--server-pids` / `--server-tree`),
//!   deduplicating overlapping shared mappings across all 5 targets — Linux (`smaps_rollup` PSS /
//!   `smaps` shared-VMA pigeonhole fallback), macOS (per-PID-budgeted `PROC_PIDREGIONPATHINFO`
//!   connected-component pigeonhole sweep), and Windows (`K32QueryWorkingSet` proportional working
//!   set `windows_working_set_pss`, falling back honestly to labelled `windows_working_set_sum`
//!   when `PROCESS_VM_READ` is denied) — retiring exited processes immediately and sampling
//!   continuously through the run at an adaptive cadence derived strictly from measured probe cost
//!   and hardware parallelism;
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
    /// The background memory sampler thread could not be started (fail closed rather than silently
    /// degrading `*_timed_window` to boundary-only snapshots).
    SamplerSpawnFailed(String),
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            #[cfg(any(target_os = "macos", target_os = "linux", test))]
            Self::NoProcess(pid) => write!(f, "no process {pid}"),
            Self::Refused { pid, why } => write!(f, "process {pid}'s memory: {why}"),
            Self::SamplerSpawnFailed(why) => {
                write!(f, "failed to start server memory sampler thread: {why}")
            }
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

/// How an elementary shared VM-object interval's unique physical capacity is bounded from its
/// source OS counter:
/// - `ObjectResidency`: macOS `PROC_PIDREGIONPATHINFO` (`pri_pages_resident` is VM-object-level
///   across all processes, so unique physical bytes in `[a, b)` cannot exceed `max_p(min(res, w))`).
/// - `IntervalWidth`: Linux `/proc/<pid>/smaps` (`Rss:` / `Shared_Clean + Shared_Dirty` are
///   per-process pmap counts, so two processes faulting disjoint halves of `[a, b)` can hold up to
///   `width = b - a` unique physical bytes).
#[cfg(any(target_os = "macos", target_os = "linux", test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IntervalCapacity {
    #[cfg(any(target_os = "macos", test))]
    ObjectResidency,
    #[cfg(any(target_os = "linux", test))]
    IntervalWidth,
}

/// One elementary VM-object sub-interval shared by at least two live processes in a group.
#[cfg(any(target_os = "macos", target_os = "linux", test))]
#[derive(Clone, Debug)]
struct SharedInterval {
    /// Upper bound on unique physical bytes resident in this sub-interval across the group.
    unique_bytes: u64,
    /// Process indices covering this sub-interval.
    procs: Vec<usize>,
}

/// Result of sweeping one class of VM regions across a live process group.
#[cfg(any(target_os = "macos", target_os = "linux", test))]
struct ClassSweep {
    /// Bytes from regions in this class that can reside in sub-intervals mapped exclusively by
    /// each process (added to that process's non-overlapping floor).
    non_ovl_per_proc: Vec<u64>,
    /// Maximum bytes each process can contribute to group-overlapping sub-intervals in this class.
    ovl_cap_per_proc: Vec<u64>,
    /// Elementary sub-intervals covered by at least two processes in the group.
    ovl_intervals: Vec<SharedInterval>,
}

/// Sweeps one class of VM regions across `n` processes by `(object, [offset, offset+size))`:
/// - Exclusive sub-intervals (covered by 1 process) credit `non_ovl_per_proc` so disjoint ranges
///   of the same object and unique `MAP_PRIVATE` files are never misattributed to shared objects.
/// - Overlapping sub-intervals (covered by `>= 2` processes) record their unique physical capacity
///   per `capacity_mode` and bound each process's overlapping capacity by both its per-region
///   pigeonhole surplus `res.saturating_sub(exclusive_width)` and its covered interval capacities.
#[cfg(any(target_os = "macos", target_os = "linux", test))]
fn sweep_region_class<K>(
    per_pid: &[&[SharedRegion<K>]],
    capacity_mode: IntervalCapacity,
) -> ClassSweep
where
    K: Eq + Hash + Copy,
{
    let n = per_pid.len();
    let mut non_ovl = vec![0u64; n];
    let mut ovl_cap = vec![0u64; n];
    let mut ovl_intervals: Vec<SharedInterval> = Vec::new();

    let mut by_object: HashMap<K, Vec<(usize, SharedRegion<K>)>> = HashMap::new();
    for (proc_idx, regions) in per_pid.iter().enumerate() {
        for &reg in *regions {
            if reg.size == 0 || reg.resident_bytes == 0 {
                continue;
            }
            by_object
                .entry(reg.object)
                .or_default()
                .push((proc_idx, reg));
        }
    }

    let mut coords: Vec<u64> = Vec::new();
    let mut per_proc_cap: HashMap<usize, u64> = HashMap::new();
    let mut obj_excl_cap: HashMap<usize, u64> = HashMap::new();
    let mut obj_ovl_iv_cap: HashMap<usize, u64> = HashMap::new();

    for entries in by_object.values() {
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

        let mut entry_excl_width = vec![0u64; entries.len()];
        obj_excl_cap.clear();
        obj_ovl_iv_cap.clear();

        for pair in coords.windows(2) {
            let a = pair[0];
            let b = pair[1];
            let width = b.saturating_sub(a);
            if width == 0 {
                continue;
            }
            per_proc_cap.clear();
            for &(proc_idx, reg) in entries {
                let end = reg.offset.saturating_add(reg.size);
                if reg.offset <= a && end >= b {
                    let cap = reg.resident_bytes.min(reg.size).min(width);
                    if cap > 0 {
                        let slot = per_proc_cap.entry(proc_idx).or_insert(0);
                        *slot = (*slot).max(cap);
                    }
                }
            }
            if per_proc_cap.len() == 1 {
                if let Some((&only_proc, &cap)) = per_proc_cap.iter().next() {
                    let slot = obj_excl_cap.entry(only_proc).or_insert(0);
                    *slot = slot.saturating_add(cap);
                    for (entry_idx, &(proc_idx, reg)) in entries.iter().enumerate() {
                        let end = reg.offset.saturating_add(reg.size);
                        if proc_idx == only_proc && reg.offset <= a && end >= b {
                            entry_excl_width[entry_idx] =
                                entry_excl_width[entry_idx].saturating_add(width);
                        }
                    }
                }
            } else if per_proc_cap.len() >= 2 {
                let mut max_cap = 0u64;
                let mut procs = Vec::with_capacity(per_proc_cap.len());
                for (&proc_idx, &cap) in &per_proc_cap {
                    max_cap = max_cap.max(cap);
                    procs.push(proc_idx);
                    let slot = obj_ovl_iv_cap.entry(proc_idx).or_insert(0);
                    *slot = slot.saturating_add(cap);
                }
                let unique_bytes = match capacity_mode {
                    #[cfg(any(target_os = "macos", test))]
                    IntervalCapacity::ObjectResidency => max_cap,
                    #[cfg(any(target_os = "linux", test))]
                    IntervalCapacity::IntervalWidth => width,
                };
                ovl_intervals.push(SharedInterval {
                    unique_bytes,
                    procs,
                });
            }
        }

        let mut obj_entry_non_ovl: HashMap<usize, u64> = HashMap::new();
        let mut obj_entry_ovl_avail: HashMap<usize, u64> = HashMap::new();
        for (entry_idx, &(proc_idx, reg)) in entries.iter().enumerate() {
            let res = reg.resident_bytes.min(reg.size);
            let excl_w = entry_excl_width[entry_idx];
            let entry_non_ovl = res.min(excl_w);
            let entry_ovl_avail = res.saturating_sub(excl_w);
            let n_slot = obj_entry_non_ovl.entry(proc_idx).or_insert(0);
            *n_slot = n_slot.saturating_add(entry_non_ovl);
            let o_slot = obj_entry_ovl_avail.entry(proc_idx).or_insert(0);
            *o_slot = o_slot.saturating_add(entry_ovl_avail);
        }
        for (&proc_idx, &excl_cap) in &obj_excl_cap {
            let bound = obj_entry_non_ovl
                .get(&proc_idx)
                .copied()
                .unwrap_or(0)
                .min(excl_cap);
            non_ovl[proc_idx] = non_ovl[proc_idx].saturating_add(bound);
        }
        for (&proc_idx, &iv_cap) in &obj_ovl_iv_cap {
            let avail = obj_entry_ovl_avail
                .get(&proc_idx)
                .copied()
                .unwrap_or(0)
                .min(iv_cap);
            ovl_cap[proc_idx] = ovl_cap[proc_idx].saturating_add(avail);
        }
    }

    ClassSweep {
        non_ovl_per_proc: non_ovl,
        ovl_cap_per_proc: ovl_cap,
        ovl_intervals,
    }
}

/// Connected-component pigeonhole duplicate bytes for multi-PID VM-region deduplication (macOS
/// `PROC_PIDREGIONPATHINFO` and Linux `/proc/<pid>/smaps` VMA fallback).
///
/// Given each process's proven shared pmap/ledger budget `budgets[p]` (already bounded by
/// `ovl_cap_per_proc[p] <= sum_{I covered by p} I.unique_bytes`) and the overlapping VM-object
/// intervals `ovl_intervals`, partitions active processes (`budgets[p] > 0`) and their mapped
/// intervals into connected components iteratively (zero recursion). Within each component `K`,
/// every byte in `sum_{p in K} budgets[p]` must live in `K`'s shared intervals (total physical
/// capacity `U_K = sum_{I in K} I.unique_bytes`), so `(sum_{p in K} budgets[p]).saturating_sub(U_K)`
/// is a mathematically sound duplicate deduction that never undercounts untouched sharers,
/// disjoint halves of one mapping, or swapped multi-file sharers, and provably guarantees
/// `group_total >= max_p(reading_p)`.
#[cfg(any(target_os = "macos", target_os = "linux", test))]
fn connected_component_pigeonhole_dup(budgets: &[u64], ovl_intervals: &[SharedInterval]) -> u64 {
    let n = budgets.len();
    let active_count = budgets.iter().filter(|&&b| b > 0).count();
    if active_count < 2 || ovl_intervals.is_empty() {
        return 0;
    }

    let mut proc_to_iv: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut iv_to_proc: Vec<Vec<usize>> = vec![Vec::new(); ovl_intervals.len()];
    for (iv_idx, iv) in ovl_intervals.iter().enumerate() {
        for &p in &iv.procs {
            if p < n && budgets[p] > 0 {
                proc_to_iv[p].push(iv_idx);
                iv_to_proc[iv_idx].push(p);
            }
        }
    }

    let mut visited_p = vec![false; n];
    let mut visited_iv = vec![false; ovl_intervals.len()];
    let mut stack: Vec<usize> = Vec::new();
    let mut total_dup = 0u64;

    for start_p in 0..n {
        if budgets[start_p] == 0 || visited_p[start_p] {
            continue;
        }
        visited_p[start_p] = true;
        stack.push(start_p);
        let mut comp_procs = 0usize;
        let mut comp_budget_sum = 0u64;
        let mut comp_unique_sum = 0u64;

        while let Some(p) = stack.pop() {
            comp_procs = comp_procs.saturating_add(1);
            comp_budget_sum = comp_budget_sum.saturating_add(budgets[p]);
            for &iv_idx in &proc_to_iv[p] {
                if !visited_iv[iv_idx] {
                    visited_iv[iv_idx] = true;
                    comp_unique_sum =
                        comp_unique_sum.saturating_add(ovl_intervals[iv_idx].unique_bytes);
                    for &q in &iv_to_proc[iv_idx] {
                        if !visited_p[q] {
                            visited_p[q] = true;
                            stack.push(q);
                        }
                    }
                }
            }
        }

        if comp_procs >= 2 {
            total_dup = total_dup.saturating_add(comp_budget_sum.saturating_sub(comp_unique_sum));
        }
    }
    total_dup
}

/// Per-process macOS VM region breakdown (`PROC_PIDREGIONPATHINFO`) for sound, non-undercounting
/// multi-PID deduplication against pmap/ledger counters (`ri_resident_size` and `ri_phys_footprint`).
///
/// XNU's `pri_pages_resident` counts pages resident in the backing VM object rather than pages
/// mapped into a specific process's pmap. Subtracting object-level overlap directly from summed
/// `ri_resident_size` / `ri_phys_footprint` over-deducts whenever an idle sharer maps shared
/// memory without faulting it. Recording private floors alongside `anon_shared`, `file_shared`,
/// and `anon_cow` lets [`aggregate_macos_group`] cap each PID's shared contribution to what is
/// actually present in its own `ri_resident_size` / `ri_phys_footprint`.
#[cfg(any(target_os = "macos", test))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct MacProcessRegions {
    /// Exclusively private resident bytes (`SM_PRIVATE | SM_PRIVATE_ALIASED` `pri_pages_resident`
    /// plus `SM_COW` `pri_pages_shared_now_private`).
    private_rss_bytes: u64,
    /// Exclusively private anonymous footprint bytes (`vip_path[0] == 0`, including
    /// `pri_pages_swapped_out` compressed pages charged to `ri_phys_footprint`).
    private_fp_bytes: u64,
    /// Anonymous shared regions (`SM_SHARED | SM_TRUESHARED | SM_SHARED_ALIASED` with
    /// `vip_path[0] == 0`, e.g. PostgreSQL `MAP_SHARED | MAP_ANON` `shared_buffers`), charged by
    /// XNU to both `ri_resident_size` and `ri_phys_footprint` when faulted into a process's pmap.
    anon_shared: Vec<SharedRegion<u32>>,
    /// Named file-backed mapped regions (`SM_SHARED*` or `SM_COW` with `vip_path[0] != 0`, e.g.
    /// shared `mmap` files, executables, and `.dylib`s), charged by XNU to `ri_resident_size`
    /// only (never `ri_phys_footprint`).
    file_shared: Vec<SharedRegion<u32>>,
    /// Non-private residual of anonymous `SM_COW` regions (dyld shared cache, forked anonymous
    /// `MAP_PRIVATE`): non-overlapping entries credit the owning PID's private floor.
    anon_cow: Vec<SharedRegion<u32>>,
}

/// Aggregates simultaneous macOS per-PID current readings into one deduplicated group reading
/// using per-PID pmap/ledger budgets and connected-component pigeonhole deduplication.
///
/// Always satisfies the physical invariants:
/// `max_p(ri_resident_size) <= group_rss <= sum_p(ri_resident_size)` and
/// `max_p(ri_phys_footprint) <= group_footprint <= sum_p(ri_phys_footprint)`.
#[cfg(any(target_os = "macos", test))]
fn aggregate_macos_group(
    samples: &[(Reading, Option<MacProcessRegions>)],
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
    let rss_max = samples.iter().map(|(r, _)| r.rss_bytes).max().unwrap_or(0);
    let fp_sum = samples
        .iter()
        .try_fold(0u64, |sum, (r, _)| sum.checked_add(r.footprint_peak_bytes?));
    let fp_max = samples
        .iter()
        .filter_map(|(r, _)| r.footprint_peak_bytes)
        .max()
        .unwrap_or(0);

    let with_regions = samples.iter().filter(|(_, m)| m.is_some()).count();
    if with_regions >= 2 {
        let empty: &[SharedRegion<u32>] = &[];
        let anon_refs: Vec<&[SharedRegion<u32>]> = samples
            .iter()
            .map(|(_, m)| m.as_ref().map_or(empty, |r| r.anon_shared.as_slice()))
            .collect();
        let file_refs: Vec<&[SharedRegion<u32>]> = samples
            .iter()
            .map(|(_, m)| m.as_ref().map_or(empty, |r| r.file_shared.as_slice()))
            .collect();
        let cow_refs: Vec<&[SharedRegion<u32>]> = samples
            .iter()
            .map(|(_, m)| m.as_ref().map_or(empty, |r| r.anon_cow.as_slice()))
            .collect();

        let cow_sweep = sweep_region_class(&cow_refs, IntervalCapacity::ObjectResidency);
        let anon_sweep = sweep_region_class(&anon_refs, IntervalCapacity::ObjectResidency);
        let file_sweep = sweep_region_class(&file_refs, IntervalCapacity::ObjectResidency);

        let n = samples.len();
        let mut c_anon = vec![0u64; n];
        let mut c_file = vec![0u64; n];
        for (i, (reading, regions)) in samples.iter().enumerate() {
            let Some(reg) = regions.as_ref() else {
                // Without region data for this PID, never attribute any of its RSS/footprint as
                // duplicate (`c_anon = 0`, `c_file = 0`).
                continue;
            };
            let non_ovl_rss = reg
                .private_rss_bytes
                .saturating_add(cow_sweep.non_ovl_per_proc[i])
                .saturating_add(anon_sweep.non_ovl_per_proc[i])
                .saturating_add(file_sweep.non_ovl_per_proc[i]);
            let non_ovl_fp = reg
                .private_fp_bytes
                .saturating_add(cow_sweep.non_ovl_per_proc[i])
                .saturating_add(anon_sweep.non_ovl_per_proc[i]);

            let rss_avail = reading.rss_bytes.saturating_sub(non_ovl_rss);
            let fp_avail = reading
                .footprint_peak_bytes
                .map_or(rss_avail, |fp| fp.saturating_sub(non_ovl_fp));

            // Anonymous shared mappings (e.g. `MAP_SHARED | MAP_ANON`) are charged by XNU to BOTH
            // `ri_phys_footprint` and `ri_resident_size` when faulted into a process's pmap.
            let anon_budget = fp_avail.min(rss_avail).min(anon_sweep.ovl_cap_per_proc[i]);
            c_anon[i] = anon_budget;

            // File-backed shared mappings are charged to `ri_resident_size` only, using the
            // remaining RSS budget after private and anonymous-shared bytes.
            c_file[i] = rss_avail
                .saturating_sub(anon_budget)
                .min(file_sweep.ovl_cap_per_proc[i]);
        }

        let fp_dup = connected_component_pigeonhole_dup(&c_anon, &anon_sweep.ovl_intervals);
        let file_dup = connected_component_pigeonhole_dup(&c_file, &file_sweep.ovl_intervals);
        let rss_dup = fp_dup.saturating_add(file_dup);

        return Some((
            Reading {
                rss_bytes: rss_sum.saturating_sub(rss_dup).max(rss_max),
                footprint_peak_bytes: fp_sum.map(|s| s.saturating_sub(fp_dup).max(fp_max)),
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

/// Exact upper bound on how many resident bytes a single unchanged process `p` can ever contribute
/// as duplicates with another process `a`: bounded by both `p`'s non-private resident bytes and
/// `p`'s total shared VM region residency (`anon_shared + file_shared`).
#[cfg(any(target_os = "macos", test))]
fn mac_max_shared_rss_budget(reading: Reading, reg: &MacProcessRegions) -> u64 {
    let shared_cap = reg
        .anon_shared
        .iter()
        .chain(reg.file_shared.iter())
        .fold(0u64, |acc, r| {
            acc.saturating_add(r.resident_bytes.min(r.size))
        });
    reading
        .rss_bytes
        .saturating_sub(reg.private_rss_bytes)
        .min(shared_cap)
}

/// Exact upper bound on how many physical-footprint bytes a single unchanged process `p` can ever
/// contribute as duplicates with another process `a`: only `anon_shared` regions are charged to
/// `ri_phys_footprint` across processes.
#[cfg(any(target_os = "macos", test))]
fn mac_max_shared_fp_budget(reading: Reading, reg: &MacProcessRegions) -> Option<u64> {
    let fp = reading.footprint_peak_bytes?;
    let anon_cap = reg.anon_shared.iter().fold(0u64, |acc, r| {
        acc.saturating_add(r.resident_bytes.min(r.size))
    });
    Some(fp.saturating_sub(reg.private_fp_bytes).min(anon_cap))
}

/// Mathematically guaranteed lower bound on deduplicated group `(rss, footprint)` when ONLY the
/// process at `growing_idx` changed while every other process `p != growing_idx` is unchanged with
/// fresh [`MacProcessRegions`].
///
/// Proof: in every connected component `C` of [`connected_component_pigeonhole_dup`], if
/// `growing_idx ∈ C` then `c[growing_idx] <= U(C)` so `dup(C) <= sum_{p ∈ C \ {growing_idx}} c[p]`;
/// otherwise pick any `q ∈ C`, `c[q] <= U(C)` so `dup(C) <= sum_{p ∈ C} c[p]`. Summing across all
/// disjoint components gives `total_dup <= sum_{p != growing_idx} max_budget(p)`. Thus subtracting
/// `sum_{p != growing_idx} max_budget(p)` can NEVER overcount any shared region, while letting the
/// sampler track sub-5 ms private allocation ramps at `proc_pid_rusage` (`~5 µs`) cadence without
/// being blinded by a `~0.6–1.5 ms` `PROC_PIDREGIONPATHINFO` walk mid-ramp.
#[cfg(any(target_os = "macos", test))]
fn macos_single_pid_growth_lower_bound(
    readings: &[Reading],
    growing_idx: usize,
    other_regions: &[Option<&MacProcessRegions>],
) -> Option<Reading> {
    if readings.len() < 2 || growing_idx >= readings.len() || readings.len() != other_regions.len()
    {
        return None;
    }
    let rss_sum = readings
        .iter()
        .try_fold(0u64, |acc, r| acc.checked_add(r.rss_bytes))?;
    let rss_max = readings.iter().map(|r| r.rss_bytes).max().unwrap_or(0);
    let fp_sum = readings
        .iter()
        .try_fold(0u64, |acc, r| acc.checked_add(r.footprint_peak_bytes?));
    let fp_max = readings
        .iter()
        .filter_map(|r| r.footprint_peak_bytes)
        .max()
        .unwrap_or(0);

    let mut max_rss_dup = 0u64;
    let mut max_fp_dup = Some(0u64);
    for (i, (&reading, reg_opt)) in readings.iter().zip(other_regions.iter()).enumerate() {
        if i == growing_idx {
            continue;
        }
        let reg = (*reg_opt)?;
        max_rss_dup = max_rss_dup.saturating_add(mac_max_shared_rss_budget(reading, reg));
        max_fp_dup = max_fp_dup.and_then(|acc| {
            let b = mac_max_shared_fp_budget(reading, reg)?;
            Some(acc.saturating_add(b))
        });
    }
    Some(Reading {
        rss_bytes: rss_sum.saturating_sub(max_rss_dup).max(rss_max),
        footprint_peak_bytes: fp_sum
            .zip(max_fp_dup)
            .map(|(s, d)| s.saturating_sub(d).max(fp_max)),
    })
}

#[cfg(target_os = "macos")]
mod platform {
    use super::{MacProcessRegions, Pid, ReadError, Reading, SharedRegion};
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
    pub const SM_COW: u32 = 1;
    pub const SM_PRIVATE: u32 = 2;
    pub const SM_SHARED: u32 = 4;
    pub const SM_TRUESHARED: u32 = 5;
    pub const SM_PRIVATE_ALIASED: u32 = 6;
    pub const SM_SHARED_ALIASED: u32 = 7;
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

    pub fn read_process_regions(pid: Pid) -> Option<MacProcessRegions> {
        let page_bytes = page_size_bytes()?;
        let buf_len = c_int::try_from(std::mem::size_of::<ProcRegionWithPathInfo>()).ok()?;
        let mut regions = MacProcessRegions::default();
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
            if ri.pri_size > 0 && (ri.pri_pages_resident > 0 || ri.pri_pages_swapped_out > 0) {
                let res_bytes = u64::from(ri.pri_pages_resident)
                    .saturating_mul(page_bytes)
                    .min(ri.pri_size);
                let snp_bytes = u64::from(ri.pri_pages_shared_now_private)
                    .saturating_mul(page_bytes)
                    .min(res_bytes);
                let swap_bytes = u64::from(ri.pri_pages_swapped_out).saturating_mul(page_bytes);
                let is_anon = rpi.vip_path[0] == 0;

                match ri.pri_share_mode {
                    SM_PRIVATE | SM_PRIVATE_ALIASED => {
                        regions.private_rss_bytes =
                            regions.private_rss_bytes.saturating_add(res_bytes);
                        if is_anon {
                            let fp_bytes = res_bytes.saturating_add(swap_bytes).min(ri.pri_size);
                            regions.private_fp_bytes =
                                regions.private_fp_bytes.saturating_add(fp_bytes);
                        }
                    }
                    SM_COW => {
                        regions.private_rss_bytes =
                            regions.private_rss_bytes.saturating_add(snp_bytes);
                        if is_anon {
                            let fp_bytes = snp_bytes.saturating_add(swap_bytes).min(ri.pri_size);
                            regions.private_fp_bytes =
                                regions.private_fp_bytes.saturating_add(fp_bytes);
                        }
                        let rem = res_bytes.saturating_sub(snp_bytes);
                        if rem > 0 && ri.pri_obj_id != 0 {
                            let reg = SharedRegion {
                                object: ri.pri_obj_id,
                                offset: ri.pri_offset,
                                size: ri.pri_size,
                                resident_bytes: rem,
                            };
                            if is_anon {
                                regions.anon_cow.push(reg);
                            } else {
                                regions.file_shared.push(reg);
                            }
                        }
                    }
                    SM_SHARED | SM_TRUESHARED | SM_SHARED_ALIASED
                        if res_bytes > 0 && ri.pri_obj_id != 0 =>
                    {
                        let reg = SharedRegion {
                            object: ri.pri_obj_id,
                            offset: ri.pri_offset,
                            size: ri.pri_size,
                            resident_bytes: res_bytes,
                        };
                        if is_anon {
                            regions.anon_shared.push(reg);
                        } else {
                            regions.file_shared.push(reg);
                        }
                    }
                    _ => {}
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
        if saw_any { Some(regions) } else { None }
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
        pub regions: Option<MacProcessRegions>,
        /// True when `reading` changed while `need_exact_regions` was false, so the next snapshot
        /// that can beat a peak refreshes `regions` for this PID before aggregating.
        pub regions_dirty: bool,
    }

    pub fn sample_pid(
        pid: Pid,
        need_regions: bool,
        cached: Option<&PidSample>,
        force_regions: bool,
    ) -> Result<PidSample, ReadError> {
        let reading = read_current(pid)?;
        let regions = if !need_regions {
            None
        } else if !force_regions
            && let Some(prev) = cached
            && !prev.regions_dirty
            && prev.reading == reading
            && prev.regions.is_some()
        {
            prev.regions.clone()
        } else {
            read_process_regions(pid)
        };
        Ok(PidSample {
            reading,
            regions,
            regions_dirty: false,
        })
    }

    pub type PidOutcome = (Pid, Result<PidSample, ReadError>);

    pub struct GroupSnapshot {
        pub outcomes: Vec<PidOutcome>,
        pub changed: bool,
        pub rising: bool,
        /// True when every live PID has the exact same `(rss, footprint)` as `cached` and no PID
        /// needs a region refresh, so `SamplerState::refresh` can reuse `last_group` with zero
        /// cloning or interval-sweep overhead.
        pub unchanged: bool,
        /// When only one PID grew while all others are unchanged with fresh regions, holds the
        /// mathematically guaranteed lower bound from [`super::macos_single_pid_growth_lower_bound`]
        /// so `SamplerState::refresh` records peak progress at `~5 µs` `rusage` resolution without
        /// calling `aggregate_macos_group` on stale regions for the growing PID.
        pub fast_lower_bound: Option<Reading>,
    }

    /// Two-phase simultaneous macOS snapshot across `live_pids`:
    /// 1. Reads `proc_pid_rusage` (`~0.8 µs/PID`) for every live PID first so the per-PID
    ///    `(rss, footprint)` snapshot has microsecond skew across the group.
    /// 2. While a single PID is actively growing and every other PID is unchanged with fresh
    ///    cached regions, emits the theorem-guaranteed lower bound
    ///    [`super::macos_single_pid_growth_lower_bound`] at `~5 µs` resolution and marks that PID
    ///    `regions_dirty`, refreshing its VM regions immediately on the first non-growing tick or
    ///    boundary snapshot.
    /// 3. Otherwise scans `PROC_PIDREGIONPATHINFO` (`~0.6 ms/PID`) ONLY for PIDs that are missing
    ///    cached regions or changed/dirty when `force_regions` is set or the raw sum can beat a
    ///    recorded peak.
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
        let mut all_ok = true;
        let mut changed_indices: Vec<usize> = Vec::new();
        for (idx, &pid) in live_pids.iter().enumerate() {
            match read_current(pid) {
                Ok(reading) => {
                    raw_rss_sum = raw_rss_sum.saturating_add(reading.rss_bytes);
                    raw_fp_sum =
                        raw_fp_sum.saturating_add(reading.footprint_peak_bytes.unwrap_or(0));
                    let prev = cached.get(&pid);
                    if multi && prev.and_then(|c| c.regions.as_ref()).is_none() {
                        missing_cached_regions = true;
                    }
                    if prev.is_none_or(|p| p.reading != reading) {
                        changed_indices.push(idx);
                    }
                    raw_rows.push((pid, Ok(reading)));
                }
                Err(e) => {
                    all_ok = false;
                    raw_rows.push((pid, Err(e)));
                }
            }
        }
        // Zero-allocation steady-state fast path: nothing changed and every cached region set is
        // fresh, so skip cloning `MacProcessRegions` and re-sweeping intervals.
        if !force_regions
            && all_ok
            && changed_indices.is_empty()
            && !missing_cached_regions
            && live_pids
                .iter()
                .all(|pid| cached.get(pid).is_some_and(|p| !p.regions_dirty))
        {
            return GroupSnapshot {
                outcomes: Vec::new(),
                changed: false,
                rising: false,
                unchanged: true,
                fast_lower_bound: None,
            };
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

        // Fast-path single-PID growth ramp: ride transient allocations at `proc_pid_rusage`
        // microsecond cadence using the exact lower bound from unchanged peers' fresh regions.
        if multi
            && !force_regions
            && all_ok
            && changed_indices.len() == 1
            && (beats_group || beats_combined)
        {
            let growing_idx = changed_indices[0];
            let (growing_pid, Ok(growing_reading)) = &raw_rows[growing_idx] else {
                unreachable!("all_ok verified every row is Ok");
            };
            let grew = cached.get(growing_pid).is_some_and(|p| {
                growing_reading.rss_bytes > p.reading.rss_bytes
                    || growing_reading.footprint_peak_bytes > p.reading.footprint_peak_bytes
            });
            let others_fresh = live_pids.iter().enumerate().all(|(i, pid)| {
                i == growing_idx
                    || cached
                        .get(pid)
                        .is_some_and(|p| !p.regions_dirty && p.regions.is_some())
            });
            if grew && others_fresh {
                let readings: Vec<Reading> = raw_rows
                    .iter()
                    .filter_map(|(_, r)| r.as_ref().ok().copied())
                    .collect();
                let other_regs: Vec<Option<&MacProcessRegions>> = live_pids
                    .iter()
                    .enumerate()
                    .map(|(i, pid)| {
                        if i == growing_idx {
                            None
                        } else {
                            cached.get(pid).and_then(|p| p.regions.as_ref())
                        }
                    })
                    .collect();
                if let Some(lb) =
                    super::macos_single_pid_growth_lower_bound(&readings, growing_idx, &other_regs)
                {
                    let out = raw_rows
                        .into_iter()
                        .enumerate()
                        .map(|(i, (pid, res))| {
                            let reading = res.expect("all_ok verified every row is Ok");
                            let prev = cached.get(&pid);
                            let regions = prev.and_then(|p| p.regions.clone());
                            let regions_dirty = i == growing_idx;
                            (
                                pid,
                                Ok(PidSample {
                                    reading,
                                    regions,
                                    regions_dirty,
                                }),
                            )
                        })
                        .collect();
                    return GroupSnapshot {
                        outcomes: out,
                        changed: true,
                        rising: true,
                        unchanged: false,
                        fast_lower_bound: Some(lb),
                    };
                }
            }
        }

        let need_exact_regions =
            multi && (force_regions || missing_cached_regions || beats_group || beats_combined);

        let mut out: Vec<(Pid, Result<PidSample, ReadError>)> = Vec::with_capacity(raw_rows.len());
        let mut refreshed: Vec<(Pid, Reading)> = Vec::new();
        let mut any_changed = !changed_indices.is_empty() || !all_ok;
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
                    let (regions, regions_dirty) = if !multi {
                        (None, false)
                    } else if !need_exact_regions {
                        let dirty = prev.is_none_or(|p| p.regions_dirty || p.reading != reading);
                        (prev.and_then(|p| p.regions.clone()), dirty)
                    } else if !force_regions
                        && let Some(p) = prev
                        && !p.regions_dirty
                        && p.reading == reading
                        && p.regions.is_some()
                    {
                        (p.regions.clone(), false)
                    } else {
                        refreshed.push((pid, reading));
                        (read_process_regions(pid), false)
                    };
                    out.push((
                        pid,
                        Ok(PidSample {
                            reading,
                            regions,
                            regions_dirty,
                        }),
                    ));
                }
                Err(e) => {
                    any_changed = true;
                    out.push((pid, Err(e)));
                }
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
            changed: any_changed,
            rising,
            unchanged: false,
            fast_lower_bound: None,
        }
    }

    pub fn aggregate_samples(
        samples: &[PidSample],
    ) -> Option<(Reading, Option<u64>, &'static str)> {
        let pairs: Vec<(Reading, Option<MacProcessRegions>)> = samples
            .iter()
            .map(|s| (s.reading, s.regions.clone()))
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
/// optional `/proc/<pid>/smaps_rollup` (`Pss:`) or `/proc/<pid>/smaps` (per-VMA `Pss:`, or
/// private-floor + `(dev, inode, offset, size, shared_bytes)` intervals when `Pss:` is absent).
#[cfg(any(target_os = "linux", test))]
#[derive(Clone, Debug, PartialEq, Eq)]
struct LinuxSample {
    rss_bytes: u64,
    pss_bytes: Option<u64>,
    private_rss_bytes: u64,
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

#[cfg(any(target_os = "linux", test))]
fn parse_kib_suffix(rest: &str) -> Option<u64> {
    rest.trim()
        .strip_suffix("kB")
        .and_then(|kb| kb.trim_end().parse::<u64>().ok())
        .and_then(|kb| to_bytes(kb, KB_BYTES))
}

#[cfg(any(target_os = "linux", test))]
struct LinuxSmapsParsed {
    pss_bytes: Option<u64>,
    private_rss_bytes: u64,
    shared_vmas: Vec<SharedRegion<LinuxFileKey>>,
}

/// Parses `/proc/<pid>/smaps` into summed `Pss:` (when every VMA reports `Pss:`) plus a per-PID
/// private resident floor and shared VMA intervals `(dev, inode, offset, size, shared_bytes)`
/// using `Shared_Clean + Shared_Dirty` (pages with kernel `mapcount >= 2`) whenever reported,
/// falling back to `Rss:` only on minimal formats that omit `Shared_*`/`Private_*` lines.
#[cfg(any(target_os = "linux", test))]
fn parse_linux_smaps(bytes: &[u8]) -> Option<LinuxSmapsParsed> {
    let text = String::from_utf8_lossy(bytes);
    let mut saw_vma = false;
    let mut pss_sum = Some(0u64);
    let mut saw_pss = false;
    let mut private_rss_bytes: u64 = 0;
    let mut vmas: Vec<SharedRegion<LinuxFileKey>> = Vec::new();
    let mut cur_header: Option<(LinuxFileKey, u64, u64, bool)> = None;
    let mut cur_rss: u64 = 0;
    let mut cur_shared: u64 = 0;
    let mut cur_private: u64 = 0;
    let mut saw_shared_split = false;

    let flush = |hdr: &mut Option<(LinuxFileKey, u64, u64, bool)>,
                 rss: &mut u64,
                 shared_bytes: &mut u64,
                 private_bytes: &mut u64,
                 has_split: &mut bool,
                 priv_acc: &mut u64,
                 out: &mut Vec<SharedRegion<LinuxFileKey>>| {
        if let Some((key, offset, size, shared_vma)) = hdr.take()
            && size > 0
            && *rss > 0
        {
            let vma_rss = (*rss).min(size);
            if key.inode != 0 && (shared_vma || (*has_split && *shared_bytes > 0)) {
                if *has_split {
                    let shareable = (*shared_bytes).min(vma_rss);
                    let priv_part = (*private_bytes)
                        .max(vma_rss.saturating_sub(shareable))
                        .min(vma_rss);
                    *priv_acc = priv_acc.saturating_add(priv_part);
                    if shareable > 0 {
                        out.push(SharedRegion {
                            object: key,
                            offset,
                            size,
                            resident_bytes: shareable,
                        });
                    }
                } else {
                    out.push(SharedRegion {
                        object: key,
                        offset,
                        size,
                        resident_bytes: vma_rss,
                    });
                }
            } else {
                *priv_acc = priv_acc.saturating_add(vma_rss);
            }
        }
        *rss = 0;
        *shared_bytes = 0;
        *private_bytes = 0;
        *has_split = false;
    };

    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("Pss:") {
            saw_pss = true;
            let val = parse_kib_suffix(rest);
            pss_sum = pss_sum.and_then(|s| s.checked_add(val?));
            continue;
        }
        if let Some(rest) = line.strip_prefix("Rss:") {
            if let Some(val) = parse_kib_suffix(rest) {
                cur_rss = val;
            }
            continue;
        }
        if let Some(rest) = line
            .strip_prefix("Shared_Clean:")
            .or_else(|| line.strip_prefix("Shared_Dirty:"))
        {
            saw_shared_split = true;
            if let Some(val) = parse_kib_suffix(rest) {
                cur_shared = cur_shared.saturating_add(val);
            }
            continue;
        }
        if let Some(rest) = line
            .strip_prefix("Private_Clean:")
            .or_else(|| line.strip_prefix("Private_Dirty:"))
        {
            saw_shared_split = true;
            if let Some(val) = parse_kib_suffix(rest) {
                cur_private = cur_private.saturating_add(val);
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
        flush(
            &mut cur_header,
            &mut cur_rss,
            &mut cur_shared,
            &mut cur_private,
            &mut saw_shared_split,
            &mut private_rss_bytes,
            &mut vmas,
        );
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
    flush(
        &mut cur_header,
        &mut cur_rss,
        &mut cur_shared,
        &mut cur_private,
        &mut saw_shared_split,
        &mut private_rss_bytes,
        &mut vmas,
    );
    if !saw_vma {
        return None;
    }
    Some(LinuxSmapsParsed {
        pss_bytes: if saw_pss { pss_sum } else { None },
        private_rss_bytes,
        shared_vmas: vmas,
    })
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
    let mut private_rss_bytes = 0u64;
    let mut shared_vmas = None;
    if pss_bytes.is_none()
        && let Some(raw_smaps) = smaps_bytes
        && let Some(parsed) = parse_linux_smaps(raw_smaps)
    {
        pss_bytes = parsed.pss_bytes;
        private_rss_bytes = parsed.private_rss_bytes;
        shared_vmas = Some(parsed.shared_vmas);
    }
    Ok(LinuxSample {
        rss_bytes,
        pss_bytes,
        private_rss_bytes,
        shared_vmas,
    })
}

/// Aggregates simultaneous Linux per-PID snapshots without discounting unrelated file mappings:
/// - 1 PID: current `VmRSS` (`single_pid`).
/// - Multi-PID with `Pss:` (`smaps_rollup` or `smaps`) for every PID: sum of `Pss:`
///   (`linux_smaps_rollup_pss`), counting shared pages once and disjoint pages in full.
/// - Multi-PID with `/proc/<pid>/smaps` VMA intervals for every PID: uses per-PID `Shared_Clean +
///   Shared_Dirty` budgets with connected-component pigeonhole deduplication over overlapping
///   `[offset, offset + size)` intervals (`IntervalCapacity::IntervalWidth`), never undercounting
///   disjoint halves of one VMA or untouched sharers (`linux_smaps_vma_dedup`).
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
        let rss_max = samples.iter().map(|s| s.rss_bytes).max().unwrap_or(0);
        let empty: &[SharedRegion<LinuxFileKey>] = &[];
        let vma_refs: Vec<&[SharedRegion<LinuxFileKey>]> = samples
            .iter()
            .map(|s| s.shared_vmas.as_deref().unwrap_or(empty))
            .collect();
        let sweep = sweep_region_class(&vma_refs, IntervalCapacity::IntervalWidth);
        let budgets: Vec<u64> = samples
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let non_ovl = s
                    .private_rss_bytes
                    .saturating_add(sweep.non_ovl_per_proc[i]);
                s.rss_bytes
                    .saturating_sub(non_ovl)
                    .min(sweep.ovl_cap_per_proc[i])
            })
            .collect();
        let dup = connected_component_pigeonhole_dup(&budgets, &sweep.ovl_intervals);
        return Some((
            Reading {
                rss_bytes: rss_sum.saturating_sub(dup).max(rss_max),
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

/// Windows per-PID memory snapshot (`PROCESS_MEMORY_COUNTERS_EX` plus optional proportional
/// working set from `K32QueryWorkingSet`).
#[cfg(any(target_os = "windows", test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WindowsSample {
    peak_working_set_bytes: u64,
    working_set_bytes: u64,
    private_bytes: u64,
    /// Proportional resident working set computed from `K32QueryWorkingSet`
    /// (`PSAPI_WORKING_SET_BLOCK`), counting private pages in full and shared pages as
    /// `page_size / max(1, ShareCount)`. `None` when not requested (single PID) or when
    /// `PROCESS_VM_READ` / `K32QueryWorkingSet` was denied.
    pss_bytes: Option<u64>,
}

/// Exact proportional resident working set from Win32 `PSAPI_WORKING_SET_BLOCK` flags
/// (`<psapi.h>`, identical bit layout on `x86_64-pc-windows-msvc` and `aarch64-pc-windows-msvc`):
/// - bits `0..=4`: `Protection` (5 bits)
/// - bits `5..=7`: `ShareCount` (3 bits, values `0..=7`)
/// - bit `8`: `Shared` (1 bit: `0` = private page, `1` = shared page)
/// - bits `9..=11`: `Reserved` (3 bits)
/// - bits `12..=63`: `VirtualPage` (52 bits on 64-bit)
///
/// Accumulates numerator units over `LCM(1..=7) = 420` in `u128` so thousands of shared pages
/// incur zero per-page integer truncation drift.
#[cfg(any(target_os = "windows", test))]
fn windows_working_set_pss_bytes(ws_blocks: &[usize], page_bytes: u64) -> Option<u64> {
    const LCM_1_TO_7: u128 = 420;
    if page_bytes == 0 {
        return None;
    }
    let mut units: u128 = 0;
    for &flags in ws_blocks {
        let shared = ((flags >> 8) & 1) != 0;
        let weight = if !shared {
            LCM_1_TO_7
        } else {
            let share_count = u128::try_from((flags >> 5) & 0x7).ok()?.max(1);
            LCM_1_TO_7 / share_count
        };
        units = units.checked_add(weight)?;
    }
    let total_scaled = units.checked_mul(u128::from(page_bytes))?;
    let rounded = total_scaled.checked_add(LCM_1_TO_7 / 2)? / LCM_1_TO_7;
    u64::try_from(rounded).ok()
}

/// Aggregates simultaneous Windows per-PID snapshots using resident working-set counters for RSS,
/// NEVER substituting nonresident private commit (`PrivateUsage`) for RSS:
/// - 1 PID: `WorkingSetSize` (`single_pid`).
/// - Multi-PID with `K32QueryWorkingSet` PSS on every PID: sums proportional working set across
///   the group (`windows_working_set_pss`), deduplicating shared pages across busy sharers while
///   never undercounting untouched sharers.
/// - Multi-PID fallback when `K32QueryWorkingSet` is denied (e.g. restricted handle without
///   `PROCESS_VM_READ`): sums `WorkingSetSize` transparently labelled `windows_working_set_sum` so
///   tables mark it as a non-deduplicated sum.
///
/// Private commit is summed separately via [`windows_private_commit_bytes`].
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
    if samples.iter().all(|s| s.pss_bytes.is_some()) {
        let pss_sum = samples
            .iter()
            .try_fold(0u64, |sum, s| sum.checked_add(s.pss_bytes?))?;
        return Some((
            Reading {
                rss_bytes: pss_sum,
                footprint_peak_bytes: None,
            },
            "windows_working_set_pss",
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

/// `SYSTEM_INFO` (`<sysinfoapi.h>`) layout on 64-bit Windows (`x86_64` and `aarch64`): 48 bytes.
#[cfg(any(target_os = "windows", test))]
#[repr(C)]
struct WindowsSystemInfo {
    w_processor_architecture: u16,
    w_reserved: u16,
    dw_page_size: u32,
    lp_minimum_application_address: *mut std::ffi::c_void,
    lp_maximum_application_address: *mut std::ffi::c_void,
    dw_active_processor_mask: usize,
    dw_number_of_processors: u32,
    dw_processor_type: u32,
    dw_allocation_granularity: u32,
    w_processor_level: u16,
    w_processor_revision: u16,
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

    pub type PidSample = LinuxSample;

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
    use super::{Pid, ProcessEntry32W, ReadError, Reading, WindowsSample, WindowsSystemInfo};
    use std::ffi::c_void;

    pub type PidSample = WindowsSample;

    const PROCESS_VM_READ: u32 = 0x0010;
    const PROCESS_QUERY_INFORMATION: u32 = 0x0400;
    const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
    const TH32CS_SNAPPROCESS: u32 = 0x0000_0002;
    const INVALID_HANDLE_VALUE: *mut c_void = (-1isize) as *mut c_void;
    /// Win32 `ERROR_BAD_LENGTH` (`<winerror.h>`): returned by `K32QueryWorkingSet` when the buffer
    /// is too small, after writing the required entry count to `NumberOfEntries`.
    const ERROR_BAD_LENGTH: i32 = 24;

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
        fn GetSystemInfo(info: *mut WindowsSystemInfo);
        fn K32GetProcessMemoryInfo(
            process: *mut c_void,
            counters: *mut ProcessMemoryCountersEx,
            cb: u32,
        ) -> i32;
        fn K32QueryWorkingSet(process: *mut c_void, pv: *mut c_void, cb: u32) -> i32;
        fn CreateToolhelp32Snapshot(flags: u32, th32_process_id: u32) -> *mut c_void;
        fn Process32FirstW(snapshot: *mut c_void, entry: *mut ProcessEntry32W) -> i32;
        fn Process32NextW(snapshot: *mut c_void, entry: *mut ProcessEntry32W) -> i32;
    }

    fn system_page_size_bytes() -> Option<u64> {
        let mut info = WindowsSystemInfo {
            w_processor_architecture: 0,
            w_reserved: 0,
            dw_page_size: 0,
            lp_minimum_application_address: std::ptr::null_mut(),
            lp_maximum_application_address: std::ptr::null_mut(),
            dw_active_processor_mask: 0,
            dw_number_of_processors: 0,
            dw_processor_type: 0,
            dw_allocation_granularity: 0,
            w_processor_level: 0,
            w_processor_revision: 0,
        };
        // SAFETY: `info` is a live writable `SYSTEM_INFO` matching `<sysinfoapi.h>`.
        unsafe {
            GetSystemInfo(&raw mut info);
        }
        let ps = u64::from(info.dw_page_size);
        (ps > 0).then_some(ps)
    }

    fn query_working_set_pss(handle: *mut c_void) -> Option<u64> {
        let page_bytes = system_page_size_bytes()?;
        let elem_bytes = std::mem::size_of::<usize>();
        let max_elems = usize::try_from(u32::MAX).ok()? / elem_bytes;
        // Minimal `PSAPI_WORKING_SET_INFORMATION` probe (`NumberOfEntries` + 1 block).
        let mut cap: usize = 2;
        loop {
            let mut buf: Vec<usize> = Vec::new();
            buf.try_reserve_exact(cap).ok()?;
            buf.resize(cap, 0);
            let cb = u32::try_from(buf.len().checked_mul(elem_bytes)?).ok()?;
            // SAFETY: `buf` is a live writable `usize`-aligned buffer of `cb` bytes matching
            // `PSAPI_WORKING_SET_INFORMATION` (`NumberOfEntries` followed by `WorkingSetInfo[]`).
            let ok = unsafe { K32QueryWorkingSet(handle, buf.as_mut_ptr().cast::<c_void>(), cb) };
            if ok != 0 {
                let count = *buf.first()?;
                let end = 1usize.checked_add(count)?;
                let entries = buf.get(1..end)?;
                return super::windows_working_set_pss_bytes(entries, page_bytes);
            }
            if std::io::Error::last_os_error().raw_os_error() != Some(ERROR_BAD_LENGTH) {
                return None;
            }
            // `K32QueryWorkingSet` writes the needed entry count into `NumberOfEntries` (`buf[0]`)
            // on `ERROR_BAD_LENGTH`. Double for live faults between calls, capped by Win32's
            // `cb: DWORD` (`u32::MAX`) API limit.
            let needed = *buf.first()?;
            let next_cap = needed
                .checked_mul(2)
                .and_then(|n| n.checked_add(1))
                .unwrap_or(max_elems)
                .min(max_elems);
            if next_cap <= cap {
                return None;
            }
            cap = next_cap;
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
            pss_bytes: None,
        })
    }

    pub fn read_own() -> Option<WindowsSample> {
        // SAFETY: `GetCurrentProcess()` returns the pseudo-handle for this process.
        let handle = unsafe { GetCurrentProcess() };
        read_handle(handle)
    }

    pub fn sample_pid(
        pid: Pid,
        need_pss: bool,
        _cached: Option<&PidSample>,
        _force_regions: bool,
    ) -> Result<PidSample, ReadError> {
        let raw_pid = u32::try_from(pid.0).map_err(|_| ReadError::Refused {
            pid,
            why: "invalid Windows PID".to_owned(),
        })?;
        let (handle, can_query_ws) = if need_pss {
            // SAFETY: Win32 `OpenProcess` with read-only query + VM read rights for
            // `K32QueryWorkingSet`.
            let full =
                unsafe { OpenProcess(PROCESS_QUERY_INFORMATION | PROCESS_VM_READ, 0, raw_pid) };
            if !full.is_null() {
                (full, true)
            } else {
                // Fall back to limited query when `PROCESS_VM_READ` is denied so
                // `K32GetProcessMemoryInfo` still succeeds under `windows_working_set_sum`.
                // SAFETY: Win32 `OpenProcess` with read-only `PROCESS_QUERY_LIMITED_INFORMATION`.
                let limited = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, raw_pid) };
                (limited, false)
            }
        } else {
            // SAFETY: Win32 `OpenProcess` with read-only `PROCESS_QUERY_LIMITED_INFORMATION`.
            (
                unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, raw_pid) },
                false,
            )
        };
        if handle.is_null() {
            let err = std::io::Error::last_os_error();
            return Err(ReadError::Refused {
                pid,
                why: err.to_string(),
            });
        }
        let mut sample = read_handle(handle);
        if let Some(ref mut s) = sample
            && can_query_ws
        {
            s.pss_bytes = query_working_set_pss(handle);
        }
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

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub struct PidSample(pub Reading);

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

/// Adaptive inter-sample delay derived strictly from live measured probe duration and OS-reported
/// hardware parallelism (`std::thread::available_parallelism()`), with zero picked wall-clock
/// constants:
/// - While memory or live membership is changing (`quiet_streak == 0`), sleeps for `probe_cost`
///   (single-core duty cycle `<= 1/2`, host duty cycle `<= 1 / (2 * cores)`), riding transient
///   allocation ramps tightly without busy-spinning.
/// - While memory is steady (`quiet_streak >= 1`), backs off geometrically
///   (`probe_cost * 2^quiet_streak`) up to `probe_cost * (cores + 1)`, capping steady-state
///   sampler CPU below `1 / (cores + 2)` of one core (`<= 1 / (cores * (cores + 2))` of host)
///   while scaling transient-spike sensitivity directly to the host's actual steady-state probe
///   latency.
fn adaptive_sample_wait(probe_cost: Duration, cores: u32, quiet_streak: u32) -> Duration {
    let probe = probe_cost.max(Duration::from_nanos(1));
    let cores = cores.max(1);
    if quiet_streak == 0 {
        return probe;
    }
    let steady_cap = probe.saturating_mul(cores.saturating_add(1));
    let shift = quiet_streak.min(u32::BITS - 1);
    let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    probe.saturating_mul(factor).min(steady_cap)
}

/// Adaptive `--server-tree` child-discovery interval derived strictly from the measured cost of
/// the last `discover_tree` walk and hardware parallelism, capping tree-discovery CPU below
/// `1 / (cores + 2)` of one core with zero picked wall-clock constants.
fn tree_discover_interval(discover_cost: Duration, steady_cap: Duration, cores: u32) -> Duration {
    discover_cost
        .max(Duration::from_nanos(1))
        .saturating_mul(cores.max(1).saturating_add(1))
        .max(steady_cap)
}

struct RefreshOutcome {
    changed: bool,
    rising: bool,
    discover_dur: Option<Duration>,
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
    /// Last aggregated live-group reading, reused on zero-change steady-state polls.
    last_group: Option<(Reading, Option<u64>, &'static str)>,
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

    fn refresh(&mut self, discover_tree_now: bool, force_regions: bool) -> RefreshOutcome {
        let own = Self::own_pid();
        let mut tree_changed = false;
        let discover_dur = if self.scope.is_tree() && discover_tree_now {
            let t0 = Instant::now();
            for pid in platform::discover_tree(self.scope.roots(), own) {
                if !self.live_pids.contains(&pid) && !self.retired_errors.contains_key(&pid) {
                    self.live_pids.push(pid);
                    tree_changed = true;
                }
            }
            Some(t0.elapsed())
        } else {
            None
        };
        if self.live_pids.is_empty() {
            return RefreshOutcome {
                changed: tree_changed,
                rising: false,
                discover_dur,
            };
        }
        let client_now = client_current_reading();
        let (batch, changed, rising, unchanged, fast_lower_bound) = {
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
                (
                    snap.outcomes,
                    snap.changed,
                    snap.rising,
                    snap.unchanged,
                    snap.fast_lower_bound,
                )
            }
            #[cfg(not(target_os = "macos"))]
            {
                let multi = self.live_pids.len() > 1;
                let mut any_changed = false;
                let rows: Vec<_> = self
                    .live_pids
                    .iter()
                    .map(|&pid| {
                        let prev = self.cached.get(&pid);
                        let res = platform::sample_pid(pid, multi, prev, force_regions);
                        match (&res, prev) {
                            (Ok(cur), Some(old)) if cur == old => {}
                            _ => any_changed = true,
                        }
                        (pid, res)
                    })
                    .collect();
                (rows, any_changed, false, false, None::<Reading>)
            }
        };
        let aggregated =
            if unchanged && !tree_changed && !force_regions && self.last_group.is_some() {
                self.last_group
            } else {
                let mut still_live: Vec<Pid> = Vec::with_capacity(self.live_pids.len());
                let mut current: Vec<platform::PidSample> =
                    Vec::with_capacity(self.live_pids.len());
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
                            // Retire exited/unreadable PID immediately so its stale memory can never
                            // sum with a replacement worker's memory in any simultaneous snapshot.
                            self.cached.remove(&pid);
                            if self.ever_sampled.contains(&pid) || self.scope.roots().contains(&pid)
                            {
                                self.retired_errors
                                    .entry(pid)
                                    .or_insert_with(|| e.to_string());
                            }
                        }
                    }
                }
                self.live_pids = still_live;

                let agg = if let Some(lb) = fast_lower_bound {
                    Some((lb, None, "macos_vm_regions_dedup"))
                } else {
                    platform::aggregate_samples(&current)
                };
                self.last_group = agg;
                agg
            };

        let now = Instant::now();
        self.samples_taken = self.samples_taken.saturating_add(1);
        if self.first_sample_at.is_none() {
            self.first_sample_at = Some(now);
        }
        self.last_sample_at = Some(now);

        if let Some((group_now, priv_commit, accounting)) = aggregated {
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
        RefreshOutcome {
            changed: changed || tree_changed,
            rising,
            discover_dur,
        }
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
    /// An explicitly listed non-self root PID that cannot be read at start, or a failure to spawn
    /// the background sampler thread, is refused explicitly.
    pub fn start_scope(scope: &ServerScope) -> Result<Self, ReadError> {
        Self::start_scope_with_spawner(scope, |task| {
            std::thread::Builder::new()
                .name("bench-mem-sampler".into())
                .spawn(task)
        })
    }

    fn start_scope_with_spawner<S>(scope: &ServerScope, spawn: S) -> Result<Self, ReadError>
    where
        S: FnOnce(Box<dyn FnOnce() + Send>) -> std::io::Result<std::thread::JoinHandle<()>>,
    {
        let own = SamplerState::own_pid();
        let roots = scope.roots();
        let discover_t0 = Instant::now();
        let initial_pids: Vec<Pid> = if scope.is_tree() {
            platform::discover_tree(roots, own)
        } else {
            roots.iter().copied().filter(|&p| own != Some(p)).collect()
        };
        let initial_discover_cost = discover_t0.elapsed();

        // Self-only invocation (`--server-pids $$` or `--server-tree $$`): exclude this client so
        // it is never charged twice.
        if initial_pids.is_empty() && roots.iter().all(|&r| own == Some(r)) {
            let state = SamplerState {
                scope: scope.clone(),
                ever_sampled: Vec::new(),
                live_pids: Vec::new(),
                cached: BTreeMap::new(),
                retired_errors: BTreeMap::new(),
                last_group: Some((Reading::zero_for_platform(), None, "self_excluded")),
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
        let sample_t0 = Instant::now();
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
        let initial_sample_dur = sample_t0.elapsed();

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

        let last_group = high_group.map(|g| (g, high_private_commit, accounting));
        let state = Arc::new(Mutex::new(SamplerState {
            scope: scope.clone(),
            ever_sampled,
            live_pids,
            cached,
            retired_errors: BTreeMap::new(),
            last_group,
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
        let worker = spawn(Box::new(move || {
            let cores = u32::try_from(
                std::thread::available_parallelism().map_or(1, std::num::NonZero::get),
            )
            .unwrap_or(1)
            .max(1);
            let mut discover_cost = initial_discover_cost;
            let mut last_discover = Instant::now();
            let mut quiet_streak = 0u32;
            let mut prev_measured_probe: Option<Duration> = None;
            let mut effective_probe = initial_sample_dur;
            loop {
                let probe_start = Instant::now();
                let steady_cap = effective_probe
                    .max(Duration::from_nanos(1))
                    .saturating_mul(cores.saturating_add(1));
                let discover_interval = tree_discover_interval(discover_cost, steady_cap, cores);
                let do_discover =
                    probe_start.saturating_duration_since(last_discover) >= discover_interval;
                let (has_live, outcome) = {
                    let mut guard = bg_state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let outcome = guard.refresh(do_discover, false);
                    (
                        !guard.live_pids.is_empty() || guard.scope.is_tree(),
                        outcome,
                    )
                };
                if !has_live {
                    break;
                }
                if let Some(dur) = outcome.discover_dur {
                    discover_cost = dur;
                    last_discover = Instant::now();
                }
                let measured_probe = probe_start.elapsed();
                // Pairwise minimum of two consecutive probe durations rejects single-tick OS
                // preemption spikes while adapting in 1 tick to sustained probe-cost changes.
                effective_probe = match prev_measured_probe {
                    Some(prev) => measured_probe.min(prev),
                    None => measured_probe,
                };
                prev_measured_probe = Some(measured_probe);

                if outcome.changed || outcome.rising {
                    quiet_streak = 0;
                } else {
                    quiet_streak = quiet_streak.saturating_add(1);
                }

                let (lock, _cv) = &*bg_stop;
                let held = lock
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if *held {
                    break;
                }
                let wait = adaptive_sample_wait(effective_probe, cores, quiet_streak);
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
        }))
        .map_err(|e| ReadError::SamplerSpawnFailed(e.to_string()))?;

        Ok(Self {
            state,
            stop,
            worker: Some(worker),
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
               printf(\"%zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %zu %d %d %d %d %d %d %d\\n\",\n\
                 sizeof(struct rusage), offsetof(struct rusage, ru_maxrss), _Alignof(struct rusage),\n\
                 sizeof(struct rusage_info_v4), _Alignof(struct rusage_info_v4),\n\
                 offsetof(struct rusage_info_v4, ri_resident_size), sizeof(ri.ri_resident_size),\n\
                 offsetof(struct rusage_info_v4, ri_phys_footprint), sizeof(ri.ri_phys_footprint),\n\
                 offsetof(struct rusage_info_v4, ri_lifetime_max_phys_footprint), sizeof(ri.ri_lifetime_max_phys_footprint),\n\
                 sizeof(struct proc_regioninfo), _Alignof(struct proc_regioninfo),\n\
                 offsetof(struct proc_regioninfo, pri_offset), sizeof(pri.pri_offset),\n\
                 offsetof(struct proc_regioninfo, pri_pages_resident), sizeof(pri.pri_pages_resident),\n\
                 offsetof(struct proc_regioninfo, pri_pages_shared_now_private), sizeof(pri.pri_pages_shared_now_private),\n\
                 offsetof(struct proc_regioninfo, pri_pages_swapped_out), sizeof(pri.pri_pages_swapped_out),\n\
                 offsetof(struct proc_regioninfo, pri_share_mode), sizeof(pri.pri_share_mode),\n\
                 offsetof(struct proc_regioninfo, pri_obj_id), sizeof(pri.pri_obj_id),\n\
                 offsetof(struct proc_regioninfo, pri_depth), sizeof(pri.pri_depth),\n\
                 offsetof(struct proc_regioninfo, pri_address), sizeof(pri.pri_address),\n\
                 offsetof(struct proc_regioninfo, pri_size), sizeof(pri.pri_size),\n\
                 sizeof(struct proc_regionwithpathinfo), _Alignof(struct proc_regionwithpathinfo),\n\
                 offsetof(struct proc_regionwithpathinfo, prp_prinfo),\n\
                 offsetof(struct proc_regionwithpathinfo, prp_vip.vip_path),\n\
                 PROC_PIDREGIONPATHINFO, SM_COW, SM_PRIVATE, SM_SHARED, SM_TRUESHARED, SM_PRIVATE_ALIASED, SM_SHARED_ALIASED);\n\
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
            std::mem::offset_of!(platform::ProcRegionInfo, pri_pages_shared_now_private),
            std::mem::size_of_val(&pri_zero.pri_pages_shared_now_private),
            std::mem::offset_of!(platform::ProcRegionInfo, pri_pages_swapped_out),
            std::mem::size_of_val(&pri_zero.pri_pages_swapped_out),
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
            usize::try_from(platform::SM_COW).unwrap(),
            usize::try_from(platform::SM_PRIVATE).unwrap(),
            usize::try_from(platform::SM_SHARED).unwrap(),
            usize::try_from(platform::SM_TRUESHARED).unwrap(),
            usize::try_from(platform::SM_PRIVATE_ALIASED).unwrap(),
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

            assert_eq!(std::mem::size_of::<WindowsSystemInfo>(), 48);
            assert_eq!(std::mem::offset_of!(WindowsSystemInfo, dw_page_size), 4);
            assert_eq!(
                std::mem::offset_of!(WindowsSystemInfo, lp_minimum_application_address),
                8
            );
            assert_eq!(
                std::mem::offset_of!(WindowsSystemInfo, dw_active_processor_mask),
                24
            );
            assert_eq!(
                std::mem::offset_of!(WindowsSystemInfo, dw_number_of_processors),
                32
            );
            assert_eq!(
                std::mem::offset_of!(WindowsSystemInfo, w_processor_revision),
                46
            );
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
        let mac_samples: Vec<(Reading, Option<MacProcessRegions>)> = (0..4)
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
                    Some(MacProcessRegions {
                        private_rss_bytes: priv_each,
                        private_fp_bytes: priv_each,
                        anon_shared: vec![shm_reg],
                        file_shared: vec![file_reg],
                        anon_cow: vec![],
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
                Some(MacProcessRegions {
                    file_shared: vec![SharedRegion {
                        object: 17,
                        offset: 0,
                        size: disjoint_64,
                        resident_bytes: disjoint_64,
                    }],
                    ..MacProcessRegions::default()
                }),
            ),
            (
                Reading {
                    rss_bytes: disjoint_64,
                    footprint_peak_bytes: Some(0),
                },
                Some(MacProcessRegions {
                    file_shared: vec![SharedRegion {
                        object: 17,
                        offset: disjoint_64,
                        size: disjoint_64,
                        resident_bytes: disjoint_64,
                    }],
                    ..MacProcessRegions::default()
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
                Some(MacProcessRegions {
                    file_shared: vec![SharedRegion {
                        object: 17,
                        offset: 0,
                        size: disjoint_64,
                        resident_bytes: disjoint_64,
                    }],
                    ..MacProcessRegions::default()
                }),
            ),
            (
                Reading {
                    rss_bytes: disjoint_64,
                    footprint_peak_bytes: Some(0),
                },
                Some(MacProcessRegions {
                    file_shared: vec![SharedRegion {
                        object: 17,
                        offset: 32 * mib_bytes,
                        size: disjoint_64,
                        resident_bytes: disjoint_64,
                    }],
                    ..MacProcessRegions::default()
                }),
            ),
        ];
        let (partial_tot, _) = aggregate_macos_group(&mac_partial).unwrap();
        assert_eq!(partial_tot.rss_bytes, 96 * mib_bytes);

        // 1d. macOS untouched-sharer (R2 P2): A touches 64 MiB shared file, B maps untouched
        //     (object reports 64 MiB resident in BOTH, but B's pmap RSS is only 4 MiB private).
        let shared_64 = SharedRegion {
            object: 42,
            offset: 0,
            size: disjoint_64,
            resident_bytes: disjoint_64,
        };
        let mac_untouched = vec![
            (
                Reading {
                    rss_bytes: priv_each + disjoint_64,
                    footprint_peak_bytes: Some(priv_each),
                },
                Some(MacProcessRegions {
                    private_rss_bytes: priv_each,
                    private_fp_bytes: priv_each,
                    file_shared: vec![shared_64],
                    ..MacProcessRegions::default()
                }),
            ),
            (
                Reading {
                    rss_bytes: priv_each,
                    footprint_peak_bytes: Some(priv_each),
                },
                Some(MacProcessRegions {
                    private_rss_bytes: priv_each,
                    private_fp_bytes: priv_each,
                    file_shared: vec![shared_64],
                    ..MacProcessRegions::default()
                }),
            ),
        ];
        let (untouched_tot, _) = aggregate_macos_group(&mac_untouched).unwrap();
        assert_eq!(untouched_tot.rss_bytes, 2 * priv_each + disjoint_64);
        assert_eq!(untouched_tot.footprint_peak_bytes, Some(2 * priv_each));

        // 1e. macOS forked-anon-tree (R2 P2): parent writes 64 MiB MAP_SHARED|MAP_ANON and forks
        //     3 idle children (each reports 64 MiB object residency, 2 MiB own pmap/ledger).
        let anon_64 = SharedRegion {
            object: 77,
            offset: 0,
            size: disjoint_64,
            resident_bytes: disjoint_64,
        };
        let child_priv = 2 * mib_bytes;
        let mut mac_forked_idle = vec![(
            Reading {
                rss_bytes: priv_each + disjoint_64,
                footprint_peak_bytes: Some(priv_each + disjoint_64),
            },
            Some(MacProcessRegions {
                private_rss_bytes: priv_each,
                private_fp_bytes: priv_each,
                anon_shared: vec![anon_64],
                ..MacProcessRegions::default()
            }),
        )];
        for _ in 0..3 {
            mac_forked_idle.push((
                Reading {
                    rss_bytes: child_priv,
                    footprint_peak_bytes: Some(child_priv),
                },
                Some(MacProcessRegions {
                    private_rss_bytes: child_priv,
                    private_fp_bytes: child_priv,
                    anon_shared: vec![anon_64],
                    ..MacProcessRegions::default()
                }),
            ));
        }
        let (forked_idle_tot, _) = aggregate_macos_group(&mac_forked_idle).unwrap();
        assert_eq!(
            forked_idle_tot.rss_bytes,
            priv_each + 3 * child_priv + disjoint_64
        );
        assert_eq!(
            forked_idle_tot.footprint_peak_bytes,
            Some(priv_each + 3 * child_priv + disjoint_64)
        );

        // 1f. macOS disjoint halves of one identical shared range (A faults [0,32M), B faults
        //     [32M,64M)) + swapped two shared files + sparse partial overlap: ZERO false deduction.
        let half = 32 * mib_bytes;
        let mac_halves = vec![
            (
                Reading {
                    rss_bytes: priv_each + half,
                    footprint_peak_bytes: Some(priv_each),
                },
                Some(MacProcessRegions {
                    private_rss_bytes: priv_each,
                    private_fp_bytes: priv_each,
                    file_shared: vec![shared_64],
                    ..MacProcessRegions::default()
                }),
            ),
            (
                Reading {
                    rss_bytes: priv_each + half,
                    footprint_peak_bytes: Some(priv_each),
                },
                Some(MacProcessRegions {
                    private_rss_bytes: priv_each,
                    private_fp_bytes: priv_each,
                    file_shared: vec![shared_64],
                    ..MacProcessRegions::default()
                }),
            ),
        ];
        let (halves_tot, _) = aggregate_macos_group(&mac_halves).unwrap();
        assert_eq!(halves_tot.rss_bytes, 2 * priv_each + disjoint_64);

        let shared_64_b = SharedRegion {
            object: 43,
            offset: 0,
            size: disjoint_64,
            resident_bytes: disjoint_64,
        };
        let mac_swapped = vec![
            (
                Reading {
                    rss_bytes: priv_each + disjoint_64,
                    footprint_peak_bytes: Some(priv_each),
                },
                Some(MacProcessRegions {
                    private_rss_bytes: priv_each,
                    private_fp_bytes: priv_each,
                    file_shared: vec![shared_64, shared_64_b],
                    ..MacProcessRegions::default()
                }),
            ),
            (
                Reading {
                    rss_bytes: priv_each + disjoint_64,
                    footprint_peak_bytes: Some(priv_each),
                },
                Some(MacProcessRegions {
                    private_rss_bytes: priv_each,
                    private_fp_bytes: priv_each,
                    file_shared: vec![shared_64, shared_64_b],
                    ..MacProcessRegions::default()
                }),
            ),
        ];
        let (swapped_tot, _) = aggregate_macos_group(&mac_swapped).unwrap();
        assert_eq!(swapped_tot.rss_bytes, 2 * priv_each + 2 * disjoint_64);

        let mac_sparse_partial = vec![
            (
                Reading {
                    rss_bytes: half,
                    footprint_peak_bytes: Some(0),
                },
                Some(MacProcessRegions {
                    file_shared: vec![SharedRegion {
                        object: 17,
                        offset: 0,
                        size: disjoint_64,
                        resident_bytes: half,
                    }],
                    ..MacProcessRegions::default()
                }),
            ),
            (
                Reading {
                    rss_bytes: half,
                    footprint_peak_bytes: Some(0),
                },
                Some(MacProcessRegions {
                    file_shared: vec![SharedRegion {
                        object: 17,
                        offset: half,
                        size: disjoint_64,
                        resident_bytes: half,
                    }],
                    ..MacProcessRegions::default()
                }),
            ),
        ];
        let (sparse_tot, _) = aggregate_macos_group(&mac_sparse_partial).unwrap();
        assert_eq!(sparse_tot.rss_bytes, disjoint_64);

        // Fallback when VM regions unavailable.
        let mac_fallback: Vec<(Reading, Option<MacProcessRegions>)> =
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

        // 2c-ii. Linux smaps VMA fallback soundness: disjoint halves of the SAME 64 MiB shared VMA
        //        (both with and without Shared_*/Private_* split), untouched sharer, busy+untouched
        //        mix, swapped 2-file sharers, and shared r-xp library MUST NEVER over-subtract.
        let status_32 =
            b"Name:\tworker\nState:\tS (sleeping)\nVmHWM:\t   32768 kB\nVmRSS:\t   32768 kB\n";
        let smaps_half_with_split =
            b"7f0000000000-7f0004000000 rw-s 00000000 08:01 999 /tmp/a.bin\n\
            Size:              65536 kB\nRss:               32768 kB\n\
            Shared_Clean:          0 kB\nShared_Dirty:          0 kB\n\
            Private_Clean:         0 kB\nPrivate_Dirty:     32768 kB\n";
        let lin_disj_halves_split = vec![
            parse_linux_status_sample(status_32, None, Some(smaps_half_with_split), Pid(1))
                .unwrap(),
            parse_linux_status_sample(status_32, None, Some(smaps_half_with_split), Pid(2))
                .unwrap(),
        ];
        let (res_halves_split, mode_halves_split) =
            aggregate_linux_group(&lin_disj_halves_split).unwrap();
        assert_eq!(mode_halves_split, "linux_smaps_vma_dedup");
        assert_eq!(res_halves_split.rss_bytes, 64 * mib_bytes);

        let smaps_half_no_split = b"7f0000000000-7f0004000000 rw-s 00000000 08:01 999 /tmp/a.bin\n\
            Size:              65536 kB\nRss:               32768 kB\n";
        let lin_disj_halves_nosplit = vec![
            parse_linux_status_sample(status_32, None, Some(smaps_half_no_split), Pid(1)).unwrap(),
            parse_linux_status_sample(status_32, None, Some(smaps_half_no_split), Pid(2)).unwrap(),
        ];
        let (res_halves_nosplit, _) = aggregate_linux_group(&lin_disj_halves_nosplit).unwrap();
        assert_eq!(res_halves_nosplit.rss_bytes, 64 * mib_bytes);

        let status_68 =
            b"Name:\tworker\nState:\tS (sleeping)\nVmHWM:\t   69632 kB\nVmRSS:\t   69632 kB\n";
        let status_4 =
            b"Name:\tworker\nState:\tS (sleeping)\nVmHWM:\t    4096 kB\nVmRSS:\t    4096 kB\n";
        let smaps_active_sharer = b"550000000000-550000400000 rw-p 00000000 00:00 0 [heap]\n\
            Size:               4096 kB\nRss:                4096 kB\n\
            Shared_Clean:          0 kB\nShared_Dirty:          0 kB\n\
            Private_Clean:         0 kB\nPrivate_Dirty:      4096 kB\n\
            7f0000000000-7f0004000000 rw-s 00000000 08:01 999 /tmp/a.bin\n\
            Size:              65536 kB\nRss:               65536 kB\n\
            Shared_Clean:          0 kB\nShared_Dirty:      65536 kB\n\
            Private_Clean:         0 kB\nPrivate_Dirty:         0 kB\n";
        let smaps_untouched_sharer = b"550000000000-550000400000 rw-p 00000000 00:00 0 [heap]\n\
            Size:               4096 kB\nRss:                4096 kB\n\
            Shared_Clean:          0 kB\nShared_Dirty:          0 kB\n\
            Private_Clean:         0 kB\nPrivate_Dirty:      4096 kB\n\
            7f0000000000-7f0004000000 rw-s 00000000 08:01 999 /tmp/a.bin\n\
            Size:              65536 kB\nRss:                   0 kB\n\
            Shared_Clean:          0 kB\nShared_Dirty:          0 kB\n\
            Private_Clean:         0 kB\nPrivate_Dirty:         0 kB\n";
        // 1 active + 1 untouched sharer -> 64 + 4 + 4 = 72 MiB.
        let lin_untouched = vec![
            parse_linux_status_sample(status_68, None, Some(smaps_active_sharer), Pid(1)).unwrap(),
            parse_linux_status_sample(status_4, None, Some(smaps_untouched_sharer), Pid(2))
                .unwrap(),
        ];
        assert_eq!(
            aggregate_linux_group(&lin_untouched).unwrap().0.rss_bytes,
            72 * mib_bytes
        );
        // 2 busy + 1 untouched sharer -> 64 + 4 + 4 + 4 = 76 MiB.
        let lin_busy_plus_untouched = vec![
            parse_linux_status_sample(status_68, None, Some(smaps_active_sharer), Pid(1)).unwrap(),
            parse_linux_status_sample(status_68, None, Some(smaps_active_sharer), Pid(2)).unwrap(),
            parse_linux_status_sample(status_4, None, Some(smaps_untouched_sharer), Pid(3))
                .unwrap(),
        ];
        assert_eq!(
            aggregate_linux_group(&lin_busy_plus_untouched)
                .unwrap()
                .0
                .rss_bytes,
            76 * mib_bytes
        );
        // Swapped 2 shared files (A faults f1, maps f2 untouched; B maps f1 untouched, faults f2)
        // -> 64 + 64 + 4 + 4 = 136 MiB.
        let smaps_swap_a = b"550000000000-550000400000 rw-p 00000000 00:00 0 [heap]\n\
            Size:               4096 kB\nRss:                4096 kB\n\
            Private_Dirty:      4096 kB\n\
            7f0000000000-7f0004000000 rw-s 00000000 08:01 991 /tmp/f1.bin\n\
            Size:              65536 kB\nRss:               65536 kB\n\
            7f0004000000-7f0008000000 rw-s 00000000 08:01 992 /tmp/f2.bin\n\
            Size:              65536 kB\nRss:                   0 kB\n";
        let smaps_swap_b = b"550000000000-550000400000 rw-p 00000000 00:00 0 [heap]\n\
            Size:               4096 kB\nRss:                4096 kB\n\
            Private_Dirty:      4096 kB\n\
            7f0000000000-7f0004000000 rw-s 00000000 08:01 991 /tmp/f1.bin\n\
            Size:              65536 kB\nRss:                   0 kB\n\
            7f0004000000-7f0008000000 rw-s 00000000 08:01 992 /tmp/f2.bin\n\
            Size:              65536 kB\nRss:               65536 kB\n";
        let lin_swapped = vec![
            parse_linux_status_sample(status_68, None, Some(smaps_swap_a), Pid(1)).unwrap(),
            parse_linux_status_sample(status_68, None, Some(smaps_swap_b), Pid(2)).unwrap(),
        ];
        assert_eq!(
            aggregate_linux_group(&lin_swapped).unwrap().0.rss_bytes,
            136 * mib_bytes
        );
        // Shared r-xp library with Shared_Clean deduplicates once across 2 PIDs while keeping
        // Private_Dirty intact: 2*(4M heap + 2M lib) - 2M lib = 10 MiB.
        let status_6 =
            b"Name:\tworker\nState:\tS (sleeping)\nVmHWM:\t    6144 kB\nVmRSS:\t    6144 kB\n";
        let smaps_lib = b"550000000000-550000400000 rw-p 00000000 00:00 0 [heap]\n\
            Size:               4096 kB\nRss:                4096 kB\n\
            Shared_Clean:          0 kB\nShared_Dirty:          0 kB\n\
            Private_Clean:         0 kB\nPrivate_Dirty:      4096 kB\n\
            7f1000000000-7f1000200000 r-xp 00000000 08:01 555 /usr/lib/libpg.so\n\
            Size:               2048 kB\nRss:                2048 kB\n\
            Shared_Clean:       2048 kB\nShared_Dirty:          0 kB\n\
            Private_Clean:         0 kB\nPrivate_Dirty:         0 kB\n";
        let lin_shared_lib = vec![
            parse_linux_status_sample(status_6, None, Some(smaps_lib), Pid(1)).unwrap(),
            parse_linux_status_sample(status_6, None, Some(smaps_lib), Pid(2)).unwrap(),
        ];
        assert_eq!(
            aggregate_linux_group(&lin_shared_lib).unwrap().0.rss_bytes,
            10 * mib_bytes
        );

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

        // 3a. Windows single-PID uses WorkingSetSize (`single_pid`).
        let win_single = [WindowsSample {
            peak_working_set_bytes: 128 * mib_bytes,
            working_set_bytes: 12 * mib_bytes,
            private_bytes: 64 * mib_bytes,
            pss_bytes: None,
        }];
        let (win_one, win_one_mode) = aggregate_windows_group(&win_single).unwrap();
        assert_eq!(win_one_mode, "single_pid");
        assert_eq!(win_one.rss_bytes, 12 * mib_bytes);

        // 3b. Windows K32QueryWorkingSet PSS deduplication (PSAPI_WORKING_SET_BLOCK bit layout):
        //     bits 0..4 Protection, bits 5..7 ShareCount, bit 8 Shared, bits 12..63 VirtualPage.
        let page_4k: u64 = 4096;
        let wsle = |shared: bool, share_count: usize, vpage: usize| -> usize {
            0x1 | ((share_count & 0x7) << 5) | (usize::from(shared) << 8) | (vpage << 12)
        };
        assert_eq!(windows_working_set_pss_bytes(&[], page_4k), Some(0));
        assert_eq!(windows_working_set_pss_bytes(&[wsle(false, 0, 1)], 0), None);
        // Defensive: Shared=1 with ShareCount=0 counts as max(1, ShareCount) = 1 (no div-by-zero).
        assert_eq!(
            windows_working_set_pss_bytes(&[wsle(true, 0, 1)], page_4k),
            Some(page_4k)
        );

        // Busy sharers: 2 PIDs sharing 64 MiB (ShareCount=2) + 4 MiB private each -> 72 MiB.
        let pages_64m = usize::try_from(disjoint_64 / page_4k).unwrap();
        let pages_4m = usize::try_from(priv_each / page_4k).unwrap();
        let mut ws_busy_2: Vec<usize> = Vec::with_capacity(pages_64m + pages_4m);
        ws_busy_2.extend((0..pages_4m).map(|i| wsle(false, 0, i)));
        ws_busy_2.extend((0..pages_64m).map(|i| wsle(true, 2, pages_4m + i)));
        let pss_busy_2 = windows_working_set_pss_bytes(&ws_busy_2, page_4k).unwrap();
        assert_eq!(pss_busy_2, priv_each + disjoint_64 / 2);
        let win_busy_2 = vec![
            WindowsSample {
                peak_working_set_bytes: priv_each + disjoint_64,
                working_set_bytes: priv_each + disjoint_64,
                private_bytes: priv_each,
                pss_bytes: Some(pss_busy_2),
            };
            2
        ];
        let (win_busy_2_res, win_busy_2_mode) = aggregate_windows_group(&win_busy_2).unwrap();
        assert_eq!(win_busy_2_mode, "windows_working_set_pss");
        assert_eq!(win_busy_2_res.rss_bytes, 2 * priv_each + disjoint_64);

        // Busy sharers: 4 PIDs sharing 128 MiB (ShareCount=4) + 4 MiB private each -> 144 MiB.
        let pages_128m = usize::try_from(shm / page_4k).unwrap();
        let mut ws_busy_4: Vec<usize> = Vec::with_capacity(pages_128m + pages_4m);
        ws_busy_4.extend((0..pages_4m).map(|i| wsle(false, 0, i)));
        ws_busy_4.extend((0..pages_128m).map(|i| wsle(true, 4, pages_4m + i)));
        let pss_busy_4 = windows_working_set_pss_bytes(&ws_busy_4, page_4k).unwrap();
        assert_eq!(pss_busy_4, priv_each + shm / 4);
        let win_busy_4 = vec![
            WindowsSample {
                peak_working_set_bytes: priv_each + shm,
                working_set_bytes: priv_each + shm,
                private_bytes: priv_each,
                pss_bytes: Some(pss_busy_4),
            };
            4
        ];
        let (win_busy_4_res, win_busy_4_mode) = aggregate_windows_group(&win_busy_4).unwrap();
        assert_eq!(win_busy_4_mode, "windows_working_set_pss");
        assert_eq!(win_busy_4_res.rss_bytes, 4 * priv_each + shm);

        // Non-power-of-two ShareCount=3 and ShareCount=7: exact LCM(1..=7)=420 arithmetic has zero
        // per-page truncation drift across hundreds of shared pages.
        let ws_sc3: Vec<usize> = (0..300).map(|i| wsle(true, 3, i)).collect();
        assert_eq!(
            windows_working_set_pss_bytes(&ws_sc3, page_4k),
            Some(100 * page_4k)
        );
        let ws_sc7: Vec<usize> = (0..700).map(|i| wsle(true, 7, i)).collect();
        assert_eq!(
            windows_working_set_pss_bytes(&ws_sc7, page_4k),
            Some(100 * page_4k)
        );

        // Untouched-sharer forked tree on Windows: parent has 64 MiB (Shared=1, ShareCount=1) +
        // 4 MiB private; 3 idle children each have 2 MiB private and NO working-set entries for
        // the untouched 64 MiB -> 64 + 4 + 3*2 = 74 MiB exact!
        let pages_2m = usize::try_from((2 * mib_bytes) / page_4k).unwrap();
        let mut ws_parent: Vec<usize> = Vec::with_capacity(pages_64m + pages_4m);
        ws_parent.extend((0..pages_4m).map(|i| wsle(false, 0, i)));
        ws_parent.extend((0..pages_64m).map(|i| wsle(true, 1, pages_4m + i)));
        let ws_idle_child: Vec<usize> = (0..pages_2m).map(|i| wsle(false, 0, i)).collect();
        let parent_pss = windows_working_set_pss_bytes(&ws_parent, page_4k).unwrap();
        let child_pss = windows_working_set_pss_bytes(&ws_idle_child, page_4k).unwrap();
        assert_eq!(parent_pss, disjoint_64 + priv_each);
        assert_eq!(child_pss, 2 * mib_bytes);
        let win_untouched_tree = vec![
            WindowsSample {
                peak_working_set_bytes: disjoint_64 + priv_each,
                working_set_bytes: disjoint_64 + priv_each,
                private_bytes: priv_each,
                pss_bytes: Some(parent_pss),
            },
            WindowsSample {
                peak_working_set_bytes: 2 * mib_bytes,
                working_set_bytes: 2 * mib_bytes,
                private_bytes: 2 * mib_bytes,
                pss_bytes: Some(child_pss),
            },
            WindowsSample {
                peak_working_set_bytes: 2 * mib_bytes,
                working_set_bytes: 2 * mib_bytes,
                private_bytes: 2 * mib_bytes,
                pss_bytes: Some(child_pss),
            },
            WindowsSample {
                peak_working_set_bytes: 2 * mib_bytes,
                working_set_bytes: 2 * mib_bytes,
                private_bytes: 2 * mib_bytes,
                pss_bytes: Some(child_pss),
            },
        ];
        let (win_tree_res, win_tree_mode) = aggregate_windows_group(&win_untouched_tree).unwrap();
        assert_eq!(win_tree_mode, "windows_working_set_pss");
        assert_eq!(win_tree_res.rss_bytes, 74 * mib_bytes);

        // 3c. Windows fallback when K32QueryWorkingSet is denied: two processes each with 128 MiB
        //     private commit and 4 MiB working set MUST report 8 MiB RSS (`windows_working_set_sum`)
        //     and 256 MiB separate private commit, NEVER 256 MiB RSS! Also verifies partial-denial
        //     fallback (1 PSS + 1 None -> `windows_working_set_sum`).
        let win_private_nonresident = vec![
            WindowsSample {
                peak_working_set_bytes: 4 * mib_bytes,
                working_set_bytes: 4 * mib_bytes,
                private_bytes: 128 * mib_bytes,
                pss_bytes: None,
            },
            WindowsSample {
                peak_working_set_bytes: 4 * mib_bytes,
                working_set_bytes: 4 * mib_bytes,
                private_bytes: 128 * mib_bytes,
                pss_bytes: None,
            },
        ];
        let (win_tot, win_mode) = aggregate_windows_group(&win_private_nonresident).unwrap();
        assert_eq!(win_mode, "windows_working_set_sum");
        assert_eq!(win_tot.rss_bytes, 8 * mib_bytes);
        assert_eq!(
            windows_private_commit_bytes(&win_private_nonresident),
            Some(256 * mib_bytes)
        );
        let win_partial_denial = vec![
            WindowsSample {
                peak_working_set_bytes: priv_each + disjoint_64,
                working_set_bytes: priv_each + disjoint_64,
                private_bytes: priv_each,
                pss_bytes: Some(pss_busy_2),
            },
            WindowsSample {
                peak_working_set_bytes: priv_each + disjoint_64,
                working_set_bytes: priv_each + disjoint_64,
                private_bytes: priv_each,
                pss_bytes: None,
            },
        ];
        let (win_part_res, win_part_mode) = aggregate_windows_group(&win_partial_denial).unwrap();
        assert_eq!(win_part_mode, "windows_working_set_sum");
        assert_eq!(win_part_res.rss_bytes, 2 * (priv_each + disjoint_64));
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

    #[test]
    fn adaptive_cadence_derives_wait_and_discovery_from_measured_probe_cost() {
        let fast = Duration::from_micros(5);

        // Active memory change (`quiet_streak == 0`): sleep exactly `probe_cost` (<= 50% of 1 core).
        assert_eq!(adaptive_sample_wait(fast, 18, 0), fast);

        // Steady state backs off geometrically from `probe_cost` up to `probe_cost * (cores + 1)`,
        // capping steady-state CPU below `1 / (cores + 2)` of one core with zero picked constants.
        assert_eq!(adaptive_sample_wait(fast, 18, 1), Duration::from_micros(10));
        assert_eq!(adaptive_sample_wait(fast, 18, 4), Duration::from_micros(80));
        assert_eq!(
            adaptive_sample_wait(fast, 18, 20),
            Duration::from_micros(95)
        );

        let slow = Duration::from_micros(2000);
        assert_eq!(
            adaptive_sample_wait(slow, 4, 10),
            Duration::from_micros(10_000)
        );
        // Zero measured probe cost (sub-tick timer) floors at 1 ns, never a picked ms constant.
        assert_eq!(
            adaptive_sample_wait(Duration::ZERO, 1, 0),
            Duration::from_nanos(1)
        );
        assert_eq!(
            adaptive_sample_wait(Duration::ZERO, 1, 4),
            Duration::from_nanos(2)
        );

        // Tree discovery interval scales strictly with measured discovery cost and core count.
        let disc = Duration::from_micros(50);
        assert_eq!(
            tree_discover_interval(disc, Duration::from_micros(100), 7),
            Duration::from_micros(400)
        );
        assert_eq!(
            tree_discover_interval(disc, Duration::from_micros(900), 7),
            Duration::from_micros(900)
        );
    }

    #[test]
    fn macos_single_pid_growth_lower_bound_never_overcounts_and_tracks_private_spikes() {
        let mib_bytes = 1u64 << 20;
        let priv_b = 4 * mib_bytes;
        let dylib_b = 6 * mib_bytes;
        let spike_64 = 64 * mib_bytes;

        // 1. Private transient spike on worker A while worker B is idle (Python shape):
        //    B has 4 MiB private + 6 MiB shared dylibs (10 MiB RSS, 4 MiB fp, zero anon_shared).
        //    A jumps from 10 MiB -> 74 MiB RSS (4 MiB -> 68 MiB fp).
        //    Lower bound captures the exact 78 MiB RSS (+64 MiB) and 72 MiB fp (+64 MiB)!
        let b_reg = MacProcessRegions {
            private_rss_bytes: priv_b,
            private_fp_bytes: priv_b,
            file_shared: vec![SharedRegion {
                object: 77,
                offset: 0,
                size: 16 * mib_bytes,
                resident_bytes: 16 * mib_bytes,
            }],
            ..MacProcessRegions::default()
        };
        let r_a_peak = Reading {
            rss_bytes: priv_b + dylib_b + spike_64,
            footprint_peak_bytes: Some(priv_b + spike_64),
        };
        let r_b_idle = Reading {
            rss_bytes: priv_b + dylib_b,
            footprint_peak_bytes: Some(priv_b),
        };
        let lb_priv =
            macos_single_pid_growth_lower_bound(&[r_a_peak, r_b_idle], 0, &[None, Some(&b_reg)])
                .unwrap();
        assert_eq!(lb_priv.rss_bytes, 2 * priv_b + dylib_b + spike_64);
        assert_eq!(lb_priv.footprint_peak_bytes, Some(2 * priv_b + spike_64));

        // 2. Shared 64 MiB MAP_SHARED|MAP_ANON: B already faulted 64 MiB; A faults the same 64 MiB.
        //    Lower bound MUST NEVER exceed the true deduplicated group RSS/footprint!
        let shm_reg = SharedRegion {
            object: 99,
            offset: 0,
            size: spike_64,
            resident_bytes: spike_64,
        };
        let b_shm_reg = MacProcessRegions {
            private_rss_bytes: priv_b,
            private_fp_bytes: priv_b,
            anon_shared: vec![shm_reg],
            ..MacProcessRegions::default()
        };
        let r_both = Reading {
            rss_bytes: priv_b + spike_64,
            footprint_peak_bytes: Some(priv_b + spike_64),
        };
        let lb_shm =
            macos_single_pid_growth_lower_bound(&[r_both, r_both], 0, &[None, Some(&b_shm_reg)])
                .unwrap();
        let (exact_shm, _) =
            aggregate_macos_group(&[(r_both, Some(b_shm_reg.clone())), (r_both, Some(b_shm_reg))])
                .unwrap();
        assert!(lb_shm.rss_bytes <= exact_shm.rss_bytes);
        assert!(lb_shm.footprint_peak_bytes <= exact_shm.footprint_peak_bytes);
        assert_eq!(lb_shm.rss_bytes, 2 * priv_b + spike_64);
        assert_eq!(lb_shm.footprint_peak_bytes, Some(2 * priv_b + spike_64));
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn sampler_thread_spawn_failure_returns_typed_error_instead_of_silently_degrading() {
        let mut child = std::process::Command::new("cat")
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let pid = Pid(i32::try_from(child.id()).unwrap());
        let scope = ServerScope::Exact(ServerPids(vec![pid]));
        let err = Servers::start_scope_with_spawner(&scope, |_task| {
            Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "simulated OS thread limit",
            ))
        })
        .err()
        .expect("spawn failure must return Err(ReadError::SamplerSpawnFailed)");
        assert!(
            matches!(err, ReadError::SamplerSpawnFailed(ref why) if why.contains("simulated OS thread limit")),
            "unexpected error variant: {err:?}"
        );
        drop(child.stdin.take());
        let _ = child.wait();
    }

    /// Live macOS proof of `untouched-sharer.py`: worker A touches a 64 MiB shared file mapping
    /// while worker B maps the same range untouched. Reported group RSS must stay within ~10 MiB
    /// of the 64 MiB resident in A (never over-deducted to ~0 MiB).
    #[cfg(target_os = "macos")]
    #[test]
    fn macos_live_untouched_shared_file_sharer_never_undercounts() {
        use std::io::{BufRead, BufReader, Write};
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("shared.bin");
        let sz = 64usize << 20;
        std::fs::File::create(&file)
            .unwrap()
            .set_len(sz as u64)
            .unwrap();
        let src = dir.path().join("untouched_worker.c");
        let bin = dir.path().join("untouched_worker");
        std::fs::write(
            &src,
            "#include <fcntl.h>\n#include <stdio.h>\n#include <stdlib.h>\n#include <sys/mman.h>\n#include <unistd.h>\n\
             int main(int argc, char **argv) {\n\
               int fd = open(argv[1], O_RDWR);\n\
               int touch = atoi(argv[2]);\n\
               size_t sz = 64 * 1024 * 1024;\n\
               printf(\"%d\\n\", getpid()); fflush(stdout);\n\
               char b; if (read(0, &b, 1) <= 0) return 0;\n\
               volatile char *p = mmap(NULL, sz, PROT_READ|PROT_WRITE, MAP_SHARED, fd, 0);\n\
               if (p == MAP_FAILED) return 1;\n\
               if (touch) { for (size_t i = 0; i < sz; i += 4096) p[i] = 1; }\n\
               printf(\"mapped\\n\"); fflush(stdout);\n\
               read(0, &b, 1);\n\
               return 0;\n\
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
        let spawn = |touch: &str| {
            let mut p = std::process::Command::new(&bin)
                .args([file.to_str().unwrap(), touch])
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            let mut out = BufReader::new(p.stdout.take().unwrap());
            let mut line = String::new();
            out.read_line(&mut line).unwrap();
            let pid = Pid(line.trim().parse::<i32>().unwrap());
            (p, out, pid)
        };
        let advance = |p: &mut std::process::Child,
                       out: &mut BufReader<std::process::ChildStdout>| {
            p.stdin.as_mut().unwrap().write_all(b"g").unwrap();
            p.stdin.as_mut().unwrap().flush().unwrap();
            let mut line = String::new();
            out.read_line(&mut line).unwrap();
            assert_eq!(line.trim(), "mapped");
        };

        let (mut a, mut a_out, pid_a) = spawn("1");
        let (mut b, mut b_out, pid_b) = spawn("0");
        let scope = ServerScope::Exact(ServerPids(vec![pid_a, pid_b]));
        let base = Servers::start_scope(&scope).unwrap().finish_summary();
        advance(&mut a, &mut a_out);
        advance(&mut b, &mut b_out);
        let held = Servers::start_scope(&scope).unwrap().finish_summary();

        let a_rss = mib(platform::read_current(pid_a).unwrap().rss_bytes);
        drop(a.stdin.take());
        drop(b.stdin.take());
        let _ = a.wait();
        let _ = b.wait();

        assert_eq!(held.accounting, "macos_vm_regions_dedup");
        let delta = held.rss_max_mb.unwrap() - base.rss_max_mb.unwrap();
        assert!(
            (54.0..74.0).contains(&delta),
            "A touches 64 MiB shared file, B maps untouched: expected ~64 MiB delta, got {delta:.1} MiB (base={base:?}, held={held:?})"
        );
        assert!(
            held.rss_max_mb.unwrap() >= a_rss - 0.2,
            "group RSS ({:?}) must never fall below member A alone ({a_rss:.1} MiB)",
            held.rss_max_mb
        );
    }

    /// Live macOS proof of `forked-anon-tree.py` (idle children) AND the busy PostgreSQL
    /// `shared_buffers` case (all children touching the same 64 MiB `MAP_SHARED | MAP_ANON`):
    /// - With 3 idle children: group RSS and footprint stay close to `sum(member)` and strictly
    ///   above the parent alone (never crushed to `0.0 MiB`).
    /// - After all 3 children touch the 64 MiB segment: group RSS and footprint stay deduplicated
    ///   around ~68–85 MiB rather than multiplying to ~260 MiB.
    #[cfg(target_os = "macos")]
    #[test]
    fn macos_live_forked_anon_tree_idle_and_busy_children_deduplicate_soundly() {
        use std::io::{BufRead, BufReader, Write};
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("forked_anon.c");
        let bin = dir.path().join("forked_anon");
        std::fs::write(
            &src,
            "#include <stdio.h>\n#include <unistd.h>\n#include <sys/mman.h>\n#include <sys/wait.h>\n\
             int main(void) {\n\
               size_t sz = 64 * 1024 * 1024;\n\
               volatile char *shm = mmap(NULL, sz, PROT_READ|PROT_WRITE, MAP_SHARED|MAP_ANON, -1, 0);\n\
               if (shm == MAP_FAILED) return 1;\n\
               for (size_t i = 0; i < sz; i += 4096) shm[i] = 1;\n\
               int wake[3][2], done[3][2]; pid_t kids[3];\n\
               for (int k = 0; k < 3; k++) {\n\
                 pipe(wake[k]); pipe(done[k]);\n\
                 pid_t c = fork();\n\
                 if (c == 0) {\n\
                   close(wake[k][1]); close(done[k][0]);\n\
                   char b = 0; read(wake[k][0], &b, 1);\n\
                   for (size_t i = 0; i < sz; i += 4096) shm[i] = (char)(k + 2);\n\
                   write(done[k][1], &b, 1);\n\
                   read(wake[k][0], &b, 1);\n\
                   _exit(0);\n\
                 }\n\
                 close(wake[k][0]); close(done[k][1]); kids[k] = c;\n\
               }\n\
               printf(\"%d %d %d %d\\n\", getpid(), kids[0], kids[1], kids[2]); fflush(stdout);\n\
               char b = 0; if (read(0, &b, 1) <= 0) return 0;\n\
               for (int k = 0; k < 3; k++) write(wake[k][1], &b, 1);\n\
               for (int k = 0; k < 3; k++) read(done[k][0], &b, 1);\n\
               printf(\"touched\\n\"); fflush(stdout);\n\
               read(0, &b, 1);\n\
               for (int k = 0; k < 3; k++) { write(wake[k][1], &b, 1); waitpid(kids[k], NULL, 0); }\n\
               return 0;\n\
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
        let mut out = BufReader::new(proc.stdout.take().unwrap());
        let mut line = String::new();
        out.read_line(&mut line).unwrap();
        let pids: Vec<Pid> = line
            .split_whitespace()
            .map(|s| Pid(s.parse::<i32>().unwrap()))
            .collect();
        assert_eq!(pids.len(), 4);
        let parent_pid = pids[0];

        // Phase 1: 3 idle children (exact shape of PostgreSQL postmaster + idle backends).
        let idle_each: Vec<Reading> = pids
            .iter()
            .map(|&p| platform::read_current(p).unwrap())
            .collect();
        let idle_rss_sum = mib(idle_each.iter().map(|r| r.rss_bytes).sum());
        let idle_parent_rss = mib(idle_each[0].rss_bytes);
        let idle_parent_fp = mib(idle_each[0].footprint_peak_bytes.unwrap());

        let idle_tree = Servers::start_scope(&ServerScope::Tree(ServerPids(vec![parent_pid])))
            .unwrap()
            .finish_summary();
        assert_eq!(idle_tree.accounting, "macos_vm_regions_dedup");
        assert_eq!(idle_tree.pids_sampled.len(), 4);
        let idle_rss = idle_tree.rss_max_mb.unwrap();
        let idle_fp = idle_tree.footprint_peak_mb.unwrap();
        assert!(
            idle_rss >= idle_rss_sum - 10.0 && idle_rss >= idle_parent_rss - 0.2,
            "idle forked tree RSS undercounted: reported={idle_rss:.1} MiB vs sum={idle_rss_sum:.1} MiB (parent={idle_parent_rss:.1} MiB)"
        );
        assert!(
            idle_fp >= idle_parent_fp - 0.2,
            "idle forked tree footprint undercounted: reported={idle_fp:.1} MiB vs parent={idle_parent_fp:.1} MiB"
        );

        // Phase 2: wake all 3 children to touch every page of the 64 MiB shared anon region.
        proc.stdin.as_mut().unwrap().write_all(b"t").unwrap();
        proc.stdin.as_mut().unwrap().flush().unwrap();
        line.clear();
        out.read_line(&mut line).unwrap();
        assert_eq!(line.trim(), "touched");

        let busy_each: Vec<Reading> = pids
            .iter()
            .map(|&p| platform::read_current(p).unwrap())
            .collect();
        let busy_rss_sum = mib(busy_each.iter().map(|r| r.rss_bytes).sum());
        assert!(
            busy_rss_sum >= 240.0,
            "all 4 processes must fault the 64 MiB shared anon region (~256+ MiB raw sum), got {busy_rss_sum:.1} MiB"
        );

        let busy_tree = Servers::start_scope(&ServerScope::Tree(ServerPids(vec![parent_pid])))
            .unwrap()
            .finish_summary();
        assert_eq!(busy_tree.accounting, "macos_vm_regions_dedup");
        let busy_rss = busy_tree.rss_max_mb.unwrap();
        let busy_fp = busy_tree.footprint_peak_mb.unwrap();
        assert!(
            (63.0..95.0).contains(&busy_rss),
            "busy 4-PID 64 MiB shared anon tree RSS must deduplicate to ~68-80 MiB (raw sum {busy_rss_sum:.1} MiB), got {busy_rss:.1} MiB"
        );
        assert!(
            (63.0..90.0).contains(&busy_fp),
            "busy 4-PID 64 MiB shared anon tree footprint must deduplicate to ~66-78 MiB, got {busy_fp:.1} MiB"
        );

        drop(proc.stdin.take());
        let _ = proc.wait();
    }
}
