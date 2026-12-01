//! The memory a run's processes held at most, so an embedded database and a server are charged
//! alike (RULES 2026-11-30T19:39Z: total memory, against every competitor):
//! - this process's peak resident set (`rss_max_mb`: Linux's `VmHWM`, macOS's `getrusage`
//!   `ru_maxrss`) and, on macOS, its lifetime peak physical footprint (`footprint_peak_mb`, `proc_pid_rusage`'s
//!   `ri_lifetime_max_phys_footprint`: the memory charged to it, its compressed pages included,
//!   which the resident set leaves out);
//! - the same of the server processes a run measured (`--server-pids`), summed;
//! - this process's resident set now (`rss_now_mb`: macOS's `ri_resident_size`, Linux's `VmRSS`).

use std::fmt;

/// A process, by its id (`pid_t`, a 32-bit `int` on macOS and Linux).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pid(i32);

impl Pid {
    /// This process.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    pub fn own() -> Option<Self> {
        i32::try_from(std::process::id()).ok().map(Self)
    }
}

impl fmt::Display for Pid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// `--server-pids`: the server processes a run measured, each a positive pid, none twice.
#[derive(Debug, PartialEq, Eq)]
pub struct ServerPids(Vec<Pid>);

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

/// Summarized OS memory sampled across `--server-pids`.
#[derive(Clone, Debug, PartialEq)]
pub struct ServerMemory {
    pub pids_sampled: Vec<i32>,
    pub rss_max_mb: Option<f64>,
    pub footprint_peak_mb: Option<f64>,
    pub unread_at_end: Vec<(i32, String)>,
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

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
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

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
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

#[cfg(target_os = "macos")]
mod platform {
    use super::{Pid, ReadError, Reading};
    use std::ffi::c_int;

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

    /// `RUSAGE_INFO_V4` (`<sys/resource.h>`).
    const RUSAGE_INFO_V4: c_int = 4;

    unsafe extern "C" {
        /// `<libproc.h>`: `int proc_pid_rusage(int pid, int flavor, rusage_info_t *buffer)`, the
        /// buffer the flavor's struct; libSystem's, which every macOS program links.
        fn proc_pid_rusage(pid: c_int, flavor: c_int, buffer: *mut RusageInfoV4) -> c_int;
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
        // SAFETY: `info` is a live, writable `struct rusage_info_v4` of `<sys/resource.h>`'s
        // layout (`rusage_layout_matches_the_system_headers` checks it against the C compiler's),
        // the struct `RUSAGE_INFO_V4` asks the call to fill.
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

#[cfg(target_os = "linux")]
mod platform {
    use super::{Pid, ReadError, Reading};

    pub fn read(pid: Pid) -> Result<Reading, ReadError> {
        let status = std::fs::read(format!("/proc/{pid}/status"))
            .map_err(|error| super::linux_read_error(error, pid))?;
        super::parse_linux_status(&status, pid)
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
mod platform {
    use super::{Pid, ReadError, Reading};

    pub fn read(pid: Pid) -> Result<Reading, ReadError> {
        Err(ReadError::Refused {
            pid,
            why: "this platform has no reading (macOS and Linux do)".to_owned(),
        })
    }
}

/// The servers' memory over a run (`--server-pids`): each server's highest readings from the run's
/// start to its end. Both peaks the system keeps (Linux's `VmHWM`, macOS's lifetime footprint) span
/// the server's whole life, so the end's reading holds the run's peak; macOS keeps no resident peak
/// for another process, so its `server_rss_max_mb` is the higher of the start's and the end's.
pub struct Servers {
    each: Vec<Tracked>,
}

struct Tracked {
    pid: Pid,
    high: Reading,
    unread_at_end: Option<String>,
}

impl Servers {
    /// Reads every server once: a pid that can't be read now is refused, since a run naming a
    /// process it can't measure would report a total missing it.
    pub fn start(pids: &ServerPids) -> Result<Self, ReadError> {
        let each = pids
            .0
            .iter()
            .map(|&pid| {
                read(pid).map(|high| Tracked {
                    pid,
                    high,
                    unread_at_end: None,
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(Self { each })
    }

    /// Reads every server again and returns the typed memory summary: a server that ended (or
    /// can't be read) since the start keeps its start's reading and is recorded in `unread_at_end`.
    pub fn finish_summary(mut self) -> ServerMemory {
        for t in &mut self.each {
            match read(t.pid) {
                Ok(now) => t.high = t.high.highest(now),
                Err(e) => t.unread_at_end = Some(e.to_string()),
            }
        }
        let rss = self
            .each
            .iter()
            .try_fold(0u64, |sum, t| sum.checked_add(t.high.rss_bytes));
        let footprint = self
            .each
            .iter()
            .try_fold(0u64, |sum, t| sum.checked_add(t.high.footprint_peak_bytes?));
        let unread = self
            .each
            .iter()
            .filter_map(|t| {
                t.unread_at_end
                    .as_ref()
                    .map(|error| (t.pid.0, error.clone()))
            })
            .collect();
        ServerMemory {
            pids_sampled: self.each.iter().map(|t| t.pid.0).collect(),
            rss_max_mb: rss.map(mib),
            footprint_peak_mb: footprint.map(mib),
            unread_at_end: unread,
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
            "#include <stdio.h>\n#include <stddef.h>\n#include <sys/resource.h>\n\
             int main(void) { printf(\"%zu %zu %zu %zu %zu %zu %zu\\n\", \
             sizeof(struct rusage), offsetof(struct rusage, ru_maxrss), \
             sizeof(struct rusage_info_v4), _Alignof(struct rusage_info_v4), \
             offsetof(struct rusage_info_v4, ri_resident_size), \
             offsetof(struct rusage_info_v4, ri_lifetime_max_phys_footprint), \
             _Alignof(struct rusage)); return 0; }\n",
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
        ];
        assert_eq!(rust, c);
        // The header as read by hand: 16 + 35 × 8 bytes, the 7th and 29th uint64_t.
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
}
