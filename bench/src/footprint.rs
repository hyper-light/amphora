//! The memory a run's processes held at most, so an embedded database and a server are charged
//! alike (RULES 2026-11-30T19:39Z: total memory, against every competitor):
//! - this process's peak resident set (`rss_max_mb`: Linux's `VmHWM`, macOS's `getrusage`
//!   `ru_maxrss`) and, on macOS, its lifetime peak physical footprint (`footprint_peak_mb`, `proc_pid_rusage`'s
//!   `ri_lifetime_max_phys_footprint`: the memory charged to it, its compressed pages included,
//!   which the resident set leaves out);
//! - the same of the server processes a run measured (`--server-pids`), summed.

use std::fmt;

/// A process, by its id (`pid_t`, a 32-bit `int` on macOS and Linux).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pid(i32);

impl Pid {
    /// This process.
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
    NoProcess(Pid),
    /// The system refused the read (another user's process), failed it, gave an answer without the
    /// figure, or has no reading the bench knows (only macOS and Linux do).
    Refused { pid: Pid, why: String },
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoProcess(pid) => write!(f, "no process {pid}"),
            Self::Refused { pid, why } => write!(f, "process {pid}'s memory: {why}"),
        }
    }
}

impl std::error::Error for ReadError {}

/// MiB to a tenth, as every memory figure of the reports.
fn mib(bytes: u64) -> f64 {
    (bytes as f64 / f64::from(1u32 << 20) * 10.0).round() / 10.0
}

/// `count` of a unit of `unit_bytes` bytes, in bytes: a peak as each system gives it.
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
pub fn footprint_peak_mb() -> Option<f64> {
    read(Pid::own()?).ok()?.footprint_peak_bytes.map(mib)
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
    /// `ESRCH` (`<sys/errno.h>`): no such process.
    const ESRCH: i32 = 3;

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
            return Err(if error.raw_os_error() == Some(ESRCH) {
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

#[cfg(target_os = "linux")]
mod platform {
    use super::{Pid, ReadError, Reading};

    /// The bytes of proc(5)'s "kB" (kibibytes: `fs/proc/task_mmu.c` shifts pages by
    /// `PAGE_SHIFT - 10`).
    pub const KB_BYTES: u64 = 1024;

    pub fn read(pid: Pid) -> Result<Reading, ReadError> {
        let status = match std::fs::read_to_string(format!("/proc/{pid}/status")) {
            Ok(status) => status,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(ReadError::NoProcess(pid));
            }
            Err(error) => {
                return Err(ReadError::Refused {
                    pid,
                    why: error.to_string(),
                });
            }
        };
        // proc(5): `VmHWM`, the peak resident set, in kB; a process that has ended (a zombie)
        // has no memory lines.
        let Some(line) = status.lines().find_map(|l| l.strip_prefix("VmHWM:")) else {
            return Err(ReadError::NoProcess(pid));
        };
        let rss_bytes = line
            .trim()
            .trim_end_matches("kB")
            .trim()
            .parse()
            .ok()
            .and_then(|kb: u64| super::to_bytes(kb, KB_BYTES))
            .ok_or_else(|| ReadError::Refused {
                pid,
                why: format!("unreadable VmHWM:{line}"),
            })?;
        Ok(Reading {
            rss_bytes,
            footprint_peak_bytes: None,
        })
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

    /// Reads every server again and reports the sums: a server that ended (or can't be read) since
    /// the start keeps its start's reading and is named under `server_pids_unread_at_end`.
    pub fn finish(mut self) -> serde_json::Value {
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
        let unread: Vec<serde_json::Value> = self
            .each
            .iter()
            .filter_map(|t| {
                t.unread_at_end
                    .as_ref()
                    .map(|error| serde_json::json!({ "pid": t.pid.0, "error": error }))
            })
            .collect();
        serde_json::json!({
            "server_pids_sampled": self.each.iter().map(|t| t.pid.0).collect::<Vec<_>>(),
            "server_rss_max_mb": rss.map(mib),
            "server_footprint_peak_mb": footprint.map(mib),
            "server_pids_unread_at_end": unread,
        })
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
        #[cfg(target_os = "linux")]
        assert_eq!(to_bytes(3072, platform::KB_BYTES), Some(3_145_728));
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
}
