//! Amphora: the machine this process runs on, probed once (`docs/CONCURRENCY_DESIGN.md`, Phase 0
//! Item 0.2). [`MachineProfile::current`] asks the system on its first call and keeps the answer:
//! every later call reads the kept answer, so no shard count, slab alignment or memory share
//! derived from it costs a system call on a hot path.
//!
//! What the Linux kernel exposes as text (`/proc`, `/sys`) is parsed by the pure `parse_*`
//! functions here, each refusing corrupt, zero or negative input with
//! [`LimboError::InvalidArgument`] rather than guessing a value.
//!
//! The page size and the machine's memory come from `storage::versioned::memory` (CLAUDE.md §12
//! names it). Linux needs no `unsafe`: its answers are files. The cache sizes macOS and Windows give
//! only through their C interfaces do: `sysctlbyname` on macOS, `GetLogicalProcessorInformation`
//! and `GetLargePageMinimum` on Windows.

use crate::error::LimboError;
use crate::storage::versioned::memory;
use crate::Result;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

/// `kB` in `/proc/meminfo` and `K` in sysfs cache sizes are KiB (fs/proc/meminfo.c `show_val_kb`,
/// drivers/base/cacheinfo.c `size_show`).
const KIB: u64 = 1024;

/// The largest power of two a `usize` holds.
const TOP_POWER_OF_TWO: usize = 1usize.rotate_right(1);

/// The platform's primitive for making written bytes durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurabilityKind {
    /// Linux `io_uring` linked write and fsync: the engine built with its `io_uring` feature, on a
    /// kernel whose `kernel.io_uring_disabled` is 0.
    LinuxIoUring,
    /// POSIX `fdatasync(2)`.
    PosixFdatasync,
    /// macOS `fcntl(F_FULLFSYNC)`: macOS `fsync(2)` leaves the bytes in the drive's cache.
    MacOsFullFsync,
    /// Windows `FlushFileBuffers`.
    WindowsFlushBuffers,
}

/// What the machine offers this process, discovered once ([`MachineProfile::current`]) and
/// immutable after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MachineProfile {
    /// Logical cores this process may run on (its affinity and cgroup CPU quota applied).
    pub cores: usize,
    /// The OS virtual-memory page: 4 KiB, 16 KiB on Apple Silicon, 64 KiB on some arm64 kernels.
    pub os_page_bytes: usize,
    /// The memory this process may use: the machine's, clamped by its cgroup and rlimits.
    pub memory_limit_bytes: u64,
    /// A core's L1 data cache, where the system says it (Linux hides an unknown size).
    pub l1d_bytes: Option<NonZeroUsize>,
    /// A core's L2 cache, where the system says it.
    pub l2_bytes: Option<NonZeroUsize>,
    /// The large page anonymous memory can be backed by, where the machine has one.
    pub large_page_bytes: Option<NonZeroUsize>,
    /// The platform's durability primitive.
    pub durability_kind: DurabilityKind,
}

static PROBES: AtomicU64 = AtomicU64::new(0);

/// How many times this process has probed its machine: 1 once [`MachineProfile::current`] has
/// answered, however often it is called.
pub fn probe_count() -> u64 {
    PROBES.load(Ordering::Acquire)
}

impl MachineProfile {
    /// This process's machine. The first call probes the system; it and every later call answer
    /// what that probe found, a refusal included, with no further system call.
    pub fn current() -> Result<Self> {
        static PROFILE: OnceLock<Result<MachineProfile>> = OnceLock::new();
        PROFILE.get_or_init(probe).clone()
    }

    /// The profile when it describes a machine that can exist: at least one core, a power-of-two
    /// page, at least a page of memory, and a large page (if any) a power of two no smaller than
    /// the page. [`LimboError::InvalidArgument`] otherwise.
    pub fn checked(self) -> Result<Self> {
        if self.cores == 0 {
            return Err(refuse("no cores".into()));
        }
        if self.cores.checked_next_power_of_two().is_none() {
            return Err(refuse(format!(
                "{} cores have no power-of-two shard count",
                self.cores
            )));
        }
        if !self.os_page_bytes.is_power_of_two() {
            return Err(refuse(format!("a {}-byte page", self.os_page_bytes)));
        }
        if !u64::try_from(self.os_page_bytes).is_ok_and(|page| self.memory_limit_bytes >= page) {
            return Err(refuse(format!(
                "{} bytes of memory, less than a {}-byte page",
                self.memory_limit_bytes, self.os_page_bytes
            )));
        }
        if let Some(large) = self.large_page_bytes {
            if !large.is_power_of_two() || large.get() < self.os_page_bytes {
                return Err(refuse(format!(
                    "a {large}-byte large page beside a {}-byte page",
                    self.os_page_bytes
                )));
            }
        }
        Ok(self)
    }

    /// Shards to spread work over: the cores rounded up to a power of two (for mask routing), one
    /// on a 1-core machine.
    #[must_use]
    pub fn shard_count(&self) -> usize {
        self.cores
            .checked_next_power_of_two()
            .unwrap_or(TOP_POWER_OF_TWO)
    }

    /// Cache-line-isolated worker slots: one per core that can run a worker at once.
    #[must_use]
    pub fn worker_slot_count(&self) -> usize {
        self.cores.max(1)
    }

    /// A shard's even share of the memory limit.
    #[must_use]
    pub fn shard_memory_bytes(&self) -> u64 {
        share(self.memory_limit_bytes, self.shard_count())
    }

    /// A worker slot's even share of the memory limit.
    #[must_use]
    pub fn worker_memory_bytes(&self) -> u64 {
        share(self.memory_limit_bytes, self.worker_slot_count())
    }

    /// The alignment (and size unit) of slab allocations: the large page while one fits in a
    /// shard's share of memory, else the OS page, so a toaster never reserves a large page per
    /// shard it can't fill.
    #[must_use]
    pub fn slab_align_bytes(&self) -> usize {
        let shard = self.shard_memory_bytes();
        self.large_page_bytes
            .map(NonZeroUsize::get)
            .filter(|large| u64::try_from(*large).is_ok_and(|large| large <= shard))
            .unwrap_or(self.os_page_bytes)
            .max(self.os_page_bytes)
    }
}

fn share(total: u64, parts: usize) -> u64 {
    u64::try_from(parts)
        .ok()
        .and_then(|parts| total.checked_div(parts))
        .unwrap_or(total)
}

fn refuse(why: String) -> LimboError {
    LimboError::InvalidArgument(format!("machine profile: {why}"))
}

fn probe() -> Result<MachineProfile> {
    PROBES.fetch_add(1, Ordering::AcqRel);
    let cores = std::thread::available_parallelism()
        .map_err(|e| refuse(format!("the system doesn't say its cores ({e})")))?
        .get();
    let os_page_bytes = memory::os_page_size()
        .ok_or_else(|| refuse("the system doesn't say its page size".into()))?;
    let physical = memory::machine_bytes()?;
    platform_profile(cores, os_page_bytes, physical)?.checked()
}

/// A count that must be positive, as a kernel file states it.
fn positive_count(text: &str, what: &str) -> Result<u64> {
    text.parse::<u64>()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| refuse(format!("{what} reads {text:?}, not a positive count")))
}

/// cgroup v2 `memory.max` (Documentation/admin-guide/cgroup-v2.rst): `max`, no limit (`None`), or
/// a byte count.
pub fn parse_cgroup_v2_memory_max(text: &str) -> Result<Option<u64>> {
    match text.trim() {
        "max" => Ok(None),
        bytes => positive_count(bytes, "cgroup v2 memory.max").map(Some),
    }
}

/// cgroup v2 `cpu.max` (Documentation/admin-guide/cgroup-v2.rst): `$MAX $PERIOD`, `$MAX` being
/// `max` (no limit, `None`) or the microseconds of CPU the group may use each `$PERIOD`. The
/// quota's whole cores, at least one: a fraction of a core still runs a worker.
pub fn parse_cgroup_v2_cpu_max(text: &str) -> Result<Option<usize>> {
    let mut fields = text.split_whitespace();
    let (Some(quota), Some(period), None) = (fields.next(), fields.next(), fields.next()) else {
        return Err(refuse(format!(
            "cgroup v2 cpu.max reads {text:?}, not \"$MAX $PERIOD\""
        )));
    };
    let period = positive_count(period, "cgroup v2 cpu.max period")?;
    if quota == "max" {
        return Ok(None);
    }
    let quota = positive_count(quota, "cgroup v2 cpu.max quota")?;
    let whole = quota.checked_div(period).unwrap_or(0).max(1);
    usize::try_from(whole)
        .map(Some)
        .map_err(|_| refuse(format!("cgroup v2 cpu.max grants {whole} cores")))
}

/// cgroup v1 `memory.limit_in_bytes` (Documentation/admin-guide/cgroup-v1/memory.rst): a byte
/// count. Its "no limit" reads as the largest page-rounded count, which any real bound beats in
/// [`tightest_memory_limit`].
pub fn parse_cgroup_v1_memory_limit(text: &str) -> Result<u64> {
    positive_count(text.trim(), "cgroup v1 memory.limit_in_bytes")
}

/// This process's groups in `/proc/self/cgroup` (cgroups(7): `hierarchy-ID:controller-list:path`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CgroupPaths<'a> {
    /// The cgroup v2 (unified) group: the `0::` line.
    pub unified: Option<&'a str>,
    /// The cgroup v1 group of the `memory` controller.
    pub memory_v1: Option<&'a str>,
}

/// `/proc/self/cgroup`'s unified and v1 memory groups. A line without its three fields, a
/// relative path or an empty file is refused.
pub fn parse_proc_self_cgroup(text: &str) -> Result<CgroupPaths<'_>> {
    let mut paths = CgroupPaths::default();
    let mut lines = text.lines().peekable();
    if lines.peek().is_none() {
        return Err(refuse("/proc/self/cgroup is empty".into()));
    }
    for line in lines {
        let mut fields = line.splitn(3, ':');
        let (Some(id), Some(controllers), Some(path)) =
            (fields.next(), fields.next(), fields.next())
        else {
            return Err(refuse(format!(
                "/proc/self/cgroup line {line:?} isn't hierarchy:controllers:path"
            )));
        };
        if !path.starts_with('/') {
            return Err(refuse(format!(
                "/proc/self/cgroup line {line:?} has a relative path"
            )));
        }
        if id == "0" && controllers.is_empty() {
            paths.unified = Some(path);
        }
        if controllers
            .split(',')
            .any(|controller| controller == "memory")
        {
            paths.memory_v1 = Some(path);
        }
    }
    Ok(paths)
}

/// A group and its ancestors, leaf first, ending at the hierarchy's root (`""`): a group's memory
/// and CPU are bounded by every one of them.
pub fn cgroup_ancestors(group: &str) -> impl Iterator<Item = &str> {
    std::iter::successors(Some(group.trim_end_matches('/')), |at| {
        at.rfind('/').and_then(|end| at.get(..end))
    })
}

/// `/proc/meminfo`'s `MemTotal:` (proc(5)), in bytes.
pub fn parse_meminfo_total(text: &str) -> Result<u64> {
    let line = text
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))
        .ok_or_else(|| refuse("/proc/meminfo has no MemTotal line".into()))?;
    let mut fields = line.split_whitespace();
    let (Some(count), Some("kB"), None) = (fields.next(), fields.next(), fields.next()) else {
        return Err(refuse(format!(
            "/proc/meminfo MemTotal reads {line:?}, not a count of kB"
        )));
    };
    positive_count(count, "/proc/meminfo MemTotal")?
        .checked_mul(KIB)
        .ok_or_else(|| refuse(format!("/proc/meminfo MemTotal of {count} kB overflows")))
}

/// The soft limits of `/proc/self/limits` (fs/proc/base.c `proc_pid_limits`) that bound memory;
/// `None` is `unlimited`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RLimits {
    /// `RLIMIT_AS`: `Max address space`.
    pub address_space: Option<u64>,
    /// `RLIMIT_DATA`: `Max data size`.
    pub data: Option<u64>,
}

/// `/proc/self/limits`' soft `RLIMIT_AS` and `RLIMIT_DATA`. A missing line, a zero or a corrupt
/// count is refused.
pub fn parse_proc_self_limits(text: &str) -> Result<RLimits> {
    let soft = |name: &str| -> Result<Option<u64>> {
        let rest = text
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .ok_or_else(|| refuse(format!("/proc/self/limits has no {name:?} line")))?;
        match rest.split_whitespace().next() {
            Some("unlimited") => Ok(None),
            Some(count) => positive_count(count, name).map(Some),
            None => Err(refuse(format!(
                "/proc/self/limits {name:?} has no soft limit"
            ))),
        }
    };
    Ok(RLimits {
        address_space: soft("Max address space")?,
        data: soft("Max data size")?,
    })
}

/// The tightest of the machine's memory and the bounds set on this process (its cgroups and
/// rlimits; `None` sets none).
pub fn tightest_memory_limit(physical: u64, bounds: &[Option<u64>]) -> Result<u64> {
    if physical == 0 {
        return Err(refuse("the machine reports no memory".into()));
    }
    Ok(bounds
        .iter()
        .flatten()
        .fold(physical, |tightest, bound| tightest.min(*bound)))
}

/// A sysfs cache `size` (drivers/base/cacheinfo.c prints KiB: `48K`), in bytes.
pub fn parse_cache_size(text: &str) -> Result<NonZeroUsize> {
    let trimmed = text.trim();
    trimmed
        .strip_suffix('K')
        .and_then(|kib| kib.parse::<u64>().ok())
        .and_then(|kib| kib.checked_mul(KIB))
        .and_then(|bytes| usize::try_from(bytes).ok())
        .and_then(NonZeroUsize::new)
        .ok_or_else(|| refuse(format!("cache size {trimmed:?} isn't a positive KiB count")))
}

/// Linux's durability primitive: io_uring when the engine is built with it and
/// `kernel.io_uring_disabled` (Documentation/admin-guide/sysctl/kernel.rst, Linux 6.6+) is 0;
/// `fdatasync` when the sysctl restricts (1) or disables (2) io_uring, when there is none to read
/// (an older kernel says nothing, so io_uring isn't assumed), or when io_uring isn't built in.
pub fn linux_durability(
    io_uring_built: bool,
    io_uring_disabled: Option<&str>,
) -> Result<DurabilityKind> {
    if !io_uring_built {
        return Ok(DurabilityKind::PosixFdatasync);
    }
    match io_uring_disabled.map(str::trim) {
        Some("0") => Ok(DurabilityKind::LinuxIoUring),
        Some("1" | "2") | None => Ok(DurabilityKind::PosixFdatasync),
        Some(other) => Err(refuse(format!(
            "kernel.io_uring_disabled reads {other:?}, not 0, 1 or 2"
        ))),
    }
}

/// Transparent huge pages (Documentation/admin-guide/mm/transhuge.rst): `enabled` brackets the
/// selected mode of `always`, `madvise` and `never`; `hpage_pmd_size` is a huge page's bytes.
/// `None` when the mode is `never`.
pub fn parse_transparent_huge_pages(enabled: &str, pmd_size: &str) -> Result<Option<NonZeroUsize>> {
    let mut selected = enabled.split_whitespace().filter_map(|mode| {
        mode.strip_prefix('[')
            .and_then(|mode| mode.strip_suffix(']'))
    });
    let (Some(mode), None) = (selected.next(), selected.next()) else {
        return Err(refuse(format!(
            "transparent_hugepage/enabled reads {enabled:?}, not one selected mode"
        )));
    };
    match mode {
        "never" => Ok(None),
        "always" | "madvise" => pmd_size
            .trim()
            .parse::<usize>()
            .ok()
            .and_then(NonZeroUsize::new)
            .filter(|bytes| bytes.is_power_of_two())
            .map(Some)
            .ok_or_else(|| {
                refuse(format!(
                    "transparent_hugepage/hpage_pmd_size reads {pmd_size:?}, not a power of two"
                ))
            }),
        other => Err(refuse(format!(
            "transparent_hugepage/enabled selects {other:?}"
        ))),
    }
}

#[cfg(any(target_os = "linux", windows))]
#[derive(Debug, Clone, Copy)]
enum CacheKind {
    Data,
    Instruction,
    Unified,
}

/// The smallest L1 data and L2 cache reported among the caches noted.
#[cfg(any(target_os = "linux", windows))]
#[derive(Debug, Clone, Copy, Default)]
struct Caches {
    l1d: Option<NonZeroUsize>,
    l2: Option<NonZeroUsize>,
}

#[cfg(any(target_os = "linux", windows))]
impl Caches {
    fn note(&mut self, level: u8, kind: CacheKind, size: NonZeroUsize) {
        let seen = match (level, kind) {
            (_, CacheKind::Instruction) => return,
            (1, CacheKind::Data | CacheKind::Unified) => &mut self.l1d,
            (2, CacheKind::Data | CacheKind::Unified) => &mut self.l2,
            _ => return,
        };
        *seen = Some(seen.map_or(size, |seen| seen.min(size)));
    }
}

/// The Linux kernel's text at `path`; `None` when the file doesn't exist. A file is read up to
/// one page: sysfs gives an attribute one page (Documentation/filesystems/sysfs.rst), and the
/// procfs files read here are single-page `seq_file`s; a longer one is refused.
#[cfg(target_os = "linux")]
fn read_kernel_text(path: &std::path::Path, page: usize) -> Result<Option<String>> {
    use std::io::Read;
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(refuse(format!("reading {}: {e}", path.display()))),
    };
    let past_a_page = u64::try_from(page)
        .ok()
        .and_then(|page| page.checked_add(1))
        .ok_or_else(|| refuse(format!("a {page}-byte page")))?;
    let mut text = String::new();
    file.take(past_a_page)
        .read_to_string(&mut text)
        .map_err(|e| refuse(format!("reading {}: {e}", path.display())))?;
    if text.len() > page {
        return Err(refuse(format!("{} holds more than a page", path.display())));
    }
    Ok(Some(text))
}

#[cfg(target_os = "linux")]
fn tighter<T: Ord>(a: Option<T>, b: Option<T>) -> Option<T> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The tightest `memory.max` and `cpu.max` of a cgroup v2 group and its ancestors.
#[cfg(target_os = "linux")]
fn cgroup_v2_bounds(group: &str, page: usize) -> Result<(Option<u64>, Option<usize>)> {
    let mut memory = None;
    let mut cores = None;
    for at in cgroup_ancestors(group) {
        let max = format!("/sys/fs/cgroup{at}/memory.max");
        if let Some(text) = read_kernel_text(std::path::Path::new(&max), page)? {
            memory = tighter(memory, parse_cgroup_v2_memory_max(&text)?);
        }
        let cpu = format!("/sys/fs/cgroup{at}/cpu.max");
        if let Some(text) = read_kernel_text(std::path::Path::new(&cpu), page)? {
            cores = tighter(cores, parse_cgroup_v2_cpu_max(&text)?);
        }
    }
    Ok((memory, cores))
}

/// The tightest `memory.limit_in_bytes` of a cgroup v1 memory group and its ancestors.
#[cfg(target_os = "linux")]
fn cgroup_v1_bound(group: &str, page: usize) -> Result<Option<u64>> {
    let mut memory = None;
    for at in cgroup_ancestors(group) {
        let limit = format!("/sys/fs/cgroup/memory{at}/memory.limit_in_bytes");
        if let Some(text) = read_kernel_text(std::path::Path::new(&limit), page)? {
            memory = tighter(memory, Some(parse_cgroup_v1_memory_limit(&text)?));
        }
    }
    Ok(memory)
}

/// cpu0's L1 data and L2 caches from sysfs (Documentation/ABI/testing/sysfs-devices-system-cpu,
/// `cache/index*/{level,type,size}`); a cache whose size the kernel hides is unknown.
#[cfg(target_os = "linux")]
fn linux_caches(page: usize) -> Result<Caches> {
    let dir = std::path::Path::new("/sys/devices/system/cpu/cpu0/cache");
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Caches::default()),
        Err(e) => return Err(refuse(format!("reading {}: {e}", dir.display()))),
    };
    let mut caches = Caches::default();
    for entry in entries {
        let entry = entry.map_err(|e| refuse(format!("reading {}: {e}", dir.display())))?;
        if !entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with("index"))
        {
            continue;
        }
        let index = entry.path();
        let field = |name: &str| read_kernel_text(&index.join(name), page);
        let (Some(level), Some(kind), Some(size)) =
            (field("level")?, field("type")?, field("size")?)
        else {
            continue;
        };
        let level = level
            .trim()
            .parse::<u8>()
            .map_err(|_| refuse(format!("cache level {level:?}")))?;
        let kind = match kind.trim() {
            "Data" => CacheKind::Data,
            "Instruction" => CacheKind::Instruction,
            "Unified" => CacheKind::Unified,
            other => return Err(refuse(format!("cache type {other:?}"))),
        };
        caches.note(level, kind, parse_cache_size(&size)?);
    }
    Ok(caches)
}

#[cfg(target_os = "linux")]
fn platform_profile(cores: usize, os_page_bytes: usize, physical: u64) -> Result<MachineProfile> {
    let read = |path: &str| read_kernel_text(std::path::Path::new(path), os_page_bytes);
    let required = |path: &str| read(path)?.ok_or_else(|| refuse(format!("{path} doesn't exist")));
    let meminfo = parse_meminfo_total(&required("/proc/meminfo")?)?;
    let limits = parse_proc_self_limits(&required("/proc/self/limits")?)?;
    let cgroup = read("/proc/self/cgroup")?;
    let groups = cgroup.as_deref().map(parse_proc_self_cgroup).transpose()?;
    let (v2_memory, v2_cores) = match groups.and_then(|groups| groups.unified) {
        Some(group) => cgroup_v2_bounds(group, os_page_bytes)?,
        None => (None, None),
    };
    let v1_memory = match groups.and_then(|groups| groups.memory_v1) {
        Some(group) => cgroup_v1_bound(group, os_page_bytes)?,
        None => None,
    };
    let memory_limit_bytes = tightest_memory_limit(
        physical,
        &[
            Some(meminfo),
            v2_memory,
            v1_memory,
            limits.address_space,
            limits.data,
        ],
    )?;
    let caches = linux_caches(os_page_bytes)?;
    let large_page_bytes = match (
        read("/sys/kernel/mm/transparent_hugepage/enabled")?,
        read("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size")?,
    ) {
        (Some(enabled), Some(size)) => parse_transparent_huge_pages(&enabled, &size)?,
        _ => None,
    };
    let io_uring_built = cfg!(feature = "io_uring");
    let io_uring_disabled = if io_uring_built {
        read("/proc/sys/kernel/io_uring_disabled")?
    } else {
        None
    };
    Ok(MachineProfile {
        cores: v2_cores.map_or(cores, |quota| quota.min(cores)),
        os_page_bytes,
        memory_limit_bytes,
        l1d_bytes: caches.l1d,
        l2_bytes: caches.l2,
        large_page_bytes,
        durability_kind: linux_durability(io_uring_built, io_uring_disabled.as_deref())?,
    })
}

/// Apple Silicon has no large pages for anonymous memory (Mach's `VM_FLAGS_SUPERPAGE_SIZE_2MB` is
/// x86_64's), and its durability is `F_FULLFSYNC`.
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
fn platform_profile(cores: usize, os_page_bytes: usize, physical: u64) -> Result<MachineProfile> {
    Ok(MachineProfile {
        cores,
        os_page_bytes,
        memory_limit_bytes: tightest_memory_limit(physical, &[])?,
        l1d_bytes: sysctl_bytes(c"hw.l1dcachesize")?,
        l2_bytes: sysctl_bytes(c"hw.l2cachesize")?,
        large_page_bytes: None,
        durability_kind: DurabilityKind::MacOsFullFsync,
    })
}

/// A byte count macOS states by `sysctl(3)` name; `None` when the name is unknown or states 0.
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[expect(
    unsafe_code,
    reason = "sysctlbyname is libc's; CLAUDE.md §12 is to name this file"
)]
fn sysctl_bytes(name: &std::ffi::CStr) -> Result<Option<NonZeroUsize>> {
    let mut value = [0u8; 8];
    let mut len: libc::size_t = value.len();
    // SAFETY: `name` is NUL-terminated; `oldp` points to `value`, of `len` bytes, which the kernel
    // writes at most, setting `len` to what it wrote; no new value is set (`newp` null, `newlen` 0).
    let rc = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            value.as_mut_ptr().cast::<libc::c_void>(),
            &raw mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc != 0 {
        let error = std::io::Error::last_os_error();
        return match error.raw_os_error() {
            Some(libc::ENOENT) => Ok(None),
            _ => Err(refuse(format!("sysctl {name:?}: {error}"))),
        };
    }
    let stated = match len {
        8 => Some(u64::from_ne_bytes(value)),
        4 => value
            .first_chunk::<4>()
            .map(|four| u64::from(u32::from_ne_bytes(*four))),
        _ => None,
    }
    .ok_or_else(|| refuse(format!("sysctl {name:?} answered {len} bytes")))?;
    Ok(usize::try_from(stated).ok().and_then(NonZeroUsize::new))
}

#[cfg(windows)]
fn platform_profile(cores: usize, os_page_bytes: usize, physical: u64) -> Result<MachineProfile> {
    let caches = windows_caches()?;
    Ok(MachineProfile {
        cores,
        os_page_bytes,
        memory_limit_bytes: tightest_memory_limit(physical, &[])?,
        l1d_bytes: caches.l1d,
        l2_bytes: caches.l2,
        large_page_bytes: windows_large_page(),
        durability_kind: DurabilityKind::WindowsFlushBuffers,
    })
}

/// The caches `GetLogicalProcessorInformation` reports across the machine's cores.
#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "GetLogicalProcessorInformation is Win32's; CLAUDE.md §12 is to name this file"
)]
fn windows_caches() -> Result<Caches> {
    use windows_sys::Win32::System::SystemInformation::{
        CacheData, CacheInstruction, CacheTrace, CacheUnified, GetLogicalProcessorInformation,
        RelationCache, SYSTEM_LOGICAL_PROCESSOR_INFORMATION,
    };
    let entry_bytes = std::mem::size_of::<SYSTEM_LOGICAL_PROCESSOR_INFORMATION>();
    let mut needed: u32 = 0;
    // SAFETY: a null buffer of length 0 asks only for the bytes the entries need, which the call
    // writes to `needed`.
    let _ = unsafe { GetLogicalProcessorInformation(std::ptr::null_mut(), &raw mut needed) };
    let count = usize::try_from(needed)
        .ok()
        .and_then(|bytes| bytes.checked_div(entry_bytes))
        .filter(|count| *count > 0)
        .ok_or_else(|| refuse("GetLogicalProcessorInformation reports no entries".into()))?;
    // SAFETY: the entry is plain data (integers and a union of integer structs), for which all-zero
    // bytes are a value.
    let zero: SYSTEM_LOGICAL_PROCESSOR_INFORMATION = unsafe { std::mem::zeroed() };
    let mut entries = vec![zero; count];
    let mut len = count
        .checked_mul(entry_bytes)
        .and_then(|bytes| u32::try_from(bytes).ok())
        .ok_or_else(|| refuse(format!("{count} processor entries overflow")))?;
    // SAFETY: `entries` is `len` bytes of writable entries; the call writes within them and sets
    // `len` to the bytes it wrote.
    let ok = unsafe { GetLogicalProcessorInformation(entries.as_mut_ptr(), &raw mut len) };
    if ok == 0 {
        return Err(refuse(format!(
            "GetLogicalProcessorInformation: {}",
            std::io::Error::last_os_error()
        )));
    }
    let filled = usize::try_from(len)
        .ok()
        .and_then(|bytes| bytes.checked_div(entry_bytes))
        .unwrap_or(0);
    let mut caches = Caches::default();
    for info in entries
        .iter()
        .take(filled)
        .filter(|info| info.Relationship == RelationCache)
    {
        // SAFETY: the call fills the union's `Cache` in entries whose relationship is RelationCache.
        let cache = unsafe { info.Anonymous.Cache };
        let kind = if cache.Type == CacheData {
            CacheKind::Data
        } else if cache.Type == CacheUnified {
            CacheKind::Unified
        } else if cache.Type == CacheInstruction || cache.Type == CacheTrace {
            CacheKind::Instruction
        } else {
            return Err(refuse(format!("cache type {}", cache.Type)));
        };
        if let Some(size) = usize::try_from(cache.Size).ok().and_then(NonZeroUsize::new) {
            caches.note(cache.Level, kind, size);
        }
    }
    Ok(caches)
}

/// Windows' large page (`GetLargePageMinimum`); `None` when the processor has none.
#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "GetLargePageMinimum is Win32's; CLAUDE.md §12 is to name this file"
)]
fn windows_large_page() -> Option<NonZeroUsize> {
    // SAFETY: the call takes nothing and touches no memory of ours.
    NonZeroUsize::new(unsafe { windows_sys::Win32::System::Memory::GetLargePageMinimum() })
}

#[cfg(not(any(
    target_os = "linux",
    all(target_os = "macos", target_arch = "aarch64"),
    windows
)))]
fn platform_profile(
    _cores: usize,
    _os_page_bytes: usize,
    _physical: u64,
) -> Result<MachineProfile> {
    Err(refuse(format!(
        "{} on {} isn't a platform Amphora supports (Linux, Apple Silicon macOS, Windows)",
        std::env::consts::OS,
        std::env::consts::ARCH
    )))
}
