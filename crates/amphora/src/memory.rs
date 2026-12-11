//! The memory this process may use, as the system says, and the budget that shares it out
//! (docs/design/store.md, decisions 26 and "Decision (lane constants): one process memory budget";
//! MB.1). The limit is the smallest of: the memory limits of the control groups the process runs in
//! (cgroup v2, else v1) and the machine's own memory on Linux; the machine's physical memory on
//! macOS (`hw.memsize`) and Windows (`GlobalMemoryStatusEx`); and, on Unix, the process's own soft
//! address-space, data and resident-set limits (`getrlimit`). Where none of them can be read the
//! budget refuses, typed, naming the platform: no fallback is picked.
//!
//! The parsers are pure, so tests give them each file's text; [`limit`] reads the files.
//!
//! A run of many small charges takes them from a [`Lease`], which reads the system only when
//! the bytes it holds for them run out, not at each charge.

use amphora_api::Refusal;
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Instant;

mod wait;
pub use wait::Ending;
use wait::{NoRoom, Waiters};

/// What `wait` shares between threads.
mod sync {
    pub(super) use std::sync::atomic::{AtomicU64, fence};
    pub(super) use std::sync::{Arc, Condvar, Mutex, MutexGuard};
    pub(super) use std::time::Instant;
}

/// A cgroup v1 limit at or past this is "no limit" (the kernel reports its page-rounded
/// `LONG_MAX`, 9,223,372,036,854,771,712 on 4 KiB pages).
const V1_UNLIMITED: u64 = 1 << 62;

/// The path of this process's cgroup v2 group, from `/proc/self/cgroup`'s `0::` line.
#[must_use]
pub fn v2_group(proc_self_cgroup: &str) -> Option<&str> {
    proc_self_cgroup
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .map(str::trim)
}

/// The path of this process's cgroup v1 memory group, from `/proc/self/cgroup`'s line whose
/// controllers include `memory`.
#[must_use]
pub fn v1_group(proc_self_cgroup: &str) -> Option<&str> {
    proc_self_cgroup.lines().find_map(|line| {
        let mut fields = line.splitn(3, ':');
        let (_, controllers, path) = (fields.next()?, fields.next()?, fields.next()?);
        controllers
            .split(',')
            .any(|c| c == "memory")
            .then(|| path.trim())
    })
}

/// A cgroup's memory limit in bytes from its `memory.max` (v2) or `memory.limit_in_bytes` (v1):
/// None for "max" and for v1's no-limit value.
#[must_use]
pub fn group_limit(text: &str) -> Option<u64> {
    read_group_limit(text).ok().flatten()
}

fn read_group_limit(text: &str) -> Result<Option<u64>, std::num::ParseIntError> {
    let text = text.trim();
    if text == "max" {
        return Ok(None);
    }
    let bytes = text.parse::<u64>()?;
    if bytes >= V1_UNLIMITED {
        return Ok(None);
    }
    Ok(Some(bytes))
}

/// The machine's memory in bytes, from `/proc/meminfo`'s `MemTotal:` line (in KiB).
#[must_use]
pub fn mem_total(meminfo: &str) -> Option<u64> {
    let line = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?;
    let kib = line.split_whitespace().next()?.parse::<u64>().ok()?;
    kib.checked_mul(1024)
}

/// Each group from `path` up to the hierarchy's root, deepest first: `/a/b` gives `/a/b`, `/a` and
/// `/` (a limit anywhere above a group bounds it too).
#[must_use]
pub fn ancestors(path: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut at = path.trim_end_matches('/');
    while !at.is_empty() {
        out.push(at.to_owned());
        at = match at.rfind('/') {
            Some(0) | None => "",
            Some(cut) => at.get(..cut).unwrap_or_default(),
        };
    }
    out.push("/".to_owned());
    out
}

/// The smaller of two optional limits, or whichever one is present.
fn min_limit(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

/// The memory this process may use, in bytes: the smallest of what the platform says (the module's
/// head lists the readings). None where nothing can be read.
#[must_use]
pub fn limit() -> Option<u64> {
    min_limit(platform_limit(), process_limit())
}

/// Linux: the smallest limit of every control group above this process (v2 and v1) and the
/// machine's memory (`/proc/meminfo`).
#[cfg(target_os = "linux")]
fn platform_limit() -> Option<u64> {
    let read = |path: &str| std::fs::read_to_string(path).ok();
    let cgroup = read("/proc/self/cgroup").unwrap_or_default();
    let mut bound: Option<u64> = None;
    if let Some(group) = v2_group(&cgroup) {
        for at in ancestors(group) {
            let dir = format!("/sys/fs/cgroup{}", if at == "/" { "" } else { at.as_str() });
            bound = min_limit(
                bound,
                read(&format!("{dir}/memory.max"))
                    .as_deref()
                    .and_then(group_limit),
            );
        }
    }
    if let Some(group) = v1_group(&cgroup) {
        for at in ancestors(group) {
            let dir = format!(
                "/sys/fs/cgroup/memory{}",
                if at == "/" { "" } else { at.as_str() }
            );
            bound = min_limit(
                bound,
                read(&format!("{dir}/memory.limit_in_bytes"))
                    .as_deref()
                    .and_then(group_limit),
            );
        }
    }
    min_limit(bound, read("/proc/meminfo").as_deref().and_then(mem_total))
}

/// macOS: the machine's physical memory (`hw.memsize`; the engine makes the call: this crate
/// denies `unsafe`), kept from the first read that succeeds. sysctl(3) lists `hw.memsize` as not
/// changeable, so a read at any later ask says what the first did (`AC-MB.1.1`); the limit's other
/// parts are read again at every ask.
#[cfg(target_os = "macos")]
fn platform_limit() -> Option<u64> {
    static MEMSIZE: OnceLock<u64> = OnceLock::new();
    if let Some(bytes) = MEMSIZE.get() {
        return Some(*bytes);
    }
    let bytes = amphora_engine::io::system_memory::physical_memory()?;
    Some(*MEMSIZE.get_or_init(|| bytes))
}

/// Windows: the machine's physical memory as `GlobalMemoryStatusEx` reports it, read again at
/// every ask (`AC-MB.1.1`): Windows can add memory to a running machine (hot-add), so it isn't
/// fixed. A Windows job object's memory limit isn't read (it needs `QueryInformationJobObject`):
/// the machine's memory bounds such a process from above.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn platform_limit() -> Option<u64> {
    amphora_engine::io::system_memory::physical_memory()
}

/// The smallest of the process's own soft limits on what it may map (POSIX `getrlimit`:
/// `RLIMIT_AS`, `RLIMIT_DATA`, and `RLIMIT_RSS` where the system enforces it), where any is set.
#[cfg(unix)]
fn process_limit() -> Option<u64> {
    use rustix::process::{Resource, getrlimit};
    [Resource::As, Resource::Data, Resource::Rss]
        .into_iter()
        .filter_map(|resource| getrlimit(resource).current)
        .min()
}

/// Windows has no per-process soft limit of this kind (its job objects aside, above).
#[cfg(not(unix))]
fn process_limit() -> Option<u64> {
    None
}

/// The bytes this process holds resident now (Linux `/proc/self/statm`, macOS `task_info`,
/// Windows `GetProcessMemoryInfo`, through memory-stats). None where it can't be read.
#[must_use]
pub fn resident() -> Option<u64> {
    memory_stats::memory_stats().and_then(|stats| u64::try_from(stats.physical_mem).ok())
}

/// What the process's memory is shared out to, each by its own measured use (MB.1): the owners'
/// queues (commands waiting, messages going out), the images a replica makes and installs, the
/// caches (the page pool and what else keeps data to read again), and the chunks of a database's
/// file a backup copies and a restore fetches (T-T1.12.M1), and the PostgreSQL sessions, each its
/// state and the frame it holds (docs/design/postgres.md, decision 2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Use {
    Queues,
    Images,
    Caches,
    Chunks,
    Sessions,
}

impl Use {
    const ALL: [Self; 5] = [
        Self::Queues,
        Self::Images,
        Self::Caches,
        Self::Chunks,
        Self::Sessions,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Queues => "the owners' queues",
            Self::Images => "an image",
            Self::Caches => "the caches",
            Self::Chunks => "a backup's chunk",
            Self::Sessions => "the PostgreSQL sessions",
        }
    }
}

/// One reading of what the budget is learned from: the limit and the process's resident bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reading {
    pub limit: Option<u64>,
    pub resident: Option<u64>,
}

/// Where a budget reads from: the system's own readings, or a test's fed ones.
pub trait Readings: Send + Sync {
    fn read(&self) -> Reading;
}

/// The system's readings, taken again at every ask: a host may change a limit while the process runs.
/// On Linux each file is opened once and read again in place at every ask ([`Opened`]): the same
/// readings, exact at each ask, without the opens, path walks and `/proc/meminfo` they cost.
struct System {
    #[cfg(target_os = "linux")]
    opened: std::sync::RwLock<Option<Arc<Opened>>>,
}

impl System {
    fn new() -> Self {
        Self {
            #[cfg(target_os = "linux")]
            opened: std::sync::RwLock::new(None),
        }
    }
}

#[cfg(not(target_os = "linux"))]
impl Readings for System {
    fn read(&self) -> Reading {
        Reading {
            limit: limit(),
            resident: resident(),
        }
    }
}

/// Linux's reading files, open (AUDIT 2026-11-23 §1: the budget read every file again at every
/// request). `/proc/self/cgroup` is read again at every ask, and the groups' limit files opened
/// anew when it changed (the process was moved); each limit file and `/proc/self/statm` is read
/// again in place (`pread`), so every reading is the kernel's at the ask. The machine's memory is
/// `sysinfo`'s `totalram`, the count `/proc/meminfo`'s `MemTotal` prints, without the rest of that
/// file's work. Opened again in a child of a `fork`, whose `/proc/self` is its own.
#[cfg(target_os = "linux")]
struct Opened {
    pid: u32,
    cgroup: std::fs::File,
    /// `/proc/self/cgroup`'s text when `limits` were opened.
    seen: Vec<u8>,
    /// Each group's limit file above this process, v2's `memory.max` and v1's
    /// `memory.limit_in_bytes`, deepest first.
    limits: Vec<std::fs::File>,
    /// The `cgroup.controllers` of each v2 group above this process with no `memory.max`: one
    /// grows one when its parent enables the memory controller, so these files say when to open
    /// the groups' limit files again.
    unlimited: Vec<std::fs::File>,
    statm: Option<std::fs::File>,
}

/// The most of a file read in place: `/proc/self/cgroup` past it is read whole instead. Not a
/// tuning: a limit file's text is one number, statm's seven, and a cgroup file longer than this is
/// read by [`whole`].
#[cfg(target_os = "linux")]
const IN_PLACE: usize = 4096;

/// `file`'s text from its start, read in place; None where it can't be read.
#[cfg(target_os = "linux")]
fn read_at(file: &std::fs::File, buf: &mut [u8; IN_PLACE]) -> Option<usize> {
    use std::os::unix::fs::FileExt;
    let mut at = 0usize;
    loop {
        let rest = buf.get_mut(at..)?;
        if rest.is_empty() {
            return Some(at);
        }
        let n = file.read_at(rest, u64::try_from(at).ok()?).ok()?;
        if n == 0 {
            return Some(at);
        }
        at = at.checked_add(n)?;
    }
}

/// `file`'s whole text from its start.
#[cfg(target_os = "linux")]
fn whole(file: &std::fs::File) -> Option<Vec<u8>> {
    use std::os::unix::fs::FileExt;
    let mut out = Vec::new();
    let mut buf = [0u8; IN_PLACE];
    loop {
        let n = file
            .read_at(&mut buf, u64::try_from(out.len()).ok()?)
            .ok()?;
        if n == 0 {
            return Some(out);
        }
        out.extend_from_slice(buf.get(..n)?);
    }
}

#[cfg(target_os = "linux")]
impl Opened {
    fn open() -> Option<Self> {
        let cgroup = std::fs::File::open("/proc/self/cgroup").ok()?;
        Self::open_groups(cgroup, std::path::Path::new("/sys/fs/cgroup"))
    }

    fn open_groups(cgroup: std::fs::File, root: &std::path::Path) -> Option<Self> {
        let seen = whole(&cgroup)?;
        let text = String::from_utf8_lossy(&seen);
        let (mut limits, mut unlimited) = (Vec::new(), Vec::new());
        for (v2, group, root, file) in [
            (true, v2_group(&text), root.to_owned(), "memory.max"),
            (
                false,
                v1_group(&text),
                root.join("memory"),
                "memory.limit_in_bytes",
            ),
        ] {
            for at in group.map(ancestors).unwrap_or_default() {
                let dir = root.join(at.trim_start_matches('/'));
                match std::fs::File::open(dir.join(file)) {
                    Ok(open) => limits.push(open),
                    Err(error) if v2 && error.kind() == std::io::ErrorKind::NotFound => {
                        // The v2 hierarchy root has no memory.max. A child without the
                        // controller needs a readable watcher before its files can be cached.
                        if at != "/" {
                            unlimited
                                .push(std::fs::File::open(dir.join("cgroup.controllers")).ok()?);
                        }
                    }
                    Err(_) => return None,
                }
            }
        }
        Some(Self {
            pid: std::process::id(),
            cgroup,
            seen,
            limits,
            unlimited,
            statm: std::fs::File::open("/proc/self/statm").ok(),
        })
    }

    /// Whether these files are still this process's: its own (not a forked parent's), and its
    /// groups the ones they were opened for.
    fn current(&self) -> bool {
        if self.pid != std::process::id() {
            return false;
        }
        let mut buf = [0u8; IN_PLACE];
        let same = match read_at(&self.cgroup, &mut buf) {
            Some(n) if n < IN_PLACE => buf.get(..n) == Some(self.seen.as_slice()),
            _ => whole(&self.cgroup).as_deref() == Some(self.seen.as_slice()),
        };
        same && self.unlimited.iter().all(|controllers| {
            read_at(controllers, &mut buf)
                .and_then(|n| buf.get(..n))
                .is_some_and(|text| !text.split(u8::is_ascii_whitespace).any(|c| c == b"memory"))
        })
    }

    fn limit(&self) -> Option<u64> {
        let mut buf = [0u8; IN_PLACE];
        let machine = rustix::system::sysinfo();
        let machine = u64::from(machine.mem_unit.max(1)).checked_mul(machine.totalram);
        let mut limit = min_limit(machine, process_limit());
        for file in &self.limits {
            let n = read_at(file, &mut buf)?;
            let text = std::str::from_utf8(buf.get(..n)?).ok()?;
            if let Some(group) = read_group_limit(text).ok()? {
                limit = min_limit(limit, Some(group));
            }
        }
        limit
    }

    /// `/proc/self/statm`'s resident pages (its second field) in bytes, as memory-stats reads it.
    fn resident(&self) -> Option<u64> {
        let mut buf = [0u8; IN_PLACE];
        let n = read_at(self.statm.as_ref()?, &mut buf)?;
        let pages = std::str::from_utf8(buf.get(..n)?)
            .ok()?
            .split_whitespace()
            .nth(1)?
            .parse::<u64>()
            .ok()?;
        pages.checked_mul(u64::try_from(rustix::param::page_size()).ok()?)
    }

    fn reading(&self) -> Option<Reading> {
        if !self.current() {
            return None;
        }
        Some(Reading {
            limit: Some(self.limit()?),
            resident: self.resident().or_else(resident),
        })
    }
}

#[cfg(target_os = "linux")]
impl Readings for System {
    fn read(&self) -> Reading {
        let held = self.opened.read().ok().and_then(|o| o.clone());
        if let Some(reading) = held.as_deref().and_then(Opened::reading) {
            return reading;
        }
        let fresh = Opened::open().map(Arc::new);
        let reading = fresh.as_deref().and_then(Opened::reading);
        if let Ok(mut slot) = self.opened.write() {
            *slot = fresh.filter(|_| reading.is_some());
        }
        reading.unwrap_or_else(|| Reading {
            limit: limit(),
            resident: resident(),
        })
    }
}

type PressureHook = Arc<dyn Fn() + Send + Sync>;

#[derive(Default)]
struct QueueHooks {
    next_id: u64,
    hooks: Vec<(u64, PressureHook)>,
}

/// Per-use live and pre-authorized credit counters for one shard slot.
#[derive(Default)]
struct UseSlot {
    /// Bytes actively charged by callers on this shard (counted in [`Budget::held`]).
    live: AtomicU64,
    /// Pre-authorized spare credit owned by this shard, already counted in `Budget::reserved`.
    credit: AtomicU64,
}

/// What the versioned storage charged through one slot ([`Budget::storage_take`]). It frees on one
/// thread what it took on another, so a slot counts both apart, each a running total that wraps, and
/// the bytes the storage holds are the slots' takes less the slots' gives.
#[derive(Default)]
struct StorageSlot {
    taken: AtomicU64,
    given: AtomicU64,
    /// The bytes the slot's last reading of the system granted: its next grants up to twice them,
    /// and a give leaves no more than them here as credit.
    grant: AtomicU64,
}

/// 128-byte cache-line-aligned per-shard memory credit bank eliminating cross-core false sharing
/// across Apple Silicon (128 B lines) and x86_64/arm64 (64 B adjacent-line prefetcher pairs).
#[repr(align(128))]
#[derive(Default)]
struct ShardSlot {
    uses: [UseSlot; 5],
    storage: StorageSlot,
}

impl ShardSlot {
    fn of(&self, used: Use) -> &UseSlot {
        let [queues, images, caches, chunks, sessions] = &self.uses;
        match used {
            Use::Queues => queues,
            Use::Images => images,
            Use::Caches => caches,
            Use::Chunks => chunks,
            Use::Sessions => sessions,
        }
    }
}

/// What the process holds beside one use ([`Budget::others`]).
struct Others {
    /// The larger of the resident bytes, the use's own live charge given back, and the live charges of
    /// every other use.
    held: u64,
    /// The credit the other uses' shards keep, granted and not charged: no part of the resident bytes.
    idle: u64,
}

/// Number of per-shard credit slots, derived strictly from live host parallelism clamped to
/// `hyper-rt`'s shard table ceiling (zero picked constants).
fn shard_slot_count() -> usize {
    let cores = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1);
    cores.clamp(1, hyper_rt::registry::MAX_SHARDS.max(1))
}

/// The process's memory budget (MB.1): its limit, read where it runs, shared out to each [`Use`]
/// as that use's measured bytes. Each use charges what it holds as it takes it ([`Budget::take`])
/// and gives it back as it lets it go; a use's room is the limit less what everything else holds,
/// the larger of the process's resident bytes and the charges counted, its own charge given back.
/// No share is picked: a use has what the others leave, as measured now. A grant counts the credit
/// the shards keep beside all that, so what is granted is never past the limit once the credit is
/// spent.
pub struct Budget {
    readings: Box<dyn Readings>,
    /// Total bytes reserved against the OS limit per [`Use`]:
    /// `direct_held[u] + sum_s (shards[s].uses[u].live + shards[s].uses[u].credit)`, and for
    /// [`Use::Caches`] what the versioned storage holds ([`StorageSlot`]) besides.
    reserved: [AtomicU64; 5],
    /// Live bytes held outside per-shard credit slots (`Budget::take`, `Budget::hold`, and
    /// off-shard `Lease`s).
    direct_held: [AtomicU64; 5],
    /// Per-shard 128 B-aligned live + spare credit slots for lockless steady-state charges on
    /// `hyper-rt` shards.
    shards: Box<[ShardSlot]>,
    /// Serializes cold-path shard credit drains (`credit.swap(0)` + `sub_reserved`) so no
    /// concurrent reclaimer ever observes `credit == 0` while its bytes remain in `reserved`.
    /// Never acquired on steady-state hot paths.
    shard_reclaim: Mutex<()>,
    /// The streams of each use open now, each of which may hold a charge at once ([`Stream`]).
    streams: [AtomicU64; 5],
    /// The holders waiting for room ([`Budget::take_until`]).
    waiters: Arc<Waiters>,
    /// Callers currently blocked or trying past tight room in [`Budget::take_until`], across any
    /// [`Use`], so stores holding uncommitted [`Use::Queues`] charges commit and release them
    /// promptly.
    pressure_waiters: AtomicU64,
    /// Registered store callbacks woken outside every budget lock when room is tight.
    queue_hooks: Mutex<QueueHooks>,
    /// The spare bytes of each off-shard [`Lease`] open on this budget, with its use: a holder
    /// short of room takes them back ([`Budget::reclaim`]). One entry per live off-shard lease,
    /// removed as it drops.
    leases: Mutex<Vec<(Use, Arc<Spare>)>>,
}

/// The bytes a [`Lease`] holds past its live charges.
#[derive(Default)]
struct Spare {
    bytes: AtomicU64,
    /// Held while bytes leave the lease and its use's count together ([`Budget::take_back`]). A
    /// lock of the lease's own: its owner meets only a reclaim here, never another lease.
    leaving: Mutex<()>,
}

impl std::fmt::Debug for Budget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Budget")
            .field("held", &Use::ALL.map(|used| (used, self.held(used))))
            .finish_non_exhaustive()
    }
}

/// Deregisters a [`Budget::on_queue_pressure`] callback once, either explicitly or on drop.
pub(crate) struct QueuePressureRegistration {
    budget: Arc<Budget>,
    id: u64,
    active: AtomicBool,
}

impl QueuePressureRegistration {
    pub(crate) fn unregister(&self) {
        if self.active.swap(false, Ordering::AcqRel) {
            self.budget.remove_queue_hook(self.id);
        }
    }
}

impl Drop for QueuePressureRegistration {
    fn drop(&mut self) {
        self.unregister();
    }
}

struct PressureWaitGuard<'a> {
    budget: &'a Budget,
    counted: bool,
}

impl<'a> PressureWaitGuard<'a> {
    fn enter(budget: &'a Budget) -> Self {
        let counted = budget
            .pressure_waiters
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_add(1))
            .is_ok();
        Self { budget, counted }
    }
}

impl Drop for PressureWaitGuard<'_> {
    fn drop(&mut self) {
        if !self.counted {
            return;
        }
        let _ = self
            .budget
            .pressure_waiters
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
    }
}

/// One stream of a use's that may hold a charge at any moment while it lives (a backup's base copy,
/// a restore): counted while it lives, so each stream's room is its use's room shared by the
/// streams open now ([`Budget::stream_room`]) and every stream's charge fits together.
pub struct Stream {
    budget: Arc<Budget>,
    used: Use,
}

impl Drop for Stream {
    fn drop(&mut self) {
        let _ = self.budget.streams_of(self.used).try_update(
            Ordering::AcqRel,
            Ordering::Acquire,
            |open| Some(open.saturating_sub(1)),
        );
    }
}

/// Bytes held against a budget by one use, given back when this drops.
pub struct Charge {
    budget: Arc<Budget>,
    used: Use,
    bytes: u64,
    shard: Option<usize>,
}

impl Charge {
    /// The bytes this charge holds.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        match self.shard {
            Some(shard) => self.budget.shard_give(shard, self.used, self.bytes),
            None => self.budget.give(self.used, self.bytes),
        }
    }
}

/// Borrowed bytes held against a [`Budget`] without `Arc` refcount traffic: on a `hyper-rt`
/// shard, served from that shard's lockless credit slot and returned to it on drop; off a shard,
/// charged and returned directly.
pub struct ShardCharge<'a> {
    budget: &'a Budget,
    used: Use,
    bytes: u64,
    shard: Option<usize>,
}

impl ShardCharge<'_> {
    /// The bytes this charge holds.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for ShardCharge<'_> {
    fn drop(&mut self) {
        match self.shard {
            Some(shard) => self.budget.shard_give(shard, self.used, self.bytes),
            None => self.budget.give(self.used, self.bytes),
        }
    }
}

/// One use's charges handed out from bytes held ahead for them (MB.1, `AC-MB.1.2`): a charge
/// within the lease's spare bytes (or its `hyper-rt` shard's lockless credit slot) takes them
/// with one atomic update on its own cache line, with no reading of the system and no touch of
/// the budget's shared counters. Past them, the lease gives its spare bytes back and takes what
/// it needs with one reading: the charge's bytes at least, and up to as much as makes it hold
/// twice what it held (docs/design/memory.md, decision 2). So `n` equal charges held at once read
/// the system at most `1 + ceil(log2 n)` times while the room covers them. A charge the room
/// can't cover is refused as [`Budget::take`] refuses the same bytes with the spare given back,
/// and nothing more is held. A lease that holds nothing reads the system even for a charge of no
/// bytes, so the refusals of [`Budget::take`]'s are its.
///
/// The spare bytes are idle credit: a holder short of room ([`Budget::take`],
/// [`Budget::take_until`], [`StorageMemory`]) takes them back, and while a holder waits for room
/// none is kept.
/// [`Lease::release`] gives an off-shard lease's spare back while it lives (a shard-backed lease
/// already keeps its idle bytes in its shard's credit slot, outside [`Budget::held`]); dropping
/// it gives back all it holds, its live charges' bytes too. It holds its budget, so it may live
/// in what outlives any borrow; its live charges' count is the owner's alone (`Send`, not `Sync`).
pub struct Lease {
    budget: Arc<Budget>,
    used: Use,
    /// The bytes of the lease's live charges ([`Lease::hold`], [`Lease::take`]).
    out: Cell<u64>,
    /// Shard credit slot when created on a `hyper-rt` shard (`None` off-shard).
    shard: Cell<Option<usize>>,
    /// Shared with its budget's registry when `shard` is `None`.
    spare: Option<Arc<Spare>>,
}

impl Lease {
    /// Returns this lease's active shard slot if shard-backed, migrating its live balance if the
    /// owning session moved to a different shard.
    fn active_shard(&self) -> Option<usize> {
        let current = self.shard.get()?;
        if let Some(now) = self.budget.current_shard_slot()
            && now != current
        {
            let out = self.out.get();
            if out > 0 {
                self.budget.move_shard_live(current, now, self.used, out);
            }
            self.shard.set(Some(now));
            return Some(now);
        }
        Some(current)
    }

    /// `bytes` more charged to the lease's use, for a holder that counts its own and gives them
    /// back with [`Lease::give`] ([`Lease`]).
    pub fn hold(&self, bytes: u64) -> Result<(), Refusal> {
        let out = self.out.get();
        if let Some(shard) = self.active_shard() {
            self.budget.shard_take(shard, self.used, bytes)?;
            self.out.set(out.saturating_add(bytes));
            return Ok(());
        }
        let Some(spare_slot) = self.spare.as_ref() else {
            self.budget.take_direct_between(self.used, bytes, bytes)?;
            self.out.set(out.saturating_add(bytes));
            return Ok(());
        };
        let from_spare = spare_slot
            .bytes
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |spare| {
                spare.checked_sub(bytes).filter(|_| spare > 0 || out > 0)
            });
        if from_spare.is_err() {
            let spare = self.give_spare();
            let most = if self.budget.waited_on() {
                bytes
            } else {
                let held = out.saturating_add(spare);
                bytes.max(held.saturating_mul(2).saturating_sub(out))
            };
            let granted = self.budget.take_direct_between(self.used, bytes, most)?;
            self.keep(granted.saturating_sub(bytes));
        }
        self.out.set(out.saturating_add(bytes));
        Ok(())
    }

    /// `bytes` of the lease's live charges ([`Lease::hold`]) given back to the lease for its next
    /// charges; at most what they hold.
    pub fn give(&self, bytes: u64) {
        // Moves the whole balance first: lowered before it moved, `bytes` of it would stay behind.
        let shard = self.active_shard();
        let out = self.out.get();
        let given = bytes.min(out);
        self.out.set(out.saturating_sub(given));
        if let Some(shard) = shard {
            self.budget.shard_give(shard, self.used, given);
            return;
        }
        self.keep(given);
    }

    /// `bytes` more charged to the lease's use, given back to the lease when the charge drops.
    pub fn take(&self, bytes: u64) -> Result<LeaseCharge<'_>, Refusal> {
        self.hold(bytes)?;
        Ok(LeaseCharge { lease: self, bytes })
    }

    /// What the lease holds past its live charges given back to the budget, and the holders
    /// waiting for room woken to look again ([`Budget::give`]).
    pub fn release(&self) {
        if self.shard.get().is_some() {
            return;
        }
        self.give_spare();
    }

    /// [`Lease::release`], answering the bytes given back ([`Budget::take_back`]), the waiters
    /// woken past the spare's lock.
    fn give_spare(&self) -> u64 {
        let Some(spare_slot) = self.spare.as_ref() else {
            return 0;
        };
        let spare = self.budget.take_back(self.used, spare_slot);
        if spare > 0 {
            self.budget.waiters.given();
        }
        spare
    }

    /// The bytes held against the budget for this lease: its live charges' and its spare.
    #[must_use]
    pub fn held(&self) -> u64 {
        let spare = self
            .spare
            .as_ref()
            .map_or(0, |s| s.bytes.load(Ordering::SeqCst));
        self.out.get().saturating_add(spare)
    }

    /// The bytes of the lease's live charges.
    #[must_use]
    pub fn out(&self) -> u64 {
        self.out.get()
    }

    /// `bytes` added to the lease's spare, all given back at once while a holder waits for room.
    /// The add comes before the look at the waiters, and [`Budget::take_until`] counts its waiter
    /// before it reclaims (both sequentially consistent): either the look sees the waiter or the
    /// reclaim takes these bytes.
    fn keep(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let Some(spare_slot) = self.spare.as_ref() else {
            self.budget.give(self.used, bytes);
            return;
        };
        let _ = spare_slot
            .bytes
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |spare| {
                Some(spare.saturating_add(bytes))
            });
        if self.budget.waited_on() {
            self.release();
        }
    }
}

impl Drop for Lease {
    /// No charge outlives its lease, and what a holder counts itself ([`Lease::hold`]) goes back
    /// with the rest: all the lease holds goes back, and its spare leaves the budget's registry.
    fn drop(&mut self) {
        if let Some(shard) = self.shard.get() {
            let out = self.out.replace(0);
            if out > 0 {
                self.budget.shard_give(shard, self.used, out);
            }
            return;
        }
        let Some(spare_slot) = self.spare.as_ref() else {
            let out = self.out.replace(0);
            if out > 0 {
                self.budget.give(self.used, out);
            }
            return;
        };
        let mut leases = self
            .budget
            .leases
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(at) = leases
            .iter()
            .position(|(_, spare)| Arc::ptr_eq(spare, spare_slot))
        {
            leases.swap_remove(at);
        }
        let held = self
            .out
            .replace(0)
            .saturating_add(spare_slot.bytes.swap(0, Ordering::SeqCst));
        if held > 0 {
            self.budget.sub_direct(self.used, held);
        }
        drop(leases);
        if held > 0 {
            self.budget.waiters.given();
        }
    }
}

/// Bytes charged from a [`Lease`], given back to the lease when this drops: the lease keeps them
/// for its next charges until it releases them or drops.
pub struct LeaseCharge<'l> {
    lease: &'l Lease,
    bytes: u64,
}

impl LeaseCharge<'_> {
    /// The bytes this charge holds.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for LeaseCharge<'_> {
    fn drop(&mut self) {
        self.lease.give(self.bytes);
    }
}

/// The engine's versioned storage takes its memory from the process's budget as caches
/// ([`Use::Caches`]: its page frames and row versions), what the rest of the process leaves it by
/// measured use (G7 step 2, `AC-NS.2.1`; MB.1). Every database the process opens shares the one
/// budget.
pub struct StorageMemory(pub Arc<Budget>);

impl amphora_engine::storage::versioned::memory::Source for StorageMemory {
    fn take(&self, what: &'static str, bytes: u64) -> amphora_engine::Result<()> {
        let held = self.0.storage_take(bytes);
        held.map_err(|refusal| match refusal {
            Refusal::TooLarge { limit, .. } => {
                amphora_engine::LimboError::MemoryBudget(Box::new(amphora_engine::BudgetFull {
                    what,
                    asked: bytes,
                    held: self.0.held(Use::Caches),
                    limit: u64::try_from(limit).unwrap_or(u64::MAX),
                }))
            }
            other => amphora_engine::LimboError::InternalError(format!(
                "versioned storage: {what}: {other}"
            )),
        })
    }

    fn give(&self, bytes: u64) {
        self.0.storage_give(bytes);
    }

    fn room(&self) -> amphora_engine::Result<u64> {
        self.0.room(Use::Caches).map_err(|refusal| {
            amphora_engine::LimboError::InternalError(format!(
                "versioned storage: the memory budget's room: {refusal}"
            ))
        })
    }

    fn reclaims_on_refusal(&self) -> bool {
        true
    }
}

impl Budget {
    /// A budget over `readings`.
    #[must_use]
    pub fn new(readings: Box<dyn Readings>) -> Arc<Self> {
        let shards = (0..shard_slot_count())
            .map(|_| ShardSlot::default())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Arc::new(Self {
            readings,
            reserved: Default::default(),
            direct_held: Default::default(),
            shards,
            shard_reclaim: Mutex::new(()),
            streams: Default::default(),
            waiters: Waiters::new(),
            pressure_waiters: AtomicU64::new(0),
            queue_hooks: Mutex::default(),
            leases: Mutex::default(),
        })
    }

    /// Maps the current `hyper-rt` shard thread to its cache-line-aligned credit slot (`None`
    /// off-shard).
    fn current_shard_slot(&self) -> Option<usize> {
        let shard = hyper_rt::registry::current_shard()?;
        usize::from(shard).checked_rem(self.shards.len())
    }

    /// The slot the calling thread charges the versioned storage through: its shard's, or off a shard
    /// the one its place among the process's threads gives it, so threads share one only past the
    /// slots there are.
    fn storage_slot(&self) -> usize {
        static THREADS: AtomicUsize = AtomicUsize::new(0);
        thread_local! {
            static PLACE: usize = THREADS.fetch_add(1, Ordering::Relaxed);
        }
        self.current_shard_slot().unwrap_or_else(|| {
            PLACE
                .with(|place| *place)
                .checked_rem(self.shards.len())
                .unwrap_or(0)
        })
    }

    /// `bytes` more held by the versioned storage ([`StorageMemory`]), from its thread's slot of
    /// [`Use::Caches`] credit, with no reading of the system while the credit lasts. Once it runs
    /// out one reading grants them, and up to twice the slot's last grant while the storage's idle
    /// credit stays within the bytes it holds: a [`Lease`]'s rule (docs/design/memory.md, decision
    /// 2), so `n` equal takes read the system `O(log n)` times. The credit is any holder's who is
    /// short of room ([`Budget::reclaim`]).
    fn storage_take(&self, bytes: u64) -> Result<(), Refusal> {
        let at = self.storage_slot();
        let Some(slot) = self.shards.get(at) else {
            return self
                .take_direct_between(Use::Caches, bytes, bytes)
                .map(|_| ());
        };
        let credit = &slot.of(Use::Caches).credit;
        let spent = credit.try_update(Ordering::SeqCst, Ordering::SeqCst, |credit| {
            credit.checked_sub(bytes).filter(|_| credit > 0)
        });
        if spent.is_err() {
            let twice = slot.storage.grant.load(Ordering::SeqCst).saturating_mul(2);
            let ahead = if self.waited_on() {
                0
            } else {
                let held = self.held(Use::Caches);
                twice
                    .saturating_sub(bytes)
                    .min(held.saturating_sub(self.idle_credit(Use::Caches)))
            };
            let granted = self.storage_reserve(bytes, bytes.saturating_add(ahead))?;
            slot.storage.grant.store(granted, Ordering::SeqCst);
            let excess = granted.saturating_sub(bytes);
            if excess > 0 {
                credit.fetch_add(excess, Ordering::SeqCst);
                if self.waited_on() {
                    self.reclaim_one_shard_and_wake(at, Use::Caches);
                }
            }
        }
        slot.storage.taken.fetch_add(bytes, Ordering::SeqCst);
        Ok(())
    }

    /// Between `least` and `most` more of [`Use::Caches`] reserved for the versioned storage, from
    /// one reading of the system. Refused for room the limit could hold, every holder's idle credit
    /// is taken back and `least` asked again.
    fn storage_reserve(&self, least: u64, most: u64) -> Result<u64, Refusal> {
        match self.hold_between(Use::Caches, least, most) {
            (Err(Refusal::TooLarge { .. }), Some(limit)) if least <= limit => {}
            (held, _) => return held,
        }
        self.reclaim();
        match self.hold_between(Use::Caches, least, least) {
            (Err(Refusal::TooLarge { .. }), _) if self.try_reclaim_all_shards() => {
                self.hold_between(Use::Caches, least, least).0
            }
            (held, _) => held,
        }
    }

    /// `bytes` the versioned storage held given back, whatever thread took them: its thread's slot's
    /// credit up to what the slot's last reading granted, the rest the budget's at once, and all of
    /// them while a holder waits for room. Reads no system limit.
    fn storage_give(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let at = self.storage_slot();
        let Some(slot) = self.shards.get(at) else {
            self.give(Use::Caches, bytes);
            return;
        };
        let credit = &slot.of(Use::Caches).credit;
        let kept = slot
            .storage
            .grant
            .load(Ordering::SeqCst)
            .saturating_sub(credit.load(Ordering::SeqCst))
            .min(bytes);
        // They leave what the storage holds first, so it never counts as holding bytes another
        // holder may already have.
        slot.storage.given.fetch_add(bytes, Ordering::SeqCst);
        if kept > 0 {
            credit.fetch_add(kept, Ordering::SeqCst);
        }
        let back = bytes.saturating_sub(kept);
        if back > 0 {
            self.sub_reserved(Use::Caches, back);
            self.waiters.given();
        }
        if self.waited_on() {
            self.reclaim_one_shard_and_wake(at, Use::Caches);
        }
    }

    /// The bytes the versioned storage holds: every slot's gives are read before any slot's takes,
    /// so a byte's give is never counted without its take.
    fn storage_held(&self) -> u64 {
        let given = self.shards.iter().fold(0u64, |sum, shard| {
            sum.wrapping_add(shard.storage.given.load(Ordering::SeqCst))
        });
        let taken = self.shards.iter().fold(0u64, |sum, shard| {
            sum.wrapping_add(shard.storage.taken.load(Ordering::SeqCst))
        });
        taken.wrapping_sub(given)
    }

    /// Transfers `bytes` of live balance between shard slots when a shard-backed `Lease`
    /// migrates across shards (`sum_s live` and `reserved` stay unchanged).
    fn move_shard_live(&self, from: usize, to: usize, used: Use, bytes: u64) {
        if from == to || bytes == 0 {
            return;
        }
        if let (Some(src), Some(dst)) = (self.shards.get(from), self.shards.get(to)) {
            dst.of(used).live.fetch_add(bytes, Ordering::SeqCst);
            let _ = src
                .of(used)
                .live
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |live| {
                    Some(live.saturating_sub(bytes))
                });
        }
    }

    /// Charges `bytes` from shard `shard_idx`'s lockless credit slot for `used`, refilling from
    /// the budget with the doubling rule only when the shard's spare credit runs out.
    fn shard_take(&self, shard_idx: usize, used: Use, bytes: u64) -> Result<(), Refusal> {
        let Some(slot) = self.shards.get(shard_idx).map(|shard| shard.of(used)) else {
            self.take_direct_between(used, bytes, bytes)?;
            return Ok(());
        };
        let from_credit = slot
            .credit
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |credit| {
                credit
                    .checked_sub(bytes)
                    .filter(|_| credit > 0 || slot.live.load(Ordering::Relaxed) > 0)
            });
        if from_credit.is_ok() {
            if bytes > 0 {
                slot.live.fetch_add(bytes, Ordering::SeqCst);
            }
            return Ok(());
        }
        let prior_credit = self.reclaim_one_shard(shard_idx, used);
        let live = slot.live.load(Ordering::Acquire);
        let most = if self.waited_on() {
            bytes
        } else {
            let held = live.saturating_add(prior_credit);
            bytes.max(held.saturating_mul(2).saturating_sub(live))
        };
        let granted = self.take_between(used, bytes, most)?;
        if bytes > 0 {
            slot.live.fetch_add(bytes, Ordering::SeqCst);
        }
        let excess = granted.saturating_sub(bytes);
        if excess > 0 {
            slot.credit.fetch_add(excess, Ordering::SeqCst);
            if self.waited_on() {
                self.reclaim_one_shard_and_wake(shard_idx, used);
            }
        }
        Ok(())
    }

    /// Returns `bytes` of live charge on shard `shard_idx` back to that shard's lockless credit
    /// slot (or straight to the budget while any holder waits for room).
    fn shard_give(&self, shard_idx: usize, used: Use, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let Some(slot) = self.shards.get(shard_idx).map(|shard| shard.of(used)) else {
            self.give(used, bytes);
            return;
        };
        slot.credit.fetch_add(bytes, Ordering::SeqCst);
        let _ = slot
            .live
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |live| {
                Some(live.saturating_sub(bytes))
            });
        if self.waited_on() {
            self.reclaim_one_shard_and_wake(shard_idx, used);
        }
    }

    /// Returns one shard slot's spare credit for `used` back to `reserved` under the cold-path
    /// `shard_reclaim` lock, returning the reclaimed bytes (waiters not woken).
    fn reclaim_one_shard(&self, shard_idx: usize, used: Use) -> u64 {
        let Some(slot) = self.shards.get(shard_idx).map(|shard| shard.of(used)) else {
            return 0;
        };
        let _guard = self
            .shard_reclaim
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let bytes = slot.credit.swap(0, Ordering::SeqCst);
        if bytes > 0 {
            self.sub_reserved(used, bytes);
        }
        bytes
    }

    fn reclaim_one_shard_and_wake(&self, shard_idx: usize, used: Use) {
        if self.reclaim_one_shard(shard_idx, used) > 0 {
            self.waiters.given();
        }
    }

    fn drain_all_shards_locked(&self) -> bool {
        let mut gave = false;
        for shard in &self.shards {
            for used in Use::ALL {
                let slot = shard.of(used);
                if slot.credit.load(Ordering::SeqCst) > 0 {
                    let bytes = slot.credit.swap(0, Ordering::SeqCst);
                    if bytes > 0 {
                        self.sub_reserved(used, bytes);
                        gave = true;
                    }
                }
            }
        }
        gave
    }

    fn reclaim_all_shards(&self) -> bool {
        let _guard = self
            .shard_reclaim
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.drain_all_shards_locked()
    }

    /// Non-blocking shard credit sweep for [`Budget::hold`] / [`Budget::try_take`] on tight room.
    fn try_reclaim_all_shards(&self) -> bool {
        let gave = match self.shard_reclaim.try_lock() {
            Ok(_guard) => self.drain_all_shards_locked(),
            Err(_) => false,
        };
        if gave {
            self.waiters.given();
        }
        gave
    }

    /// The idle credit of every holder given back: the engine's version budgets'
    /// (`reclaim_idle_credits`), every shard credit slot, and the spare bytes of off-shard
    /// leases ([`Lease`]).
    fn reclaim(&self) {
        amphora_engine::storage::versioned::memory::reclaim_idle_credits();
        let mut gave = self.reclaim_all_shards();
        let leases = self.leases.lock().unwrap_or_else(PoisonError::into_inner);
        for (used, spare) in leases.iter() {
            gave |= self.take_back(*used, spare) > 0;
        }
        drop(leases);
        if gave {
            self.waiters.given();
        }
    }

    /// The bytes of a lease's `spare` taken back, answered, the waiters not woken. They leave the
    /// lease and `used`'s count together under the spare's lock, which is taken even where the
    /// spare looks empty: one that another is taking back is empty before its bytes have left the
    /// count, and a release, a charge or a reclaim that went on would see room it hasn't got, or
    /// miss room it has.
    fn take_back(&self, used: Use, spare: &Spare) -> u64 {
        let _leaving = spare.leaving.lock().unwrap_or_else(PoisonError::into_inner);
        let bytes = spare.bytes.swap(0, Ordering::SeqCst);
        if bytes > 0 {
            self.sub_direct(used, bytes);
        }
        bytes
    }

    /// Whether a holder waits for room now: counted past tight room in [`Budget::take_until`]
    /// (before its reclaim) or waiting there.
    fn waited_on(&self) -> bool {
        self.pressure_waiters() > 0 || self.waiting() > 0
    }

    #[cfg(test)]
    fn leases_open(&self) -> usize {
        self.leases
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Registers `wake` to be invoked outside every budget lock whenever [`Budget::take_until`]
    /// encounters tight room so uncommitted [`Use::Queues`] charges commit and release promptly.
    pub(crate) fn on_queue_pressure(
        self: &Arc<Self>,
        wake: impl Fn() + Send + Sync + 'static,
    ) -> QueuePressureRegistration {
        let id = {
            let mut state = self
                .queue_hooks
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let id = state.next_id;
            state.next_id = state.next_id.wrapping_add(1);
            state.hooks.push((id, Arc::new(wake)));
            id
        };
        QueuePressureRegistration {
            budget: Arc::clone(self),
            id,
            active: AtomicBool::new(true),
        }
    }

    fn remove_queue_hook(&self, id: u64) {
        let mut state = self
            .queue_hooks
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(pos) = state.hooks.iter().position(|(each, _)| *each == id) {
            state.hooks.swap_remove(pos);
        }
    }

    /// Callers currently blocked or trying past tight room in [`Budget::take_until`], across any
    /// [`Use`].
    #[must_use]
    pub(crate) fn pressure_waiters(&self) -> u64 {
        self.pressure_waiters.load(Ordering::SeqCst)
    }

    /// Wakes every registered store outside all budget locks.
    fn notify_queue_pressure(&self) {
        let hooks: Vec<PressureHook> = {
            let state = self
                .queue_hooks
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state
                .hooks
                .iter()
                .map(|(_, hook)| Arc::clone(hook))
                .collect()
        };
        for hook in hooks {
            hook();
        }
    }

    #[cfg(test)]
    pub(crate) fn queue_hooks_len(&self) -> usize {
        self.queue_hooks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .hooks
            .len()
    }

    /// The counter of total bytes reserved against the OS limit for `used`.
    fn reserved_slot(&self, used: Use) -> &AtomicU64 {
        Self::of(&self.reserved, used)
    }

    /// The counter of direct (non-shard-slot) live bytes held by `used`.
    fn direct_slot(&self, used: Use) -> &AtomicU64 {
        Self::of(&self.direct_held, used)
    }

    /// The counter of `used`'s streams open now.
    fn streams_of(&self, used: Use) -> &AtomicU64 {
        Self::of(&self.streams, used)
    }

    fn of(counters: &[AtomicU64; 5], used: Use) -> &AtomicU64 {
        let [queues, images, caches, chunks, sessions] = counters;
        match used {
            Use::Queues => queues,
            Use::Images => images,
            Use::Caches => caches,
            Use::Chunks => chunks,
            Use::Sessions => sessions,
        }
    }

    /// A stream of `used`'s opened: counted until it drops.
    #[must_use]
    pub fn stream(self: &Arc<Self>, used: Use) -> Stream {
        self.streams_of(used).fetch_add(1, Ordering::AcqRel);
        Stream {
            budget: Arc::clone(self),
            used,
        }
    }

    /// The streams of `used` open now.
    #[must_use]
    pub fn streams(&self, used: Use) -> u64 {
        self.streams_of(used).load(Ordering::Acquire)
    }

    /// One stream's room ([`Stream`]): `used`'s room ([`Budget::room`]) shared by its streams
    /// open now (the asker's own among them; one at least), so each may hold a charge that size at
    /// once.
    pub fn stream_room(&self, used: Use) -> Result<u64, Refusal> {
        Ok(self
            .room(used)?
            .checked_div(self.streams(used).max(1))
            .unwrap_or(0))
    }

    /// The bytes `used` holds live now, as charged (excluding unallocated per-shard spare credit).
    #[must_use]
    pub fn held(&self, used: Use) -> u64 {
        let direct = self.direct_slot(used).load(Ordering::Acquire);
        let sharded = self.shards.iter().fold(0u64, |sum, shard| {
            sum.saturating_add(shard.of(used).live.load(Ordering::Acquire))
        });
        let storage = if used == Use::Caches {
            self.storage_held()
        } else {
            0
        };
        direct
            .saturating_add(sharded)
            .saturating_add(storage)
            .min(self.reserved_bytes(used))
    }

    /// Total bytes reserved against the OS limit for `used` (live bytes plus per-shard credit).
    fn reserved_bytes(&self, used: Use) -> u64 {
        self.reserved_slot(used).load(Ordering::Acquire)
    }

    /// The bytes of `used`'s shard credit that no charge holds now, counted in its reserved bytes.
    fn idle_credit(&self, used: Use) -> u64 {
        self.shards.iter().fold(0u64, |sum, shard| {
            sum.saturating_add(shard.of(used).credit.load(Ordering::Acquire))
        })
    }

    /// The bytes `used` may hold at most now: the limit less what the rest of the process holds
    /// (the larger of its resident bytes and every live charge counted, `used`'s own given back).
    /// Other uses' idle credit is room: a take short of it takes that credit back
    /// ([`Budget::reclaim`]). Refused, typed and naming the platform, when the limit can't be read.
    pub fn room(&self, used: Use) -> Result<u64, Refusal> {
        let reading = self.readings.read();
        let limit = reading.limit.ok_or_else(|| unread("memory limit"))?;
        Ok(limit.saturating_sub(self.others(reading.resident, used).held))
    }

    /// What the rest of the process holds beside `used`, where `resident` bytes were read.
    fn others(&self, resident: Option<u64>, used: Use) -> Others {
        let (charged, idle) = Use::ALL.iter().filter(|each| **each != used).fold(
            (0u64, 0u64),
            |(charged, idle), each| {
                let credit = self.idle_credit(*each);
                let live = self.reserved_bytes(*each).saturating_sub(credit);
                (charged.saturating_add(live), idle.saturating_add(credit))
            },
        );
        let held = resident.map_or(charged, |resident| {
            resident.saturating_sub(self.held(used)).max(charged)
        });
        Others { held, idle }
    }

    /// Between `least` and `most` more bytes reserved by `used`, as many as its room leaves, from
    /// one reading of the system: the bytes reserved, or the refusal [`Budget::hold`] gives
    /// `least`; and the limit that reading gave, where it gave one. Updates `reserved` only.
    fn hold_between(
        &self,
        used: Use,
        least: u64,
        most: u64,
    ) -> (Result<u64, Refusal>, Option<u64>) {
        let reading = self.readings.read();
        let Some(limit) = reading.limit else {
            return (Err(unread("memory limit")), None);
        };
        // Idle credit is spent with no reading, so it counts beside the resident bytes, which do not
        // hold it yet, in every grant made while it lasts.
        let others = self.others(reading.resident, used);
        let room = limit.saturating_sub(others.held.saturating_add(others.idle));
        let mut granted = 0;
        let held = self
            .reserved_slot(used)
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                granted = room.checked_sub(held)?.min(most);
                (granted >= least).then(|| held.saturating_add(granted))
            })
            .map(|_| granted)
            .map_err(|held| Refusal::TooLarge {
                what: format!("memory for {}", used.name()),
                size: usize::try_from(held.saturating_add(least)).unwrap_or(usize::MAX),
                limit: usize::try_from(room).unwrap_or(usize::MAX),
            });
        (held, Some(limit))
    }

    /// As [`Budget::hold_between`], also recording granted bytes in `direct_held`.
    fn hold_direct_between(
        &self,
        used: Use,
        least: u64,
        most: u64,
    ) -> (Result<u64, Refusal>, Option<u64>) {
        let (held, limit) = self.hold_between(used, least, most);
        if let Ok(granted) = held
            && granted > 0
        {
            self.direct_slot(used).fetch_add(granted, Ordering::SeqCst);
        }
        (held, limit)
    }

    /// As [`Budget::hold_between`]; refused for room the limit could hold, the shards' idle credit
    /// then every other holder's reclaimed and the bytes asked again after each, and the queues told
    /// of the pressure if they are refused still. Updates `reserved` only.
    fn take_between(&self, used: Use, least: u64, most: u64) -> Result<u64, Refusal> {
        let could_fit = |refusal: &Refusal, limit: Option<u64>| {
            matches!(refusal, Refusal::TooLarge { .. }) && limit.is_some_and(|limit| least <= limit)
        };
        match self.hold_between(used, least, most) {
            (Err(refusal), limit) if could_fit(&refusal, limit) => {}
            (held, _) => return held,
        }
        // The shards' idle credit is no holder's own, so it goes before any lease's spare does.
        if self.reclaim_all_shards() {
            self.waiters.given();
            if let (Ok(granted), _) = self.hold_between(used, least, most) {
                return Ok(granted);
            }
        }
        self.reclaim();
        let (held, limit) = self.hold_between(used, least, most);
        if let Err(refusal) = &held
            && could_fit(refusal, limit)
        {
            self.notify_queue_pressure();
        }
        held
    }

    /// As [`Budget::take_between`], also recording granted bytes in `direct_held`.
    fn take_direct_between(&self, used: Use, least: u64, most: u64) -> Result<u64, Refusal> {
        let granted = self.take_between(used, least, most)?;
        if granted > 0 {
            self.direct_slot(used).fetch_add(granted, Ordering::SeqCst);
        }
        Ok(granted)
    }

    /// `bytes` more held by `used`, refused typed (past its room, [`Refusal::TooLarge`] naming the
    /// use and the room) when they would pass it.
    pub fn take(self: &Arc<Self>, used: Use, bytes: u64) -> Result<Charge, Refusal> {
        self.take_direct_between(used, bytes, bytes)?;
        Ok(Charge {
            budget: Arc::clone(self),
            used,
            bytes,
            shard: None,
        })
    }

    /// `bytes` more held by `used`, served from the current `hyper-rt` shard's lockless credit
    /// slot with zero `Arc` refcount traffic and zero OS calls in steady state; falls back to
    /// [`Budget::take`]'s direct path off-shard.
    pub fn take_sharded_borrowed(&self, used: Use, bytes: u64) -> Result<ShardCharge<'_>, Refusal> {
        if let Some(shard) = self.current_shard_slot() {
            self.shard_take(shard, used, bytes)?;
            return Ok(ShardCharge {
                budget: self,
                used,
                bytes,
                shard: Some(shard),
            });
        }
        self.take_direct_between(used, bytes, bytes)?;
        Ok(ShardCharge {
            budget: self,
            used,
            bytes,
            shard: None,
        })
    }

    /// A lease of `used`'s room for a run of charges ([`Lease`]): on a `hyper-rt` shard, backed
    /// directly by that shard's lockless credit slot without registering in `leases`; off-shard,
    /// holds nothing until its first charge and its spare is open to reclaim until it drops.
    #[must_use]
    pub fn lease(self: &Arc<Self>, used: Use) -> Lease {
        if let Some(shard) = self.current_shard_slot() {
            return Lease {
                budget: Arc::clone(self),
                used,
                out: Cell::new(0),
                shard: Cell::new(Some(shard)),
                spare: None,
            };
        }
        let spare = Arc::new(Spare::default());
        self.leases
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((used, Arc::clone(&spare)));
        Lease {
            budget: Arc::clone(self),
            used,
            out: Cell::new(0),
            shard: Cell::new(None),
            spare: Some(spare),
        }
    }

    /// `bytes` more held by `used`, as [`Budget::take`], never waiting and never blocking on
    /// `leases` locks (sweeps per-shard credit non-blockingly if tight): for an async task's
    /// thread, which must not block. Past the room, its refusal.
    pub fn try_take(self: &Arc<Self>, used: Use, bytes: u64) -> Result<Charge, Refusal> {
        self.hold(used, bytes)?;
        Ok(Charge {
            budget: Arc::clone(self),
            used,
            bytes,
            shard: None,
        })
    }

    /// `bytes` more held by `used`, as [`Budget::take`], for a holder that counts its own and
    /// gives them back with [`Budget::give`] (the engine's versioned storage, which takes a run of
    /// frames or a step of its versions' reservation at a time). Never blocks on `leases` locks so
    /// an async task's thread may call it, while reclaiming idle per-shard credit non-blockingly
    /// on tight room.
    pub fn hold(&self, used: Use, bytes: u64) -> Result<(), Refusal> {
        match self.hold_direct_between(used, bytes, bytes) {
            (Ok(_), _) => Ok(()),
            (Err(refusal @ Refusal::TooLarge { .. }), Some(limit)) if bytes <= limit => {
                if self.try_reclaim_all_shards() {
                    self.hold_direct_between(used, bytes, bytes).0.map(|_| ())
                } else {
                    Err(refusal)
                }
            }
            (Err(other), _) => Err(other),
        }
    }

    /// `bytes` more held by `used`, as [`Budget::take`], waiting for room until `until`: woken by
    /// each charge given back anywhere in the budget ([`Budget::give`]), never by a timer, and
    /// `waits` told (under the budget's lock) each time it waits. Refused [`Refusal::Full`], with
    /// the room it last saw, once `until` has passed; with `owner`'s reason, at once, when the owner
    /// the room is for ends, nothing charged (lane perf-A28). Refused at once, never waited on: bytes
    /// past the whole limit, [`Refusal::TooLarge`] naming it (no charge given back makes room for
    /// them; lane perf-A19), and a refusal other than no room.
    pub fn take_until(
        self: &Arc<Self>,
        used: Use,
        bytes: u64,
        until: Instant,
        owner: &Ending,
        waits: impl FnMut(),
    ) -> Result<Charge, Refusal> {
        // Room found takes no lock, as Linux's `wait_event` looks before it joins the queue
        // (include/linux/wait.h); the look under the lock below is the one a give can't slip past.
        match self.hold_direct_between(used, bytes, bytes) {
            (Ok(_), _) => {
                return Ok(Charge {
                    budget: Arc::clone(self),
                    used,
                    bytes,
                    shard: None,
                });
            }
            (Err(refusal), None) => return Err(refusal),
            (Err(_), Some(limit)) if bytes > limit => return Err(past_limit(used, bytes, limit)),
            (Err(_), Some(_)) => {}
        }
        // Enter the process-wide waiter guard and this budget's pressure count BEFORE running one
        // off-lock idle-credit reclaim so concurrent version-budget releases, shard credit gives,
        // and leases' gives ([`Lease::give`]) either finish before the reclaim sweep or observe
        // the waiter and return freed bytes directly to `Source::give` / [`Budget::give`], waking
        // `Waiters` immediately with zero locks held during reclaim.
        let _pressure = PressureWaitGuard::enter(self);
        let _waiter = owner.reason().is_none().then(|| {
            let guard = amphora_engine::storage::versioned::memory::enter_waiter();
            self.reclaim();
            guard
        });
        if _waiter.is_some() && self.hold(used, bytes).is_ok() {
            return Ok(Charge {
                budget: Arc::clone(self),
                used,
                bytes,
                shard: None,
            });
        }
        self.notify_queue_pressure();
        Waiters::until(
            &self.waiters,
            until,
            owner,
            || {
                let (held, limit) = self.hold_direct_between(used, bytes, bytes);
                let room = match held {
                    Ok(_) => return Ok(()),
                    Err(Refusal::TooLarge { limit, .. }) => limit,
                    Err(refusal) => return Err(NoRoom::Refused(refusal)),
                };
                Err(match limit {
                    Some(limit) if bytes > limit => NoRoom::Refused(past_limit(used, bytes, limit)),
                    _ => NoRoom::Now(room),
                })
            },
            waits,
        )?;
        Ok(Charge {
            budget: Arc::clone(self),
            used,
            bytes,
            shard: None,
        })
    }

    /// The holders waiting for room now ([`Budget::take_until`]).
    #[must_use]
    pub fn waiting(&self) -> u64 {
        self.waiters.holders()
    }

    /// `bytes` held by `used` ([`Budget::hold`]) given back, and the holders waiting for room
    /// ([`Budget::take_until`]) woken to look again.
    pub fn give(&self, used: Use, bytes: u64) {
        self.sub_direct(used, bytes);
        self.waiters.given();
    }

    /// `bytes` held directly by `used` given back (updating `direct_held` then `reserved`), the
    /// waiters not woken.
    fn sub_direct(&self, used: Use, bytes: u64) {
        let _ = self
            .direct_slot(used)
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |held| {
                Some(held.saturating_sub(bytes))
            });
        self.sub_reserved(used, bytes);
    }

    /// Subtracts `bytes` from `reserved[used]`, the waiters not woken.
    fn sub_reserved(&self, used: Use, bytes: u64) {
        let _ = self
            .reserved_slot(used)
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |held| {
                Some(held.saturating_sub(bytes))
            });
    }

    /// The room for one image: [`Use::Images`]' room, in the `usize` an image's bytes are
    /// counted in (the seam owner's ruling (c): an image is bounded by the memory budget's room
    /// for one; SB.1). The credit idle shards keep is part of it, as of every room ([`Budget::room`]).
    pub fn image_room(&self) -> Result<usize, Refusal> {
        self.room(Use::Images)
            .map(|room| usize::try_from(room).unwrap_or(usize::MAX))
    }
}

/// The refusal of `bytes` for `used` past the whole `limit`: no charge given back makes room for
/// them.
fn past_limit(used: Use, bytes: u64, limit: u64) -> Refusal {
    Refusal::TooLarge {
        what: format!("memory for {}", used.name()),
        size: usize::try_from(bytes).unwrap_or(usize::MAX),
        limit: usize::try_from(limit).unwrap_or(usize::MAX),
    }
}

/// The refusal where `what` can't be read on this platform.
fn unread(what: &str) -> Refusal {
    Refusal::Unavailable(format!(
        "this process's {what} can't be read on {} ({}): no memory budget",
        std::env::consts::OS,
        std::env::consts::ARCH
    ))
}

/// The process's budget, over the system's readings; a test's own, where it set one on its thread.
#[must_use]
pub fn process() -> Arc<Budget> {
    #[cfg(test)]
    if let Some(budget) = tests::BUDGET.with(|budget| budget.borrow().clone()) {
        return budget;
    }
    static PROCESS: OnceLock<Arc<Budget>> = OnceLock::new();
    PROCESS
        .get_or_init(|| Budget::new(Box::new(System::new())))
        .clone()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::sync::Mutex;

    thread_local! {
        /// A test's budget for what it opens on its thread, in place of the process's.
        pub(crate) static BUDGET: RefCell<Option<Arc<Budget>>> = const { RefCell::new(None) };
    }

    /// Readings a test feeds and changes as it goes.
    #[derive(Clone, Default)]
    pub(crate) struct Fed(pub(crate) Arc<Mutex<Option<Reading>>>);

    impl Fed {
        pub(crate) fn new(limit: Option<u64>, resident: Option<u64>) -> Self {
            Self(Arc::new(Mutex::new(Some(Reading { limit, resident }))))
        }

        pub(crate) fn set(&self, limit: Option<u64>, resident: Option<u64>) {
            if let Ok(mut reading) = self.0.lock() {
                *reading = Some(Reading { limit, resident });
            }
        }
    }

    impl Readings for Fed {
        fn read(&self) -> Reading {
            self.0.lock().ok().and_then(|r| *r).unwrap_or(Reading {
                limit: None,
                resident: None,
            })
        }
    }

    /// A budget over `fed`, set as this thread's process budget until the guard drops.
    pub(crate) fn budget(fed: &Fed) -> (Arc<Budget>, impl Drop) {
        struct Unset;
        impl Drop for Unset {
            fn drop(&mut self) {
                BUDGET.with(|budget| budget.borrow_mut().take());
            }
        }
        let budget = Budget::new(Box::new(fed.clone()));
        BUDGET.with(|slot| *slot.borrow_mut() = Some(Arc::clone(&budget)));
        (budget, Unset)
    }

    /// T-T1.12.M1: a use's streams share its room. Do: open one stream of chunks, then a second,
    /// then close the first. Expect: one stream has the whole room, two half each, and a closed
    /// stream gives its share back.
    #[test]
    fn t_t1_12_m1_streams_share_a_uses_room() {
        let fed = Fed::new(Some(1 << 20), Some(0));
        let budget = Budget::new(Box::new(fed));
        assert_eq!(budget.stream_room(Use::Chunks).unwrap(), 1 << 20);
        let first = budget.stream(Use::Chunks);
        assert_eq!(budget.stream_room(Use::Chunks).unwrap(), 1 << 20);
        let second = budget.stream(Use::Chunks);
        assert_eq!(budget.streams(Use::Chunks), 2);
        assert_eq!(budget.stream_room(Use::Chunks).unwrap(), 1 << 19);
        assert_eq!(budget.stream_room(Use::Images).unwrap(), 1 << 20);
        drop(first);
        assert_eq!(budget.stream_room(Use::Chunks).unwrap(), 1 << 20);
        drop(second);
        assert_eq!(budget.streams(Use::Chunks), 0);
    }

    /// Do: a budget fed a 1 GiB limit and 100 MiB resident; take queue bytes, then image bytes;
    /// drop the queue's charge. Expect: each use's room is the limit less what the rest holds (the
    /// resident bytes until the charges pass them), a take past its room refused typed, and a
    /// charge given back on drop (MB.1, AC-MB.1.2).
    #[test]
    fn mb1_a_uses_room_is_what_the_rest_of_the_process_leaves() {
        let fed = Fed::new(Some(1 << 30), Some(100 << 20));
        let budget = Budget::new(Box::new(fed.clone()));
        assert_eq!(budget.room(Use::Images).unwrap(), (1 << 30) - (100 << 20));
        let queued = budget.take(Use::Queues, 600 << 20).unwrap();
        // The charges (600 MiB) now pass the resident bytes: the image has what they leave.
        assert_eq!(budget.room(Use::Images).unwrap(), (1 << 30) - (600 << 20));
        // The queue's own room gives its charge back.
        assert_eq!(budget.room(Use::Queues).unwrap(), 1 << 30);
        let refused = budget.take(Use::Images, 500 << 20);
        assert!(matches!(refused, Err(Refusal::TooLarge { what, limit, .. })
            if what.contains("image") && limit == (1 << 30) - (600 << 20)));
        let image = budget.take(Use::Images, 400 << 20).unwrap();
        assert_eq!(image.bytes(), 400 << 20);
        assert_eq!(budget.held(Use::Images), 400 << 20);
        drop(queued);
        assert_eq!(budget.held(Use::Queues), 0);
        // Resident bytes measured past the charges count as the rest's use.
        fed.set(Some(1 << 30), Some(900 << 20));
        assert_eq!(budget.room(Use::Images).unwrap(), (1 << 30) - (500 << 20));
        assert_eq!(budget.room(Use::Caches).unwrap(), (1 << 30) - (900 << 20));
        drop(image);
        assert_eq!(budget.held(Use::Images), 0);
    }

    /// Do: a budget whose limit can't be read, then is read, then is lowered as the process runs.
    /// Expect: a typed refusal naming the platform while unread, no fallback; then the room
    /// follows the limit as it moves (MB.1, AC-MB.1.1).
    #[test]
    fn mb1_no_limit_read_is_a_typed_refusal_and_the_limit_is_read_again() {
        let fed = Fed::new(None, Some(10 << 20));
        let budget = Budget::new(Box::new(fed.clone()));
        let refused = budget.room(Use::Queues);
        assert!(matches!(&refused, Err(Refusal::Unavailable(why))
            if why.contains(std::env::consts::OS) && why.contains("memory limit")));
        assert!(budget.take(Use::Queues, 1).is_err());
        fed.set(Some(64 << 20), Some(10 << 20));
        assert_eq!(budget.room(Use::Queues).unwrap(), 54 << 20);
        fed.set(Some(32 << 20), Some(10 << 20));
        assert_eq!(budget.room(Use::Queues).unwrap(), 22 << 20);
        // A limit below what is resident leaves no room, never a negative one.
        fed.set(Some(8 << 20), Some(10 << 20));
        assert_eq!(budget.room(Use::Images).unwrap(), 0);
        assert!(budget.take(Use::Images, 1).is_err());
        assert!(budget.take(Use::Images, 0).is_ok());
    }

    /// Do: a budget whose resident bytes can't be read. Expect: the charges counted stand for the
    /// rest's use (MB.1).
    #[test]
    fn mb1_unread_resident_bytes_fall_to_the_charges_counted() {
        let fed = Fed::new(Some(100), None);
        let budget = Budget::new(Box::new(fed));
        let held = budget.take(Use::Caches, 30).unwrap();
        assert_eq!(budget.room(Use::Images).unwrap(), 70);
        assert_eq!(budget.room(Use::Caches).unwrap(), 100);
        drop(held);
        assert_eq!(budget.room(Use::Images).unwrap(), 100);
    }

    /// Lane perf-A19 (AUDIT 2026-11-23 §1, MB.1): a charge past the whole limit is refused at once,
    /// never waited on. Do: on a budget with a 1 MiB limit and nothing held, take a byte past the
    /// limit with a deadline an hour off; then, with the whole limit held, take a byte with a
    /// deadline already passed; then, the limit given back, take the whole limit. Expect: the first
    /// refused `TooLarge` naming its size and the limit, no wait told; the second refused `Full`
    /// with no room, no wait told; the third taken; nothing held once it drops.
    #[test]
    fn a19_a_charge_past_the_whole_limit_is_refused_at_once_never_waited_on() {
        let fed = Fed::new(Some(1 << 20), Some(0));
        let budget = Budget::new(Box::new(fed));
        let far = Instant::now() + std::time::Duration::from_secs(3600);
        let mut waits = 0u32;
        let refused = budget.take_until(Use::Queues, (1 << 20) + 1, far, &Ending::new(), || {
            waits += 1
        });
        assert!(
            matches!(&refused, Err(Refusal::TooLarge { what, size, limit })
                if what.contains("queues") && *size == (1 << 20) + 1 && *limit == 1 << 20),
            "{:?}",
            refused.err()
        );
        assert_eq!(waits, 0);
        let image = budget.take(Use::Images, 1 << 20).unwrap();
        let refused = budget.take_until(Use::Queues, 1, Instant::now(), &Ending::new(), || {
            waits += 1
        });
        assert_eq!(refused.err(), Some(Refusal::Full { limit: 0 }));
        assert_eq!(waits, 0);
        drop(image);
        let whole = budget
            .take_until(Use::Queues, 1 << 20, far, &Ending::new(), || waits += 1)
            .unwrap();
        assert_eq!((whole.bytes(), waits), (1 << 20, 0));
        drop(whole);
        assert_eq!(budget.held(Use::Queues), 0);
    }

    /// Do: read this process's limit and resident bytes where it runs (Linux, macOS, Windows).
    /// Expect: both are read, the resident bytes within the limit (MB.1, AC-MB.1.1: learned where
    /// it runs, on all three).
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    #[test]
    fn mb1_this_process_reads_its_limit_and_resident_bytes() {
        let limit = limit();
        let resident = resident();
        assert!(limit.is_some_and(|l| l > 0));
        assert!(resident.is_some_and(|r| r > 0));
        assert!(resident <= limit);
        assert!(process().room(Use::Images).is_ok());
    }

    /// AUDIT 2026-11-23 §1: the system's readings from files opened once are the readings taken
    /// afresh. Do: read the limit both ways, and the resident bytes from the open statm. Expect:
    /// the same limit (MemTotal through `sysinfo`), resident bytes read and within it, and the
    /// files still this process's (MB.1, AC-MB.1.1).
    #[cfg(target_os = "linux")]
    #[test]
    fn mb1_opened_files_read_what_a_fresh_read_does() {
        let opened = Opened::open().unwrap();
        assert!(opened.current());
        assert_eq!(opened.limit(), limit());
        let resident = opened.resident();
        assert!(resident.is_some_and(|r| r > 0));
        assert!(resident <= opened.limit());
        let system = System::new();
        let first = system.read();
        let again = system.read();
        assert_eq!(first.limit, limit());
        assert_eq!(again.limit, first.limit);
        assert!(again.resident.is_some());
    }

    /// AC-MB.1.1. A group whose files could not be opened must be retried even if membership
    /// stays the same. After the files become available its limit bounds admission again.
    #[cfg(target_os = "linux")]
    #[test]
    fn review_retry_incomplete_cgroup_files() {
        let dir = tempfile::tempdir().unwrap();
        let membership = dir.path().join("membership");
        std::fs::write(&membership, "0::/child\n").unwrap();
        let child = dir.path().join("child");
        std::fs::create_dir(&child).unwrap();
        let open = || Opened::open_groups(std::fs::File::open(&membership).unwrap(), dir.path());
        assert!(
            open().is_none(),
            "cached a group with neither limit nor watcher"
        );
        std::fs::write(child.join("memory.max"), "1024\n").unwrap();
        assert_eq!(open().unwrap().limit(), Some(1024));
    }

    /// AC-MB.1.1. A previously opened limit which can no longer be read invalidates the cached
    /// set, so discovery will retry the same group's current files.
    #[cfg(target_os = "linux")]
    #[test]
    fn review_unreadable_cgroup_limit_requires_rediscovery() {
        let dir = tempfile::tempdir().unwrap();
        let membership = dir.path().join("membership");
        std::fs::write(&membership, "0::/child\n").unwrap();
        let child = dir.path().join("child");
        std::fs::create_dir(&child).unwrap();
        // A file descriptor whose positional read returns an error.
        std::fs::create_dir(child.join("memory.max")).unwrap();
        let opened =
            Opened::open_groups(std::fs::File::open(membership).unwrap(), dir.path()).unwrap();
        assert_eq!(opened.limit(), None);
    }

    /// AC-MB.1.1. Do: cache this process's opened files with a limit file that then fails every
    /// read, and take the system's reading. Expect: the limit a fresh read gives, from a newly
    /// opened set that replaces the failing one, not the machine's limit from the rest.
    #[cfg(target_os = "linux")]
    #[test]
    fn review_a_cached_limit_that_stops_reading_is_rediscovered() {
        let mut cached = Opened::open().unwrap();
        let dir = tempfile::tempdir().unwrap();
        cached.limits = vec![std::fs::File::open(dir.path()).unwrap()];
        let cached = Arc::new(cached);
        let system = System::new();
        *system.opened.write().unwrap() = Some(cached.clone());
        assert_eq!(system.read().limit, limit());
        assert!(!Arc::ptr_eq(
            system.opened.read().unwrap().as_ref().unwrap(),
            &cached
        ));
    }

    /// Do: parse a cgroup v2 process's `/proc/self/cgroup`, a v1 process's, and a hybrid's. Expect:
    /// each memory group's path, none where there is none (AC-T1.13.4: reads at their latency).
    #[test]
    fn a_process_finds_its_memory_group_in_either_hierarchy() {
        let v2 = "0::/user.slice/user-1000.slice/app.slice/amphora.service\n";
        assert_eq!(
            v2_group(v2),
            Some("/user.slice/user-1000.slice/app.slice/amphora.service")
        );
        assert_eq!(v1_group(v2), None);
        let v1 = "12:pids:/a\n11:memory:/docker/abc\n10:cpu,cpuacct:/docker/abc\n";
        assert_eq!(v1_group(v1), Some("/docker/abc"));
        assert_eq!(v2_group(v1), None);
        let hybrid = "11:memory:/k8s/pod1\n0::/k8s/pod1\n";
        assert_eq!(v1_group(hybrid), Some("/k8s/pod1"));
        assert_eq!(v2_group(hybrid), Some("/k8s/pod1"));
        assert_eq!(v2_group("0::/\n"), Some("/"));
    }

    /// Do: read limits as the kernel writes them. Expect: bytes for a number, none for "max" and
    /// for v1's no-limit value, none for text that isn't one (AC-T1.13.4: reads at their latency).
    #[test]
    fn a_limit_is_a_number_of_bytes_or_none() {
        assert_eq!(group_limit("34359738368\n"), Some(34_359_738_368));
        assert_eq!(group_limit("max\n"), None);
        assert_eq!(group_limit("9223372036854771712\n"), None);
        assert_eq!(group_limit("garbage"), None);
        let meminfo = "MemTotal:       131072000 kB\nMemFree:        1000 kB\n";
        assert_eq!(mem_total(meminfo), Some(131_072_000 * 1024));
        assert_eq!(mem_total("MemFree: 1 kB\n"), None);
    }

    /// Do: list the groups above `/a/b/c`, `/a` and the root. Expect: deepest first, the root last,
    /// the root once (AC-T1.13.4: reads at their latency).
    #[test]
    fn a_groups_limit_is_bounded_by_every_group_above_it() {
        assert_eq!(ancestors("/a/b/c"), ["/a/b/c", "/a/b", "/a", "/"]);
        assert_eq!(ancestors("/a"), ["/a", "/"]);
        assert_eq!(ancestors("/"), ["/"]);
        assert_eq!(ancestors(""), ["/"]);
    }

    /// Do: ask this process's limit on Linux. Expect: some number of bytes, no more than the
    /// machine's memory (AC-T1.13.4: reads at their latency).
    #[cfg(target_os = "linux")]
    #[test]
    fn this_process_has_a_limit_no_larger_than_its_machine() {
        let machine = std::fs::read_to_string("/proc/meminfo")
            .ok()
            .as_deref()
            .and_then(mem_total);
        let got = limit();
        assert!(got.is_some());
        assert!(got <= machine);
    }

    /// Do: fold pairs and sequences of optional limits through `min_limit`. Expect: the exact
    /// minimum across all present values, and `None` when none are present (MB.1, AC-MB.1.1).
    #[test]
    fn clamber_b_min_limit_folds_all_optional_combinations() {
        let cases = [
            (None, None, None),
            (Some(0), None, Some(0)),
            (None, Some(0), Some(0)),
            (Some(u64::MAX), None, Some(u64::MAX)),
            (None, Some(u64::MAX), Some(u64::MAX)),
            (Some(1024), Some(2048), Some(1024)),
            (Some(2048), Some(1024), Some(1024)),
            (Some(4096), Some(4096), Some(4096)),
            (Some(0), Some(u64::MAX), Some(0)),
        ];
        for (a, b, expected) in cases {
            assert_eq!(min_limit(a, b), expected);
        }

        let sequences: &[&[Option<u64>]] = &[
            &[],
            &[None, None, None],
            &[Some(64 << 30), None, Some(8 << 30), Some(16 << 30)],
            &[None, Some(4096), Some(4096), Some(1024)],
        ];
        for seq in sequences {
            let folded = seq.iter().copied().fold(None, min_limit);
            let oracle = seq.iter().copied().flatten().min();
            assert_eq!(folded, oracle);
        }
    }

    /// Do: compare `platform_limit()`, `limit()`, and `System::read()` against live OS readings
    /// and verify `Budget` tracks dynamic host limit changes across shrink and growth via `Fed`
    /// readings (MB.1, AC-MB.1.1).
    #[test]
    fn clamber_b_limit_matches_platform_and_process_oracles() {
        let fed = Fed::new(Some(16 << 20), Some(0));
        let budget = Budget::new(Box::new(Fed(Arc::clone(&fed.0))));
        assert_eq!(budget.room(Use::Caches), Ok(16 << 20));

        // Simulate a host/VM shrinking available memory at runtime: room drops immediately and
        // takes past the new limit are refused as TooLarge.
        fed.set(Some(8 << 20), Some(0));
        assert_eq!(budget.room(Use::Caches), Ok(8 << 20));
        assert!(matches!(
            budget.take(Use::Caches, (8 << 20) + 1),
            Err(Refusal::TooLarge { limit, .. }) if limit == (8 << 20)
        ));

        // Simulate a host/VM adding memory at runtime: room expands on the very next ask.
        fed.set(Some(32 << 20), Some(0));
        assert_eq!(budget.room(Use::Caches), Ok(32 << 20));
        let hold = budget.take(Use::Caches, 24 << 20).unwrap();
        assert_eq!(hold.bytes(), 24 << 20);
        drop(hold);

        #[cfg(not(target_os = "linux"))]
        {
            let physical = amphora_engine::io::system_memory::physical_memory();
            assert!(physical.is_some_and(|bytes| bytes > 0));
            assert_eq!(platform_limit(), physical);
            let live = limit();
            assert!(live.is_some_and(|bytes| bytes > 0));
            assert!(live <= physical);
            if let Some(proc_cap) = process_limit() {
                assert!(live <= Some(proc_cap));
            }
        }

        #[cfg(any(target_os = "macos", target_os = "windows"))]
        {
            let physical = amphora_engine::io::system_memory::physical_memory();
            let system = System::new();
            let reading = system.read();
            assert!(reading.limit.is_some_and(|bytes| bytes > 0));
            assert!(reading.limit <= physical);
            assert!(reading.resident.is_some_and(|bytes| bytes > 0));
            assert!(reading.resident <= reading.limit);
        }
    }

    /// Readings that count each read, over a test's fed ones.
    struct Counted {
        fed: Fed,
        reads: Arc<AtomicU64>,
    }

    impl Readings for Counted {
        fn read(&self) -> Reading {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.fed.read()
        }
    }

    /// A budget over `fed`, and the count of the readings it takes.
    fn counted(fed: &Fed) -> (Arc<Budget>, Arc<AtomicU64>) {
        let reads = Arc::new(AtomicU64::new(0));
        let budget = Budget::new(Box::new(Counted {
            fed: fed.clone(),
            reads: Arc::clone(&reads),
        }));
        (budget, reads)
    }

    /// MB.1, AC-MB.1.2: a run of charges under a lease reads the system as the bytes it holds run
    /// out, not at each charge. Do: take a million charges of 100 B straight from the budget, each
    /// dropped as taken; a million under a lease, each dropped as taken; then a million under a
    /// lease all held at once; release the lease; drop the charges; take all their bytes as one;
    /// drop the lease. Expect: a million readings straight; one under the lease whose charges come
    /// and go; 21 under the lease holding them all (each reading at least doubles what it holds,
    /// and 100 B x 2^20 >= 100,000,000 B), the budget holding the lease's 104,857,600 B while they
    /// are held and exactly their 100,000,000 B once it is released; the one charge taken from
    /// what the lease kept with no reading; nothing held once the lease drops.
    #[test]
    fn mb1_a_lease_reads_the_system_as_its_bytes_run_out_not_at_each_charge() {
        const CHARGES: u64 = 1_000_000;
        let fed = Fed::new(Some(1 << 30), Some(0));
        let (budget, reads) = counted(&fed);
        for _ in 0..CHARGES {
            drop(budget.take(Use::Sessions, 100).unwrap());
        }
        assert_eq!(reads.swap(0, Ordering::Relaxed), CHARGES);
        assert_eq!(budget.held(Use::Sessions), 0);

        let lease = budget.lease(Use::Sessions);
        for _ in 0..CHARGES {
            drop(lease.take(100).unwrap());
        }
        assert_eq!(reads.swap(0, Ordering::Relaxed), 1);
        assert_eq!(budget.held(Use::Sessions), 100);
        drop(lease);
        assert_eq!(budget.held(Use::Sessions), 0);

        let lease = budget.lease(Use::Sessions);
        let charges: Vec<_> = (0..CHARGES).map(|_| lease.take(100).unwrap()).collect();
        assert_eq!(reads.load(Ordering::Relaxed), 21);
        assert_eq!(budget.held(Use::Sessions), 104_857_600);
        assert_eq!(
            charges.iter().map(LeaseCharge::bytes).sum::<u64>(),
            100_000_000
        );
        lease.release();
        assert_eq!(budget.held(Use::Sessions), 100_000_000);
        drop(charges);
        assert_eq!(budget.held(Use::Sessions), 100_000_000);
        let whole = lease.take(100_000_000).unwrap();
        assert_eq!(reads.load(Ordering::Relaxed), 21);
        drop(whole);
        drop(lease);
        assert_eq!(budget.held(Use::Sessions), 0);
        assert_eq!(reads.load(Ordering::Relaxed), 21);
    }

    /// MB.1, AC-MB.1.2: a lease is refused where a take is, at the limit the system gives when the
    /// lease takes more, and once refused holds nothing past its live charges. Do: under a 1,000 B
    /// limit take three 100 B charges from a lease; lower the limit to 350 B; take a fourth, then a
    /// fifth; drop two charges and release; take 100 B, then 50 B, then 1 B; take 1 B straight.
    /// Expect: the lease holding 100, 200, then 400 B, a reading each; the fourth charged from
    /// what it holds with no reading (the lowered limit is read when it next takes more); the
    /// fifth refused TooLarge naming the use, 500 B against a 350 B room, the four live charges'
    /// 400 B still held; 200 B held after the release; the next 100 B taking the 150 B the room
    /// leaves (350 B held, the limit), the 50 B from those with no reading; the 1 B refused 351 B
    /// against 350 B, as the straight take is; nothing held once all drop.
    #[test]
    fn mb1_a_lease_is_refused_where_a_take_is_and_holds_nothing_past_its_charges() {
        let fed = Fed::new(Some(1000), Some(0));
        let (budget, reads) = counted(&fed);
        let lease = budget.lease(Use::Images);
        let a = lease.take(100).unwrap();
        assert_eq!(budget.held(Use::Images), 100);
        let b = lease.take(100).unwrap();
        assert_eq!(budget.held(Use::Images), 200);
        let c = lease.take(100).unwrap();
        assert_eq!(budget.held(Use::Images), 400);
        assert_eq!(reads.load(Ordering::Relaxed), 3);

        fed.set(Some(350), Some(0));
        let d = lease.take(100).unwrap();
        assert_eq!(reads.load(Ordering::Relaxed), 3);
        let refused = lease.take(100);
        assert!(
            matches!(&refused, Err(Refusal::TooLarge { what, size: 500, limit: 350 })
                if what.contains("image")),
            "{:?}",
            refused.as_ref().err()
        );
        drop(refused);
        assert_eq!(budget.held(Use::Images), 400);

        drop((c, d));
        lease.release();
        assert_eq!(budget.held(Use::Images), 200);
        let before = reads.load(Ordering::Relaxed);
        let e = lease.take(100).unwrap();
        assert_eq!(budget.held(Use::Images), 350);
        let f = lease.take(50).unwrap();
        assert_eq!(reads.load(Ordering::Relaxed), before + 1);
        let at_limit = lease.take(1).err();
        assert!(
            matches!(
                &at_limit,
                Some(Refusal::TooLarge {
                    size: 351,
                    limit: 350,
                    ..
                })
            ),
            "{at_limit:?}"
        );
        assert_eq!(at_limit, budget.take(Use::Images, 1).err());
        assert_eq!(budget.held(Use::Images), 350);

        drop((a, b, e, f));
        drop(lease);
        assert_eq!(budget.held(Use::Images), 0);
    }

    /// MB.1, AC-MB.1.1: a lease whose limit can't be read is refused typed, naming the platform,
    /// with no fallback, and reads it again at its next charge. Do: take from a lease while the
    /// limit is unread; feed a 64 B limit and take 64 B. Expect: Unavailable naming the platform
    /// and the limit, nothing held; then the 64 B charged; nothing held once all drop.
    #[test]
    fn mb1_a_lease_with_no_limit_read_is_refused_typed_and_holds_nothing() {
        let fed = Fed::new(None, Some(0));
        let budget = Budget::new(Box::new(fed.clone()));
        let lease = budget.lease(Use::Queues);
        let refused = lease.take(1).err();
        assert!(
            matches!(&refused, Some(Refusal::Unavailable(why))
                if why.contains(std::env::consts::OS) && why.contains("memory limit")),
            "{refused:?}"
        );
        assert_eq!(budget.held(Use::Queues), 0);
        fed.set(Some(64), Some(0));
        let charge = lease.take(64).unwrap();
        assert_eq!((charge.bytes(), budget.held(Use::Queues)), (64, 64));
        drop(charge);
        drop(lease);
        assert_eq!(budget.held(Use::Queues), 0);
    }

    /// MB.1, AC-MB.1.2: leases and straight takes on many threads share one use's room and never
    /// pass it. Do: under a 10,000 B limit, four threads each take a hundred 100 B charges from
    /// their own lease and four take a hundred straight, every thread holding its charges until all
    /// have tried (eight times the limit asked at once), then all drop. Expect: the use's held bytes
    /// within the limit after every try, at most a hundred charges granted and every other try
    /// refused TooLarge, and nothing held once all drop.
    #[test]
    fn mb1_leases_and_takes_on_many_threads_never_pass_the_limit_and_give_all_back() {
        const LIMIT: u64 = 10_000;
        const BYTES: u64 = 100;
        const TRIES: u64 = 100;
        const EACH_KIND: u64 = 4;
        let fed = Fed::new(Some(LIMIT), Some(0));
        let budget = Budget::new(Box::new(fed));
        let all_tried = std::sync::Barrier::new(usize::try_from(EACH_KIND * 2).unwrap());
        let (granted, refused) = (AtomicU64::new(0), AtomicU64::new(0));
        let count = |result: Result<(), Refusal>| match result {
            Ok(()) => granted.fetch_add(1, Ordering::Relaxed),
            Err(Refusal::TooLarge { .. }) => refused.fetch_add(1, Ordering::Relaxed),
            Err(other) => panic!("{other}"),
        };
        std::thread::scope(|scope| {
            for _ in 0..EACH_KIND {
                scope.spawn(|| {
                    let lease = budget.lease(Use::Sessions);
                    let mut charges = Vec::new();
                    for _ in 0..TRIES {
                        count(lease.take(BYTES).map(|charge| charges.push(charge)));
                        assert!(budget.held(Use::Sessions) <= LIMIT);
                    }
                    all_tried.wait();
                    drop(charges);
                });
                scope.spawn(|| {
                    let mut charges = Vec::new();
                    for _ in 0..TRIES {
                        count(
                            budget
                                .take(Use::Sessions, BYTES)
                                .map(|charge| charges.push(charge)),
                        );
                        assert!(budget.held(Use::Sessions) <= LIMIT);
                    }
                    all_tried.wait();
                    drop(charges);
                });
            }
        });
        let (granted, refused) = (granted.into_inner(), refused.into_inner());
        assert_eq!(granted + refused, EACH_KIND * 2 * TRIES);
        assert!(granted <= LIMIT / BYTES, "{granted} charges granted");
        assert!(refused >= EACH_KIND * 2 * TRIES - LIMIT / BYTES);
        assert_eq!(budget.held(Use::Sessions), 0);
    }

    /// A lease of `used` on `budget` holding `bytes` spare and no live charge.
    fn spare(budget: &Arc<Budget>, used: Use, bytes: u64) -> Lease {
        let lease = budget.lease(used);
        lease.hold(bytes).unwrap();
        lease.give(bytes);
        lease
    }

    /// MB.1, AC-MB.1.2: a lease's spare bytes are idle credit a holder short of room takes back
    /// (REV-W3-MEM-LEASE-GEMINI P2 #1). Do: under a 1,000 B limit leave 800 B spare in a lease
    /// with no live charge, then take 500 B straight; again through the engine's storage source;
    /// again through `take_until` with an hour's deadline. Expect: each granted at once with no
    /// wait, the lease and its use holding nothing after each; nothing held once all drop.
    #[test]
    fn mb1_a_leases_spare_bytes_are_taken_back_by_a_holder_short_of_room() {
        use amphora_engine::storage::versioned::memory::Source;
        let fed = Fed::new(Some(1000), Some(0));
        let budget = Budget::new(Box::new(fed));
        let lease = spare(&budget, Use::Sessions, 800);
        assert_eq!((lease.held(), budget.held(Use::Sessions)), (800, 800));
        let straight = budget.take(Use::Images, 500).unwrap();
        assert_eq!((lease.held(), budget.held(Use::Sessions)), (0, 0));
        drop(straight);

        lease.hold(800).unwrap();
        lease.give(800);
        let storage = StorageMemory(Arc::clone(&budget));
        storage.take("a test's frames", 500).unwrap();
        assert_eq!((lease.held(), budget.held(Use::Sessions)), (0, 0));
        storage.give(500);

        lease.hold(800).unwrap();
        lease.give(800);
        let far = Instant::now() + std::time::Duration::from_secs(3600);
        let mut waits = 0u32;
        let waited = budget
            .take_until(Use::Queues, 500, far, &Ending::new(), || waits += 1)
            .unwrap();
        assert_eq!((waited.bytes(), waits), (500, 0));
        assert_eq!((lease.held(), budget.held(Use::Sessions)), (0, 0));
        drop(waited);
        drop(lease);
        assert_eq!(Use::ALL.map(|used| budget.held(used)), [0; 5]);
    }

    /// MB.1, AC-MB.1.2: while a holder waits for room a lease keeps no spare bytes
    /// (REV-W3-MEM-LEASE-GEMINI P2 #1). Do: under a 1,000 B limit hold 800 B live in a lease; on
    /// another thread wait, with an hour's deadline, for 500 B straight; once it waits, give the
    /// lease's 800 B back. Expect: the wait granted 500 B; the lease and its use holding nothing.
    #[test]
    fn mb1_a_lease_gives_its_bytes_straight_back_while_a_holder_waits() {
        let fed = Fed::new(Some(1000), Some(0));
        let budget = Budget::new(Box::new(fed));
        let lease = budget.lease(Use::Sessions);
        lease.hold(800).unwrap();
        let (waiting, waits) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                let far = Instant::now() + std::time::Duration::from_secs(3600);
                budget
                    .take_until(Use::Queues, 500, far, &Ending::new(), || {
                        let _ = waiting.send(());
                    })
                    .map(|charge| charge.bytes())
            });
            waits.recv().unwrap();
            lease.give(800);
            assert_eq!(waiter.join().unwrap(), Ok(500));
        });
        assert_eq!(
            (lease.out(), lease.held(), budget.held(Use::Sessions)),
            (0, 0, 0)
        );
    }

    /// MB.1, AC-MB.1.2: a lease short of bytes gives its spare back before it takes more, so it is
    /// refused exactly where a straight take of the same bytes is, and bytes past the whole limit
    /// are refused from one reading with no reclaim (REV-W3-MEM-LEASE-GEMINI P2 #2). Do: under a
    /// 1,000 B limit with nothing resident leave 800 B spare in a lease; feed 900 B resident; take
    /// 900 B from the lease, then straight. Feed nothing resident; leave 800 B spare in the lease
    /// again and 100 B in a second lease, of the queues; take 1,500 B from the first, then
    /// straight. Expect: both 900 B takes refused TooLarge, 900 B against the 100 B room, the
    /// lease holding nothing; both 1,500 B takes refused TooLarge, 1,500 B against the 900 B room,
    /// the lease's from one reading, and the second lease's 100 B untouched.
    #[test]
    fn mb1_a_lease_short_of_bytes_gives_its_spare_back_before_it_takes_more() {
        let fed = Fed::new(Some(1000), Some(0));
        let (budget, reads) = counted(&fed);
        let lease = spare(&budget, Use::Sessions, 800);
        fed.set(Some(1000), Some(900));
        let refused = lease.take(900).err();
        assert!(
            matches!(
                &refused,
                Some(Refusal::TooLarge {
                    size: 900,
                    limit: 100,
                    ..
                })
            ),
            "{refused:?}"
        );
        assert_eq!(refused, budget.take(Use::Sessions, 900).err());
        assert_eq!((lease.held(), budget.held(Use::Sessions)), (0, 0));

        fed.set(Some(1000), Some(0));
        lease.hold(800).unwrap();
        lease.give(800);
        let other = spare(&budget, Use::Queues, 100);
        reads.store(0, Ordering::Relaxed);
        let refused = lease.take(1500).err();
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        assert!(
            matches!(
                &refused,
                Some(Refusal::TooLarge {
                    size: 1500,
                    limit: 900,
                    ..
                })
            ),
            "{refused:?}"
        );
        assert_eq!(refused, budget.take(Use::Sessions, 1500).err());
        assert_eq!((lease.held(), other.held()), (0, 100));
        drop((lease, other));
        assert_eq!(Use::ALL.map(|used| budget.held(used)), [0; 5]);
    }

    /// MB.1, AC-MB.1.1, AC-MB.1.2: a lease that holds nothing reads the system even for a charge
    /// of no bytes, refused where a straight take of none is (REV-W3-MEM-LEASE-GEMINI P2 #3). Do:
    /// with the limit unread take and hold 0 B in a lease; feed a 100 B limit, take 100 B
    /// straight, lower the limit to 50 B, and take and hold 0 B in the lease; feed a 1,000 B
    /// limit, hold 10 B in the lease, then take 0 B from it. Expect: Unavailable naming the
    /// platform and the limit, as the straight take of 0 B; TooLarge, 100 B against the 50 B room,
    /// as the straight take of 0 B; the last 0 B taken from what the lease holds with no reading.
    #[test]
    fn mb1_a_lease_holding_nothing_reads_the_system_even_for_no_bytes() {
        let fed = Fed::new(None, Some(0));
        let (budget, reads) = counted(&fed);
        let lease = budget.lease(Use::Queues);
        let unread = lease.take(0).err();
        assert!(
            matches!(&unread, Some(Refusal::Unavailable(why))
                if why.contains(std::env::consts::OS) && why.contains("memory limit")),
            "{unread:?}"
        );
        assert_eq!(unread, budget.take(Use::Queues, 0).err());
        assert_eq!(lease.hold(0).err(), unread);

        fed.set(Some(100), Some(0));
        let straight = budget.take(Use::Queues, 100).unwrap();
        fed.set(Some(50), Some(0));
        let over = lease.take(0).err();
        assert!(
            matches!(
                &over,
                Some(Refusal::TooLarge {
                    size: 100,
                    limit: 50,
                    ..
                })
            ),
            "{over:?}"
        );
        assert_eq!(over, budget.take(Use::Queues, 0).err());
        assert_eq!(lease.hold(0).err(), over);

        fed.set(Some(1000), Some(0));
        lease.hold(10).unwrap();
        let before = reads.load(Ordering::Relaxed);
        let none = lease.take(0).unwrap();
        assert_eq!((none.bytes(), reads.load(Ordering::Relaxed)), (0, before));
        drop(none);
        lease.give(10);
        drop((lease, straight));
        assert_eq!(budget.held(Use::Queues), 0);
    }

    /// MB.1, AC-MB.1.2: a lease lives in what outlives any borrow (a session's executor, a COPY's
    /// state behind `Box<dyn ...>`), its charges counted by its holder through `hold` and `give`
    /// (REV-W3-MEM-LEASE-GEMINI P2 #4). Do: box a `'static` holder of a budget and a lease of it as
    /// `dyn Any + Send`; hold and give 100 B a million times; release; hold 100 B a million times,
    /// then give them all back; hold 300 B more and drop the holder without giving them. Expect:
    /// one reading for the million that come and go; 21 for the million held at once (each
    /// reading at least doubles what the lease holds, and 100 B x 2^20 >= 100,000,000 B), the
    /// lease and the budget holding 104,857,600 B, none of it out once given back; nothing held
    /// and no lease open once the holder drops.
    #[test]
    fn mb1_a_lease_lives_in_a_static_holder_that_counts_its_own_charges() {
        struct Holder {
            budget: Arc<Budget>,
            lease: Lease,
        }
        const CHARGES: u64 = 1_000_000;
        let fed = Fed::new(Some(1 << 30), Some(0));
        let (budget, reads) = counted(&fed);
        let holder: Box<dyn std::any::Any + Send> = Box::new(Holder {
            lease: budget.lease(Use::Sessions),
            budget: Arc::clone(&budget),
        });
        let held = holder.downcast_ref::<Holder>().unwrap();
        assert!(Arc::ptr_eq(&held.budget, &budget));
        for _ in 0..CHARGES {
            held.lease.hold(100).unwrap();
            held.lease.give(100);
        }
        assert_eq!(reads.swap(0, Ordering::Relaxed), 1);

        held.lease.release();
        for _ in 0..CHARGES {
            held.lease.hold(100).unwrap();
        }
        assert_eq!(reads.load(Ordering::Relaxed), 21);
        assert_eq!(held.lease.out(), 100_000_000);
        for _ in 0..CHARGES {
            held.lease.give(100);
        }
        assert_eq!(
            (
                held.lease.out(),
                held.lease.held(),
                budget.held(Use::Sessions)
            ),
            (0, 104_857_600, 104_857_600)
        );
        held.lease.hold(300).unwrap();
        assert_eq!(budget.leases_open(), 1);
        drop(holder);
        assert_eq!((budget.held(Use::Sessions), budget.leases_open()), (0, 0));
        assert_eq!(reads.load(Ordering::Relaxed), 21);
    }

    /// MB.1: a use's room is the limit less the larger of the resident bytes its own charges don't
    /// account for and every other use's charges, each use's count read once (REV-W3-MEM-LEASE-
    /// GEMINI P3 #2). Do: under a 1,000 B limit charge 100 B of queues, 200 B of caches and 300 B
    /// of sessions; read the rooms of those three and of images with 250 B resident, 900 B
    /// resident, and the resident bytes unread. Expect the hand-worked rooms: 500, 600, 700 and
    /// 400 B; 200, 300, 400 and 100 B; 500, 600, 700 and 400 B.
    #[test]
    fn mb1_each_uses_room_counts_the_other_uses_and_the_resident_bytes() {
        let fed = Fed::new(Some(1000), Some(0));
        let budget = Budget::new(Box::new(fed.clone()));
        let charges = [(Use::Queues, 100), (Use::Caches, 200), (Use::Sessions, 300)]
            .map(|(used, bytes)| budget.take(used, bytes).unwrap());
        let rooms = || {
            [Use::Queues, Use::Caches, Use::Sessions, Use::Images]
                .map(|used| budget.room(used).unwrap())
        };
        fed.set(Some(1000), Some(250));
        assert_eq!(rooms(), [500, 600, 700, 400]);
        fed.set(Some(1000), Some(900));
        assert_eq!(rooms(), [200, 300, 400, 100]);
        fed.set(Some(1000), None);
        assert_eq!(rooms(), [500, 600, 700, 400]);
        drop(charges);
        assert_eq!(Use::ALL.map(|used| budget.held(used)), [0; 5]);
    }

    /// MB.1, AC-MB.1.2: a lease's spare taken back, by a reclaim, a release or its drop, is gone
    /// from its use's count by the time another holder can find it gone from the lease, so no
    /// holder is refused room only idle spares hold. Do: 256 rounds of a 100,000 B limit and 64
    /// leases of sessions each keeping 1,500 B spare, nothing live; at one barrier two holders
    /// each take 10,000 B of images straight, two through the engine's storage memory, two under
    /// leases of their own, one drops 32 of the 64 leases and one releases the other 32. Expect:
    /// all 60,000 B asked, which the limit covers once the spares are taken back, granted in
    /// every round, none refused; nothing held and no lease open after each round.
    #[test]
    fn mb1_a_spare_taken_back_leaves_its_uses_count_before_another_holder_looks() {
        use amphora_engine::storage::versioned::memory::Source;
        use std::sync::Barrier;
        const LIMIT: u64 = 100_000;
        const LEASES: usize = 64;
        const SPARE: u64 = 1_500;
        const ASK: u64 = 10_000;
        const ROUNDS: usize = 256;
        const HOLDERS: usize = 8;
        let budget = Budget::new(Box::new(Fed::new(Some(LIMIT), Some(0))));
        let refused = AtomicU64::new(0);
        for _ in 0..ROUNDS {
            let mut dropped: Vec<Lease> =
                (0..LEASES).map(|_| budget.lease(Use::Sessions)).collect();
            for lease in &dropped {
                lease.hold(SPARE).unwrap();
                lease.give(SPARE);
            }
            assert_eq!(budget.held(Use::Sessions), LEASES as u64 * SPARE);
            let released = dropped.split_off(LEASES / 2);
            let barrier = Barrier::new(HOLDERS);
            std::thread::scope(|scope| {
                let (budget, barrier, refused) = (&budget, &barrier, &refused);
                let count = move |taken: bool| {
                    if !taken {
                        refused.fetch_add(1, Ordering::SeqCst);
                    }
                };
                for _ in 0..2 {
                    scope.spawn(move || {
                        barrier.wait();
                        count(budget.take(Use::Images, ASK).is_ok());
                    });
                    scope.spawn(move || {
                        let storage = StorageMemory(Arc::clone(budget));
                        barrier.wait();
                        let taken = storage.take("frames", ASK).is_ok();
                        if taken {
                            storage.give(ASK);
                        }
                        count(taken);
                    });
                    scope.spawn(move || {
                        let lease = budget.lease(Use::Chunks);
                        barrier.wait();
                        count(lease.hold(ASK).is_ok());
                    });
                }
                scope.spawn(move || {
                    barrier.wait();
                    drop(dropped);
                });
                scope.spawn(move || {
                    barrier.wait();
                    for lease in &released {
                        lease.release();
                    }
                });
            });
            assert_eq!(Use::ALL.map(|used| budget.held(used)), [0; 5]);
            assert_eq!(budget.leases_open(), 0);
        }
        assert_eq!(refused.load(Ordering::SeqCst), 0);
    }

    /// Leases of queues opened after the lease a test races, keeping no spare: a reclaim sweeps
    /// them between taking that lease's spare and taking its bytes from its use's count.
    const SWEPT: usize = 2_048;

    /// `then` run by `lease`'s owner, raced at one barrier against a holder short of room taking
    /// `ask` B of images, which reclaims every lease's spare; the owner starts after a spin of
    /// `round`'s length, so the rounds meet the reclaim at different points.
    fn race<T>(
        budget: &Arc<Budget>,
        lease: &Lease,
        ask: u64,
        round: usize,
        then: impl FnOnce(&Lease) -> T,
    ) -> T {
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                drop(budget.take(Use::Images, ask));
            });
            barrier.wait();
            for _ in 0..round % 64 {
                std::hint::spin_loop();
            }
            then(lease)
        })
    }

    /// MB.1, AC-MB.1.2: a spare given back by `Lease::release` is gone from its use's count when
    /// the release returns, even where a reclaim has taken it from the lease and not yet from the
    /// count. Do: 200 rounds of a 100,000 B limit and a lease of sessions keeping 80,000 B spare
    /// ahead of 2,048 leases keeping none; race its release against a take of 30,000 B of images
    /// that reclaims every spare, and at the release's return read what sessions hold and try
    /// 50,000 B of chunks. Expect: sessions holding 0 B and the 50,000 B granted (beside at most
    /// the 30,000 B of images) in every round; nothing held after.
    #[test]
    fn mb1_a_released_spare_is_gone_from_its_uses_count_when_the_release_returns() {
        let budget = Budget::new(Box::new(Fed::new(Some(100_000), Some(0))));
        let lease = budget.lease(Use::Sessions);
        let swept: Vec<Lease> = (0..SWEPT).map(|_| budget.lease(Use::Queues)).collect();
        let mut broke = 0usize;
        for round in 0..200 {
            lease.hold(80_000).unwrap();
            lease.give(80_000);
            let (sessions, chunks) = race(&budget, &lease, 30_000, round, |lease| {
                lease.release();
                let sessions = budget.held(Use::Sessions);
                (sessions, budget.try_take(Use::Chunks, 50_000).is_ok())
            });
            if sessions != 0 || !chunks {
                broke += 1;
            }
        }
        drop((lease, swept));
        assert_eq!(broke, 0);
        assert_eq!(Use::ALL.map(|used| budget.held(used)), [0; 5]);
    }

    /// MB.1, AC-MB.1.2: a lease's charge past the whole limit is refused naming its own bytes,
    /// even where a reclaim has taken the lease's spare and not yet its use's count. Do: 200
    /// rounds of a 100,000 B limit and a lease of sessions keeping 80,000 B spare ahead of 2,048
    /// leases keeping none; race a charge of 150,000 B under the lease against a take of
    /// 30,000 B of images that reclaims every spare. Expect: `TooLarge` naming 150,000 B in every
    /// round; nothing held after.
    #[test]
    fn mb1_a_lease_charge_past_the_limit_is_refused_by_its_own_bytes_beside_a_reclaim() {
        let budget = Budget::new(Box::new(Fed::new(Some(100_000), Some(0))));
        let lease = budget.lease(Use::Sessions);
        let swept: Vec<Lease> = (0..SWEPT).map(|_| budget.lease(Use::Queues)).collect();
        let mut sizes = Vec::new();
        for round in 0..200 {
            lease.hold(80_000).unwrap();
            lease.give(80_000);
            match race(&budget, &lease, 30_000, round, |lease| lease.hold(150_000)) {
                Err(Refusal::TooLarge { size: 150_000, .. }) => {}
                other => sizes.push(format!("{other:?}")),
            }
            lease.release();
        }
        drop((lease, swept));
        assert_eq!(sizes, Vec::<String>::new());
        assert_eq!(Use::ALL.map(|used| budget.held(used)), [0; 5]);
    }

    /// Readings whose limit rises once: `low` at the first `rises_after` readings, `high` after.
    struct Rising {
        reads: Arc<AtomicU64>,
        rises_after: u64,
        low: u64,
        high: u64,
    }

    impl Readings for Rising {
        fn read(&self) -> Reading {
            let before = self.reads.fetch_add(1, Ordering::SeqCst);
            Reading {
                limit: Some(if before < self.rises_after {
                    self.low
                } else {
                    self.high
                }),
                resident: Some(0),
            }
        }
    }

    /// MB.1, AC-MB.1.2 (lane perf-A19): a wait for room past the whole limit is refused from the
    /// one reading that saw it, never waited on even where the limit rises after, and the ask
    /// again takes back a lease's spare rather than starve on it. Do: a lease of sessions keeps
    /// 1,000 B spare under a 1,000 B limit; take 2,000 B of images by a deadline already passed,
    /// the limit 1,000 B at that one reading and 2,000 B at every reading after; then take the
    /// 2,000 B again, the same way; then take 2,000 B of images the same way from a budget whose
    /// limit can't be read. Expect: the first refused `TooLarge` naming 2,000 B and the 1,000 B
    /// limit after one reading, no wait told; the second granted, the lease's spare taken back for
    /// it; nothing held once both drop; the third refused `Unavailable` after one reading, no wait
    /// told.
    #[test]
    fn mb1_a_wait_past_the_limit_is_refused_from_one_reading_and_the_ask_again_takes_back_spare() {
        let reads = Arc::new(AtomicU64::new(0));
        let budget = Budget::new(Box::new(Rising {
            reads: Arc::clone(&reads),
            rises_after: 2,
            low: 1_000,
            high: 2_000,
        }));
        let lease = budget.lease(Use::Sessions);
        lease.hold(1_000).unwrap();
        lease.give(1_000);
        assert_eq!((lease.held(), reads.load(Ordering::SeqCst)), (1_000, 1));
        let mut waits = 0u32;
        let refused = budget.take_until(Use::Images, 2_000, Instant::now(), &Ending::new(), || {
            waits += 1
        });
        assert!(
            matches!(&refused, Err(Refusal::TooLarge { what, size, limit })
                if what.contains("an image") && *size == 2_000 && *limit == 1_000),
            "{:?}",
            refused.err()
        );
        assert_eq!((reads.load(Ordering::SeqCst), waits), (2, 0));
        let taken = budget
            .take_until(Use::Images, 2_000, Instant::now(), &Ending::new(), || {
                waits += 1
            })
            .unwrap();
        assert_eq!((taken.bytes(), waits, lease.held()), (2_000, 0, 0));
        assert_eq!(budget.held(Use::Sessions), 0);
        drop(taken);
        drop(lease);
        assert_eq!(Use::ALL.map(|used| budget.held(used)), [0; 5]);
        let (unread_limit, unread_reads) = counted(&Fed::new(None, Some(0)));
        let refused =
            unread_limit.take_until(Use::Images, 2_000, Instant::now(), &Ending::new(), || {
                waits += 1
            });
        assert!(
            matches!(&refused, Err(Refusal::Unavailable(_))),
            "{:?}",
            refused.err()
        );
        assert_eq!((unread_reads.load(Ordering::SeqCst), waits), (1, 0));
    }

    /// PG-BIG-10C (`AC-MB.1.1`, `AC-MB.1.2`): 1,000+ repeated charge/release/park cycles across
    /// per-shard credit slots read the OS only `O(log N)` times (zero readings in steady state),
    /// and a shard-backed `Lease` bypasses `Budget::leases` and survives `Lease::release()` with
    /// zero extra OS readings while keeping `Budget::held` exact.
    #[test]
    fn mb1_shard_credit_steady_state_cycles_read_os_o_log_n() {
        const CYCLES: usize = 2_000;
        const BATCH: u64 = 8_192;
        const SCRATCH: u64 = 512;
        let fed = Fed::new(Some(64 << 20), Some(0));
        let (budget, reads) = counted(&fed);
        let shards = budget.shards.len().min(4);

        // 1. Repeated single-charge/release cycles across multiple shard slots: 1 reading per
        //    shard on first fill, 0 readings for the remaining 1,999 cycles.
        for s in 0..shards {
            for _ in 0..CYCLES {
                budget.shard_take(s, Use::Sessions, BATCH).unwrap();
                assert_eq!(budget.held(Use::Sessions), BATCH);
                budget.shard_give(s, Use::Sessions, BATCH);
                assert_eq!(budget.held(Use::Sessions), 0);
            }
        }
        assert_eq!(
            reads.load(Ordering::Relaxed),
            u64::try_from(shards).unwrap()
        );

        // 2. Growing concurrent hold across 1,024 live charges on shard 0 doubles credit:
        //    at most 1 + ceil(log2(1024)) + 1 = 12 readings, then 0 after release+re-charge.
        let before_grow = reads.load(Ordering::Relaxed);
        for _ in 0..1_024 {
            budget.shard_take(0, Use::Sessions, SCRATCH).unwrap();
        }
        assert_eq!(budget.held(Use::Sessions), 1_024 * SCRATCH);
        let grow_reads = reads.load(Ordering::Relaxed) - before_grow;
        assert!(
            grow_reads <= 12,
            "doubling 1,024 concurrent shard charges must take O(log N) readings, got {grow_reads}"
        );
        for _ in 0..1_024 {
            budget.shard_give(0, Use::Sessions, SCRATCH);
        }
        assert_eq!(budget.held(Use::Sessions), 0);

        // 3. Real hyper-rt LocalRuntime shard: Lease + take_sharded_borrowed across 1,000 park
        //    and Lease::release cycles take 0 steady readings and register 0 entries in `leases`.
        let (rt_budget, rt_reads) = counted(&fed);
        let b = Arc::clone(&rt_budget);
        let mut rt = hyper_rt::runtime::LocalRuntime::new(&hyper_rt::runtime::RuntimeConfig {
            shards: 1,
            tasks_per_shard: 32,
            timers_per_shard: 32,
            interests_per_shard: 32,
            ring_entries: 32,
            step_budget_ns: 1_000_000_000,
            timer_tick_ns: 100_000,
            batch: 32,
            pin: false,
            cores: Vec::new(),
            page_bytes: 4096,
            spin_ns: 0,
            wake_tracking: None,
            latency_objective_ns: None,
        })
        .unwrap();
        rt.block_on(async move {
            let lease = b.lease(Use::Sessions);
            assert_eq!(
                b.leases_open(),
                0,
                "shard-backed Lease must skip leases mutex"
            );
            // Warmup cycle.
            let inbox = b.take_sharded_borrowed(Use::Sessions, BATCH).unwrap();
            lease.hold(SCRATCH).unwrap();
            assert_eq!(b.held(Use::Sessions), BATCH + SCRATCH);
            lease.give(SCRATCH);
            lease.release();
            drop(inbox);
            assert_eq!(b.held(Use::Sessions), 0);

            let after_warm = rt_reads.load(Ordering::Relaxed);
            assert!(after_warm <= 2, "warmup took {after_warm} readings");
            for _ in 0..1_000 {
                let inbox = b.take_sharded_borrowed(Use::Sessions, BATCH).unwrap();
                lease.hold(SCRATCH).unwrap();
                assert_eq!(b.held(Use::Sessions), BATCH + SCRATCH);
                lease.give(SCRATCH);
                lease.release();
                drop(inbox);
                assert_eq!(b.held(Use::Sessions), 0);
            }
            assert_eq!(
                rt_reads.load(Ordering::Relaxed),
                after_warm,
                "1,000 steady-state park/release cycles must take 0 OS readings"
            );
            drop(lease);
            assert_eq!(b.held(Use::Sessions), 0);
        })
        .unwrap();
    }

    /// PG-BIG-10C (`AC-MB.1.1`, `AC-MB.1.2`): on refusal or tight room every shard credit is
    /// reclaimed atomically before deciding, non-blocking `try_take`/`hold` is never starved by
    /// idle shard credit, and while any waiter is present (`take_until` / `waited_on`) zero bytes
    /// remain in shard credit and returned bytes wake the waiter immediately.
    #[test]
    fn mb1_shard_credit_reclaims_on_refusal_and_keeps_zero_while_waited_on() {
        let fed = Fed::new(Some(1_000), Some(0));
        let budget = Budget::new(Box::new(fed.clone()));

        // Leave 800 B idle credit in shard 0.
        budget.shard_take(0, Use::Sessions, 800).unwrap();
        budget.shard_give(0, Use::Sessions, 800);
        assert_eq!(budget.held(Use::Sessions), 0);
        assert_eq!(budget.reserved_bytes(Use::Sessions), 800);

        // Straight `take` for another use must reclaim shard 0 credit before deciding.
        let img = budget.take(Use::Images, 500).unwrap();
        assert_eq!(budget.reserved_bytes(Use::Sessions), 0);
        drop(img);

        // Non-blocking `try_take` and `hold` must also reclaim idle shard credit cleanly.
        budget.shard_take(0, Use::Sessions, 800).unwrap();
        budget.shard_give(0, Use::Sessions, 800);
        let nonblocking = budget.try_take(Use::Queues, 500).unwrap();
        assert_eq!(budget.reserved_bytes(Use::Sessions), 0);
        drop(nonblocking);

        // Tightened limit: a request within the whole limit (`500 <= 600`) that cannot fit due to
        // live `Use::Queues` (`200 B`) must reclaim shard 0's `800 B` idle credit before refusing
        // `TooLarge` naming the exact remaining room (`400 B`).
        budget.shard_take(0, Use::Sessions, 800).unwrap();
        budget.shard_give(0, Use::Sessions, 800);
        let live_q = budget.take(Use::Queues, 200).unwrap();
        fed.set(Some(600), Some(0));
        let refused = budget.take(Use::Images, 500).err();
        assert!(
            matches!(
                refused,
                Some(Refusal::TooLarge {
                    size: 500,
                    limit: 400,
                    ..
                })
            ),
            "expected TooLarge(500, 400) after reclaiming shard credit, got {refused:?}"
        );
        assert_eq!(budget.reserved_bytes(Use::Sessions), 0);
        drop(live_q);
        // Asking the full tightened limit succeeds after shard credit reclaim.
        let fit = budget.take(Use::Images, 600).unwrap();
        assert_eq!(budget.reserved_bytes(Use::Sessions), 0);
        drop(fit);

        // While a waiter blocks in `take_until`, `shard_give` keeps ZERO credit and wakes it.
        fed.set(Some(1_000), Some(0));
        budget.shard_take(0, Use::Sessions, 800).unwrap();
        let (waiting, waits) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                let far = Instant::now() + std::time::Duration::from_secs(3600);
                budget
                    .take_until(Use::Queues, 500, far, &Ending::new(), || {
                        let _ = waiting.send(());
                    })
                    .map(|charge| charge.bytes())
            });
            waits.recv().unwrap();
            budget.shard_give(0, Use::Sessions, 800);
            assert_eq!(waiter.join().unwrap(), Ok(500));
        });
        assert_eq!(
            (
                budget.held(Use::Sessions),
                budget.reserved_bytes(Use::Sessions),
            ),
            (0, 0)
        );
    }

    /// PG-BIG-10 (`AC-MB.1.2`, REV-MAIN-L92-L97 B3): a shard's credit is spent with no reading, so every grant
    /// made beside it counts it. Do: under 1,000 B with 300 B resident outside the budget, leave 400 B of
    /// session credit on a shard; hold queue bytes 50 at a time, resident once held, until one is refused; then
    /// take 400 B for a session there. Expect: the resident bytes and the credit within the limit at every step,
    /// the queues granted all 700 B that nothing holds, and the session refused the credit that went to them.
    #[test]
    fn mb1_a_grant_counts_the_credit_idle_shards_keep_beside_the_resident_bytes() {
        let fed = Fed::new(Some(1_000), Some(300));
        let budget = Budget::new(Box::new(fed.clone()));
        budget.shard_take(0, Use::Sessions, 400).unwrap();
        budget.shard_give(0, Use::Sessions, 400);
        let mut queues = Vec::new();
        let mut resident = 300;
        while let Ok(charge) = budget.try_take(Use::Queues, 50) {
            queues.push(charge);
            resident += 50;
            fed.set(Some(1_000), Some(resident));
            let once_spent = resident + budget.idle_credit(Use::Sessions);
            assert!(once_spent <= 1_000, "{once_spent} B of 1,000");
        }
        assert_eq!(resident, 1_000);
        assert!(matches!(
            budget.shard_take(0, Use::Sessions, 400),
            Err(Refusal::TooLarge { limit: 0, .. })
        ));
        drop(queues);
        assert_eq!(budget.held(Use::Queues), 0);
    }

    /// PG-BIG-10 (SB.1, REV-MAIN-L92-L97 S1): credit nothing holds is room. Do: leave 400 B of session credit on a
    /// shard under 1,000 B with nothing held; ask an image's room and take an image that long. Expect: the room
    /// is the whole limit, and the image is held.
    #[test]
    fn mb1_credit_that_nothing_holds_is_an_images_room() {
        let budget = Budget::new(Box::new(Fed::new(Some(1_000), Some(0))));
        budget.shard_take(0, Use::Sessions, 400).unwrap();
        budget.shard_give(0, Use::Sessions, 400);
        assert_eq!(budget.image_room().unwrap(), 1_000);
        let image = budget.take(Use::Images, 1_000).unwrap();
        assert_eq!(budget.held(Use::Images), 1_000);
        drop(image);
        assert_eq!(budget.reserved_bytes(Use::Images), 0);
    }

    /// PG-BIG-10 (`AC-MB.1.2`, REV-MAIN-L92-L97 S2): a session's lease moves with it. Do: hold 100 B from a lease
    /// on one shard; on another, give 30 B back first of all, hold 10 B, and drop the lease. Expect: 70 B, then
    /// 80 B, then nothing held, whichever shards the bytes were counted on.
    #[test]
    fn mb1_a_lease_moved_to_another_shard_leaves_nothing_behind() {
        let budget = Budget::new(Box::new(Fed::new(Some(1_000), Some(0))));
        let config = hyper_rt::runtime::RuntimeConfig {
            shards: 2,
            tasks_per_shard: 16,
            timers_per_shard: 16,
            interests_per_shard: 16,
            ring_entries: 64,
            step_budget_ns: 1_000_000,
            timer_tick_ns: 100_000,
            batch: 16,
            pin: false,
            cores: Vec::new(),
            page_bytes: 4096,
            spin_ns: 0,
            wake_tracking: None,
            latency_objective_ns: None,
        };
        let rt = hyper_rt::runtime::Runtime::start(&config).unwrap();
        let [first, second] = rt.shard_ids() else {
            panic!("two shards");
        };
        let (moves, moved) = std::sync::mpsc::channel();
        let (told, held) = std::sync::mpsc::channel();
        let charged = Arc::clone(&budget);
        rt.spawn_on(*first, async move {
            let lease = charged.lease(Use::Sessions);
            lease.hold(100).unwrap();
            moves.send(lease).unwrap();
        })
        .unwrap();
        let lease = moved.recv().unwrap();
        let charged = Arc::clone(&budget);
        rt.spawn_on(*second, async move {
            lease.give(30);
            let given = charged.held(Use::Sessions);
            lease.hold(10).unwrap();
            let again = charged.held(Use::Sessions);
            drop(lease);
            told.send([given, again, charged.held(Use::Sessions)])
                .unwrap();
        })
        .unwrap();
        assert_eq!(held.recv().unwrap(), [70, 80, 0]);
        rt.shutdown().unwrap();
    }

    /// PG-BIG-10C (`AC-MB.1.2`): concurrent shard credit takes/gives/reclaims across threads never
    /// exceed the budget limit and leave zero leaked bytes once all holders finish.
    #[test]
    fn mb1_shard_credit_concurrent_reclaim_never_exceeds_limit_or_leaks() {
        const LIMIT: u64 = 16_384;
        const ROUNDS: usize = 128;
        let budget = Budget::new(Box::new(Fed::new(Some(LIMIT), Some(0))));
        let slots = budget.shards.len().max(1);
        for _ in 0..ROUNDS {
            let barrier = std::sync::Barrier::new(6);
            std::thread::scope(|scope| {
                for t in 0..4usize {
                    let (budget, barrier) = (&budget, &barrier);
                    scope.spawn(move || {
                        let slot = t % slots;
                        barrier.wait();
                        for _ in 0..32 {
                            if budget.shard_take(slot, Use::Sessions, 2_048).is_ok() {
                                assert!(budget.reserved_bytes(Use::Sessions) <= LIMIT);
                                budget.shard_give(slot, Use::Sessions, 2_048);
                            }
                        }
                    });
                }
                for _ in 0..2 {
                    let (budget, barrier) = (&budget, &barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        for _ in 0..16 {
                            if let Ok(c) = budget.take(Use::Sessions, 8_192) {
                                assert!(budget.held(Use::Sessions) <= LIMIT);
                                assert!(budget.reserved_bytes(Use::Sessions) <= LIMIT);
                                drop(c);
                            }
                        }
                    });
                }
            });
            budget.reclaim();
            assert_eq!(Use::ALL.map(|used| budget.held(used)), [0; 5]);
            assert_eq!(Use::ALL.map(|used| budget.reserved_bytes(used)), [0; 5]);
        }
    }

    /// W12B-1 (`AC-MB.1.1`, `AC-MB.1.2`): the versioned storage reads the system as its credit runs
    /// out, not at each charge. Do: take 10,000 charges of 100 B through the storage's source, give
    /// them all back, then take and give 100 B 10,000 times; on another thread give back 500 charges
    /// this one took. Expect: at most `1 + ceil(log2 10,000)` readings for the run and one more for all
    /// the rest; what the storage holds exact after each part, and nothing at the end.
    #[test]
    fn mb1_the_storage_reads_the_system_as_its_credit_runs_out_not_at_each_charge() {
        use amphora_engine::storage::versioned::memory::Source;
        const CHARGES: u64 = 10_000;
        let (budget, reads) = counted(&Fed::new(Some(1 << 30), Some(0)));
        let storage = StorageMemory(Arc::clone(&budget));
        for _ in 0..CHARGES {
            storage.take("a row", 100).unwrap();
        }
        assert_eq!(budget.held(Use::Caches), CHARGES * 100);
        let run = reads.load(Ordering::SeqCst);
        assert!(run <= 1 + 14, "{run} readings for {CHARGES} charges");
        for _ in 0..CHARGES {
            storage.give(100);
        }
        assert_eq!(budget.held(Use::Caches), 0);
        for _ in 0..CHARGES {
            storage.take("a row", 100).unwrap();
            storage.give(100);
        }
        for _ in 0..500 {
            storage.take("a row", 100).unwrap();
        }
        assert_eq!(budget.held(Use::Caches), 50_000);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..500 {
                    storage.give(100);
                }
            });
        });
        let rest = reads.load(Ordering::SeqCst) - run;
        assert!(rest <= 1, "{rest} readings past the run");
        assert_eq!(Use::ALL.map(|used| budget.held(used)), [0; 5]);
    }

    /// W12B-1 (`AC-MB.1.1`): the storage's credit is any other holder's who is short of room, and
    /// takes nothing from the refusals. Do: under a 10,000 B limit take 3,000 B and 3,000 B more for
    /// the storage, which leaves it credit; take the 4,000 B left for images; then ask the storage for
    /// one byte more; give a 3,000 B charge back and ask 3,001 B, then 3,000 B. Expect: the images
    /// granted; the byte and the 3,001 B refused `MemoryBudget` naming what was asked, the bytes held
    /// and the room; the 3,000 B granted.
    #[test]
    fn mb1_the_storages_credit_is_room_to_every_other_use_and_refuses_as_before() {
        use amphora_engine::storage::versioned::memory::Source;
        let budget = Budget::new(Box::new(Fed::new(Some(10_000), Some(0))));
        let storage = StorageMemory(Arc::clone(&budget));
        storage.take("rows", 3_000).unwrap();
        storage.take("rows", 3_000).unwrap();
        assert!(
            budget.idle_credit(Use::Caches) > 0,
            "no credit to take back"
        );
        let images = budget.take(Use::Images, 4_000).unwrap();
        let refused = |asked: u64, held: u64| match storage.take("rows", asked) {
            Err(amphora_engine::LimboError::MemoryBudget(full)) => {
                assert_eq!(
                    (full.what, full.asked, full.held, full.limit),
                    ("rows", asked, held, 6_000)
                );
            }
            other => panic!("{asked} B past the room answered {other:?}"),
        };
        refused(1, 6_000);
        storage.give(3_000);
        refused(3_001, 3_000);
        storage.take("rows", 3_000).unwrap();
        storage.give(6_000);
        drop(images);
        assert_eq!(Use::ALL.map(|used| budget.held(used)), [0; 5]);
    }

    /// W12B-1 (`AC-MB.1.1`, `AC-MB.1.2`): storages charged and freed on many threads, each freeing
    /// what another took, never pass the limit between them and leave nothing held. Do: eight
    /// threads pass 2,000 charges each round a ring while two more take and drop images under a
    /// limit they can't all fit. Expect: never more held than the limit, and nothing at the end with
    /// the idle credit taken back.
    #[test]
    fn mb1_storage_charges_freed_on_other_threads_stay_within_the_limit_and_all_come_back() {
        use amphora_engine::storage::versioned::memory::Source;
        const LIMIT: u64 = 200_000;
        const RING: usize = 8;
        let budget = Budget::new(Box::new(Fed::new(Some(LIMIT), Some(0))));
        let (senders, receivers): (Vec<_>, Vec<_>) =
            (0..RING).map(|_| std::sync::mpsc::channel::<u64>()).unzip();
        std::thread::scope(|scope| {
            let mut senders = senders.into_iter().cycle().skip(1);
            for receiver in receivers {
                let (budget, next) = (&budget, senders.next().unwrap());
                scope.spawn(move || {
                    let storage = StorageMemory(Arc::clone(budget));
                    for i in 0..2_000u64 {
                        let bytes = 64 + i % 700;
                        if storage.take("a row", bytes).is_ok() {
                            next.send(bytes).unwrap();
                        }
                        if let Ok(bytes) = receiver.try_recv() {
                            storage.give(bytes);
                        }
                    }
                    drop(next);
                    for bytes in receiver {
                        storage.give(bytes);
                    }
                });
            }
            drop(senders);
            for _ in 0..2 {
                scope.spawn(|| {
                    for _ in 0..2_000 {
                        drop(budget.take(Use::Images, 40_000));
                        let reserved = Use::ALL
                            .iter()
                            .fold(0, |sum, used| sum + budget.reserved_bytes(*used));
                        assert!(reserved <= LIMIT, "{reserved} B reserved of {LIMIT}");
                    }
                });
            }
        });
        assert_eq!(Use::ALL.map(|used| budget.held(used)), [0; 5]);
        budget.reclaim();
        assert_eq!(Use::ALL.map(|used| budget.reserved_bytes(used)), [0; 5]);
    }
}
