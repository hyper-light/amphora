//! Amphora against vanilla Turso, SQLite and clustered MySQL (Vitess) on kiln's conversation
//! workload (K0; docs/design/store.md).
//!
//! One workload, one harness, a driver per database:
//! - **preload**: every session gets its history first (not measured, but timed);
//! - **mixed**: writers append events durably while readers read sessions' latest pages, for a
//!   while. A writer is a client with one write outstanding at a time, its next begun as the last
//!   is durable: logical, not a thread, so a run can have a million of them, handed over by a few
//!   submitter threads (a database taking a connection per transaction gets them through a pool of
//!   connections, as a pooler would);
//! - **search**: a word across every session, newest first.
//!
//! Each run prints one JSON line: throughput and latency percentiles of each part, plus OS total
//! memory (`total_footprint_peak_mb`, `total_rss_max_mb`: this process's peak for embedded
//! targets, client + `--server-pids` for external server targets, and `null` when an external
//! target runs without `--server-pids`; `heap_peak_mb` counts Rust's global allocator only,
//! omitting C `malloc` and external server processes).

// Tests may unwrap, assert and index (CLAUDE.md §1): clippy reads bench/clippy.toml here.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

mod blink;
mod cc;
mod ceiling;
mod clickhouse;
mod cluster;
mod colcopy;
mod columns;
mod eqp;
mod footprint;
mod mysql;
mod oracle;
mod pg;
mod pgtext;
mod planner;
mod pool;
mod powercut;
mod probe;
mod query;
mod reach;
mod repl;
mod scale;
mod schema;
mod serve;
mod skipping;
mod sqlapi;
mod sqlite;
mod store;
mod suite;
mod suite_db;
mod vanilla;
mod vitess;
mod vlog;

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// An event as the workload writes it: kiln's event row (kiln crates/kiln/src/convo/rows.rs).
#[derive(Clone)]
pub struct Event {
    pub session: String,
    pub id: String,
    pub seq: u64,
    pub at: i64,
    pub kind: &'static str,
    pub text: String,
    pub body: String,
}

/// Told once a write is durable, or why it won't be, from whichever thread learns it.
pub type Done = Box<dyn FnOnce(anyhow::Result<()>) + Send>;

/// A database the workload runs against.
pub trait Driver: Send + Sync {
    /// Hands the events over to be made durable and returns, blocking only while the database has
    /// no room: `done` is told once they are durable.
    fn write(&self, events: Vec<Event>, done: Done) -> anyhow::Result<()>;
    /// A session's latest `limit` events: how many came.
    fn history(&self, session: &str, limit: usize) -> anyhow::Result<usize>;
    /// Events whose text holds `word`, newest first, at most `limit`: how many came.
    fn search(&self, word: &str, limit: usize) -> anyhow::Result<usize>;
    /// A session's latest `limit` events' ids, newest first, for `AMPHORA_ANSWERS`.
    fn page(&self, session: &str, limit: usize) -> anyhow::Result<Vec<String>> {
        let _ = (session, limit);
        anyhow::bail!("this target doesn't give its pages (AMPHORA_ANSWERS)")
    }
    /// What the database says of itself after the run, if it says anything.
    fn stats(&self) -> serde_json::Value {
        serde_json::Value::Null
    }
}

struct Opts {
    target: String,
    dir: String,
    dsn: String,
    sessions: usize,
    preload: usize,
    writers: usize,
    batch: std::num::NonZeroUsize,
    readers: usize,
    seconds: u64,
    searches: usize,
    text_bytes: usize,
    /// Readers read sessions no writer writes (the upper half; writers the lower): what reads cost
    /// apart from waiting for their own session's writes.
    disjoint: bool,
    /// The writers' writes per second in all, paced (0: as fast as each goes): reads compared under
    /// the same write load.
    write_rate: u64,
    /// Threads handing the writers' writes over.
    submitters: usize,
    /// Connections a database that takes one per transaction gets (its pool's), and the writes
    /// queued for them at most.
    connections: usize,
    queue: usize,
    /// Seconds of the mixed phase before latencies count (the first writes of a million writers wait
    /// for every other's first).
    warmup: u64,
    /// `--groups`: Amphora group count (overrides `AMPHORA_GROUPS`; Amphora targets only).
    groups: Option<std::num::NonZeroUsize>,
    /// `--storage`: explicit Amphora storage check (`row` or `versioned`, validated against
    /// `AMPHORA_STORAGE`).
    storage: Option<suite_db::AmphoraStorage>,
    /// `--server-pids` or `--server-tree`: server process scope whose deduplicated OS memory the
    /// report adds (`server_memory`, `total_rss_max_mb`, `total_footprint_peak_mb`).
    server_scope: Option<footprint::ServerScope>,
    /// `--help` / `-h`: print usage and exit 0.
    help: bool,
}

const K0_HELP: &str = "\
amphora-bench — K0 conversation workload & benchmark harness

Usage:
  amphora-bench [--target <target>] [options]
  amphora-bench --suite --target <target> [suite options]  (see --suite --help)

Targets:
  amphora, turso, sqlite, sqlite-tuned, postgres, orioledb, cedardb, mysql, vitess,
  clickhouse, clickhouse-durable, clickhouse-tuned, clickhouse-durable-tuned,
  amphora-serve, null

Options:
  --target <name>          Database target (default: amphora)
  --dir <path>             Database directory for embedded targets
  --dsn <uri>              Connection URI for external server targets
  --sessions <n>           Number of sessions (default: 1000)
  --preload <n>            Preloaded events per session (default: 200)
  --writers <n>            Concurrent logical writers (default: 32)
  --batch <n>              Events per write batch (>=1, default: 1)
  --readers <n>            Concurrent reader threads (default: 4)
  --seconds <n>            Mixed-phase duration in seconds (default: 30)
  --searches <n>           Number of search queries after mixed phase (default: 20)
  --text-bytes <n>         Payload text size per event in bytes (default: 600)
  --disjoint               Readers read upper-half sessions disjoint from writers
  --write-rate <n>         Paced total write rate/s (0 = unpaced)
  --submitters <n>         Submitter threads (default: 8)
  --connections <n>        Connection pool size for blocking drivers (default: 64)
  --queue <n>              Bounded queue capacity for blocking drivers (default: 4096)
  --warmup <n>             Warmup seconds excluded from latency histogram (default: 0)
  --groups <n>             Amphora group count (>=1; overrides AMPHORA_GROUPS)
  --storage <row|versioned> Verify active Amphora storage backend (AMPHORA_STORAGE)
  --server-pids <p1,p2..>  Exact external server PIDs to sample (deduplicated)
  --server-tree <p1,...>   Root server PID(s) to expand into full process tree (e.g. PG 19)
  -h, --help               Print this help and exit

Documented Amphora environment variables:
  AMPHORA_STORAGE=versioned   Enable versioned storage backend (default: row pager)
  AMPHORA_GROUPS=<n>          Default group count for --target amphora (default: 1)
  AMPHORA_SHARED_PAGES=<mode> Shared page pool: process (default), 0, or <pages>
  AMPHORA_WRITER_PAGES=<n>    Writer private page cache cap
  AMPHORA_READER_PAGES=<n>    Reader private page cache cap
  AMPHORA_FLUSHERS=<n>        Flusher threads per group
  AMPHORA_COMMIT_ROWS=<n>     Max rows per group commit
  AMPHORA_CHECKPOINT_MS=<ms>  Checkpointer interval
  AMPHORA_LOG_FRAMES=<n>      WAL frame bound before log restart
  AMPHORA_PACK_LOG=1          Enable packed WAL format
  AMPHORA_PROFILE=<prefix>    Write pprof flamegraph/profile
  AMPHORA_ANSWERS=<path>      Write per-session latest event ids for oracle check
";

fn opts() -> anyhow::Result<Opts> {
    parse_opts(std::env::args().skip(1))
}

fn parse_opts<I>(args: I) -> anyhow::Result<Opts>
where
    I: IntoIterator<Item = String>,
{
    let mut o = Opts {
        target: "amphora".into(),
        dir: "/tmp/kilndb-bench".into(),
        dsn: "mysql://root@127.0.0.1:33577/convo".into(),
        sessions: 1000,
        preload: 200,
        writers: 32,
        batch: std::num::NonZeroUsize::MIN,
        readers: 4,
        seconds: 30,
        searches: 20,
        text_bytes: 600,
        disjoint: false,
        write_rate: 0,
        submitters: 8,
        connections: 64,
        queue: 4096,
        warmup: 0,
        groups: None,
        storage: None,
        server_scope: None,
        help: false,
    };
    let mut server_pids: Option<footprint::ServerPids> = None;
    let mut server_tree: Option<footprint::ServerPids> = None;
    let mut args = args.into_iter();
    while let Some(a) = args.next() {
        let mut v = || {
            args.next()
                .ok_or_else(|| anyhow::anyhow!("{a} takes a value"))
        };
        match a.as_str() {
            "-h" | "--help" => {
                o.help = true;
                return Ok(o);
            }
            "--target" => o.target = v()?,
            "--dir" => o.dir = v()?,
            "--dsn" => o.dsn = v()?,
            "--sessions" => o.sessions = v()?.parse()?,
            "--preload" => o.preload = v()?.parse()?,
            "--writers" => o.writers = v()?.parse()?,
            "--batch" => {
                let raw = v()?;
                o.batch = raw
                    .parse::<std::num::NonZeroUsize>()
                    .map_err(|e| anyhow::anyhow!("--batch must be >= 1, got {raw:?}: {e}"))?;
            }
            "--readers" => o.readers = v()?.parse()?,
            "--seconds" => o.seconds = v()?.parse()?,
            "--searches" => o.searches = v()?.parse()?,
            "--text-bytes" => o.text_bytes = v()?.parse()?,
            "--disjoint" => o.disjoint = true,
            "--write-rate" => o.write_rate = v()?.parse()?,
            "--submitters" => o.submitters = v()?.parse()?,
            "--connections" => o.connections = v()?.parse()?,
            "--queue" => o.queue = v()?.parse()?,
            "--warmup" => o.warmup = v()?.parse()?,
            "--groups" => {
                let raw = v()?;
                o.groups = Some(raw.parse::<std::num::NonZeroUsize>().map_err(|e| {
                    anyhow::anyhow!("--groups expects a positive integer, got {raw:?}: {e}")
                })?);
            }
            "--storage" => o.storage = Some(suite_db::AmphoraStorage::parse(&v()?)?),
            "--server-pids" => {
                server_pids = Some(footprint::ServerPids::parse_flag("--server-pids", &v()?)?);
            }
            "--server-tree" => {
                server_tree = Some(footprint::ServerPids::parse_flag("--server-tree", &v()?)?);
            }
            other => anyhow::bail!("unknown argument {other} (pass --help for usage)"),
        }
    }
    o.server_scope = match (server_pids, server_tree) {
        (Some(_), Some(_)) => {
            anyhow::bail!("pass either --server-pids or --server-tree, not both")
        }
        (Some(p), None) => Some(footprint::ServerScope::Exact(p)),
        (None, Some(t)) => Some(footprint::ServerScope::Tree(t)),
        (None, None) => None,
    };
    if o.groups.is_some() && o.target != "amphora" {
        anyhow::bail!(
            "--groups applies only to --target amphora, not {}",
            o.target
        );
    }
    if o.storage.is_some() && o.target != "amphora" {
        anyhow::bail!(
            "--storage applies only to --target amphora, not {}",
            o.target
        );
    }
    Ok(o)
}

/// A small, fast generator: the same workload every run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % (n.max(1) as u64)).unwrap_or(0)
    }
}

const WORDS: [&str; 24] = [
    "the", "agent", "ran", "cargo", "test", "and", "read", "file", "then", "wrote", "patch",
    "store", "writer", "while", "feed", "waited", "build", "deploy", "review", "shard", "raft",
    "leader", "commit", "quorum",
];
/// A word few events hold, and one none does: the searches that look at the most.
const RARE: &str = "zephyr";
const NONE: &str = "zzqxv";

fn text(rng: &mut Rng, bytes: usize) -> String {
    let mut s = String::with_capacity(bytes + 16);
    // One event in a thousand says the rare word.
    if rng.below(1000) == 0 {
        s.push_str(RARE);
    }
    while s.len() < bytes {
        if !s.is_empty() {
            s.push(' ');
        }
        s.push_str(WORDS[rng.below(WORDS.len())]);
    }
    s
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn event(rng: &mut Rng, session: usize, seq: u64, text_bytes: usize) -> Event {
    let kinds = ["assistant", "user", "tool", "thinking"];
    let kind = kinds[rng.below(kinds.len())];
    let text = text(rng, text_bytes);
    let body = serde_json::json!({ "kind": kind, "text": text, "n": seq }).to_string();
    Event {
        session: format!("s-{session:06}"),
        id: format!("e-{seq}"),
        seq,
        at: now_ms(),
        kind,
        text,
        body,
    }
}

/// The heap's bytes now and at most: what each database holds, apart from code, stacks and the
/// allocator's own keeping (which the resident set counts too). Each thread counts its own and adds
/// it to the shared count once it passes SLACK either way: a shared count touched at every
/// allocation was a cache line every thread fought over, half of every thread's time at 128
/// writers (fedora, 2026-10-20). The shared count is off by at most SLACK a thread.
struct Counting;

const SLACK: isize = 16 << 10;
static HEAP: std::sync::atomic::AtomicIsize = std::sync::atomic::AtomicIsize::new(0);
static HEAP_PEAK: std::sync::atomic::AtomicIsize = std::sync::atomic::AtomicIsize::new(0);

thread_local! {
    static OWN: std::cell::Cell<isize> = const { std::cell::Cell::new(0) };
}

fn count(delta: isize) {
    let passed = OWN
        .try_with(|own| {
            let mine = own.get() + delta;
            if mine.abs() < SLACK {
                own.set(mine);
                0
            } else {
                own.set(0);
                mine
            }
        })
        .unwrap_or(delta);
    if passed != 0 {
        let now = HEAP.fetch_add(passed, Ordering::Relaxed) + passed;
        if passed > 0 {
            HEAP_PEAK.fetch_max(now, Ordering::Relaxed);
        }
    }
}

fn size(n: usize) -> isize {
    isize::try_from(n).unwrap_or(isize::MAX)
}

unsafe impl std::alloc::GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        let p = unsafe { std::alloc::System.alloc(layout) };
        if !p.is_null() {
            count(size(layout.size()));
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: std::alloc::Layout) {
        unsafe { std::alloc::System.dealloc(ptr, layout) };
        count(-size(layout.size()));
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: std::alloc::Layout, new: usize) -> *mut u8 {
        let p = unsafe { std::alloc::System.realloc(ptr, layout, new) };
        if !p.is_null() {
            count(size(new) - size(layout.size()));
        }
        p
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

fn mb(bytes: usize) -> f64 {
    (bytes as f64 / (1 << 20) as f64 * 10.0).round() / 10.0
}

fn heap_mb(count: &std::sync::atomic::AtomicIsize) -> f64 {
    mb(usize::try_from(count.load(Ordering::Relaxed)).unwrap_or(0))
}

/// A database that does nothing: what the harness holds of itself.
struct Null;

impl Driver for Null {
    fn write(&self, _events: Vec<Event>, done: Done) -> anyhow::Result<()> {
        done(Ok(()));
        Ok(())
    }

    fn history(&self, _session: &str, _limit: usize) -> anyhow::Result<usize> {
        Ok(0)
    }

    fn search(&self, _word: &str, _limit: usize) -> anyhow::Result<usize> {
        Ok(0)
    }
}

/// This process's resident memory that no file backs (its heap, stacks and anonymous maps: what it
/// allocated, apart from code and files it maps), in MiB; none where the system doesn't say (Linux's
/// `RssAnon`).
fn rss_anon_mb() -> Option<f64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let kb: f64 = status
        .lines()
        .find_map(|l| l.strip_prefix("RssAnon:"))?
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .ok()?;
    Some((kb / 1024.0 * 10.0).round() / 10.0)
}

/// What this process has had written to storage (bytes) and the CPU it has used (s), where the
/// system says: Linux's `/proc/self/io` (`write_bytes`, counted as pages are dirtied, so what
/// in-process stores write to their logs and files) and `/proc/self/stat` (`utime` and `stime`, in
/// USER_HZ, 100 a second on Linux).
fn written_and_cpu() -> (Option<u64>, Option<f64>) {
    let written = std::fs::read_to_string("/proc/self/io")
        .ok()
        .and_then(|io| {
            io.lines()
                .find_map(|l| l.strip_prefix("write_bytes:"))
                .and_then(|v| v.trim().parse().ok())
        });
    let cpu = std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|stat| {
            // After the command's closing parenthesis: the state, then utime and stime 11 and 12 on.
            let fields: Vec<&str> = stat
                .get(stat.rfind(')')? + 1..)?
                .split_whitespace()
                .collect();
            let ticks =
                fields.get(11)?.parse::<f64>().ok()? + fields.get(12)?.parse::<f64>().ok()?;
            Some(ticks / 100.0)
        });
    (written, cpu)
}

/// Latencies (µs) counted in log-linear buckets: 64 to each power of two, so a value reads back within
/// 1/64 of itself and a run's every sample fits in a few KB (keeping each sample, the harness held
/// more memory than the databases it measured).
#[derive(Clone)]
struct Hist {
    counts: Vec<u64>,
    n: u64,
    max: u64,
}

const SUB: u32 = 6;

impl Hist {
    fn new() -> Self {
        Self {
            counts: vec![0; ((64 - SUB as usize + 1) << SUB) + 1],
            n: 0,
            max: 0,
        }
    }

    fn index(v: u64) -> usize {
        if v < (1 << SUB) {
            return v as usize;
        }
        let k = 63 - v.leading_zeros();
        let sub = (v >> (k - SUB)) & ((1 << SUB) - 1);
        (((k - SUB + 1) as usize) << SUB) + sub as usize
    }

    /// The least value of bucket `i`.
    fn value(i: usize) -> u64 {
        if i < (1 << SUB) {
            return i as u64;
        }
        let block = (i >> SUB) as u32;
        let sub = (i & ((1 << SUB) - 1)) as u64;
        let k = block + SUB - 1;
        (1u64 << k) | (sub << (k - SUB))
    }

    fn record(&mut self, us: u64) {
        self.counts[Self::index(us)] += 1;
        self.n += 1;
        self.max = self.max.max(us);
    }

    fn merge(&mut self, o: &Hist) {
        for (a, b) in self.counts.iter_mut().zip(&o.counts) {
            *a += b;
        }
        self.n += o.n;
        self.max = self.max.max(o.max);
    }

    /// The buckets that hold samples, as `[least value, count]` pairs in ascending order: summing
    /// counts by least value across runs gives the runs' merged histogram, so their quantiles pool
    /// (`bench/pool.py`).
    fn buckets(&self) -> serde_json::Value {
        self.counts
            .iter()
            .enumerate()
            .filter(|(_, c)| **c > 0)
            .map(|(i, c)| serde_json::json!([Self::value(i), c]))
            .collect()
    }

    fn quantile(&self, q: f64) -> u64 {
        let want = ((self.n as f64) * q).ceil().max(1.0) as u64;
        let mut seen = 0;
        for (i, c) in self.counts.iter().enumerate() {
            seen += c;
            if seen >= want {
                return Self::value(i).min(self.max);
            }
        }
        self.max
    }
}

/// [`Hist`] recorded from any thread at once (writes are told durable on the databases' threads).
struct Shared {
    counts: Vec<AtomicU64>,
    n: AtomicU64,
    max: AtomicU64,
}

impl Shared {
    fn new() -> Self {
        Self {
            counts: (0..Hist::new().counts.len())
                .map(|_| AtomicU64::new(0))
                .collect(),
            n: AtomicU64::new(0),
            max: AtomicU64::new(0),
        }
    }

    fn record(&self, us: u64) {
        if let Some(c) = self.counts.get(Hist::index(us)) {
            c.fetch_add(1, Ordering::Relaxed);
        }
        self.n.fetch_add(1, Ordering::Relaxed);
        self.max.fetch_max(us, Ordering::Relaxed);
    }

    fn hist(&self) -> Hist {
        let mut h = Hist::new();
        for (a, b) in h.counts.iter_mut().zip(&self.counts) {
            *a = b.load(Ordering::Relaxed);
        }
        h.n = self.n.load(Ordering::Relaxed);
        h.max = self.max.load(Ordering::Relaxed);
        h
    }
}

/// Writes `events` and waits until they are durable.
fn write_wait(driver: &Arc<dyn Driver>, events: Vec<Event>) -> anyhow::Result<()> {
    let (tx, rx) = std::sync::mpsc::channel();
    driver.write(
        events,
        Box::new(move |r| {
            let _ = tx.send(r);
        }),
    )?;
    rx.recv()
        .map_err(|_| anyhow::anyhow!("a write was never answered"))?
}

/// The writers waiting to begin their next write, earliest first: who, and from when its latency
/// counts.
struct Ready {
    heap: Mutex<BinaryHeap<Reverse<(Instant, usize)>>>,
    wake: Condvar,
}

impl Ready {
    fn push(&self, at: Instant, writer: usize) {
        if let Ok(mut heap) = self.heap.lock() {
            heap.push(Reverse((at, writer)));
        }
        self.wake.notify_one();
    }

    /// The earliest writer due, once it is (none: stop came first).
    fn pop(&self, stop: &Stop) -> Option<(Instant, usize)> {
        let mut heap = self.heap.lock().ok()?;
        loop {
            if stop.stopped() {
                return None;
            }
            let wait = match heap.peek() {
                Some(Reverse((at, _))) => match at.checked_duration_since(Instant::now()) {
                    None => return heap.pop().map(|Reverse(next)| next),
                    Some(wait) => wait.min(Duration::from_millis(100)),
                },
                None => Duration::from_millis(100),
            };
            heap = self.wake.wait_timeout(heap, wait).ok()?.0;
        }
    }
}

/// A run's stop, set once: when its time is up, or by a worker that can't go on. Workers read it
/// with one load; whoever times the run waits on it with that time as the timeout, so a stop that
/// comes sooner ends the wait at once (Ada's rule: wake on the event, time only as a timeout).
#[derive(Default)]
pub struct Stop {
    stopped: AtomicBool,
    lock: Mutex<()>,
    told: Condvar,
}

impl Stop {
    pub fn stop(&self) {
        // Under the lock: a waiter between its look and its wait can't miss the stop.
        let _held = self
            .lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.stopped.store(true, Ordering::SeqCst);
        self.told.notify_all();
    }

    pub fn stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    /// Waits for the stop, no later than `due`: whether it came.
    pub fn wait_until(&self, due: Instant) -> bool {
        let held = self
            .lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(self.told.wait_timeout_while(
            held,
            due.saturating_duration_since(Instant::now()),
            |_| !self.stopped(),
        ));
        self.stopped()
    }
}

/// Unparks the thread that made it: the engine wakes it when a lock a statement found held is
/// released (`amphora_engine::BusyWake::Release`, lane constants-22), as amphora's `db::step` does.
struct Unpark(std::thread::Thread);

impl std::task::Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

thread_local! {
    static UNPARK: std::task::Waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
}

/// The waker for the statements this thread steps: a busy one sleeps until the lock it found held
/// is released (`park_timeout` with the engine's deadline), not on a schedule of its own.
pub fn unpark_waker() -> std::task::Waker {
    UNPARK
        .try_with(std::task::Waker::clone)
        .unwrap_or_else(|_| std::task::Waker::from(Arc::new(Unpark(std::thread::current()))))
}

/// Percentiles of latencies in ms.
fn summary(h: Hist) -> serde_json::Value {
    if h.n == 0 {
        return serde_json::json!(null);
    }
    let ms = |us: u64| us as f64 / 1000.0;
    serde_json::json!({ "n": h.n, "p50": ms(h.quantile(0.5)), "p90": ms(h.quantile(0.9)), "p99": ms(h.quantile(0.99)), "p999": ms(h.quantile(0.999)), "max": ms(h.max) })
}

fn main() -> anyhow::Result<()> {
    // The comprehensive suite: every kind of statement, each on its own (`suite.rs`).
    if std::env::args().any(|a| a == "--suite") {
        return suite::main();
    }
    // A statement on a database a suite run left behind: plans and times (`query.rs`).
    if std::env::args().any(|a| a == "--query") {
        return query::main();
    }
    // The SQLite language's probes on Amphora or Turso (`probe.rs`, bench/corpus).
    if std::env::args().any(|a| a == "--probe") {
        return probe::main();
    }
    // The oracles for logic bugs and slow plans on Amphora, SQLite the reference (`oracle/`).
    if std::env::args().any(|a| a == "--oracle") {
        return oracle::main();
    }
    // JOB and TPC-H on Amphora, its estimates beside its counts, and on SQLite, DuckDB and
    // PostgreSQL (`planner/`).
    if std::env::args().any(|a| a == "--planner") {
        return planner::main();
    }
    // A SQL script's plans: the planner audit's demonstrations (`eqp.rs`).
    if std::env::args().any(|a| a == "--eqp") {
        return eqp::main();
    }
    // kiln's hot statements through Amphora's public SQL API, timed per execute (`sqlapi.rs`).
    if std::env::args().any(|a| a == "--sql-api") {
        return sqlapi::main();
    }
    // Follower reads and search over partitions on three members (`cluster.rs`; AC-T1.10.3, AC-T1.10.4).
    if std::env::args().any(|a| a == "--cluster") {
        return cluster::main();
    }
    // The versioned storage's commit validations against each other (`cc.rs`, G8 step 1).
    if std::env::args().any(|a| a == "--cc") {
        return cc::main();
    }
    // 18-core prepared SQL point reads and durable F_FULLFSYNC writes ceiling (`ceiling.rs`).
    if std::env::args().any(|a| a == "--ceiling") {
        return ceiling::main();
    }
    // The versioned storage's B-link tree on its own (`blink.rs`).
    if std::env::args().any(|a| a == "--blink") {
        return blink::main();
    }
    // The versioned storage's log: one group-committed log against per-thread logs (`vlog.rs`).
    if std::env::args().any(|a| a == "--vlog") {
        return vlog::main();
    }
    // T-T1.4.1's writer and check: the power-cut harnesses' database side (`powercut.rs`,
    // bench/powercut/; CP-T1.4, G8 step 4).
    if std::env::args().any(|a| a == "--powercut") {
        return powercut::main();
    }
    // G7 step 3's three ways to reach a cached page (`reach.rs`).
    if std::env::args().any(|a| a == "--reach") {
        return reach::main();
    }
    // Replication measured: commit classes, failover and catch-up on Amphora and the other
    // replicated SQLites (`repl.rs`; CP-T1.8, G12 steps 1 and 3).
    // G13 steps 1, 2 and 5, G14 steps 1 and 2: scale-out and regions measured (bench/src/scale.rs).
    if std::env::args().any(|a| a == "--scale") {
        return scale::main();
    }
    if std::env::args().any(|a| a == "--repl-member") {
        return repl::member_main();
    }
    if std::env::args().any(|a| a == "--repl") {
        return repl::main();
    }
    // G11 step 2's column copies, A and B, against none (`columns.rs`).
    if std::env::args().any(|a| a == "--columns") {
        return columns::main();
    }
    // Row skipping against DuckDB, one driver for both (`skipping.rs`, lane skip-7).
    if std::env::args().any(|a| a == "--skipping") {
        return skipping::main();
    }
    // Column copies within a fixed memory limit against DuckDB, one driver for both (`colcopy.rs`).
    if std::env::args().any(|a| a == "--colcopy") {
        return colcopy::main();
    }
    let o = opts()?;
    if o.help {
        print!("{K0_HELP}");
        return Ok(());
    }
    let amphora_cfg = if o.target == "amphora" {
        Some(store::AmphoraConfig::resolve(o.groups, o.storage)?)
    } else {
        None
    };
    let report_storage = amphora_cfg.as_ref().map(|c| c.storage.as_str());
    let report_groups = amphora_cfg.as_ref().map(|c| c.groups.get());
    let mut servers = o
        .server_scope
        .as_ref()
        .map(footprint::Servers::start_scope)
        .transpose()?;
    let (k, q) = (o.connections, o.queue);
    // A server's own port on this machine (bench/servers/<engine>.sh) unless --dsn names another.
    let dsn = |local: &str| {
        if std::env::args().any(|a| a == "--dsn") {
            o.dsn.clone()
        } else {
            local.to_owned()
        }
    };
    let driver: Arc<dyn Driver> = match o.target.as_str() {
        "amphora" => {
            let cfg = amphora_cfg.ok_or_else(|| anyhow::anyhow!("missing Amphora config"))?;
            Arc::new(store::Amphora::open_with_config(&o.dir, cfg)?)
        }
        "turso" => Arc::new(pool::Pooled::new(vanilla::Turso::open(&o.dir)?, k, q)?),
        "sqlite" => Arc::new(pool::Pooled::new(
            vanilla::Sqlite::open(&o.dir, sqlite::Memory::Defaults)?,
            k,
            q,
        )?),
        "sqlite-tuned" => Arc::new(pool::Pooled::new(
            vanilla::Sqlite::open(&o.dir, sqlite::Memory::Amphoras)?,
            k,
            q,
        )?),
        "null" => Arc::new(Null),
        "vitess" => Arc::new(pool::Pooled::new(
            vitess::Vitess::connect(&o.dsn, k + o.readers + 2)?,
            k,
            q,
        )?),
        "mysql" => Arc::new(pool::Pooled::new(
            mysql::MySql::connect(
                &dsn("mysql://root@127.0.0.1:33306/convo"),
                k + o.readers + 2,
            )?,
            k,
            q,
        )?),
        "postgres" => Arc::new(pool::Pooled::new(
            pg::Pg::connect(
                &dsn("postgres://postgres@127.0.0.1:55432/postgres"),
                pg::Engine::Postgres,
            )?,
            k,
            q,
        )?),
        "orioledb" => Arc::new(pool::Pooled::new(
            pg::Pg::connect(
                &dsn("postgres://postgres@127.0.0.1:55433/postgres"),
                pg::Engine::Orioledb,
            )?,
            k,
            q,
        )?),
        "cedardb" => Arc::new(pool::Pooled::new(
            pg::Pg::connect(
                &dsn("postgres://postgres:amphorabenchlocalonly2026@127.0.0.1:55434/postgres"),
                pg::Engine::Cedardb,
            )?,
            k,
            q,
        )?),
        "clickhouse" => Arc::new(pool::Pooled::new(
            clickhouse::ClickHouse::connect(
                &dsn("http://127.0.0.1:58123"),
                clickhouse::Mode::Defaults,
                k + o.readers + 2,
            )?,
            k,
            q,
        )?),
        "clickhouse-durable" => Arc::new(pool::Pooled::new(
            clickhouse::ClickHouse::connect(
                &dsn("http://127.0.0.1:58123"),
                clickhouse::Mode::Durable,
                k + o.readers + 2,
            )?,
            k,
            q,
        )?),
        "clickhouse-tuned" => Arc::new(pool::Pooled::new(
            clickhouse::ClickHouse::connect(
                &dsn("http://127.0.0.1:58123"),
                clickhouse::Mode::Tuned,
                k + o.readers + 2,
            )?,
            k,
            q,
        )?),
        "clickhouse-durable-tuned" => Arc::new(pool::Pooled::new(
            clickhouse::ClickHouse::connect(
                &dsn("http://127.0.0.1:58123"),
                clickhouse::Mode::DurableTuned,
                k + o.readers + 2,
            )?,
            k,
            q,
        )?),
        "amphora-serve" => Arc::new(pool::Pooled::new(
            serve::AmphoraServe::connect(&dsn(&serve::default_config()))?,
            k,
            q,
        )?),
        t => anyhow::bail!(
            "unknown target {t} (amphora, turso, sqlite, sqlite-tuned, vitess, mysql, postgres, orioledb, cedardb, clickhouse, clickhouse-durable, clickhouse-tuned, clickhouse-durable-tuned, amphora-serve, null)"
        ),
    };

    // Preload: every session's history, a hundred events a write, writers side by side.
    let seqs: Arc<Vec<AtomicU64>> = Arc::new((0..o.sessions).map(|_| AtomicU64::new(0)).collect());
    let began = Instant::now();
    // Preloaded by at most 64 threads, whatever the writers.
    let loaders = o.writers.clamp(1, 64);
    std::thread::scope(|s| -> anyhow::Result<()> {
        let mut handles = Vec::new();
        for w in 0..loaders {
            let (driver, seqs, o) = (driver.clone(), seqs.clone(), &o);
            handles.push(s.spawn(move || -> anyhow::Result<()> {
                let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ (w as u64 + 1));
                for session in (w..o.sessions).step_by(loaders) {
                    let mut left = o.preload;
                    while left > 0 {
                        let n = left.min(100);
                        let batch: Vec<Event> = (0..n)
                            .map(|_| {
                                event(
                                    &mut rng,
                                    session,
                                    seqs[session].fetch_add(1, Ordering::Relaxed),
                                    o.text_bytes,
                                )
                            })
                            .collect();
                        write_wait(&driver, batch)?;
                        left -= n;
                    }
                }
                Ok(())
            }));
        }
        for h in handles {
            h.join()
                .map_err(|_| anyhow::anyhow!("a preload writer panicked"))??;
        }
        Ok(())
    })?;
    let preload_s = began.elapsed().as_secs_f64();
    if let Some(s) = servers.as_mut() {
        s.sample();
    }
    let stats_after_preload = driver.stats();
    let heap_after_preload = heap_mb(&HEAP);

    // AMPHORA_PROFILE=<prefix>: the mixed phase sampled 997 times a second, written as
    // <prefix>.svg (a flamegraph) and <prefix>.txt (the frames most samples were in).
    let profile = std::env::var("AMPHORA_PROFILE").ok();
    let profiler = match &profile {
        Some(_) => Some(crate::profile_start()?),
        None => None,
    };

    // Mixed: writers append, readers read, for a while.
    let stop = Arc::new(Stop::default());
    let until = Duration::from_secs(o.seconds);
    // Each second's writes finished, and the longest of them (µs), by the second it finished in.
    let slots = usize::try_from(o.seconds).unwrap_or(0) + 2;
    let per_second: Arc<Vec<(AtomicU64, AtomicU64)>> = Arc::new(
        (0..slots)
            .map(|_| (AtomicU64::new(0), AtomicU64::new(0)))
            .collect(),
    );
    let mixed = Instant::now();
    let (written_before, cpu_before) = written_and_cpu();
    let count_from = mixed + Duration::from_secs(o.warmup);
    // The most anonymous memory held during the mixed phase, looked at every 100 ms.
    let anon_peak = Arc::new(AtomicU64::new(0));
    let sampler = {
        let (stop, anon_peak) = (stop.clone(), anon_peak.clone());
        std::thread::spawn(move || {
            while !stop.stopped() {
                if let Some(mb) = rss_anon_mb() {
                    anon_peak.fetch_max((mb * 10.0) as u64, Ordering::Relaxed);
                }
                stop.wait_until(Instant::now() + Duration::from_millis(100));
            }
        })
    };
    let written = Arc::new(Shared::new());
    let ready = Arc::new(Ready {
        heap: Mutex::new((0..o.writers).map(|w| Reverse((mixed, w))).collect()),
        wake: Condvar::new(),
    });
    let inflight = Arc::new(AtomicU64::new(0));
    let drained = Arc::new((Mutex::new(()), Condvar::new()));
    let failures = Arc::new(AtomicU64::new(0));
    // Paced: each writer a write every writers/rate seconds, from when it was due (not when the last
    // was answered), so a slow answer can't hide its own wait.
    let interval =
        (o.write_rate > 0).then(|| Duration::from_secs_f64(o.writers as f64 / o.write_rate as f64));
    let reads = std::thread::scope(|s| -> anyhow::Result<Hist> {
        let mut subs = Vec::new();
        for t in 0..o.submitters.max(1) {
            let (driver, seqs, stop, o, per_second, ready, written, inflight, drained, failures) = (
                driver.clone(),
                seqs.clone(),
                stop.clone(),
                &o,
                per_second.clone(),
                ready.clone(),
                written.clone(),
                inflight.clone(),
                drained.clone(),
                failures.clone(),
            );
            subs.push(s.spawn(move || -> anyhow::Result<()> {
                let mut rng = Rng(0xd1b5_4a32_d192_ed03 ^ (t as u64 + 1));
                while let Some((due, w)) = ready.pop(&stop) {
                    let session = rng.below(if o.disjoint {
                        o.sessions / 2
                    } else {
                        o.sessions
                    });
                    let batch: Vec<Event> = (0..o.batch.get())
                        .map(|_| {
                            event(
                                &mut rng,
                                session,
                                seqs[session].fetch_add(1, Ordering::Relaxed),
                                o.text_bytes,
                            )
                        })
                        .collect();
                    let (ready, written, per_second, stop, inflight, drained, failures) = (
                        ready.clone(),
                        written.clone(),
                        per_second.clone(),
                        stop.clone(),
                        inflight.clone(),
                        drained.clone(),
                        failures.clone(),
                    );
                    inflight.fetch_add(1, Ordering::Relaxed);
                    driver.write(
                        batch,
                        Box::new(move |answer| {
                            let now = Instant::now();
                            if answer.is_err() {
                                failures.fetch_add(1, Ordering::Relaxed);
                            }
                            // From when the writer was due: its wait for a submitter and for room
                            // counts, as a client's would.
                            let us = u64::try_from(now.saturating_duration_since(due).as_micros())
                                .unwrap_or(u64::MAX);
                            if now >= count_from {
                                written.record(us);
                            }
                            if let Some((n, most)) = per_second.get(
                                usize::try_from(now.saturating_duration_since(mixed).as_secs())
                                    .unwrap_or(usize::MAX),
                            ) {
                                n.fetch_add(1, Ordering::Relaxed);
                                most.fetch_max(us, Ordering::Relaxed);
                            }
                            // The last answer after the stop wakes the drain below. SeqCst here and on the
                            // stop: either this sees the stop, or the drain sees this answer.
                            let last = inflight.fetch_sub(1, Ordering::SeqCst) == 1;
                            if !stop.stopped() {
                                ready.push(interval.map_or(now, |i| (due + i).max(now)), w);
                            } else if last {
                                let (lock, answered) = &*drained;
                                let _held = lock
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                                answered.notify_all();
                            }
                        }),
                    )?;
                }
                Ok(())
            }));
        }
        let mut rs = Vec::new();
        for r in 0..o.readers {
            let (driver, stop, o) = (driver.clone(), stop.clone(), &o);
            rs.push(s.spawn(move || -> anyhow::Result<Hist> {
                let mut rng = Rng(0x2545_f491_4f6c_dd1d ^ (r as u64 + 1));
                let mut lat = Hist::new();
                while !stop.stopped() {
                    let session = format!(
                        "s-{:06}",
                        if o.disjoint {
                            o.sessions / 2 + rng.below(o.sessions - o.sessions / 2)
                        } else {
                            rng.below(o.sessions)
                        }
                    );
                    let t = Instant::now();
                    driver.history(&session, 50)?;
                    lat.record(u64::try_from(t.elapsed().as_micros()).unwrap_or(u64::MAX));
                }
                Ok(lat)
            }));
        }
        stop.wait_until(Instant::now() + until);
        stop.stop();
        ready.wake.notify_all();
        for h in subs {
            h.join()
                .map_err(|_| anyhow::anyhow!("a submitter panicked"))??;
        }
        let mut reads = Hist::new();
        for h in rs {
            reads.merge(
                &h.join()
                    .map_err(|_| anyhow::anyhow!("a reader panicked"))??,
            );
        }
        Ok(reads)
    })?;
    // What was handed over and not yet answered is waited for (a minute at most): it counts. The
    // last answer wakes this wait.
    {
        let (lock, answered) = &*drained;
        let held = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(
            answered.wait_timeout_while(held, Duration::from_secs(60), |_| {
                inflight.load(Ordering::SeqCst) > 0
            }),
        );
    }
    let unanswered = inflight.load(Ordering::SeqCst);
    let _ = sampler.join();
    let writes = written.hist();
    let stats_after_mixed = driver.stats();
    let (written_after, cpu_after) = written_and_cpu();
    if let (Some(prefix), Some(guard)) = (&profile, profiler) {
        write_profile(prefix, &guard)?;
    }

    // Search: a common word, the rare one, and one none says.
    let mut searches = Hist::new();
    for i in 0..o.searches {
        let word = match i % 3 {
            0 => "quorum",
            1 => RARE,
            _ => NONE,
        };
        let t = Instant::now();
        driver.search(word, 20)?;
        searches.record(u64::try_from(t.elapsed().as_micros()).unwrap_or(u64::MAX));
    }

    // AMPHORA_ANSWERS=<path>: every session's latest page as the database answers it after the
    // mixed phase, with the events written to it (ids e-0 to e-<written - 1>, every write answered),
    // one JSON line a session, for a check against SQLite's answer on the same rows (lane Q5).
    if let Ok(path) = std::env::var("AMPHORA_ANSWERS") {
        use std::io::Write;
        let mut out = std::io::BufWriter::new(std::fs::File::create(&path)?);
        for (session, written) in seqs.iter().enumerate() {
            let session = format!("s-{session:06}");
            let ids = driver.page(&session, 50)?;
            writeln!(
                out,
                "{}",
                serde_json::json!({ "session": session, "written": written.load(Ordering::Relaxed), "ids": ids })
            )?;
        }
        out.flush()?;
    }

    let events_written = writes.n as usize * o.batch.get();
    // Throughput over the seconds counted (after the warmup, before the stop).
    let counted: u64 = per_second
        .iter()
        .skip(usize::try_from(o.warmup).unwrap_or(0))
        .take(usize::try_from(o.seconds.saturating_sub(o.warmup)).unwrap_or(0))
        .map(|(n, _)| n.load(Ordering::Relaxed))
        .sum();
    let counted_s = o.seconds.saturating_sub(o.warmup).max(1) as f64;
    let client_memory = footprint::ProcessMemory::own();
    let server_memory = servers.map(footprint::Servers::finish_summary);
    let total_memory = footprint::totals(
        client_memory,
        footprint::ServerSide::for_target(&o.target, server_memory.as_ref()),
    );
    let report = serde_json::json!({
        "target": o.target,
        "storage": report_storage,
        "groups": report_groups,
        "sessions": o.sessions,
        "preload_events": o.sessions * o.preload,
        "preload_s": preload_s,
        "preload_events_per_s": (o.sessions * o.preload) as f64 / preload_s.max(1e-9),
        "writers": o.writers,
        "submitters": o.submitters,
        "connections": o.connections,
        "queue": o.queue,
        "warmup": o.warmup,
        "failures": failures.load(Ordering::Relaxed),
        "unanswered": unanswered,
        "batch": o.batch.get(),
        "readers": o.readers,
        "seconds": o.seconds,
        "writes": writes.n,
        "events_written": events_written,
        "write_events_per_s": (counted as usize * o.batch.get()) as f64 / counted_s,
        "write_ms": summary(writes),
        "read_ms": summary(reads),
        "search_ms": summary(searches),
        "write_rate": o.write_rate,
        "disjoint": o.disjoint,
        // The mixed phase's: what this process wrote to storage (an in-process store's log and
        // files) and the CPU it used, warmup included.
        "mixed_written_mb": written_before.zip(written_after).map(|(b, a)| (a.saturating_sub(b) as f64 / 1048576.0 * 10.0).round() / 10.0),
        "mixed_cpu_s": cpu_before.zip(cpu_after).map(|(b, a)| ((a - b) * 100.0).round() / 100.0),
        // Cross-engine apples-to-apples OS memory: `total_footprint_peak_mb` and
        // `total_rss_max_mb` equal client peak for embedded targets, sum client + `--server-pids`
        // for external targets, and emit `null` when an external target omits `--server-pids`.
        // `heap_peak_mb` tracks Rust's global allocator only (omitting C `malloc` and servers).
        "rss_max_mb": client_memory.rss_max_mb,
        "footprint_peak_mb": client_memory.footprint_peak_mb,
        "server_memory": server_memory.as_ref().map(footprint::ServerMemory::to_json),
        "total_rss_max_mb": total_memory.rss_max_mb,
        "total_footprint_peak_mb": total_memory.footprint_peak_mb,
        "rss_anon_max_mb": anon_peak.load(Ordering::Relaxed) as f64 / 10.0,
        "heap_peak_mb": heap_mb(&HEAP_PEAK),
        "heap_end_mb": heap_mb(&HEAP),
        "heap_after_preload_mb": heap_after_preload,
        "writes_each_second": per_second.iter().map(|(n, _)| n.load(Ordering::Relaxed)).collect::<Vec<_>>(),
        "longest_write_ms_each_second": per_second.iter().map(|(_, m)| m.load(Ordering::Relaxed) / 1000).collect::<Vec<_>>(),
        "stats_after_preload": stats_after_preload,
        "stats_after_mixed": stats_after_mixed,
    });
    println!("{report}");
    Ok(())
}

/// A sampling profiler (pprof's: a timer signal and backtraces), on Unix only.
#[cfg(unix)]
pub type Profiler = pprof::ProfilerGuard<'static>;
#[cfg(not(unix))]
pub struct Profiler;

/// Samples every thread 997 times a second until the profiler is dropped.
#[cfg(unix)]
pub fn profile_start() -> anyhow::Result<Profiler> {
    Ok(pprof::ProfilerGuardBuilder::default()
        .frequency(997)
        .blocklist(&["libc", "libgcc", "pthread", "vdso"])
        .build()?)
}

#[cfg(not(unix))]
pub fn profile_start() -> anyhow::Result<Profiler> {
    anyhow::bail!("AMPHORA_PROFILE samples with a timer signal: Unix only")
}

#[cfg(not(unix))]
pub fn write_profile(_prefix: &str, _guard: &Profiler) -> anyhow::Result<()> {
    anyhow::bail!("AMPHORA_PROFILE samples with a timer signal: Unix only")
}

/// Writes what `guard` sampled: `<prefix>.svg` (a flamegraph), `<prefix>.txt` (the frames most
/// samples were in) and `<prefix>.folded` (every stack, for any tally after the run).
#[cfg(unix)]
pub fn write_profile(prefix: &str, guard: &Profiler) -> anyhow::Result<()> {
    let report = guard.report().build()?;
    report.flamegraph(std::fs::File::create(format!("{prefix}.svg"))?)?;
    // The frames most samples were in, by leaf and by any frame on the stack: every thread's,
    // then the writer's alone.
    type Counts = std::collections::HashMap<String, usize>;
    let mut threads: Counts = Counts::new();
    let tally = |only: Option<&str>| {
        let (mut leaf, mut any, mut total) = (Counts::new(), Counts::new(), 0usize);
        for (frames, count) in &report.data {
            if only.is_some_and(|t| frames.thread_name != t) {
                continue;
            }
            let count = usize::try_from(*count).unwrap_or(0);
            total += count;
            let names: Vec<String> = frames
                .frames
                .iter()
                .map(|f| f.iter().map(|s| s.name()).next().unwrap_or_default())
                .collect();
            if let Some(first) = names.first() {
                *leaf.entry(first.clone()).or_default() += count;
            }
            let mut seen = std::collections::HashSet::new();
            for n in names {
                if seen.insert(n.clone()) {
                    *any.entry(n).or_default() += count;
                }
            }
        }
        (leaf, any, total)
    };
    for (frames, count) in &report.data {
        *threads.entry(frames.thread_name.clone()).or_default() +=
            usize::try_from(*count).unwrap_or(0);
    }
    let top = |m: Counts, total: usize, n: usize| {
        let mut v: Vec<(String, usize)> = m.into_iter().collect();
        v.sort_by_key(|(_, c)| std::cmp::Reverse(*c));
        v.into_iter()
            .take(n)
            .map(|(k, c)| format!("{:6.2}% {k}", c as f64 * 100.0 / total.max(1) as f64))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let mut out = String::new();
    let all: usize = threads.values().sum();
    out.push_str(&format!("== threads ==\n{}\n\n", top(threads, all, 40)));
    for (title, only) in [("writer", Some("amphora-writer")), ("all", None)] {
        let (leaf, any, total) = tally(only);
        out.push_str(&format!(
            "== {title}: samples {total}, by leaf ==\n{}\n\n== {title}: inclusive ==\n{}\n\n",
            top(leaf, total, 60),
            top(any, total, 150)
        ));
    }
    std::fs::write(format!("{prefix}.txt"), out)?;
    // Every stack, root first, inlined frames each their own, for any tally after the run.
    let mut folded = String::new();
    for (frames, count) in &report.data {
        let mut names: Vec<String> = Vec::new();
        for f in frames.frames.iter().rev() {
            names.extend(f.iter().rev().map(|s| s.name()));
        }
        folded.push_str(&format!(
            "{};{} {count}\n",
            frames.thread_name,
            names.join(";")
        ));
    }
    std::fs::write(format!("{prefix}.folded"), folded)?;
    Ok(())
}
