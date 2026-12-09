//! pgbench over Amphora's SQLite wire (SQLITE-W1): pgbench's schema and its `select_only`,
//! `simple_update` and `tpcb` workloads, each client on its own connection, over TCP
//! ([`SqlClient`]) or the local socket ([`LocalOwnerClient`]), against a spawned `amphora start`.
//! Each client prepares the workload's statements once and runs them by id (protocol 4), `P`
//! requests sent in one write before their answers are read (`--pipeline P`, default 1).
//! Every acknowledged write enters a ledger. After the runs the ledger is checked against the
//! database; then the server is killed (`SIGKILL` on Unix), restarted on its files and checked
//! again: no acknowledged write may be lost (T-T1.3.1). The server's resident set is read from its
//! own metrics endpoint (`--metrics`), the same way on every platform it runs on.
//!
//! One JSON line per run and per check on stdout; a Markdown table on stderr.
//!
//! `cargo run --release -p amphora --example sqlite_wire_bench -- --amphora-bin <amphora>
//! --data <empty folder> (--duration-s S | --ops N) [--clients 1,8,32,64] [--scale 1]
//! [--transport tcp,uds] [--workloads select_only,simple_update,tpcb,select_batch,simple_update_batch]
//! [--protocol v4|v5] [--pipeline 1] [--sqlite-engine versioned|store] [--seed 1]`

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead as _, BufReader, Read, Seek as _, SeekFrom, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, Stdio};
use std::sync::{RwLock, mpsc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use amphora::daemon::{LocalOwnerClient, ServerSpec};
use amphora::database::AnswerBytes as _;
use amphora::serve::{Keys, SqlAnswer, SqlClient, SqlPipe, SqlRequest, Table};
use amphora_api::{Statement, Value};
use anyhow::{Context as _, anyhow, bail, ensure};

/// pgbench's scale: one branch, 10 tellers and 100,000 accounts a scale step
/// (<https://www.postgresql.org/docs/current/pgbench.html>, "-s scale_factor").
pub const ACCOUNTS_PER_BRANCH: i64 = 100_000;
pub const TELLERS_PER_BRANCH: i64 = 10;
/// pgbench's built-in scripts draw `delta` from `random(-5000, 5000)` (pgbench docs, "Built-in
/// Scripts"). Zero is left out: a dropped write of a zero delta would leave every sum unchanged,
/// hiding the loss from the ledger's check.
pub const DELTA_MAX: i64 = 5_000;
/// SQLite's default bound on one statement's parameters, `SQLITE_MAX_VARIABLE_NUMBER`
/// (<https://www.sqlite.org/limits.html>, limit 9): the loader's multi-row inserts stay within it
/// so the same statements run on SQLite 3.54.1.
pub const SQLITE_MAX_VARIABLES: usize = 32_766;

pub const SELECT_ONLY: &str = "SELECT abalance FROM pgbench_accounts WHERE aid = ?1";
pub const UPDATE_ACCOUNT: &str =
    "UPDATE pgbench_accounts SET abalance = abalance + ?1 WHERE aid = ?2";
pub const UPDATE_TELLER: &str =
    "UPDATE pgbench_tellers SET tbalance = tbalance + ?1 WHERE tid = ?2";
pub const UPDATE_BRANCH: &str =
    "UPDATE pgbench_branches SET bbalance = bbalance + ?1 WHERE bid = ?2";
pub const INSERT_HISTORY: &str =
    "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES (?1, ?2, ?3, ?4, ?5)";

pub const SCHEMA: [&str; 4] = [
    "CREATE TABLE pgbench_branches(bid INTEGER PRIMARY KEY, bbalance INTEGER NOT NULL, filler TEXT)",
    "CREATE TABLE pgbench_tellers(tid INTEGER PRIMARY KEY, bid INTEGER NOT NULL, tbalance INTEGER NOT NULL, filler TEXT)",
    "CREATE TABLE pgbench_accounts(aid INTEGER PRIMARY KEY, bid INTEGER NOT NULL, abalance INTEGER NOT NULL, filler TEXT)",
    "CREATE TABLE pgbench_history(tid INTEGER, bid INTEGER, aid INTEGER, delta INTEGER, mtime INTEGER, filler TEXT)",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Tcp,
    Uds,
}

impl Transport {
    pub fn name(self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::Uds => "uds",
        }
    }

    pub fn parse(text: &str) -> anyhow::Result<Self> {
        match text {
            "tcp" => Ok(Self::Tcp),
            "uds" => Ok(Self::Uds),
            other => bail!("unknown transport {other:?}: expected tcp or uds"),
        }
    }
}

/// Which SQLite storage engine `amphora start` serves (`--sqlite-engine`, default `versioned`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqliteEngine {
    Versioned,
    Store,
}

impl SqliteEngine {
    pub fn name(self) -> &'static str {
        match self {
            Self::Versioned => "versioned",
            Self::Store => "store",
        }
    }

    pub fn parse(text: &str) -> anyhow::Result<Self> {
        match text {
            "versioned" => Ok(Self::Versioned),
            "store" => Ok(Self::Store),
            other => bail!("unknown --sqlite-engine {other:?}: expected versioned or store"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Workload {
    SelectOnly,
    SimpleUpdate,
    Tpcb,
    SelectBatch,
    SimpleUpdateBatch,
}

impl Workload {
    pub const ALL: [Self; 3] = [Self::SelectOnly, Self::SimpleUpdate, Self::Tpcb];

    pub fn name(self) -> &'static str {
        match self {
            Self::SelectOnly => "select_only",
            Self::SimpleUpdate => "simple_update",
            Self::Tpcb => "tpcb",
            Self::SelectBatch => "select_batch",
            Self::SimpleUpdateBatch => "simple_update_batch",
        }
    }

    pub fn is_read_only(self) -> bool {
        matches!(self, Self::SelectOnly | Self::SelectBatch)
    }

    pub fn is_batch(self) -> bool {
        matches!(self, Self::SelectBatch | Self::SimpleUpdateBatch)
    }

    pub fn parse(text: &str) -> anyhow::Result<Self> {
        match text {
            "select_only" => Ok(Self::SelectOnly),
            "simple_update" => Ok(Self::SimpleUpdate),
            "tpcb" => Ok(Self::Tpcb),
            "select_batch" => Ok(Self::SelectBatch),
            "simple_update_batch" => Ok(Self::SimpleUpdateBatch),
            other => bail!(
                "unknown workload {other:?}: expected select_only, simple_update, tpcb, \
                 select_batch or simple_update_batch"
            ),
        }
    }
}

/// When a client stops: after a wall-clock span, or after a count of its own operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    For(Duration),
    Ops(u64),
}

/// The scale's row counts: `scale` branches, 10 tellers and 100,000 accounts a branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Scale {
    pub branches: i64,
    pub tellers: i64,
    pub accounts: i64,
}

impl Scale {
    pub fn new(scale: i64) -> anyhow::Result<Self> {
        ensure!(scale >= 1, "--scale is at least 1, got {scale}");
        let tellers = scale
            .checked_mul(TELLERS_PER_BRANCH)
            .ok_or_else(|| anyhow!("--scale {scale} overflows the teller count"))?;
        let accounts = scale
            .checked_mul(ACCOUNTS_PER_BRANCH)
            .ok_or_else(|| anyhow!("--scale {scale} overflows the account count"))?;
        Ok(Self {
            branches: scale,
            tellers,
            accounts,
        })
    }
}

/// SplitMix64 (Steele, Lea, Flood, "Fast splittable pseudorandom number generators", OOPSLA 2014):
/// one seeded stream per client, so a run's operations replay exactly.
#[derive(Debug, Clone)]
pub struct SplitMix64(u64);

impl SplitMix64 {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    /// Stream `index`'s seed among a run's streams seeded `seed`: the stream's `index`-th output
    /// (from 0), mixed, never its raw state, so no stream is another shifted by a few draws.
    pub fn seed_of(seed: u64, index: usize) -> u64 {
        let mut streams = Self::new(seed);
        let mut out = streams.next_u64();
        for _ in 0..index {
            out = streams.next_u64();
        }
        out
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ z.wrapping_shr(30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ z.wrapping_shr(27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ z.wrapping_shr(31)
    }

    /// Uniform in `1..=n` by Lemire's multiply-shift ("Fast Random Integer Generation in an
    /// Interval", ACM TOMACS 2019), whose bias is at most `n / 2^64`.
    pub fn one_to(&mut self, n: i64) -> anyhow::Result<i64> {
        let span = u64::try_from(n).context("a draw's bound is positive")?;
        ensure!(span >= 1, "a draw's bound is positive, got {n}");
        let wide = u128::from(self.next_u64()).wrapping_mul(u128::from(span));
        let below = u64::try_from(wide.wrapping_shr(64)).context("a draw past 64 bits")?;
        i64::try_from(below)
            .ok()
            .and_then(|b| b.checked_add(1))
            .ok_or_else(|| anyhow!("a draw past i64"))
    }

    /// A non-zero delta in `-DELTA_MAX..=DELTA_MAX`.
    pub fn delta(&mut self) -> anyhow::Result<i64> {
        let magnitude = self.one_to(DELTA_MAX)?;
        Ok(if self.next_u64() & 1 == 0 {
            magnitude
        } else {
            magnitude.checked_neg().unwrap_or(magnitude)
        })
    }
}

/// Latencies in nanoseconds in HdrHistogram's log-linear buckets (<http://hdrhistogram.org>):
/// each power of two split into `2^SUB_BITS` linear buckets, so each reported quantile is within
/// `2^-SUB_BITS` (0.78%) above a recorded value, finer than the run-to-run spread a benchmark on a
/// shared host resolves. Fixed memory: one counter a bucket, whatever the run's length.
#[derive(Debug, Clone)]
pub struct Histogram {
    counts: Vec<u64>,
    total: u64,
    max: u64,
}

const SUB_BITS: u32 = 7;

fn bucket_of(v: u64) -> usize {
    let msb = u64::BITS
        .saturating_sub(1)
        .saturating_sub(v.leading_zeros());
    if msb <= SUB_BITS {
        return usize::try_from(v).unwrap_or(usize::MAX);
    }
    let shift = msb.saturating_sub(SUB_BITS);
    let top = v.wrapping_shr(shift);
    let index = u64::from(shift).wrapping_shl(SUB_BITS).saturating_add(top);
    usize::try_from(index).unwrap_or(usize::MAX)
}

fn bucket_high(index: usize) -> u64 {
    let i = u64::try_from(index).unwrap_or(u64::MAX);
    if i < 2u64.saturating_pow(SUB_BITS.saturating_add(1)) {
        return i;
    }
    let shift = i.wrapping_shr(SUB_BITS).saturating_sub(1);
    let top = i.saturating_sub(shift.wrapping_shl(SUB_BITS));
    let shift = u32::try_from(shift).unwrap_or(u32::MAX);
    let high = u128::from(top)
        .saturating_add(1)
        .checked_shl(shift)
        .map_or(u128::MAX, |h| h.saturating_sub(1));
    u64::try_from(high).unwrap_or(u64::MAX)
}

impl Default for Histogram {
    fn default() -> Self {
        Self::new()
    }
}

impl Histogram {
    pub fn new() -> Self {
        let len = bucket_of(u64::MAX).saturating_add(1);
        Self {
            counts: vec![0; len],
            total: 0,
            max: 0,
        }
    }

    pub fn record(&mut self, nanos: u64) {
        if let Some(c) = self.counts.get_mut(bucket_of(nanos)) {
            *c = c.saturating_add(1);
            self.total = self.total.saturating_add(1);
            self.max = self.max.max(nanos);
        }
    }

    pub fn merge(&mut self, other: &Self) {
        for (mine, theirs) in self.counts.iter_mut().zip(&other.counts) {
            *mine = mine.saturating_add(*theirs);
        }
        self.total = self.total.saturating_add(other.total);
        self.max = self.max.max(other.max);
    }

    pub fn count(&self) -> u64 {
        self.total
    }

    pub fn max(&self) -> u64 {
        self.max
    }

    /// The value at `per_10k / 10,000` of the recorded count (nearest rank), in nanoseconds.
    pub fn quantile(&self, per_10k: u64) -> u64 {
        if self.total == 0 {
            return 0;
        }
        let wanted = u128::from(self.total)
            .saturating_mul(u128::from(per_10k))
            .saturating_add(9_999)
            .checked_div(10_000)
            .unwrap_or(0)
            .max(1);
        let mut seen = 0u128;
        for (index, count) in self.counts.iter().enumerate() {
            seen = seen.saturating_add(u128::from(*count));
            if seen >= wanted {
                return bucket_high(index).min(self.max);
            }
        }
        self.max
    }
}

/// What the acknowledged writes add up to: each account's, teller's and branch's sum of deltas,
/// and the history rows they inserted. `uncertain` counts writes whose outcome the client never
/// learned (a cut connection, a timeout): with any, the ledger can't be exact.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Ledger {
    pub accounts: HashMap<i64, i64>,
    pub tellers: HashMap<i64, i64>,
    pub branches: HashMap<i64, i64>,
    pub history_rows: u64,
    pub history_delta: i64,
    pub acked_writes: u64,
    pub uncertain: u64,
}

fn credit(map: &mut HashMap<i64, i64>, key: i64, delta: i64) -> anyhow::Result<()> {
    let sum = map.entry(key).or_insert(0);
    *sum = sum
        .checked_add(delta)
        .ok_or_else(|| anyhow!("the ledger's sum for {key} overflows"))?;
    Ok(())
}

impl Ledger {
    pub fn merge(&mut self, other: &Self) -> anyhow::Result<()> {
        for (map, theirs) in [
            (&mut self.accounts, &other.accounts),
            (&mut self.tellers, &other.tellers),
            (&mut self.branches, &other.branches),
        ] {
            for (&key, &delta) in theirs {
                credit(map, key, delta)?;
            }
        }
        self.history_rows = self.history_rows.saturating_add(other.history_rows);
        self.history_delta = self
            .history_delta
            .checked_add(other.history_delta)
            .ok_or_else(|| anyhow!("the ledger's history sum overflows"))?;
        self.acked_writes = self.acked_writes.saturating_add(other.acked_writes);
        self.uncertain = self.uncertain.saturating_add(other.uncertain);
        Ok(())
    }
}

/// Where the database disagrees with the ledger of acknowledged writes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Mismatch {
    #[error("account {id}: balance {found}, its acknowledged deltas sum to {expected}")]
    Account { id: i64, expected: i64, found: i64 },
    #[error("teller {id}: balance {found}, its acknowledged deltas sum to {expected}")]
    Teller { id: i64, expected: i64, found: i64 },
    #[error("branch {id}: balance {found}, its acknowledged deltas sum to {expected}")]
    Branch { id: i64, expected: i64, found: i64 },
    #[error(
        "history: {found_rows} rows summing {found_delta}, acknowledged {expected_rows} summing {expected_delta}"
    )]
    History {
        expected_rows: u64,
        found_rows: u64,
        expected_delta: i64,
        found_delta: i64,
    },
    #[error("{table}: {found} rows, the scale loads {expected}")]
    Rows {
        table: &'static str,
        expected: i64,
        found: i64,
    },
}

/// How long a starting server may take to say it is serving: the daemon's own bound on opening and
/// recovering its database at startup (`STARTUP_OPEN_BUDGET`, daemon.rs: 20 times the slowest open
/// measured, 5,856 ms over 200 runs at host loads 19 to 39), or its request deadline when longer.
const READY_BUDGET: Duration = Duration::from_secs(120);

/// A spawned child process, killed and waited for when dropped, so no error path leaves it running.
struct ChildGuard(Option<Child>);

impl ChildGuard {
    /// Kills the child and waits for it to end.
    fn kill(&mut self) -> anyhow::Result<()> {
        if let Some(mut child) = self.0.take() {
            child.kill().context("killing the server")?;
            child.wait().context("waiting for the killed server")?;
        }
        Ok(())
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Diagnostic byte budget for echoing a failed server's stderr log: one standard library I/O
/// buffer (`std::io::BufReader`'s default capacity), so normal startup errors echo in full while
/// runaway logs stay bounded in bytes rather than an arbitrary line count.
pub fn log_tail_byte_cap() -> usize {
    BufReader::new(std::io::empty()).capacity().max(1)
}

/// Maximum byte length of a local (`AF_UNIX`) socket path on this OS, derived directly from the
/// OS's `sockaddr_un.sun_path` capacity via [`socket2::SockAddr::unix`].
pub fn max_local_socket_path_bytes() -> usize {
    let mut lo = 0usize;
    let mut hi = std::mem::size_of::<socket2::SockAddrStorage>();
    let probe = vec![b'a'; hi];
    let probe = std::str::from_utf8(&probe).unwrap_or("");
    while lo < hi {
        let mid = lo.saturating_add(hi.saturating_sub(lo).div_ceil(2));
        if probe
            .get(..mid)
            .is_some_and(|s| socket2::SockAddr::unix(Path::new(s)).is_ok())
        {
            lo = mid;
        } else {
            hi = mid.saturating_sub(1);
        }
    }
    lo
}

/// Reads the trailing diagnostic bytes of `log` within [`log_tail_byte_cap`], checking the byte
/// immediately preceding the retained window so a complete line landing on the exact cap boundary
/// is preserved while a genuinely partial leading line is skipped to the next newline.
pub fn read_log_tail(log: &Path) -> String {
    let Ok(mut file) = std::fs::File::open(log) else {
        return String::new();
    };
    let cap = log_tail_byte_cap();
    let cap_u64 = u64::try_from(cap).unwrap_or(u64::MAX);
    let mut read_limit = cap_u64;
    let mut truncated = false;
    if let Ok(meta) = file.metadata() {
        let len = meta.len();
        if len > cap_u64
            && let Some(window) = cap_u64.checked_add(1)
            && file
                .seek(SeekFrom::Start(len.saturating_sub(window)))
                .is_ok()
        {
            read_limit = window;
            truncated = true;
        }
    }
    let mut raw = Vec::new();
    if file.take(read_limit).read_to_end(&mut raw).is_err() {
        return String::new();
    }
    if truncated {
        let Some((&preceding, tail_bytes)) = raw.split_first() else {
            return String::new();
        };
        let text = String::from_utf8_lossy(tail_bytes);
        let trimmed = text.trim_end_matches(['\r', '\n']);
        if preceding != b'\n'
            && let Some((_, rest)) = trimmed.split_once('\n')
            && !rest.is_empty()
        {
            return rest.to_owned();
        }
        return trimmed.to_owned();
    }
    let text = String::from_utf8_lossy(&raw);
    text.trim_end_matches(['\r', '\n']).to_owned()
}

/// A spawned `amphora start`, killed when dropped. Started with the PostgreSQL listener off, the
/// native `Q` listener and the metrics endpoint on ephemeral loopback ports, and an optional local
/// owner socket in its data folder (disabled with `--local off` when only TCP is used).
pub struct Server {
    child: ChildGuard,
    bin: PathBuf,
    data: PathBuf,
    engine: SqliteEngine,
    native: SocketAddr,
    metrics: SocketAddr,
    local: Option<PathBuf>,
    keys: Keys,
    deadline: Duration,
}

/// The value of the unlabelled gauge `name` in a Prometheus text exposition (version 0.0.4:
/// `name value` on its own line), an unsigned integer.
pub fn gauge(exposition: &str, name: &str) -> anyhow::Result<u64> {
    let mut found = None;
    for line in exposition.lines() {
        let Some(value) = line
            .strip_prefix(name)
            .and_then(|rest| rest.strip_prefix(' '))
        else {
            continue;
        };
        ensure!(found.is_none(), "{name} appears twice");
        found = Some(
            value
                .trim()
                .parse::<u64>()
                .with_context(|| format!("{name}'s value {value:?}"))?,
        );
    }
    found.ok_or_else(|| anyhow!("no {name} in the server's metrics"))
}

/// The body of an HTTP/1.x `200` answer read to the connection's close (RFC 9112): the head ends
/// at the first empty line (section 2.1), its status line opens with `HTTP/1.` and a digit
/// (section 2.3), and the body is the rest whole. A body framed by `Transfer-Encoding` is refused,
/// and a `Content-Length` must count it (section 6.3).
pub fn ok_body(answer: &str) -> anyhow::Result<&str> {
    let (head, body) = answer
        .split_once("\r\n\r\n")
        .ok_or_else(|| anyhow!("an HTTP answer without the end of its head"))?;
    let mut fields = head.split("\r\n");
    let status = fields.next().unwrap_or("");
    let mut parts = status.split(' ');
    let version = parts.next().and_then(|v| v.strip_prefix("HTTP/1."));
    ensure!(
        version.is_some_and(|minor| minor.len() == 1 && minor.bytes().all(|b| b.is_ascii_digit()))
            && parts.next() == Some("200"),
        "the metrics endpoint answered {status:?}"
    );
    for field in fields {
        let (name, value) = field
            .split_once(':')
            .ok_or_else(|| anyhow!("a header field without a colon: {field:?}"))?;
        ensure!(
            !name.eq_ignore_ascii_case("transfer-encoding"),
            "a body framed by Transfer-Encoding {value:?}"
        );
        if name.eq_ignore_ascii_case("content-length") {
            let length: usize = value
                .trim()
                .parse()
                .with_context(|| format!("Content-Length {value:?}"))?;
            ensure!(
                length == body.len(),
                "Content-Length {length} beside a body of {} bytes",
                body.len()
            );
        }
    }
    Ok(body)
}

/// The server's stderr, copied to `log` line by line; its `amphora: serving ..` line also sent to
/// `ready` (a channel of one, so the copy never waits on a reader that has gone).
fn copy_stderr(stderr: impl Read, log: &Path, ready: &mpsc::SyncSender<String>) {
    let Ok(mut file) = std::fs::File::create(log) else {
        return;
    };
    for line in BufReader::new(stderr).lines() {
        let Ok(line) = line else {
            return;
        };
        if line.starts_with("amphora: serving ") {
            let _ = ready.try_send(line.clone());
        }
        if writeln!(file, "{line}").is_err() {
            return;
        }
    }
}

impl Server {
    pub fn start(bin: &Path, data: &Path) -> anyhow::Result<Self> {
        Self::start_with(bin, data, SqliteEngine::Versioned, true)
    }

    pub fn start_with(
        bin: &Path,
        data: &Path,
        engine: SqliteEngine,
        local_socket: bool,
    ) -> anyhow::Result<Self> {
        let local = if local_socket {
            let local_path = data.join("amphora.sock");
            if socket2::SockAddr::unix(&local_path).is_err() {
                let limit = max_local_socket_path_bytes();
                let actual = local_path.as_os_str().as_encoded_bytes().len();
                bail!(
                    "local socket path {} is {actual} bytes, exceeding this OS's AF_UNIX \
                     sun_path limit of {limit} bytes; use a shorter --data path or --transport tcp",
                    local_path.display()
                );
            }
            Some(local_path)
        } else {
            None
        };
        std::fs::create_dir_all(data)
            .with_context(|| format!("creating the data folder {}", data.display()))?;
        // The client waits on a request as long as the server's own default deadline does.
        let deadline = ServerSpec::local(data.to_path_buf()).deadline;
        let mut cmd = Command::new(bin);
        cmd.arg("start").arg("--data").arg(data);
        // Exercise `amphora start`'s real default (`versioned`) without passing `--sqlite-engine`;
        // pass the flag only when explicitly requesting `store` for A/B comparisons.
        if engine == SqliteEngine::Store {
            cmd.args(["--sqlite-engine", engine.name()]);
        }
        cmd.args([
            "--pg",
            "off",
            "--listen",
            "127.0.0.1:0",
            "--metrics",
            "127.0.0.1:0",
            "--local",
        ]);
        match &local {
            Some(local_path) => {
                cmd.arg(local_path);
            }
            None => {
                cmd.arg("off");
            }
        }
        let mut child = ChildGuard(Some(
            cmd.stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .with_context(|| format!("spawning {} start", bin.display()))?,
        ));
        let stderr = child
            .0
            .as_mut()
            .and_then(|c| c.stderr.take())
            .ok_or_else(|| anyhow!("the server's stderr was not piped"))?;
        let log = data.join("server.log");
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let log_for_copy = log.clone();
        let copy_handle = std::thread::Builder::new()
            .name("amphora-stderr".to_owned())
            .spawn(move || copy_stderr(stderr, &log_for_copy, &ready_tx))
            .context("spawning the server's stderr copier")?;
        let line = match ready_rx.recv_timeout(deadline.max(READY_BUDGET)) {
            Ok(line) => line,
            Err(why) => {
                let _ = child.kill();
                let _ = copy_handle.join();
                let tail = read_log_tail(&log);
                if tail.is_empty() {
                    bail!(
                        "the server never said it was serving ({why}); its log {} is empty",
                        log.display()
                    );
                }
                bail!(
                    "the server never said it was serving ({why}); tail of {}:\n{tail}",
                    log.display()
                );
            }
        };
        let (mut native, mut metrics) = (None, None);
        for field in line.split_whitespace() {
            if let Some(addr) = field.strip_prefix("native=") {
                native = Some(addr.parse::<SocketAddr>().context("the native address")?);
            } else if let Some(addr) = field.strip_prefix("metrics=") {
                metrics = Some(addr.parse::<SocketAddr>().context("the metrics address")?);
            }
        }
        let (Some(native), Some(metrics)) = (native, metrics) else {
            bail!("the server's ready line names no native listener or metrics endpoint: {line}");
        };
        let actual = if data.join("state.db-versioned").is_dir() {
            SqliteEngine::Versioned
        } else {
            SqliteEngine::Store
        };
        ensure!(
            actual == engine,
            "requested engine {}, but {} served {}",
            engine.name(),
            bin.display(),
            actual.name()
        );
        let mut secret =
            std::fs::read(data.join("secret")).context("reading the server's cluster secret")?;
        while secret.last().is_some_and(u8::is_ascii_whitespace) {
            secret.pop();
        }
        Ok(Self {
            child,
            bin: bin.to_path_buf(),
            data: data.to_path_buf(),
            engine: actual,
            native,
            metrics,
            local,
            keys: Keys::plain(secret),
            deadline,
        })
    }

    pub fn engine(&self) -> SqliteEngine {
        self.engine
    }

    pub fn connect(&self, transport: Transport) -> anyhow::Result<Client> {
        self.connect_version(transport, amphora::serve::SQL_VERSION)
    }

    pub fn connect_version(
        &self,
        transport: Transport,
        max_version: u32,
    ) -> anyhow::Result<Client> {
        match transport {
            Transport::Tcp => SqlClient::connect_version(
                &self.native.to_string(),
                &self.keys,
                self.deadline,
                max_version,
            )
            .map(|c| Client::Tcp(Box::new(c))),
            Transport::Uds => {
                let local = self.local.as_ref().ok_or_else(|| {
                    anyhow!(
                        "the server was started with --local off; local UDS transport is disabled"
                    )
                })?;
                LocalOwnerClient::connect_version(local, self.deadline, max_version)
                    .map(|c| Client::Uds(Box::new(c)))
            }
        }
    }

    /// The server's resident set in bytes as it reports it, `amphora_daemon_memory_resident_bytes`
    /// (metrics_http.rs), from one `GET /metrics`: an answer of at most the API's result bound,
    /// each step within the server's request deadline.
    pub fn rss_bytes(&self) -> anyhow::Result<u64> {
        let mut stream = TcpStream::connect_timeout(&self.metrics, self.deadline)
            .context("connecting to the server's metrics endpoint")?;
        stream.set_read_timeout(Some(self.deadline))?;
        stream.set_write_timeout(Some(self.deadline))?;
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")?;
        let mut answer = Vec::new();
        stream
            .take(u64::try_from(amphora_api::RESULT_MAX)?.saturating_add(1))
            .read_to_end(&mut answer)
            .context("reading the server's metrics")?;
        ensure!(
            answer.len() <= amphora_api::RESULT_MAX,
            "a metrics answer past {} bytes",
            amphora_api::RESULT_MAX
        );
        let answer = String::from_utf8(answer).context("the server's metrics")?;
        gauge(ok_body(&answer)?, "amphora_daemon_memory_resident_bytes")
    }

    /// Kills the server without warning (`SIGKILL` on Unix), waits for it to end, and starts it
    /// again on the same files: what was acknowledged before the kill must still be there.
    pub fn kill_and_restart(mut self) -> anyhow::Result<Self> {
        self.child.kill()?;
        Self::start_with(&self.bin, &self.data, self.engine, self.local.is_some())
    }
}

/// One connection, over either transport.
pub enum Client {
    Tcp(Box<SqlClient>),
    Uds(Box<LocalOwnerClient>),
}

impl Client {
    pub fn write(&mut self, statements: Vec<Statement>) -> anyhow::Result<Vec<Table>> {
        match self {
            Self::Tcp(c) => c.write(statements),
            Self::Uds(c) => c.write(statements),
        }
    }

    pub fn read(&mut self, statement: Statement) -> anyhow::Result<Table> {
        match self {
            Self::Tcp(c) => c.read(statement),
            Self::Uds(c) => c.read(statement),
        }
    }

    /// The connection's protocol requests: prepared statements, pipelines, and batches.
    pub fn pipe(&mut self) -> &mut dyn SqlPipe {
        match self {
            Self::Tcp(c) => c.as_mut(),
            Self::Uds(c) => c.as_mut(),
        }
    }

    /// The SQL wire protocol version agreed during `Hello`.
    pub fn agreed_version(&self) -> u32 {
        match self {
            Self::Tcp(c) => c.agreed_version(),
            Self::Uds(c) => c.agreed_version(),
        }
    }
}

pub fn statement(sql: &str, params: Vec<Value>) -> Statement {
    Statement {
        sql: sql.to_owned(),
        params,
    }
}

/// Loads `rows` rows of bound values (made by `values`) with `head` and one `tuple` a row. An
/// insert binds at most the smaller of SQLite's parameter bound and the wire's (one statement's
/// parameters are bounded at `amphora_api::TX_MAX`, transport/bounded.rs); a write carries at most
/// `TX_MAX` inserts, each write one transaction.
fn load(
    client: &mut Client,
    head: &str,
    tuple: &str,
    rows: i64,
    values: impl Fn(i64) -> Vec<Value>,
) -> anyhow::Result<()> {
    let width = values(1).len().max(1);
    let per_insert = amphora_api::TX_MAX
        .min(SQLITE_MAX_VARIABLES)
        .checked_div(width)
        .unwrap_or(1)
        .max(1);
    let per_insert = i64::try_from(per_insert).context("rows an insert")?;
    let mut batch = Vec::new();
    let mut first = 1i64;
    while first <= rows {
        let last = first.saturating_add(per_insert.saturating_sub(1)).min(rows);
        let mut sql = String::from(head);
        let mut params = Vec::new();
        let mut id = first;
        while id <= last {
            if id > first {
                sql.push_str(", ");
            }
            sql.push_str(tuple);
            params.extend(values(id));
            id = id.saturating_add(1);
        }
        batch.push(statement(&sql, params));
        if batch.len() >= amphora_api::TX_MAX {
            client
                .write(std::mem::take(&mut batch))
                .with_context(|| format!("loading rows up to {last}: {head}"))?;
        }
        first = last.saturating_add(1);
    }
    if !batch.is_empty() {
        client
            .write(batch)
            .with_context(|| format!("loading the last rows: {head}"))?;
    }
    Ok(())
}

/// Creates pgbench's four tables and fills them for `scale`: every balance 0, history empty.
pub fn init(client: &mut Client, scale: Scale) -> anyhow::Result<()> {
    client
        .write(
            SCHEMA
                .iter()
                .map(|sql| statement(sql, Vec::new()))
                .collect(),
        )
        .context("creating pgbench's tables")?;
    load(
        client,
        "INSERT INTO pgbench_branches(bid, bbalance, filler) VALUES ",
        "(?, 0, '')",
        scale.branches,
        |bid| vec![Value::Integer(bid)],
    )?;
    load(
        client,
        "INSERT INTO pgbench_tellers(tid, bid, tbalance, filler) VALUES ",
        "(?, ?, 0, '')",
        scale.tellers,
        |tid| {
            let bid = tid
                .saturating_sub(1)
                .checked_div(TELLERS_PER_BRANCH)
                .unwrap_or(0)
                .saturating_add(1);
            vec![Value::Integer(tid), Value::Integer(bid)]
        },
    )?;
    load(
        client,
        "INSERT INTO pgbench_accounts(aid, bid, abalance, filler) VALUES ",
        "(?, ?, 0, '')",
        scale.accounts,
        |aid| {
            let bid = aid
                .saturating_sub(1)
                .checked_div(ACCOUNTS_PER_BRANCH)
                .unwrap_or(0)
                .saturating_add(1);
            vec![Value::Integer(aid), Value::Integer(bid)]
        },
    )
}

/// The integer at `row`, `column`; an aggregate's `NULL` (a `SUM` of no rows) as 0.
fn integer(table: &Table, row: usize, column: usize) -> anyhow::Result<i64> {
    match table.rows.get(row).and_then(|r| r.get(column)) {
        Some(Value::Null) => Ok(0),
        _ => non_null_integer(table, row, column),
    }
}

/// The integer at `row`, `column` of a `NOT NULL` column (a key, a balance): `NULL` is an error.
fn non_null_integer(table: &Table, row: usize, column: usize) -> anyhow::Result<i64> {
    match table.rows.get(row).and_then(|r| r.get(column)) {
        Some(Value::Integer(v)) => Ok(*v),
        other => bail!("expected an integer at row {row} column {column}, got {other:?}"),
    }
}

/// The most rows of `columns` named columns, each row holding `payload` bytes of text and blobs,
/// that one read's answer holds within the API's result bound as the server counts an answer
/// (`AnswerBytes`, serve.rs): its list of one table and the table's column names once
/// (`run_native_sql_tables`, daemon.rs), then for each row its values twice inline (the row's
/// slots and each value's own size) and its payload, beside the slots of the table's list of
/// rows. The server pushes each row onto `Vec::new()`, which takes its first push's slots
/// (`RawVec`'s `MIN_NON_ZERO_CAP`, measured here on a first row added to an empty list) and
/// doubles when full.
pub fn rows_per_answer(columns: &[&str], payload: usize) -> anyhow::Result<i64> {
    let answer = vec![Table {
        columns: columns.iter().map(|name| (*name).to_owned()).collect(),
        rows: Vec::new(),
        affected: 0,
        last_insert_rowid: 0,
    }];
    let room = amphora_api::RESULT_MAX
        .checked_sub(answer.answer_bytes())
        .ok_or_else(|| anyhow!("column names past the result bound"))?;
    let row = std::mem::size_of::<Value>()
        .checked_mul(columns.len())
        .and_then(|values| values.checked_mul(2))
        .and_then(|values| values.checked_add(payload))
        .ok_or_else(|| anyhow!("a row's answer bytes past usize"))?;
    let slot = std::mem::size_of::<Vec<Value>>();
    let mut list: Vec<Vec<Value>> = Vec::new();
    list.extend([Vec::new()]);
    let first = list.capacity();
    let fits = |rows: usize| {
        rows.checked_next_power_of_two()
            .map(|slots| slots.max(first))
            .and_then(|slots| slots.checked_mul(slot))
            .and_then(|slots| rows.checked_mul(row)?.checked_add(slots))
            .is_some_and(|bytes| bytes <= room)
    };
    // Both the rows' bytes and their list's slots rise with the rows, so `fits` holds up to the
    // answer and never past it, and no more rows than `room / slot` fit: a binary search between.
    let mut most = 0usize;
    let mut past = room
        .checked_div(slot)
        .and_then(|rows| rows.checked_add(1))
        .ok_or_else(|| anyhow!("rows past usize"))?;
    while let Some(mid) = past
        .checked_sub(most)
        .filter(|span| *span > 1)
        .and_then(|span| most.checked_add(span.checked_div(2)?))
    {
        if fits(mid) {
            most = mid;
        } else {
            past = mid;
        }
    }
    ensure!(
        most >= 1,
        "a row of {payload} payload bytes passes the result bound"
    );
    i64::try_from(most).context("rows an answer")
}

/// Reads `sql`'s rows a page of `page` at a time, in order of an integer key in column 0: `sql`
/// takes the last key read as `?1` and the page's size as `?2`, and is written
/// `... WHERE key > ?1 ... ORDER BY key LIMIT ?2`. `each` sees every row once. At most `rows_max`
/// rows are read, a row past them refused before `each` sees it, as is a key that doesn't rise;
/// the rows read are counted.
pub fn keyset(
    client: &mut Client,
    sql: &str,
    page: i64,
    rows_max: i64,
    mut each: impl FnMut(&Table, usize) -> anyhow::Result<()>,
) -> anyhow::Result<i64> {
    ensure!(page >= 1, "a page holds at least one row, got {page}");
    ensure!(rows_max >= 0, "a read of at most {rows_max} rows");
    let pages = rows_max
        .checked_div(page)
        .and_then(|p| p.checked_add(1))
        .ok_or_else(|| anyhow!("page count past i64"))?;
    let mut after = i64::MIN;
    let mut seen = 0i64;
    for _ in 0..pages {
        let table = client.read(statement(
            sql,
            vec![Value::Integer(after), Value::Integer(page)],
        ))?;
        for row in 0..table.rows.len() {
            ensure!(seen < rows_max, "{sql}: more than {rows_max} rows");
            let key = non_null_integer(&table, row, 0)?;
            ensure!(
                seen == 0 || key > after,
                "key {key} after {after}: the keys must rise"
            );
            each(&table, row)?;
            after = key;
            seen = seen
                .checked_add(1)
                .ok_or_else(|| anyhow!("rows past i64"))?;
        }
        if i64::try_from(table.rows.len()).is_ok_and(|n| n < page) {
            return Ok(seen);
        }
    }
    bail!("{sql}: more than {rows_max} rows")
}

/// Each id's balance where it isn't 0, a page an answer, of a table of at most `rows_max` rows.
fn balances(
    client: &mut Client,
    sql: &str,
    columns: &[&str],
    rows_max: i64,
) -> anyhow::Result<BTreeMap<i64, i64>> {
    let mut out = BTreeMap::new();
    keyset(
        client,
        sql,
        rows_per_answer(columns, 0)?,
        rows_max,
        |table, row| {
            out.insert(
                non_null_integer(table, row, 0)?,
                non_null_integer(table, row, 1)?,
            );
            Ok(())
        },
    )?;
    Ok(out)
}

/// `table`'s rows, checked against the `expected` the scale loaded.
fn count_rows(
    client: &mut Client,
    table: &'static str,
    expected: i64,
    out: &mut Vec<Mismatch>,
) -> anyhow::Result<i64> {
    let found = integer(
        &client.read(statement(
            &format!("SELECT COUNT(*) FROM {table}"),
            Vec::new(),
        ))?,
        0,
        0,
    )?;
    if found != expected {
        out.push(Mismatch::Rows {
            table,
            expected,
            found,
        });
    }
    Ok(found)
}

fn compare(
    expected: &HashMap<i64, i64>,
    found: &BTreeMap<i64, i64>,
    mismatch: fn(i64, i64, i64) -> Mismatch,
    out: &mut Vec<Mismatch>,
) {
    let mut ids: Vec<i64> = expected
        .iter()
        .filter(|(_, sum)| **sum != 0)
        .map(|(id, _)| *id)
        .chain(found.keys().copied())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    for id in ids {
        let want = expected.get(&id).copied().unwrap_or(0);
        let got = found.get(&id).copied().unwrap_or(0);
        if want != got {
            out.push(mismatch(id, want, got));
        }
    }
}

/// Every way the database disagrees with `ledger` and with `scale`'s rows; empty when every
/// acknowledged write is there, nothing else moved a balance, and every loaded row is there.
pub fn verify(client: &mut Client, ledger: &Ledger, scale: Scale) -> anyhow::Result<Vec<Mismatch>> {
    let mut out = Vec::new();
    let rows = count_rows(client, "pgbench_accounts", scale.accounts, &mut out)?;
    let accounts = balances(
        client,
        "SELECT aid, abalance FROM pgbench_accounts WHERE aid > ?1 AND abalance <> 0 \
         ORDER BY aid LIMIT ?2",
        &["aid", "abalance"],
        rows,
    )?;
    compare(
        &ledger.accounts,
        &accounts,
        |id, expected, found| Mismatch::Account {
            id,
            expected,
            found,
        },
        &mut out,
    );
    let rows = count_rows(client, "pgbench_tellers", scale.tellers, &mut out)?;
    let tellers = balances(
        client,
        "SELECT tid, tbalance FROM pgbench_tellers WHERE tid > ?1 AND tbalance <> 0 \
         ORDER BY tid LIMIT ?2",
        &["tid", "tbalance"],
        rows,
    )?;
    compare(
        &ledger.tellers,
        &tellers,
        |id, expected, found| Mismatch::Teller {
            id,
            expected,
            found,
        },
        &mut out,
    );
    let rows = count_rows(client, "pgbench_branches", scale.branches, &mut out)?;
    let branches = balances(
        client,
        "SELECT bid, bbalance FROM pgbench_branches WHERE bid > ?1 AND bbalance <> 0 \
         ORDER BY bid LIMIT ?2",
        &["bid", "bbalance"],
        rows,
    )?;
    compare(
        &ledger.branches,
        &branches,
        |id, expected, found| Mismatch::Branch {
            id,
            expected,
            found,
        },
        &mut out,
    );
    let history = client.read(statement(
        "SELECT COUNT(*), SUM(delta) FROM pgbench_history",
        Vec::new(),
    ))?;
    let found_rows = u64::try_from(integer(&history, 0, 0)?).context("history row count")?;
    let found_delta = integer(&history, 0, 1)?;
    if found_rows != ledger.history_rows || found_delta != ledger.history_delta {
        out.push(Mismatch::History {
            expected_rows: ledger.history_rows,
            found_rows,
            expected_delta: ledger.history_delta,
            found_delta,
        });
    }
    Ok(out)
}

/// One run: a workload over a transport by `clients` connections until `stop`.
#[derive(Debug, Clone, Copy)]
pub struct RunSpec {
    pub workload: Workload,
    pub transport: Transport,
    pub clients: usize,
    /// The requests a client sends in one write before reading their answers (at least 1).
    pub pipeline: usize,
    pub stop: Stop,
    pub scale: Scale,
    pub seed: u64,
}

#[derive(Debug, Clone)]
pub struct RunResult {
    pub engine: SqliteEngine,
    pub spec: RunSpec,
    /// SQL wire protocol version actually negotiated on the wire during `Hello`.
    pub protocol_version: u32,
    pub ops: u64,
    pub errors: u64,
    pub first_error: Option<String>,
    pub elapsed: Duration,
    pub latency: Histogram,
    pub ledger: Ledger,
    /// The sum of the balances the reads returned: consumed so no read is skipped unseen.
    pub read_sum: i64,
    pub server_rss_bytes: u64,
}

impl RunResult {
    pub fn per_second(&self) -> f64 {
        let secs = self.elapsed.as_secs_f64();
        if secs > 0.0 {
            self.ops as f64 / secs
        } else {
            0.0
        }
    }
}

struct ClientOutcome {
    protocol_version: u32,
    ops: u64,
    errors: u64,
    first_error: Option<String>,
    latency: Histogram,
    ledger: Ledger,
    read_sum: i64,
    finished: Instant,
}

impl ClientOutcome {
    fn new() -> Self {
        Self {
            protocol_version: 0,
            ops: 0,
            errors: 0,
            first_error: None,
            latency: Histogram::new(),
            ledger: Ledger::default(),
            read_sum: 0,
            finished: Instant::now(),
        }
    }
}

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_micros()).ok())
        .unwrap_or(0)
}

fn affected_one(tables: &[Table], index: usize, what: &str) -> anyhow::Result<()> {
    let table = tables
        .get(index)
        .ok_or_else(|| anyhow!("{what}: no table {index} in the answer"))?;
    ensure!(
        table.affected == 1,
        "{what} changed {} rows, not 1",
        table.affected
    );
    Ok(())
}

/// The workloads' statements, prepared once on a connection (protocol 4).
struct Prepared {
    select: u32,
    update_account: u32,
    update_teller: u32,
    update_branch: u32,
    insert_history: u32,
}

impl Prepared {
    fn on(client: &mut Client) -> anyhow::Result<Self> {
        let pipe = client.pipe();
        Ok(Self {
            select: pipe.prepare(SELECT_ONLY)?.0,
            update_account: pipe.prepare(UPDATE_ACCOUNT)?.0,
            update_teller: pipe.prepare(UPDATE_TELLER)?.0,
            update_branch: pipe.prepare(UPDATE_BRANCH)?.0,
            insert_history: pipe.prepare(INSERT_HISTORY)?.0,
        })
    }
}

/// One operation drawn: what its acknowledgement enters in the ledger.
#[derive(Clone, Copy)]
struct Drawn {
    aid: i64,
    tid: i64,
    bid: i64,
    delta: i64,
}

/// One operation of `workload`, drawn from `rng`: its request by prepared id.
fn draw(
    workload: Workload,
    scale: Scale,
    rng: &mut SplitMix64,
    ids: &Prepared,
) -> anyhow::Result<(SqlRequest, Drawn)> {
    let aid = rng.one_to(scale.accounts)?;
    let read = Drawn {
        aid,
        tid: 0,
        bid: 0,
        delta: 0,
    };
    Ok(match workload {
        Workload::SelectOnly | Workload::SelectBatch => (
            SqlRequest::ExecRead {
                id: ids.select,
                params: vec![Value::Integer(aid)],
            },
            read,
        ),
        Workload::SimpleUpdate | Workload::SimpleUpdateBatch => {
            let delta = rng.delta()?;
            (
                SqlRequest::ExecWrite {
                    id: ids.update_account,
                    params: vec![Value::Integer(delta), Value::Integer(aid)],
                },
                Drawn { delta, ..read },
            )
        }
        Workload::Tpcb => {
            let bid = rng.one_to(scale.branches)?;
            let tid = rng.one_to(scale.tellers)?;
            let delta = rng.delta()?;
            (
                SqlRequest::ExecWriteTx {
                    ops: vec![
                        (
                            ids.update_account,
                            vec![Value::Integer(delta), Value::Integer(aid)],
                        ),
                        (ids.select, vec![Value::Integer(aid)]),
                        (
                            ids.update_teller,
                            vec![Value::Integer(delta), Value::Integer(tid)],
                        ),
                        (
                            ids.update_branch,
                            vec![Value::Integer(delta), Value::Integer(bid)],
                        ),
                        (
                            ids.insert_history,
                            vec![
                                Value::Integer(tid),
                                Value::Integer(bid),
                                Value::Integer(aid),
                                Value::Integer(delta),
                                Value::Integer(now_micros()),
                            ],
                        ),
                    ],
                },
                Drawn {
                    aid,
                    tid,
                    bid,
                    delta,
                },
            )
        }
    })
}

/// `answer` to the operation `drawn` checked: `Ok(balance read)` once acknowledged, its writes
/// entered in `ledger`.
fn settle(
    workload: Workload,
    drawn: Drawn,
    answer: SqlAnswer,
    ledger: &mut Ledger,
) -> anyhow::Result<i64> {
    let Drawn {
        aid,
        tid,
        bid,
        delta,
    } = drawn;
    let tables = answer.into_tables()?;
    match workload {
        Workload::SelectOnly | Workload::SelectBatch => {
            let table = tables
                .first()
                .ok_or_else(|| anyhow!("account {aid}: no table"))?;
            ensure!(
                table.rows.len() == 1,
                "account {aid}: {} rows",
                table.rows.len()
            );
            non_null_integer(table, 0, 0)
        }
        Workload::SimpleUpdate | Workload::SimpleUpdateBatch => {
            affected_one(&tables, 0, "the account update")?;
            credit(&mut ledger.accounts, aid, delta)?;
            ledger.acked_writes = ledger.acked_writes.saturating_add(1);
            Ok(0)
        }
        Workload::Tpcb => {
            affected_one(&tables, 0, "the account update")?;
            affected_one(&tables, 2, "the teller update")?;
            affected_one(&tables, 3, "the branch update")?;
            affected_one(&tables, 4, "the history insert")?;
            let read = tables
                .get(1)
                .ok_or_else(|| anyhow!("no balance read in the answer"))?;
            let balance = non_null_integer(read, 0, 0)?;
            credit(&mut ledger.accounts, aid, delta)?;
            credit(&mut ledger.tellers, tid, delta)?;
            credit(&mut ledger.branches, bid, delta)?;
            ledger.history_rows = ledger.history_rows.saturating_add(1);
            ledger.history_delta = ledger
                .history_delta
                .checked_add(delta)
                .ok_or_else(|| anyhow!("the history sum overflows"))?;
            ledger.acked_writes = ledger.acked_writes.saturating_add(1);
            Ok(balance)
        }
    }
}

/// One client's operations until `spec.stop`, `spec.pipeline` requests sent in each write. Each
/// operation's latency is its pipeline's round trip.
fn client_loop(mut client: Client, spec: RunSpec, index: usize) -> ClientOutcome {
    let mut rng = SplitMix64::new(SplitMix64::seed_of(spec.seed, index));
    let mut out = ClientOutcome::new();
    let ids = match Prepared::on(&mut client) {
        Ok(ids) => ids,
        Err(why) => {
            out.errors = 1;
            out.first_error = Some(format!("preparing the workload: {why:#}"));
            out.finished = Instant::now();
            return out;
        }
    };
    let depth_usize = if spec.workload.is_batch() {
        spec.pipeline.clamp(1, amphora_api::TX_MAX)
    } else {
        spec.pipeline.max(1)
    };
    let depth = u64::try_from(depth_usize).unwrap_or(1);
    let began = Instant::now();
    let end = match spec.stop {
        Stop::For(span) => began.checked_add(span),
        Stop::Ops(_) => None,
    };
    let mut requests = Vec::new();
    let mut batch_params: Vec<Vec<Value>> = Vec::new();
    let mut drawn = Vec::new();
    'run: loop {
        let want = match spec.stop {
            Stop::Ops(n) => n.saturating_sub(out.ops).min(depth),
            Stop::For(_) if end.is_none_or(|end| Instant::now() >= end) => 0,
            Stop::For(_) => depth,
        };
        if want == 0 {
            break;
        }
        if spec.workload.is_batch() {
            batch_params.clear();
            drawn.clear();
            for _ in 0..want {
                let aid = match rng.one_to(spec.scale.accounts) {
                    Ok(aid) => aid,
                    Err(why) => {
                        out.errors = out.errors.saturating_add(1);
                        out.first_error = Some(format!("{why:#}"));
                        break 'run;
                    }
                };
                match spec.workload {
                    Workload::SelectBatch => {
                        batch_params.push(vec![Value::Integer(aid)]);
                        drawn.push(Drawn {
                            aid,
                            tid: 0,
                            bid: 0,
                            delta: 0,
                        });
                    }
                    Workload::SimpleUpdateBatch => {
                        let delta = match rng.delta() {
                            Ok(delta) => delta,
                            Err(why) => {
                                out.errors = out.errors.saturating_add(1);
                                out.first_error = Some(format!("{why:#}"));
                                break 'run;
                            }
                        };
                        batch_params.push(vec![Value::Integer(delta), Value::Integer(aid)]);
                        drawn.push(Drawn {
                            aid,
                            tid: 0,
                            bid: 0,
                            delta,
                        });
                    }
                    Workload::SelectOnly | Workload::SimpleUpdate | Workload::Tpcb => {}
                }
            }
            let sent = Instant::now();
            let items = std::mem::take(&mut batch_params);
            let batch_res = match spec.workload {
                Workload::SelectBatch => client.pipe().exec_read_batch(ids.select, items),
                Workload::SimpleUpdateBatch => {
                    client.pipe().exec_write_batch(ids.update_account, items)
                }
                Workload::SelectOnly | Workload::SimpleUpdate | Workload::Tpcb => {
                    Err(anyhow!("unexpected non-batch workload"))
                }
            };
            let results = match batch_res {
                Ok(results) => results,
                Err(why) => {
                    out.errors = out.errors.saturating_add(want);
                    if !spec.workload.is_read_only() {
                        out.ledger.uncertain = out.ledger.uncertain.saturating_add(want);
                    }
                    out.first_error = Some(format!("{why:#}"));
                    break;
                }
            };
            let nanos = u64::try_from(sent.elapsed().as_nanos()).unwrap_or(u64::MAX);
            if results.len() != drawn.len() {
                out.errors = out.errors.saturating_add(want);
                if !spec.workload.is_read_only() {
                    out.ledger.uncertain = out.ledger.uncertain.saturating_add(want);
                }
                out.first_error = Some(format!(
                    "{} batch results to {} items",
                    results.len(),
                    drawn.len()
                ));
                break;
            }
            let mut failed = false;
            for (item_res, op) in results.into_iter().zip(drawn.iter().copied()) {
                let settled = match item_res {
                    Ok(table) => match spec.workload {
                        Workload::SelectBatch => {
                            if table.rows.len() == 1 {
                                non_null_integer(&table, 0, 0)
                            } else {
                                Err(anyhow!("account {}: {} rows", op.aid, table.rows.len()))
                            }
                        }
                        Workload::SimpleUpdateBatch => {
                            if table.affected == 1 {
                                credit(&mut out.ledger.accounts, op.aid, op.delta).map(|()| {
                                    out.ledger.acked_writes =
                                        out.ledger.acked_writes.saturating_add(1);
                                    0
                                })
                            } else {
                                Err(anyhow!(
                                    "the account update changed {} rows, not 1",
                                    table.affected
                                ))
                            }
                        }
                        Workload::SelectOnly | Workload::SimpleUpdate | Workload::Tpcb => Ok(0),
                    },
                    Err(refusal) => Err(anyhow::Error::from(refusal)),
                };
                match settled {
                    Ok(balance) => {
                        out.latency.record(nanos);
                        out.ops = out.ops.saturating_add(1);
                        out.read_sum = out.read_sum.wrapping_add(balance);
                    }
                    Err(why) => {
                        out.errors = out.errors.saturating_add(1);
                        if !spec.workload.is_read_only() {
                            out.ledger.uncertain = out.ledger.uncertain.saturating_add(1);
                        }
                        out.first_error.get_or_insert(format!("{why:#}"));
                        failed = true;
                    }
                }
            }
            if failed {
                break;
            }
            continue;
        }
        requests.clear();
        drawn.clear();
        for _ in 0..want {
            match draw(spec.workload, spec.scale, &mut rng, &ids) {
                Ok((request, op)) => {
                    requests.push(request);
                    drawn.push(op);
                }
                Err(why) => {
                    out.errors = out.errors.saturating_add(1);
                    out.first_error = Some(format!("{why:#}"));
                    break 'run;
                }
            }
        }
        let sent = Instant::now();
        let answers = match client.pipe().pipeline(&requests) {
            Ok(answers) => answers,
            Err(why) => {
                // A failed exchange leaves its connection unusable, and its writes' outcomes
                // unknown: the client stops, and the ledger can no longer be exact.
                out.errors = out.errors.saturating_add(want);
                if !spec.workload.is_read_only() {
                    out.ledger.uncertain = out.ledger.uncertain.saturating_add(want);
                }
                out.first_error = Some(format!("{why:#}"));
                break;
            }
        };
        let nanos = u64::try_from(sent.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let mut failed = false;
        if answers.len() != drawn.len() {
            // Answers can't be matched to their requests: the exchange failed, as above.
            out.errors = out.errors.saturating_add(want);
            if !spec.workload.is_read_only() {
                out.ledger.uncertain = out.ledger.uncertain.saturating_add(want);
            }
            out.first_error = Some(format!(
                "{} answers to {} requests",
                answers.len(),
                drawn.len()
            ));
            break;
        }
        for (answer, op) in answers.into_iter().zip(drawn.iter().copied()) {
            match settle(spec.workload, op, answer, &mut out.ledger) {
                Ok(balance) => {
                    out.latency.record(nanos);
                    out.ops = out.ops.saturating_add(1);
                    out.read_sum = out.read_sum.wrapping_add(balance);
                }
                Err(why) => {
                    out.errors = out.errors.saturating_add(1);
                    if !spec.workload.is_read_only() {
                        out.ledger.uncertain = out.ledger.uncertain.saturating_add(1);
                    }
                    out.first_error.get_or_insert(format!("{why:#}"));
                    failed = true;
                }
            }
        }
        if failed {
            break;
        }
    }
    out.finished = Instant::now();
    out
}

/// Runs `work` on `clients` threads, each with its own connection made on its thread (a
/// local-socket client keeps its runtime on the thread that made it). The gate is held shut until
/// every client has connected, so all begin together and no connecting is timed; a client that
/// can't connect, or a thread that can't spawn, opens it shut and no client works. Returns when
/// the gate opened and each client's result, in client order.
pub fn gated<T: Send>(
    server: &Server,
    transport: Transport,
    clients: usize,
    work: impl Fn(usize, Client) -> T + Sync,
) -> anyhow::Result<(Instant, Vec<T>)> {
    gated_version(
        server,
        transport,
        clients,
        amphora::serve::SQL_VERSION,
        work,
    )
}

fn gated_version<T: Send>(
    server: &Server,
    transport: Transport,
    clients: usize,
    max_version: u32,
    work: impl Fn(usize, Client) -> T + Sync,
) -> anyhow::Result<(Instant, Vec<T>)> {
    ensure!(clients >= 1, "a run needs at least one client");
    let gate = RwLock::new(false);
    let (connected_tx, connected_rx) = mpsc::channel::<anyhow::Result<()>>();
    let work = &work;
    std::thread::scope(|scope| {
        let mut held = gate
            .write()
            .map_err(|_| anyhow!("the start gate is poisoned"))?;
        let mut handles = Vec::with_capacity(clients);
        let mut refused: Option<anyhow::Error> = None;
        for i in 0..clients {
            let (gate, connected) = (&gate, connected_tx.clone());
            let body = move || match server.connect_version(transport, max_version) {
                Ok(client) => {
                    let _ = connected.send(Ok(()));
                    drop(connected);
                    let open = gate.read().map(|go| *go).unwrap_or(false);
                    open.then(|| work(i, client))
                }
                Err(why) => {
                    let _ = connected.send(Err(
                        why.context(format!("connecting client {i} over {}", transport.name()))
                    ));
                    None
                }
            };
            match std::thread::Builder::new()
                .name(format!("bench-client-{i}"))
                .spawn_scoped(scope, body)
            {
                Ok(handle) => handles.push(handle),
                Err(why) => {
                    refused = Some(anyhow::Error::new(why).context("spawning a client thread"));
                    break;
                }
            }
        }
        drop(connected_tx);
        for _ in 0..handles.len() {
            match connected_rx.recv() {
                Ok(Ok(())) => {}
                Ok(Err(why)) => {
                    refused.get_or_insert(why);
                }
                Err(_) => {
                    refused.get_or_insert(anyhow!("a client thread ended before connecting"));
                    break;
                }
            }
        }
        *held = refused.is_none();
        let began = Instant::now();
        drop(held);
        let mut results = Vec::with_capacity(handles.len());
        for handle in handles {
            let result = handle
                .join()
                .map_err(|_| anyhow!("a client thread panicked"))?;
            results.push(result);
        }
        if let Some(why) = refused {
            return Err(why);
        }
        let results = results
            .into_iter()
            .collect::<Option<Vec<T>>>()
            .ok_or_else(|| anyhow!("a connected client never ran"))?;
        Ok((began, results))
    })
}

/// Runs `spec` against `server`, every client released together once all have connected.
pub fn run_one(server: &Server, spec: RunSpec) -> anyhow::Result<RunResult> {
    run_one_with_protocol(server, spec, amphora::serve::SQL_VERSION)
}

/// Runs `spec` against `server`, negotiating at most `max_version` during `Hello`.
pub fn run_one_with_protocol(
    server: &Server,
    spec: RunSpec,
    max_version: u32,
) -> anyhow::Result<RunResult> {
    let outcomes = gated_version(
        server,
        spec.transport,
        spec.clients,
        max_version,
        |i, client| {
            let agreed = client.agreed_version();
            let mut outcome = client_loop(client, spec, i);
            outcome.protocol_version = agreed;
            outcome
        },
    )?;
    let (began, outcomes) = outcomes;
    let protocol_version = outcomes.first().map_or(max_version, |o| o.protocol_version);
    let mut result = RunResult {
        engine: server.engine(),
        spec,
        protocol_version,
        ops: 0,
        errors: 0,
        first_error: None,
        elapsed: Duration::ZERO,
        latency: Histogram::new(),
        ledger: Ledger::default(),
        read_sum: 0,
        server_rss_bytes: server.rss_bytes()?,
    };
    let mut last = began;
    for outcome in outcomes {
        result.ops = result.ops.saturating_add(outcome.ops);
        result.errors = result.errors.saturating_add(outcome.errors);
        if result.first_error.is_none() {
            result.first_error = outcome.first_error;
        }
        result.latency.merge(&outcome.latency);
        result.ledger.merge(&outcome.ledger)?;
        result.read_sum = result.read_sum.wrapping_add(outcome.read_sum);
        last = last.max(outcome.finished);
    }
    result.elapsed = last.saturating_duration_since(began);
    Ok(result)
}

/// Everything a benchmark run is told, parsed once from its arguments.
#[derive(Debug, Clone)]
pub struct Config {
    pub amphora_bin: PathBuf,
    pub data: PathBuf,
    pub engine: SqliteEngine,
    pub clients: Vec<usize>,
    pub scale: Scale,
    pub stop: Stop,
    pub transports: Vec<Transport>,
    pub workloads: Vec<Workload>,
    pub pipeline: usize,
    pub seed: u64,
}

fn list<T>(text: &str, parse: impl Fn(&str) -> anyhow::Result<T>) -> anyhow::Result<Vec<T>> {
    let items = text
        .split(',')
        .filter(|s| !s.is_empty())
        .map(parse)
        .collect::<anyhow::Result<Vec<T>>>()?;
    ensure!(!items.is_empty(), "an empty list: {text:?}");
    Ok(items)
}

pub fn parse_args(args: &[String]) -> anyhow::Result<Config> {
    parse_args_with_protocol(args).map(|(config, _)| config)
}

pub fn parse_args_with_protocol(args: &[String]) -> anyhow::Result<(Config, u32)> {
    let mut flags: HashMap<&str, &str> = HashMap::new();
    let mut rest = args.iter();
    while let Some(flag) = rest.next() {
        let name = flag.as_str();
        ensure!(
            matches!(
                name,
                "--amphora-bin"
                    | "--data"
                    | "--clients"
                    | "--scale"
                    | "--duration-s"
                    | "--ops"
                    | "--transport"
                    | "--workloads"
                    | "--protocol"
                    | "--pipeline"
                    | "--sqlite-engine"
                    | "--seed"
            ),
            "unknown argument {name:?}"
        );
        let value = rest.next().ok_or_else(|| anyhow!("{name} needs a value"))?;
        ensure!(
            flags.insert(name, value.as_str()).is_none(),
            "{name} given twice"
        );
    }
    let required = |name: &str| {
        flags
            .get(name)
            .copied()
            .ok_or_else(|| anyhow!("{name} is required"))
    };
    let engine = SqliteEngine::parse(
        flags
            .get("--sqlite-engine")
            .copied()
            .unwrap_or(SqliteEngine::Versioned.name()),
    )?;
    let max_version = match flags.get("--protocol").copied().unwrap_or("v5") {
        "v4" => 4u32,
        "v5" => amphora::serve::SQL_VERSION,
        other => bail!("--protocol {other}: expected v4 or v5"),
    };
    let pipeline: usize = flags
        .get("--pipeline")
        .copied()
        .unwrap_or("1")
        .parse()
        .context("--pipeline")?;
    ensure!(pipeline >= 1, "--pipeline is at least 1, got {pipeline}");
    let stop = match (flags.get("--duration-s"), flags.get("--ops")) {
        (Some(secs), None) => {
            let secs: f64 = secs.parse().context("--duration-s")?;
            let span = Duration::try_from_secs_f64(secs).context("--duration-s")?;
            ensure!(!span.is_zero(), "--duration-s is above 0, got {secs}");
            Stop::For(span)
        }
        (None, Some(ops)) => {
            let ops: u64 = ops.parse().context("--ops")?;
            ensure!(ops >= 1, "--ops is at least 1, got {ops}");
            Stop::Ops(ops)
        }
        _ => bail!("give exactly one of --duration-s and --ops"),
    };
    let clients = list(
        flags.get("--clients").copied().unwrap_or("1,8,32,64"),
        |c| {
            let n: usize = c.parse().with_context(|| format!("--clients {c}"))?;
            ensure!(n >= 1, "--clients counts are at least 1");
            Ok(n)
        },
    )?;
    let config = Config {
        amphora_bin: PathBuf::from(required("--amphora-bin")?),
        data: PathBuf::from(required("--data")?),
        engine,
        clients,
        scale: Scale::new(
            flags
                .get("--scale")
                .copied()
                .unwrap_or("1")
                .parse()
                .context("--scale")?,
        )?,
        stop,
        transports: list(
            flags.get("--transport").copied().unwrap_or("tcp,uds"),
            Transport::parse,
        )?,
        workloads: {
            let workloads = list(
                flags
                    .get("--workloads")
                    .copied()
                    .unwrap_or("select_only,simple_update,tpcb"),
                Workload::parse,
            )?;
            if max_version < amphora::serve::SQL_VERSION && workloads.iter().any(|w| w.is_batch()) {
                bail!(
                    "--protocol v4 does not support batch workloads (select_batch, \
                     simple_update_batch); use --protocol v5"
                );
            }
            workloads
        },
        pipeline,
        seed: flags
            .get("--seed")
            .copied()
            .unwrap_or("1")
            .parse()
            .context("--seed")?,
    };
    Ok((config, max_version))
}

/// The ledger checked against the database while the server ran, and again after it was killed
/// and restarted on its files.
#[derive(Debug, Clone)]
pub struct Report {
    pub engine: SqliteEngine,
    pub runs: Vec<RunResult>,
    pub ledger: Ledger,
    pub live: Vec<Mismatch>,
    pub after_restart: Vec<Mismatch>,
}

impl Report {
    pub fn passed(&self) -> bool {
        self.runs.iter().all(|r| r.errors == 0)
            && self.ledger.uncertain == 0
            && self.live.is_empty()
            && self.after_restart.is_empty()
    }
}

fn stop_text(stop: Stop) -> String {
    match stop {
        Stop::For(span) => format!("{}s", span.as_secs_f64()),
        Stop::Ops(n) => format!("{n} ops/client"),
    }
}

/// `text` as a JSON string (RFC 8259 section 7): quoted, with `"` and `\` escaped, and every
/// control character U+0000 to U+001F as `\uXXXX`.
pub fn json_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len().saturating_add(2));
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if u32::from(c) < 0x20 => out.push_str(&format!("\\u{:04x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

pub fn run_json(r: &RunResult) -> String {
    let us = |ns: u64| ns as f64 / 1_000.0;
    format!(
        "{{\"bench\":\"sqlite_wire\",\"engine\":\"{}\",\"workload\":\"{}\",\"transport\":\"{}\",\"protocol\":\"v{}\",\
         \"pipeline\":{},\"clients\":{},\"scale\":{},\"stop\":\"{}\",\"ops\":{},\"errors\":{},\"elapsed_s\":{:.6},\
         \"per_second\":{:.1},\"p50_us\":{:.1},\"p95_us\":{:.1},\"p99_us\":{:.1},\"p999_us\":{:.1},\
         \"max_us\":{:.1},\"acked_writes\":{},\"read_sum\":{},\"server_rss_bytes\":{}}}",
        r.engine.name(),
        r.spec.workload.name(),
        r.spec.transport.name(),
        r.protocol_version,
        r.spec.pipeline,
        r.spec.clients,
        r.spec.scale.branches,
        stop_text(r.spec.stop),
        r.ops,
        r.errors,
        r.elapsed.as_secs_f64(),
        r.per_second(),
        us(r.latency.quantile(5_000)),
        us(r.latency.quantile(9_500)),
        us(r.latency.quantile(9_900)),
        us(r.latency.quantile(9_990)),
        us(r.latency.max()),
        r.ledger.acked_writes,
        r.read_sum,
        r.server_rss_bytes,
    )
}

pub fn verify_json(
    phase: &str,
    engine: SqliteEngine,
    ledger: &Ledger,
    mismatches: &[Mismatch],
) -> String {
    format!(
        "{{\"bench\":\"sqlite_wire_verify\",\"engine\":\"{}\",\"phase\":\"{phase}\",\"acked_writes\":{},\
         \"uncertain_writes\":{},\"history_rows\":{},\"accounts_moved\":{},\"mismatches\":{},\
         \"ok\":{}}}",
        engine.name(),
        ledger.acked_writes,
        ledger.uncertain,
        ledger.history_rows,
        ledger.accounts.values().filter(|d| **d != 0).count(),
        mismatches.len(),
        mismatches.is_empty() && ledger.uncertain == 0,
    )
}

pub fn markdown(report: &Report) -> String {
    let mut out = String::from(
        "| workload | engine | transport | clients | ops | errors | per second | p50 µs | p95 µs | p99 µs | p99.9 µs | max µs | server RSS MiB |\n\
         |---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n",
    );
    for r in &report.runs {
        let us = |ns: u64| ns as f64 / 1_000.0;
        out.push_str(&format!(
            "| {} | {} | {} | {} | {} | {} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} |\n",
            r.spec.workload.name(),
            r.engine.name(),
            r.spec.transport.name(),
            r.spec.clients,
            r.ops,
            r.errors,
            r.per_second(),
            us(r.latency.quantile(5_000)),
            us(r.latency.quantile(9_500)),
            us(r.latency.quantile(9_900)),
            us(r.latency.quantile(9_990)),
            us(r.latency.max()),
            r.server_rss_bytes as f64 / 1_048_576.0,
        ));
    }
    out.push_str(&format!(
        "\nengine {}, acknowledged writes {}, history rows {}, uncertain {}; live check: {} mismatches; \
         after kill and restart: {} mismatches\n",
        report.engine.name(),
        report.ledger.acked_writes,
        report.ledger.history_rows,
        report.ledger.uncertain,
        report.live.len(),
        report.after_restart.len(),
    ));
    for m in report.live.iter().chain(&report.after_restart) {
        out.push_str(&format!("- {m}\n"));
    }
    out
}

/// Starts the server, loads the scale, runs every (transport, workload, clients) in that order,
/// checks the ledger, kills and restarts the server, and checks it again. Each run's JSON line goes
/// to `jsonl` as it ends.
pub fn run(config: &Config, jsonl: &mut impl Write) -> anyhow::Result<Report> {
    run_with_protocol(config, amphora::serve::SQL_VERSION, jsonl)
}

/// Like [`run`], negotiating at most `max_version` during `Hello` on every client connection.
pub fn run_with_protocol(
    config: &Config,
    max_version: u32,
    jsonl: &mut impl Write,
) -> anyhow::Result<Report> {
    let admin_transport = config
        .transports
        .first()
        .copied()
        .ok_or_else(|| anyhow!("no transport to run"))?;
    let need_local = config.transports.contains(&Transport::Uds);
    let server = Server::start_with(&config.amphora_bin, &config.data, config.engine, need_local)?;
    let engine = server.engine();
    init(&mut server.connect(admin_transport)?, config.scale)?;
    let mut ledger = Ledger::default();
    let mut runs = Vec::new();
    for &transport in &config.transports {
        for &workload in &config.workloads {
            for &clients in &config.clients {
                let result = run_one_with_protocol(
                    &server,
                    RunSpec {
                        workload,
                        transport,
                        clients,
                        pipeline: config.pipeline,
                        stop: config.stop,
                        scale: config.scale,
                        seed: SplitMix64::seed_of(config.seed, runs.len()),
                    },
                    max_version,
                )?;
                ledger.merge(&result.ledger)?;
                writeln!(jsonl, "{}", run_json(&result))?;
                runs.push(result);
            }
        }
    }
    let live = verify(&mut server.connect(admin_transport)?, &ledger, config.scale)?;
    writeln!(jsonl, "{}", verify_json("live", engine, &ledger, &live))?;
    let server = server.kill_and_restart()?;
    let after_restart = verify(&mut server.connect(admin_transport)?, &ledger, config.scale)?;
    writeln!(
        jsonl,
        "{}",
        verify_json("after_kill_restart", engine, &ledger, &after_restart)
    )?;
    drop(server);
    Ok(Report {
        engine,
        runs,
        ledger,
        live,
        after_restart,
    })
}

pub fn main() -> ExitCode {
    let args: Option<Vec<String>> = std::env::args_os()
        .skip(1)
        .map(|a| a.into_string().ok())
        .collect();
    let outcome = args
        .ok_or_else(|| anyhow!("an argument that isn't Unicode"))
        .and_then(|args| parse_args_with_protocol(&args))
        .and_then(|(config, max_version)| {
            run_with_protocol(&config, max_version, &mut std::io::stdout().lock())
        });
    let mut stderr = std::io::stderr().lock();
    match outcome {
        Ok(report) => {
            let _ = write!(stderr, "{}", markdown(&report));
            if report.passed() {
                ExitCode::SUCCESS
            } else {
                let _ = writeln!(
                    stderr,
                    "sqlite_wire_bench: FAILED (errors, uncertain writes, or lost writes above)"
                );
                ExitCode::from(1)
            }
        }
        Err(why) => {
            let _ = writeln!(stderr, "sqlite_wire_bench: {why:#}");
            ExitCode::from(2)
        }
    }
}
