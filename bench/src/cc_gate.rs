//! Amphora's fixed-work concurrency gate (`docs/CONCURRENCY_DESIGN.md`, Phase 0, Item 0.1): a
//! warmed, fixed count of transactions on a real Amphora database, each timed in wall and
//! thread-CPU time, with the counting allocator's calls over the measured window; an analytical
//! post-state oracle that must pass before any figure exists; and the regression guard that fails
//! a candidate whose median improved while its tail, spread or allocations regressed.
//!
//! The workload is pgbench's TPC-B account update reduced to its conserved quantities:
//! `--accounts` rows of balance 0, each transaction moving a seeded `delta` from pgbench's
//! `random(-5000, 5000)` from one seeded account to another inside `BEGIN` .. `COMMIT`. Every
//! committed transfer keeps the balances' sum at 0 and moves `Σ id·balance` by
//! `delta·(to − from)`, so the post-state is known without replaying the run: a row changed by
//! anything else moves the sum or the moment, and a lost or duplicated row moves the count.
//!
//! Allocations are counted per thread: the measured transactions run on one thread, and Amphora's
//! engine runs a connection's statements on the thread that steps them (no production path in
//! `crates/engine/storage` spawns a thread). A process-wide counter would also count every other
//! thread (the test harness's, a parallel test's) and put one contended cache line under every
//! allocation of every thread, perturbing what it measures. Falsified by an engine change that
//! moves per-transaction work to another thread: its allocations would go uncounted here.
//!
//! The guard gates allocations three ways, each counted transaction by transaction. The median
//! transaction's catches a regression on every transaction. The window's mean, Item 0.1's
//! criterion itself, catches one confined to some transactions, which leaves the median where
//! it was. And a candidate fails if any of its transactions allocates where no baseline
//! transaction did. The mean and the maximum also count rare engine events (measured: an event
//! of 1,536 allocations lands in some 200-transaction windows of identical runs and not others),
//! so a window holding one can fail a candidate by chance: such a verdict is read against a
//! rerun of both.
//!
//! `wal_bytes_per_row` is the growth of the database directory's files over the measured window
//! per row written: the log's appended bytes while no checkpoint recycles it, less once one does.

use std::cell::Cell;
use std::fmt;
use std::num::NonZero;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use amphora_engine::storage::versioned::memory::Capped;
use amphora_engine::{
    ConnectOpts, Connection, Database, IO, LimboError, Numeric, PlatformIO, SqliteDialect,
    Statement, Value,
};

/// One thread's allocator calls: what the counting allocator records. `alloc_bytes` counts the
/// bytes `alloc`/`alloc_zeroed` were asked for and the new size of each `realloc`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AllocTally {
    pub alloc_calls: u64,
    pub alloc_bytes: u64,
    pub dealloc_calls: u64,
    pub realloc_calls: u64,
}

impl AllocTally {
    const ZERO: Self = Self {
        alloc_calls: 0,
        alloc_bytes: 0,
        dealloc_calls: 0,
        realloc_calls: 0,
    };

    /// The calls between `earlier` and `self`. The counters are modular, so the difference is
    /// exact while one window sees fewer than 2^64 calls.
    fn since(self, earlier: Self) -> Self {
        Self {
            alloc_calls: self.alloc_calls.wrapping_sub(earlier.alloc_calls),
            alloc_bytes: self.alloc_bytes.wrapping_sub(earlier.alloc_bytes),
            dealloc_calls: self.dealloc_calls.wrapping_sub(earlier.dealloc_calls),
            realloc_calls: self.realloc_calls.wrapping_sub(earlier.realloc_calls),
        }
    }

    /// The calls that obtained memory (`alloc`, `alloc_zeroed`, `realloc`): what the gate's
    /// allocations per transaction count, so a hot-path `Vec` that grows is caught like one made.
    pub fn obtaining_calls(self) -> Result<u64, GateError> {
        self.alloc_calls
            .checked_add(self.realloc_calls)
            .ok_or(GateError::Overflow("allocation calls"))
    }
}

thread_local! {
    static TALLY: Cell<AllocTally> = const { Cell::new(AllocTally::ZERO) };
}

/// Calls made where a thread's tally could not be reached (`LocalKey::try_with` refused). A
/// window that sees this move is refused rather than reporting a short count.
static UNCOUNTED: AtomicU64 = AtomicU64::new(0);

fn tally(update: impl FnOnce(AllocTally) -> AllocTally) {
    if TALLY.try_with(|t| t.set(update(t.get()))).is_err() {
        UNCOUNTED.fetch_add(1, Ordering::Relaxed);
    }
}

/// Records an `alloc` or `alloc_zeroed` of `bytes` that succeeded. Called by the allocator: it
/// takes no lock and allocates nothing.
pub fn count_alloc(bytes: usize) {
    tally(|t| AllocTally {
        alloc_calls: t.alloc_calls.wrapping_add(1),
        alloc_bytes: t.alloc_bytes.wrapping_add(bytes as u64),
        ..t
    });
}

/// Records a `dealloc`.
pub fn count_dealloc() {
    tally(|t| AllocTally {
        dealloc_calls: t.dealloc_calls.wrapping_add(1),
        ..t
    });
}

/// Records a `realloc` to `new_bytes` that succeeded.
pub fn count_realloc(new_bytes: usize) {
    tally(|t| AllocTally {
        realloc_calls: t.realloc_calls.wrapping_add(1),
        alloc_bytes: t.alloc_bytes.wrapping_add(new_bytes as u64),
        ..t
    });
}

/// A measured stretch of this thread's allocator calls.
pub struct AllocWindow {
    start: AllocTally,
    uncounted: u64,
}

impl AllocWindow {
    pub fn open() -> Result<Self, GateError> {
        let uncounted = UNCOUNTED.load(Ordering::Relaxed);
        Ok(Self {
            start: TALLY
                .try_with(Cell::get)
                .map_err(|_| GateError::AllocCountLost)?,
            uncounted,
        })
    }

    /// The calls since [`AllocWindow::open`], refused when any call went uncounted meanwhile.
    pub fn close(self) -> Result<AllocTally, GateError> {
        let end = TALLY
            .try_with(Cell::get)
            .map_err(|_| GateError::AllocCountLost)?;
        if UNCOUNTED.load(Ordering::Relaxed) != self.uncounted {
            return Err(GateError::AllocCountLost);
        }
        Ok(end.since(self.start))
    }
}

/// A latency distribution in nanoseconds: nearest-rank percentiles (rank `⌈q·n⌉`, Hyndman & Fan
/// 1996 definition 1, so every percentile is a latency that happened) and the sample standard
/// deviation (`n − 1`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Dispersion {
    pub p50: u64,
    pub p99: u64,
    pub p999: u64,
    pub max: u64,
    pub mean: f64,
    pub stddev: f64,
}

impl Dispersion {
    /// Sorts `samples` and summarizes them; refuses an empty set.
    pub fn of(samples: &mut [u64]) -> Result<Self, GateError> {
        samples.sort_unstable();
        let max = *samples.last().ok_or(GateError::NoSamples)?;
        let (mut count, mut mean, mut m2) = (0.0_f64, 0.0_f64, 0.0_f64);
        // Welford's update: one pass, no cancellation from summing squares.
        for &sample in samples.iter() {
            let x = sample as f64;
            count += 1.0;
            let d = x - mean;
            mean += d / count;
            m2 += d * (x - mean);
        }
        let stddev = if count > 1.0 {
            (m2 / (count - 1.0)).sqrt()
        } else {
            0.0
        };
        Ok(Self {
            p50: nearest_rank(samples, 50, 100)?,
            p99: nearest_rank(samples, 99, 100)?,
            p999: nearest_rank(samples, 999, 1000)?,
            max,
            mean,
            stddev,
        })
    }

    /// The coefficient of variation `σ / mean`; 0 for a distribution of zeros.
    pub fn cv(&self) -> f64 {
        if self.mean > 0.0 {
            self.stddev / self.mean
        } else {
            0.0
        }
    }

    /// `p99 − p50`: the tail's distance from the median (sorted, so never negative).
    pub fn p99_minus_p50(&self) -> Result<u64, GateError> {
        self.p99
            .checked_sub(self.p50)
            .ok_or(GateError::Overflow("p99 - p50"))
    }
}

fn nearest_rank(sorted: &[u64], num: usize, den: usize) -> Result<u64, GateError> {
    let rank = sorted
        .len()
        .checked_mul(num)
        .ok_or(GateError::Overflow("percentile rank"))?
        .div_ceil(den);
    let index = rank.checked_sub(1).ok_or(GateError::NoSamples)?;
    sorted.get(index).copied().ok_or(GateError::NoSamples)
}

/// Where the database keeps its B-trees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Storage {
    /// The pager over SQLite's write-ahead log.
    Wal,
    /// The versioned storage (`ConnectOpts::with_versioned_storage`), drawing its memory from a
    /// budget of `memory_bytes` when given (the toaster profile, S0.1.4), else the machine's.
    Versioned { memory_bytes: Option<NonZero<u64>> },
}

impl Storage {
    fn name(self) -> &'static str {
        match self {
            Self::Wal => "wal",
            Self::Versioned { .. } => "versioned",
        }
    }
}

/// The durability regime a run measures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// `PRAGMA synchronous = OFF`: no flush waits, so the time is the engine's CPU work.
    Cpu,
    /// `PRAGMA synchronous = FULL`: every commit waits for the platform's flush.
    Durable,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Self::Cpu => "cpu",
            Self::Durable => "durable",
        }
    }

    fn pragma(self) -> &'static str {
        match self {
            Self::Cpu => "PRAGMA synchronous = OFF",
            Self::Durable => "PRAGMA synchronous = FULL",
        }
    }
}

/// One run's fixed work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunConfig {
    pub storage: Storage,
    pub mode: Mode,
    /// Measured transactions.
    pub txns: NonZero<u64>,
    /// Transactions run before the measured window opens.
    pub warmup: u64,
    pub accounts: NonZero<u64>,
    pub seed: u64,
}

/// One transfer: `delta` from account `from` to account `to` (ids `1..=accounts`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Transfer {
    pub from: i64,
    pub to: i64,
    pub delta: i64,
}

/// pgbench's TPC-B delta, `random(-5000, 5000)` (PostgreSQL docs, pgbench "Default Builtin
/// Scripts"): 10,001 values centred on 0.
const DELTA_LOW: i64 = -5000;
const DELTA_SPAN: NonZero<u64> = match NonZero::new(10_001) {
    Some(span) => span,
    None => NonZero::<u64>::MIN,
};

impl Transfer {
    fn draw(rng: &mut SplitMix64, accounts: NonZero<u64>) -> Result<Self, GateError> {
        let id = |r: u64| {
            (r % accounts)
                .checked_add(1)
                .and_then(|id| i64::try_from(id).ok())
                .ok_or(GateError::Overflow("account id"))
        };
        let from = id(rng.next())?;
        let to = id(rng.next())?;
        let delta = i64::try_from(rng.next() % DELTA_SPAN)
            .ok()
            .and_then(|d| d.checked_add(DELTA_LOW))
            .ok_or(GateError::Overflow("transfer delta"))?;
        Ok(Self { from, to, delta })
    }
}

/// SplitMix64 (Steele, Lea & Flood, "Fast Splittable Pseudorandom Number Generators", OOPSLA
/// 2014): a seeded, deterministic stream, so a run's transfers replay exactly.
struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

/// What a transfer's transaction came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Committed,
    /// Refused by the engine (busy, a conflict, a serialization failure) and rolled back.
    Refused,
}

/// The post-state the committed transfers imply: the oracle's side, computed without the engine.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Ledger {
    rows: u64,
    moment: i128,
    /// Each account's balance, account `id` at `id - 1`: held before the measured window, so
    /// settling a transfer allocates nothing.
    balances: Vec<i64>,
}

impl Ledger {
    fn new(accounts: NonZero<u64>) -> Result<Self, GateError> {
        let rows = usize::try_from(accounts.get()).map_err(|_| GateError::Overflow("accounts"))?;
        let mut balances = Vec::new();
        balances
            .try_reserve_exact(rows)
            .map_err(|_| GateError::Io {
                during: "reserve the ledger's balances",
                source: std::io::Error::from(std::io::ErrorKind::OutOfMemory),
            })?;
        balances.resize(rows, 0);
        Ok(Self {
            rows: accounts.get(),
            moment: 0,
            balances,
        })
    }

    fn balance_mut(&mut self, id: i64) -> Result<&mut i64, GateError> {
        usize::try_from(id)
            .ok()
            .and_then(|id| id.checked_sub(1))
            .and_then(|at| self.balances.get_mut(at))
            .ok_or(GateError::Overflow("account id"))
    }

    fn settle(&mut self, t: Transfer, outcome: Outcome) -> Result<(), GateError> {
        if outcome == Outcome::Committed {
            let from = self.balance_mut(t.from)?;
            *from = from
                .checked_sub(t.delta)
                .ok_or(GateError::Overflow("balance"))?;
            let to = self.balance_mut(t.to)?;
            *to = to
                .checked_add(t.delta)
                .ok_or(GateError::Overflow("balance"))?;
            let shift = i128::from(t.delta)
                .checked_mul(
                    i128::from(t.to)
                        .checked_sub(i128::from(t.from))
                        .ok_or(GateError::Overflow("moment shift"))?,
                )
                .ok_or(GateError::Overflow("moment shift"))?;
            self.moment = self
                .moment
                .checked_add(shift)
                .ok_or(GateError::Overflow("moment"))?;
        }
        Ok(())
    }
}

/// The accounts table's post-state as the database reports it, once the oracle has passed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Checksum {
    pub rows: u64,
    pub balance_sum: i64,
    /// `Σ id·balance`.
    pub moment: i64,
}

/// A post-state that is not the one the committed transfers imply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OracleError {
    RowCount {
        expected: u64,
        got: u64,
    },
    BalanceSum {
        expected: i64,
        got: i64,
    },
    Moment {
        expected: i128,
        got: i64,
    },
    /// An account's balance is not the one the committed transfers imply; `expected` is none for
    /// a row whose id is no account's.
    Balance {
        id: i64,
        expected: Option<i64>,
        got: i64,
    },
    /// `PRAGMA integrity_check` answered other than a single `ok`: its first line and line count.
    Integrity {
        first: String,
        lines: usize,
    },
    /// The checksum query answered in a shape other than one row of three integers.
    Shape,
}

impl fmt::Display for OracleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RowCount { expected, got } => {
                write!(f, "{got} account rows, expected {expected}")
            }
            Self::BalanceSum { expected, got } => {
                write!(
                    f,
                    "balances sum to {got}, expected {expected}: money was made or lost"
                )
            }
            Self::Moment { expected, got } => write!(
                f,
                "sum of id*balance is {got}, expected {expected}: a balance moved without a transfer"
            ),
            Self::Balance {
                id,
                expected: Some(expected),
                got,
            } => write!(f, "account {id} holds {got}, expected {expected}"),
            Self::Balance {
                id,
                expected: None,
                got,
            } => write!(
                f,
                "a row with id {id} holds {got}, and no account has that id"
            ),
            Self::Integrity { first, lines } => {
                write!(
                    f,
                    "integrity_check answered {lines} line(s), first {first:?}"
                )
            }
            Self::Shape => write!(f, "the checksum query did not answer one row of 3 integers"),
        }
    }
}

/// Why a run or a check produced no figure.
#[derive(Debug)]
pub enum GateError {
    Engine {
        during: &'static str,
        source: LimboError,
    },
    Io {
        during: &'static str,
        source: std::io::Error,
    },
    /// The post-state oracle failed: no figure is emitted for a run that corrupted its data.
    Oracle(OracleError),
    Overflow(&'static str),
    NoSamples,
    AllocCountLost,
    ThreadClock,
    /// A baseline report that lacks a gated figure.
    Baseline(&'static str),
}

impl fmt::Display for GateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Engine { during, source } => write!(f, "engine refused {during}: {source}"),
            Self::Io { during, source } => write!(f, "{during}: {source}"),
            Self::Oracle(err) => write!(f, "post-state oracle failed, no score emitted: {err}"),
            Self::Overflow(what) => write!(f, "{what} overflowed"),
            Self::NoSamples => write!(f, "no latency samples"),
            Self::AllocCountLost => write!(f, "an allocation went uncounted in the window"),
            Self::ThreadClock => write!(f, "the thread CPU clock failed"),
            Self::Baseline(field) => write!(f, "the baseline report has no numeric {field:?}"),
        }
    }
}

impl std::error::Error for GateError {}

fn engine(during: &'static str) -> impl FnOnce(LimboError) -> GateError {
    move |source| GateError::Engine { during, source }
}

fn io(during: &'static str) -> impl FnOnce(std::io::Error) -> GateError {
    move |source| GateError::Io { during, source }
}

/// The refusals a transaction is rolled back on and counted as an abort.
fn refused(err: &LimboError) -> bool {
    matches!(
        err,
        LimboError::Busy
            | LimboError::BusySnapshot
            | LimboError::WriteWriteConflict
            | LimboError::SerializationFailure
    )
}

/// A bank of accounts on one Amphora connection, its statements prepared once.
pub struct Bank {
    conn: Arc<Connection>,
    begin: Statement,
    debit: Statement,
    credit: Statement,
    commit: Statement,
    rollback: Statement,
    budget: Option<Arc<Capped>>,
}

impl Bank {
    /// Creates `dir/bank.db` on `storage` in `mode` with `accounts` rows of balance 0.
    fn open(
        dir: &Path,
        storage: Storage,
        mode: Mode,
        accounts: NonZero<u64>,
    ) -> Result<Self, GateError> {
        let path = dir.join("bank.db");
        let path = path.to_str().ok_or_else(|| GateError::Io {
            during: "name the database file",
            source: std::io::Error::from(std::io::ErrorKind::InvalidFilename),
        })?;
        let platform: Arc<dyn IO> =
            Arc::new(PlatformIO::new().map_err(engine("open the platform's I/O"))?);
        let db = Database::open_file(platform, path, Arc::new(SqliteDialect))
            .map_err(engine("open the database"))?;
        let (opts, budget) = match storage {
            Storage::Wal => (ConnectOpts::new(), None),
            Storage::Versioned { memory_bytes } => {
                let opts = ConnectOpts::new().with_versioned_storage();
                match memory_bytes {
                    Some(limit) => {
                        let budget = Arc::new(Capped::new(limit.get()));
                        (opts.with_memory(budget.clone()), Some(budget))
                    }
                    None => (opts, None),
                }
            }
        };
        let conn = db.connect(opts).map_err(engine("connect"))?;
        conn.execute(mode.pragma())
            .map_err(engine("set synchronous"))?;
        conn.execute("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)")
            .map_err(engine("create the accounts table"))?;
        let prepare = |sql: &str| conn.prepare(sql).map_err(engine("prepare a statement"));
        let mut insert = prepare("INSERT INTO accounts (id, balance) VALUES (?1, 0)")?;
        let mut bank = Self {
            begin: prepare("BEGIN")?,
            debit: prepare("UPDATE accounts SET balance = balance - ?1 WHERE id = ?2")?,
            credit: prepare("UPDATE accounts SET balance = balance + ?1 WHERE id = ?2")?,
            commit: prepare("COMMIT")?,
            rollback: prepare("ROLLBACK")?,
            conn,
            budget,
        };
        step(&mut bank.begin, &[]).map_err(engine("begin seeding"))?;
        for id in 1..=accounts.get() {
            let id = i64::try_from(id).map_err(|_| GateError::Overflow("account id"))?;
            step(&mut insert, &[id]).map_err(engine("seed an account"))?;
        }
        step(&mut bank.commit, &[]).map_err(engine("commit seeding"))?;
        Ok(bank)
    }

    /// Runs `t` as one transaction; a refusal is rolled back and reported, any other error ends
    /// the run.
    pub fn transfer(&mut self, t: Transfer) -> Result<Outcome, GateError> {
        let attempt = step(&mut self.begin, &[])
            .and_then(|()| step(&mut self.debit, &[t.delta, t.from]))
            .and_then(|()| step(&mut self.credit, &[t.delta, t.to]))
            .and_then(|()| step(&mut self.commit, &[]));
        match attempt {
            Ok(()) => Ok(Outcome::Committed),
            Err(err) if refused(&err) => {
                if !self.conn.get_auto_commit() {
                    step(&mut self.rollback, &[])
                        .map_err(engine("roll back a refused transfer"))?;
                }
                Ok(Outcome::Refused)
            }
            Err(err) => Err(GateError::Engine {
                during: "a transfer",
                source: err,
            }),
        }
    }

    /// Runs `sql` outside the prepared statements (the oracle's queries, a test's direct write).
    pub fn rows(&self, sql: &str) -> Result<Vec<Vec<Value>>, GateError> {
        self.conn
            .prepare(sql)
            .and_then(|mut stmt| stmt.run_collect_rows())
            .map_err(engine("run a query"))
    }

    fn checksum(&self) -> Result<Checksum, GateError> {
        let rows = self.rows("SELECT count(*), sum(balance), sum(id * balance) FROM accounts")?;
        let int = |v: Option<&Value>| match v {
            Some(Value::Numeric(Numeric::Integer(i))) => Some(*i),
            _ => None,
        };
        let row = match rows.as_slice() {
            [row] => row,
            _ => return Err(GateError::Oracle(OracleError::Shape)),
        };
        match (int(row.first()), int(row.get(1)), int(row.get(2))) {
            (Some(count), Some(balance_sum), Some(moment)) => Ok(Checksum {
                rows: u64::try_from(count).map_err(|_| GateError::Oracle(OracleError::Shape))?,
                balance_sum,
                moment,
            }),
            _ => Err(GateError::Oracle(OracleError::Shape)),
        }
    }

    /// Checks the post-state against `expected`, the oracle's: count, then conservation, then
    /// the moment, then every account's balance, then `PRAGMA integrity_check`.
    fn verify(&self, expected: Ledger) -> Result<Checksum, GateError> {
        let found = self.checksum()?;
        let fail = |err| Err(GateError::Oracle(err));
        if found.rows != expected.rows {
            return fail(OracleError::RowCount {
                expected: expected.rows,
                got: found.rows,
            });
        }
        if found.balance_sum != 0 {
            return fail(OracleError::BalanceSum {
                expected: 0,
                got: found.balance_sum,
            });
        }
        if i128::from(found.moment) != expected.moment {
            return fail(OracleError::Moment {
                expected: expected.moment,
                got: found.moment,
            });
        }
        if let Some(wrong) = self.first_wrong_balance(&expected.balances)? {
            return fail(wrong);
        }
        let lines = self.rows("PRAGMA integrity_check")?;
        let first = lines
            .first()
            .and_then(|line| line.first())
            .and_then(Value::to_text)
            .unwrap_or_default();
        if lines.len() != 1 || first != "ok" {
            return fail(OracleError::Integrity {
                first: first.to_owned(),
                lines: lines.len(),
            });
        }
        Ok(found)
    }

    /// The first account, by id, whose balance is not `balances[id - 1]`, read row by row so the
    /// check holds no copy of the table.
    fn first_wrong_balance(&self, balances: &[i64]) -> Result<Option<OracleError>, GateError> {
        let mut scan = self
            .conn
            .prepare("SELECT id, balance FROM accounts ORDER BY id")
            .map_err(engine("prepare the balance scan"))?;
        let mut wrong = None;
        scan.run_with_row_callback(|row| {
            if wrong.is_some() {
                return Ok(());
            }
            let int = |v: Option<&Value>| match v {
                Some(Value::Numeric(Numeric::Integer(i))) => Some(*i),
                _ => None,
            };
            let mut values = row.get_values();
            let (Some(id), Some(got)) = (int(values.next()), int(values.next())) else {
                wrong = Some(OracleError::Shape);
                return Ok(());
            };
            let expected = usize::try_from(id)
                .ok()
                .and_then(|id| id.checked_sub(1))
                .and_then(|at| balances.get(at))
                .copied();
            if expected != Some(got) {
                wrong = Some(OracleError::Balance { id, expected, got });
            }
            Ok(())
        })
        .map_err(engine("scan the balances"))?;
        Ok(wrong)
    }
}

/// Resets `stmt`, binds `params` to `?1..`, and runs it to its end.
fn step(stmt: &mut Statement, params: &[i64]) -> Result<(), LimboError> {
    stmt.reset()?;
    let indexes = std::iter::successors(Some(NonZero::<usize>::MIN), |i| i.checked_add(1));
    for (index, value) in indexes.zip(params) {
        stmt.bind_at(index, Value::from_i64(*value))?;
    }
    stmt.run_ignore_rows()
}

/// What the host was doing and what it is, recorded beside every report (CLAUDE.md §7).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HostInfo {
    pub os: &'static str,
    pub arch: &'static str,
    pub cpus: Option<usize>,
    pub loadavg: Option<[f64; 3]>,
    pub thread_cpu_clock: Option<&'static str>,
}

impl HostInfo {
    fn now() -> Self {
        Self {
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            cpus: std::thread::available_parallelism().ok().map(NonZero::get),
            loadavg: host::loadavg(),
            thread_cpu_clock: host::THREAD_CPU_CLOCK,
        }
    }
}

/// One verified run's figures. It exists only once the post-state oracle passed.
#[derive(Debug, Clone, PartialEq)]
pub struct WorkReport {
    pub config: RunConfig,
    /// Measured transactions committed and refused: together, `config.txns`.
    pub committed: u64,
    pub aborts_total: u64,
    pub wall: Dispersion,
    /// Median thread-CPU time of a transaction; none where the platform has no per-thread clock
    /// finer than a transaction.
    pub cpu_ns_per_txn_p50: Option<u64>,
    pub allocs: AllocTally,
    /// The median and the most of one transaction's allocator calls that obtained memory.
    pub allocs_per_txn_p50: u64,
    pub allocs_per_txn_max: u64,
    /// Growth of the database directory's files over the measured window (signed: a checkpoint
    /// may truncate).
    pub file_growth_bytes: i128,
    pub rss_peak_bytes: Option<u64>,
    /// What the toaster profile's memory budget held after the measured window.
    pub budget_held_bytes: Option<u64>,
    pub checksum: Checksum,
    pub host: HostInfo,
}

impl WorkReport {
    fn per_txn(&self, count: u64) -> f64 {
        count as f64 / self.config.txns.get() as f64
    }

    pub fn allocs_per_txn(&self) -> Result<f64, GateError> {
        Ok(self.per_txn(self.allocs.obtaining_calls()?))
    }

    /// Rows written per committed measured transaction: a debit and a credit.
    const ROWS_PER_TXN: u64 = 2;

    fn wal_bytes_per_row(&self) -> Result<f64, GateError> {
        let rows = self
            .committed
            .checked_mul(Self::ROWS_PER_TXN)
            .ok_or(GateError::Overflow("rows written"))?;
        Ok(if rows == 0 {
            0.0
        } else {
            self.file_growth_bytes as f64 / rows as f64
        })
    }

    /// The figures the regression guard compares.
    pub fn figures(&self) -> Result<GateFigures, GateError> {
        Ok(GateFigures {
            wall_ns_p50: self.wall.p50,
            wall_ns_p99: self.wall.p99,
            wall_ns_p999: self.wall.p999,
            stddev_ns: self.wall.stddev,
            allocs_per_txn_p50: self.allocs_per_txn_p50 as f64,
            allocs_per_txn: self.allocs_per_txn()?,
            allocs_per_txn_max: self.allocs_per_txn_max as f64,
        })
    }

    pub fn to_json(&self) -> Result<serde_json::Value, GateError> {
        let c = &self.config;
        Ok(serde_json::json!({
            "harness": "amphora-cc-gate",
            "storage": c.storage.name(),
            "mode": c.mode.name(),
            "txns": c.txns.get(),
            "warmup": c.warmup,
            "accounts": c.accounts.get(),
            "seed": c.seed,
            "committed": self.committed,
            "cpu_ns_per_txn_p50": self.cpu_ns_per_txn_p50,
            "wall_ns_p50": self.wall.p50,
            "wall_ns_p99": self.wall.p99,
            "wall_ns_p999": self.wall.p999,
            "wall_ns_max": self.wall.max,
            "stddev_ns": self.wall.stddev,
            "cv": self.wall.cv(),
            "p99_minus_p50_ns": self.wall.p99_minus_p50()?,
            "allocs_per_txn": self.allocs_per_txn()?,
            "allocs_per_txn_p50": self.allocs_per_txn_p50,
            "allocs_per_txn_max": self.allocs_per_txn_max,
            "alloc_bytes_per_txn": self.per_txn(self.allocs.alloc_bytes),
            "alloc_window": {
                "alloc_calls": self.allocs.alloc_calls,
                "alloc_bytes": self.allocs.alloc_bytes,
                "dealloc_calls": self.allocs.dealloc_calls,
                "realloc_calls": self.allocs.realloc_calls,
            },
            "wal_bytes_per_row": self.wal_bytes_per_row()?,
            "aborts_total": self.aborts_total,
            "rss_peak_bytes": self.rss_peak_bytes,
            "budget_held_bytes": self.budget_held_bytes,
            "memory_budget_bytes": match c.storage {
                Storage::Versioned { memory_bytes } => memory_bytes.map(NonZero::get),
                Storage::Wal => None,
            },
            "post_state": {
                "verified": true,
                "rows": self.checksum.rows,
                "balance_sum": self.checksum.balance_sum,
                "id_balance_moment": self.checksum.moment,
                "integrity_check": "ok",
            },
            "host": {
                "os": self.host.os,
                "arch": self.host.arch,
                "cpus": self.host.cpus,
                "loadavg": self.host.loadavg,
                "thread_cpu_clock": self.host.thread_cpu_clock,
            },
        }))
    }
}

/// The bytes of the files directly in `dir`.
fn dir_bytes(dir: &Path) -> Result<u64, GateError> {
    let mut total = 0_u64;
    for entry in std::fs::read_dir(dir).map_err(io("list the run directory"))? {
        let meta = entry
            .and_then(|e| e.metadata())
            .map_err(io("stat a database file"))?;
        if meta.is_file() {
            total = total
                .checked_add(meta.len())
                .ok_or(GateError::Overflow("directory bytes"))?;
        }
    }
    Ok(total)
}

/// Runs `config`'s fixed work on a fresh database in `dir` (which it must have to itself), each
/// transfer through `body` (production: [`Bank::transfer`]; a test's seam for injected work), and
/// returns the report once the post-state oracle passed.
pub fn run(
    config: &RunConfig,
    dir: &Path,
    mut body: impl FnMut(&mut Bank, Transfer) -> Result<Outcome, GateError>,
) -> Result<WorkReport, GateError> {
    let mut bank = Bank::open(dir, config.storage, config.mode, config.accounts)?;
    let mut rng = SplitMix64(config.seed);
    let mut ledger = Ledger::new(config.accounts)?;
    let (mut committed, mut aborts_total) = (0_u64, 0_u64);
    let mut count_outcome = |outcome: Outcome| -> Result<(), GateError> {
        let count = match outcome {
            Outcome::Committed => &mut committed,
            Outcome::Refused => &mut aborts_total,
        };
        *count = count
            .checked_add(1)
            .ok_or(GateError::Overflow("txn count"))?;
        Ok(())
    };
    for _ in 0..config.warmup {
        let t = Transfer::draw(&mut rng, config.accounts)?;
        let outcome = body(&mut bank, t)?;
        ledger.settle(t, outcome)?;
    }
    let n = usize::try_from(config.txns.get()).map_err(|_| GateError::Overflow("txns"))?;
    let reserve = |v: &mut Vec<u64>| {
        v.try_reserve_exact(n).map_err(|_| GateError::Io {
            during: "reserve the latency samples",
            source: std::io::Error::from(std::io::ErrorKind::OutOfMemory),
        })
    };
    let (mut wall, mut cpu, mut txn_allocs) = (Vec::new(), Vec::new(), Vec::new());
    reserve(&mut wall)?;
    reserve(&mut cpu)?;
    reserve(&mut txn_allocs)?;
    let files_before = dir_bytes(dir)?;
    let window = AllocWindow::open()?;
    for _ in 0..config.txns.get() {
        let t = Transfer::draw(&mut rng, config.accounts)?;
        let txn_window = AllocWindow::open()?;
        let cpu_start = host::thread_cpu_ns()?;
        let start = Instant::now();
        let outcome = body(&mut bank, t)?;
        let elapsed = start.elapsed();
        let cpu_end = host::thread_cpu_ns()?;
        txn_allocs.push(txn_window.close()?.obtaining_calls()?);
        wall.push(u64::try_from(elapsed.as_nanos()).map_err(|_| GateError::Overflow("latency"))?);
        if let (Some(a), Some(b)) = (cpu_start, cpu_end) {
            cpu.push(b.checked_sub(a).ok_or(GateError::ThreadClock)?);
        }
        count_outcome(outcome)?;
        ledger.settle(t, outcome)?;
    }
    let allocs = window.close()?;
    let file_growth_bytes = i128::from(dir_bytes(dir)?)
        .checked_sub(i128::from(files_before))
        .ok_or(GateError::Overflow("file growth"))?;
    let budget_held_bytes = bank.budget.as_ref().map(|b| b.held());
    let checksum = bank.verify(ledger)?;
    let txn_allocs = Dispersion::of(&mut txn_allocs)?;
    let cpu_ns_per_txn_p50 = if cpu.is_empty() {
        None
    } else {
        Some(Dispersion::of(&mut cpu)?.p50)
    };
    Ok(WorkReport {
        config: *config,
        committed,
        aborts_total,
        wall: Dispersion::of(&mut wall)?,
        cpu_ns_per_txn_p50,
        allocs,
        allocs_per_txn_p50: txn_allocs.p50,
        allocs_per_txn_max: txn_allocs.max,
        file_growth_bytes,
        rss_peak_bytes: host::peak_rss_bytes(),
        budget_held_bytes,
        checksum,
        host: HostInfo::now(),
    })
}

/// The figures the regression guard compares between a baseline and a candidate.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct GateFigures {
    pub wall_ns_p50: u64,
    pub wall_ns_p99: u64,
    pub wall_ns_p999: u64,
    pub stddev_ns: f64,
    /// The median transaction's allocations, the window's mean, and the most of one transaction
    /// (the module's note says why all three).
    pub allocs_per_txn_p50: f64,
    pub allocs_per_txn: f64,
    pub allocs_per_txn_max: f64,
}

impl GateFigures {
    /// Reads the gated figures from a report line [`WorkReport::to_json`] wrote.
    pub fn from_json(report: &serde_json::Value) -> Result<Self, GateError> {
        let int = |field: &'static str| {
            report
                .get(field)
                .and_then(serde_json::Value::as_u64)
                .ok_or(GateError::Baseline(field))
        };
        let float = |field: &'static str| {
            report
                .get(field)
                .and_then(serde_json::Value::as_f64)
                .ok_or(GateError::Baseline(field))
        };
        Ok(Self {
            wall_ns_p50: int("wall_ns_p50")?,
            wall_ns_p99: int("wall_ns_p99")?,
            wall_ns_p999: int("wall_ns_p999")?,
            stddev_ns: float("stddev_ns")?,
            allocs_per_txn_p50: float("allocs_per_txn_p50")?,
            allocs_per_txn: float("allocs_per_txn")?,
            allocs_per_txn_max: float("allocs_per_txn_max")?,
        })
    }
}

/// A gated figure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Metric {
    P50,
    P99,
    P999,
    StdDev,
    AllocsPerTxnP50,
    AllocsPerTxnMean,
    AllocsPerTxnMax,
}

impl Metric {
    fn name(self) -> &'static str {
        match self {
            Self::P50 => "wall_ns_p50",
            Self::P99 => "wall_ns_p99",
            Self::P999 => "wall_ns_p999",
            Self::StdDev => "stddev_ns",
            Self::AllocsPerTxnP50 => "allocs_per_txn_p50",
            Self::AllocsPerTxnMean => "allocs_per_txn",
            Self::AllocsPerTxnMax => "allocs_per_txn_max",
        }
    }
}

/// A figure past its limit: the candidate's value against the baseline's and the limit derived
/// from it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Violation {
    pub metric: Metric,
    pub baseline: f64,
    pub candidate: f64,
    pub limit: f64,
}

/// The guard's answer: passed when no figure is past its limit.
#[derive(Debug, Clone, PartialEq)]
pub struct Verdict {
    pub violations: Vec<Violation>,
}

impl Verdict {
    pub fn passed(&self) -> bool {
        self.violations.is_empty()
    }

    pub fn to_json(&self) -> serde_json::Value {
        let violations: Vec<serde_json::Value> = self
            .violations
            .iter()
            .map(|v| {
                serde_json::json!({
                    "metric": v.metric.name(),
                    "baseline": v.baseline,
                    "candidate": v.candidate,
                    "limit": v.limit,
                })
            })
            .collect();
        serde_json::json!({
            "gate": if self.passed() { "pass" } else { "fail" },
            "violations": violations,
        })
    }
}

/// Rejects a candidate that regresses a latency percentile or `σ` past `max_ratio_*` times the
/// baseline's, whose median or mean allocations per transaction exceed the baseline's by
/// `max_alloc_delta_per_txn` or more, or one transaction of which allocates where no baseline
/// transaction did, whatever its latency median did.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RegressionGuard {
    pub max_ratio_p50: f64,
    pub max_ratio_p99: f64,
    pub max_ratio_p999: f64,
    pub max_ratio_stddev: f64,
    pub max_alloc_delta_per_txn: f64,
}

impl RegressionGuard {
    /// Item 0.1's acceptance criterion: `+0.1` allocations per transaction, or `> 1.05×` in
    /// `p99.9` or `σ`, fails. The design names no other ratio, so `p50` and `p99` take the same
    /// `1.05×`.
    pub const ITEM_0_1: Self = Self {
        max_ratio_p50: 1.05,
        max_ratio_p99: 1.05,
        max_ratio_p999: 1.05,
        max_ratio_stddev: 1.05,
        max_alloc_delta_per_txn: 0.1,
    };

    pub fn check(&self, baseline: &GateFigures, candidate: &GateFigures) -> Verdict {
        let ratios = [
            (
                Metric::P50,
                baseline.wall_ns_p50 as f64,
                candidate.wall_ns_p50 as f64,
                self.max_ratio_p50,
            ),
            (
                Metric::P99,
                baseline.wall_ns_p99 as f64,
                candidate.wall_ns_p99 as f64,
                self.max_ratio_p99,
            ),
            (
                Metric::P999,
                baseline.wall_ns_p999 as f64,
                candidate.wall_ns_p999 as f64,
                self.max_ratio_p999,
            ),
            (
                Metric::StdDev,
                baseline.stddev_ns,
                candidate.stddev_ns,
                self.max_ratio_stddev,
            ),
        ];
        let mut violations: Vec<Violation> = ratios
            .into_iter()
            .filter_map(|(metric, base, cand, ratio)| {
                let limit = base * ratio;
                if cand > limit {
                    Some(Violation {
                        metric,
                        baseline: base,
                        candidate: cand,
                        limit,
                    })
                } else {
                    None
                }
            })
            .collect();
        for (metric, base, cand) in [
            (
                Metric::AllocsPerTxnP50,
                baseline.allocs_per_txn_p50,
                candidate.allocs_per_txn_p50,
            ),
            (
                Metric::AllocsPerTxnMean,
                baseline.allocs_per_txn,
                candidate.allocs_per_txn,
            ),
        ] {
            let limit = base + self.max_alloc_delta_per_txn;
            if cand >= limit {
                violations.push(Violation {
                    metric,
                    baseline: base,
                    candidate: cand,
                    limit,
                });
            }
        }
        if baseline.allocs_per_txn_max == 0.0 && candidate.allocs_per_txn_max > 0.0 {
            violations.push(Violation {
                metric: Metric::AllocsPerTxnMax,
                baseline: 0.0,
                candidate: candidate.allocs_per_txn_max,
                limit: 0.0,
            });
        }
        Verdict { violations }
    }
}

/// A command line that could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArgError {
    Unknown(String),
    MissingValue(&'static str),
    BadValue {
        flag: &'static str,
        value: String,
    },
    Missing(&'static str),
    /// `--memory-bytes` budgets the versioned storage only.
    MemoryWithoutVersioned,
}

impl fmt::Display for ArgError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unknown(flag) => write!(f, "unknown argument {flag:?}"),
            Self::MissingValue(flag) => write!(f, "{flag} needs a value"),
            Self::BadValue { flag, value } => write!(f, "{flag}: cannot use {value:?}"),
            Self::Missing(flag) => write!(f, "{flag} is required"),
            Self::MemoryWithoutVersioned => {
                write!(
                    f,
                    "--memory-bytes budgets the versioned storage: add --storage versioned"
                )
            }
        }
    }
}

/// pgbench's accounts at scale factor 1 (PostgreSQL docs, pgbench: "100000 rows" in
/// `pgbench_accounts` per scale unit): `--accounts`' default.
const PGBENCH_SCALE_1_ACCOUNTS: NonZero<u64> = match NonZero::new(100_000) {
    Some(n) => n,
    None => NonZero::<u64>::MIN,
};

/// The seed when `--seed` is absent: any fixed value replays; this one is SplitMix64's paper's
/// golden-ratio increment.
const DEFAULT_SEED: u64 = 0x9e37_79b9_7f4a_7c15;

/// A parsed command line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Args {
    pub config: RunConfig,
    /// Where the run's own directory is made (`<dir>/cc-gate-<pid>`); the working directory
    /// when absent.
    pub dir: Option<PathBuf>,
    /// A report line to gate this run against with [`RegressionGuard::ITEM_0_1`].
    pub baseline: Option<PathBuf>,
}

pub const USAGE: &str = "usage: amphora-cc-gate --txns N --storage wal|versioned --mode cpu|durable \
[--warmup N (default: --txns)] [--accounts N (default 100000)] [--seed N] \
[--memory-bytes N (versioned only)] [--dir DIR] [--baseline REPORT.jsonl]";

impl Args {
    pub fn parse(args: &[String]) -> Result<Self, ArgError> {
        let mut txns = None;
        let mut warmup = None;
        let mut accounts = None;
        let mut seed = None;
        let mut memory = None;
        let mut storage = None;
        let mut mode = None;
        let mut dir = None;
        let mut baseline = None;
        let mut it = args.iter();
        while let Some(arg) = it.next() {
            let flag: &'static str = match arg.as_str() {
                "--txns" => "--txns",
                "--warmup" => "--warmup",
                "--accounts" => "--accounts",
                "--seed" => "--seed",
                "--memory-bytes" => "--memory-bytes",
                "--storage" => "--storage",
                "--mode" => "--mode",
                "--dir" => "--dir",
                "--baseline" => "--baseline",
                other => return Err(ArgError::Unknown(other.to_owned())),
            };
            let value = it.next().ok_or(ArgError::MissingValue(flag))?;
            let bad = || ArgError::BadValue {
                flag,
                value: value.clone(),
            };
            let number = || value.parse::<u64>().map_err(|_| bad());
            let positive = || number().and_then(|n| NonZero::new(n).ok_or_else(bad));
            match flag {
                "--txns" => txns = Some(positive()?),
                "--warmup" => warmup = Some(number()?),
                "--accounts" => accounts = Some(positive()?),
                "--seed" => seed = Some(number()?),
                "--memory-bytes" => memory = Some(positive()?),
                "--storage" => {
                    storage = Some(match value.as_str() {
                        "wal" => false,
                        "versioned" => true,
                        _ => return Err(bad()),
                    });
                }
                "--mode" => {
                    mode = Some(match value.as_str() {
                        "cpu" => Mode::Cpu,
                        "durable" => Mode::Durable,
                        _ => return Err(bad()),
                    });
                }
                "--dir" => dir = Some(PathBuf::from(value)),
                _ => baseline = Some(PathBuf::from(value)),
            }
        }
        let txns = txns.ok_or(ArgError::Missing("--txns"))?;
        let storage = match (storage.ok_or(ArgError::Missing("--storage"))?, memory) {
            (true, memory_bytes) => Storage::Versioned { memory_bytes },
            (false, None) => Storage::Wal,
            (false, Some(_)) => return Err(ArgError::MemoryWithoutVersioned),
        };
        Ok(Self {
            config: RunConfig {
                storage,
                mode: mode.ok_or(ArgError::Missing("--mode"))?,
                txns,
                warmup: warmup.unwrap_or(txns.get()),
                accounts: accounts.unwrap_or(PGBENCH_SCALE_1_ACCOUNTS),
                seed: seed.unwrap_or(DEFAULT_SEED),
            },
            dir,
            baseline,
        })
    }
}

/// The host's clocks, peak resident set and load, behind `cfg` with a fallback beside each:
/// Linux and macOS (Apple Silicon) through POSIX calls, Windows through `psapi`, `None` where the
/// platform has no such figure.
mod host {
    use super::GateError;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub const THREAD_CPU_CLOCK: Option<&str> = Some("clock_gettime(CLOCK_THREAD_CPUTIME_ID)");
    /// Windows' `GetThreadTimes` advances at the scheduler tick, coarser than one transaction, and
    /// `QueryThreadCycleTime`'s cycles are not time (its docs: do not convert them to elapsed
    /// time), so there is no per-transaction CPU clock there.
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    pub const THREAD_CPU_CLOCK: Option<&str> = None;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    mod posix {
        use std::ffi::{c_double, c_int, c_long};

        /// `struct timespec` (`<time.h>`): `time_t` then `long`, both `long` on LP64 Linux and
        /// macOS (16 bytes, checked with the C compiler on macOS arm64).
        #[repr(C)]
        struct Timespec {
            tv_sec: c_long,
            tv_nsec: c_long,
        }

        /// `<linux/time.h>`.
        #[cfg(target_os = "linux")]
        const CLOCK_THREAD_CPUTIME_ID: c_int = 3;
        /// `<time.h>`'s `_CLOCK_THREAD_CPUTIME_ID` (checked with the C compiler on macOS arm64).
        #[cfg(target_os = "macos")]
        const CLOCK_THREAD_CPUTIME_ID: c_int = 16;

        unsafe extern "C" {
            fn clock_gettime(clock: c_int, tp: *mut Timespec) -> c_int;
            fn getloadavg(loadavg: *mut c_double, nelem: c_int) -> c_int;
        }

        const NANOS_PER_SEC: u64 = 1_000_000_000;

        pub fn thread_cpu_ns() -> Option<u64> {
            let mut ts = Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            // SAFETY: `ts` is a live, writable `struct timespec` laid out as `<time.h>` declares.
            let done = unsafe { clock_gettime(CLOCK_THREAD_CPUTIME_ID, &raw mut ts) };
            if done != 0 {
                return None;
            }
            u64::try_from(ts.tv_sec)
                .ok()?
                .checked_mul(NANOS_PER_SEC)?
                .checked_add(u64::try_from(ts.tv_nsec).ok()?)
        }

        pub fn loadavg() -> Option<[f64; 3]> {
            let mut avg = [0.0_f64; 3];
            // SAFETY: `avg` is a live, writable array of the 3 doubles `nelem` names.
            let got = unsafe { getloadavg(avg.as_mut_ptr(), 3) };
            if got == 3 { Some(avg) } else { None }
        }

        #[cfg(target_os = "macos")]
        pub mod rusage {
            use std::ffi::{c_int, c_long};

            /// `struct timeval` (`<sys/_types/_timeval.h>`: a `long`, then an `int32_t`).
            #[repr(C)]
            struct Timeval {
                _sec: c_long,
                _usec: i32,
            }

            /// `struct rusage` (`<sys/resource.h>`): two times, then fourteen `long`s,
            /// `ru_maxrss` first (144 bytes, checked with the C compiler on macOS arm64).
            #[repr(C)]
            struct Rusage {
                _utime: Timeval,
                _stime: Timeval,
                ru_maxrss: c_long,
                _rest: [c_long; 13],
            }

            const RUSAGE_SELF: c_int = 0;

            unsafe extern "C" {
                fn getrusage(who: c_int, usage: *mut Rusage) -> c_int;
            }

            /// `ru_maxrss`, which macOS gives in bytes (getrusage(2)).
            pub fn max_rss_bytes() -> Option<u64> {
                let mut usage = Rusage {
                    _utime: Timeval { _sec: 0, _usec: 0 },
                    _stime: Timeval { _sec: 0, _usec: 0 },
                    ru_maxrss: 0,
                    _rest: [0; 13],
                };
                // SAFETY: `usage` is a live, writable `struct rusage` laid out as
                // `<sys/resource.h>` declares.
                let done = unsafe { getrusage(RUSAGE_SELF, &raw mut usage) };
                if done == 0 {
                    u64::try_from(usage.ru_maxrss).ok()
                } else {
                    None
                }
            }
        }
    }

    #[cfg(target_os = "windows")]
    mod windows {
        use std::ffi::c_void;

        /// `PROCESS_MEMORY_COUNTERS` (`<psapi.h>`).
        #[repr(C)]
        struct ProcessMemoryCounters {
            cb: u32,
            _page_fault_count: u32,
            peak_working_set_size: usize,
            _working_set_size: usize,
            _quota_peak_paged_pool_usage: usize,
            _quota_paged_pool_usage: usize,
            _quota_peak_non_paged_pool_usage: usize,
            _quota_non_paged_pool_usage: usize,
            _pagefile_usage: usize,
            _peak_pagefile_usage: usize,
        }

        unsafe extern "system" {
            fn GetCurrentProcess() -> *mut c_void;
            fn K32GetProcessMemoryInfo(
                process: *mut c_void,
                counters: *mut ProcessMemoryCounters,
                cb: u32,
            ) -> i32;
        }

        pub fn peak_rss_bytes() -> Option<u64> {
            let cb = u32::try_from(std::mem::size_of::<ProcessMemoryCounters>()).ok()?;
            let mut counters = ProcessMemoryCounters {
                cb,
                _page_fault_count: 0,
                peak_working_set_size: 0,
                _working_set_size: 0,
                _quota_peak_paged_pool_usage: 0,
                _quota_paged_pool_usage: 0,
                _quota_peak_non_paged_pool_usage: 0,
                _quota_non_paged_pool_usage: 0,
                _pagefile_usage: 0,
                _peak_pagefile_usage: 0,
            };
            // SAFETY: `GetCurrentProcess` returns a pseudo-handle that needs no closing;
            // `counters` is a live, writable `PROCESS_MEMORY_COUNTERS` whose `cb` is its size.
            let ok = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &raw mut counters, cb) };
            if ok == 0 {
                return None;
            }
            u64::try_from(counters.peak_working_set_size).ok()
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub fn thread_cpu_ns() -> Result<Option<u64>, GateError> {
        posix::thread_cpu_ns()
            .map(Some)
            .ok_or(GateError::ThreadClock)
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    pub fn thread_cpu_ns() -> Result<Option<u64>, GateError> {
        Ok(None)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub fn loadavg() -> Option<[f64; 3]> {
        posix::loadavg()
    }

    /// Windows keeps no load average.
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    pub fn loadavg() -> Option<[f64; 3]> {
        None
    }

    /// Linux's `VmHWM` (`/proc/self/status`, in kB per proc(5)).
    #[cfg(target_os = "linux")]
    pub fn peak_rss_bytes() -> Option<u64> {
        const BYTES_PER_KB: u64 = 1024;
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let kb: u64 = status
            .lines()
            .find_map(|line| line.strip_prefix("VmHWM:"))?
            .trim()
            .strip_suffix("kB")?
            .trim()
            .parse()
            .ok()?;
        kb.checked_mul(BYTES_PER_KB)
    }

    #[cfg(target_os = "macos")]
    pub fn peak_rss_bytes() -> Option<u64> {
        posix::rusage::max_rss_bytes()
    }

    #[cfg(target_os = "windows")]
    pub fn peak_rss_bytes() -> Option<u64> {
        windows::peak_rss_bytes()
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    pub fn peak_rss_bytes() -> Option<u64> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(storage: Storage, txns: u64, accounts: u64) -> RunConfig {
        RunConfig {
            storage,
            mode: Mode::Cpu,
            txns: NonZero::new(txns).unwrap(),
            warmup: txns,
            accounts: NonZero::new(accounts).unwrap(),
            seed: 7,
        }
    }

    const VERSIONED: Storage = Storage::Versioned { memory_bytes: None };

    /// Amphora's engine keeps process-wide state whose upkeep runs on whichever thread reaches
    /// it, so a run beside another test's run in this process allocates differently on its own
    /// thread (measured: two identical runs ~1.5k allocations apart of ~867k when concurrent,
    /// equal in 3 of 3 alone). The tests that run the engine take turns; the gate's binary runs
    /// one database per process.
    static ENGINE: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn engine_turn() -> std::sync::MutexGuard<'static, ()> {
        ENGINE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Shim: one `Vec::with_capacity(64)` inside a window is exactly one 64-byte allocation and
    /// one deallocation on this thread, whatever other threads do (T-T1.2.1 harness).
    #[test]
    fn a_window_counts_exactly_the_calls_made_inside_it() {
        let window = AllocWindow::open().unwrap();
        drop(std::hint::black_box(Vec::<u8>::with_capacity(64)));
        let got = window.close().unwrap();
        assert_eq!(
            got,
            AllocTally {
                alloc_calls: 1,
                alloc_bytes: 64,
                dealloc_calls: 1,
                realloc_calls: 0,
            }
        );
    }

    /// S0.1.1 (allocation trap): one 64-byte `Vec::with_capacity` added to every transaction's
    /// hot path is exactly one more allocation per transaction, and the guard fails it.
    #[test]
    fn s0_1_1_one_extra_64_byte_vec_per_txn_is_caught_and_fails_the_guard() {
        let _turn = engine_turn();
        for storage in [Storage::Wal, VERSIONED] {
            let txns = 200;
            let cfg = config(storage, txns, 64);
            let base_dir = tempfile::tempdir().unwrap();
            let trap_dir = tempfile::tempdir().unwrap();
            let base = run(&cfg, base_dir.path(), Bank::transfer).unwrap();
            let trapped = run(&cfg, trap_dir.path(), |bank, t| {
                drop(std::hint::black_box(Vec::<u8>::with_capacity(64)));
                bank.transfer(t)
            })
            .unwrap();
            assert_eq!(
                trapped.allocs_per_txn_p50,
                base.allocs_per_txn_p50 + 1,
                "{storage:?}"
            );
            let verdict = RegressionGuard::ITEM_0_1
                .check(&base.figures().unwrap(), &trapped.figures().unwrap());
            assert!(!verdict.passed(), "{storage:?}");
            let alloc = verdict
                .violations
                .iter()
                .find(|v| v.metric == Metric::AllocsPerTxnP50)
                .expect("an allocation violation");
            assert_eq!(alloc.candidate - alloc.baseline, 1.0, "{storage:?}");
        }
    }

    /// The baseline distribution of S0.1.2: 2,000 latencies, 20 each of 100,000 + k·1,000 ns
    /// for k in 0..100.
    fn baseline_latencies() -> Vec<u64> {
        (0..2000_u64).map(|i| 100_000 + (i % 100) * 1_000).collect()
    }

    /// S0.1.2's candidate: every latency 15% faster, and 0.5% of them (every 200th, all k = 99)
    /// stalled 20 ms.
    fn spiked_latencies() -> Vec<u64> {
        (0..2000_u64)
            .map(|i| {
                let faster = (100_000 + (i % 100) * 1_000) * 85 / 100;
                if i % 200 == 199 {
                    faster + 20_000_000
                } else {
                    faster
                }
            })
            .collect()
    }

    /// S0.1.2 (tail-spike masking): the median improves 15% yet the guard fails on p99.9 and σ,
    /// and on nothing else. Expected percentiles worked by hand from nearest rank ⌈q·2000⌉.
    #[test]
    fn s0_1_2_a_masked_tail_spike_improves_p50_yet_fails_on_p999_and_sigma() {
        let base = Dispersion::of(&mut baseline_latencies()).unwrap();
        let spiked = Dispersion::of(&mut spiked_latencies()).unwrap();
        // Ranks 1000, 1980, 1998 fall in blocks k = 49, 98, 99.
        assert_eq!((base.p50, base.p99, base.p999), (149_000, 198_000, 199_000));
        // Candidate blocks of 20 for k < 99, 10 unstalled k = 99, then the 10 stalls.
        assert_eq!(
            (spiked.p50, spiked.p99, spiked.p999),
            (126_650, 168_300, 20_169_150)
        );
        let figures = |d: &Dispersion| GateFigures {
            wall_ns_p50: d.p50,
            wall_ns_p99: d.p99,
            wall_ns_p999: d.p999,
            stddev_ns: d.stddev,
            allocs_per_txn_p50: 3.0,
            allocs_per_txn: 3.0,
            allocs_per_txn_max: 3.0,
        };
        let verdict = RegressionGuard::ITEM_0_1.check(&figures(&base), &figures(&spiked));
        let failed: Vec<Metric> = verdict.violations.iter().map(|v| v.metric).collect();
        assert_eq!(failed, vec![Metric::P999, Metric::StdDev]);
    }

    /// S0.1.3 (silent corruption): one committed row's balance moved by +1 with the row count
    /// unchanged fails the oracle, and the run yields no report at all.
    #[test]
    fn s0_1_3_one_row_plus_one_fails_the_oracle_before_any_score() {
        let _turn = engine_turn();
        for storage in [Storage::Wal, VERSIONED] {
            let cfg = config(storage, 50, 16);
            let dir = tempfile::tempdir().unwrap();
            let mut seen = 0;
            let got = run(&cfg, dir.path(), |bank, t| {
                let outcome = bank.transfer(t)?;
                seen += 1;
                if seen == 2 * cfg.txns.get() {
                    bank.rows("UPDATE accounts SET balance = balance + 1 WHERE id = 3")?;
                }
                Ok(outcome)
            });
            match got {
                Err(GateError::Oracle(OracleError::BalanceSum {
                    expected: 0,
                    got: 1,
                })) => {}
                other => panic!("{storage:?}: expected the oracle to refuse, got {other:?}"),
            }
        }
    }

    /// The moment catches what conservation cannot: +1 on one row and −1 on another keeps the
    /// count and the sum, and still fails the oracle.
    #[test]
    fn a_balance_moved_between_rows_without_a_transfer_fails_the_oracle() {
        let _turn = engine_turn();
        let cfg = config(Storage::Wal, 20, 16);
        let dir = tempfile::tempdir().unwrap();
        let mut seen = 0;
        let got = run(&cfg, dir.path(), |bank, t| {
            let outcome = bank.transfer(t)?;
            seen += 1;
            if seen == 2 * cfg.txns.get() {
                bank.rows("UPDATE accounts SET balance = balance + 1 WHERE id = 3")?;
                bank.rows("UPDATE accounts SET balance = balance - 1 WHERE id = 5")?;
            }
            Ok(outcome)
        });
        assert!(
            matches!(got, Err(GateError::Oracle(OracleError::Moment { .. }))),
            "{got:?}"
        );
    }

    /// S0.1.3 (silent corruption the sum and the moment both miss): every transfer runs one
    /// account along on both ends, so the sum stays 0 and `Σ id·balance` moves by the same
    /// `delta·(to − from)`. Expect the oracle to name a wrong account's balance.
    #[test]
    fn a_transfer_moved_to_the_wrong_accounts_fails_the_oracle_by_account() {
        let _turn = engine_turn();
        let accounts = 8;
        let cfg = config(Storage::Wal, 1, accounts);
        let dir = tempfile::tempdir().unwrap();
        let mut misdirected = 0;
        let got = run(&cfg, dir.path(), |bank, t| {
            let offset = if t.from.max(t.to) < accounts as i64 {
                1
            } else {
                -1
            };
            if t.from != t.to {
                misdirected += 1;
            }
            bank.transfer(Transfer {
                from: t.from + offset,
                to: t.to + offset,
                delta: t.delta,
            })
        });
        assert!(misdirected > 0, "non-vacuous: a transfer moved money");
        assert!(
            matches!(got, Err(GateError::Oracle(OracleError::Balance { .. }))),
            "{got:?}"
        );
    }

    /// Item 0.1's `+0.1` allocations per transaction: over a baseline of 10 transactions that
    /// allocate nothing, a candidate one transaction of which allocates once keeps the median at
    /// 0 and raises the mean to 0.1 and the most to 1. Expect the guard to fail it on both.
    #[test]
    fn one_allocation_in_ten_transactions_over_an_allocation_free_baseline_fails_the_guard() {
        let figures = |allocs: &mut [u64]| {
            let d = Dispersion::of(allocs).unwrap();
            GateFigures {
                wall_ns_p50: 100,
                wall_ns_p99: 100,
                wall_ns_p999: 100,
                stddev_ns: 0.0,
                allocs_per_txn_p50: d.p50 as f64,
                allocs_per_txn: allocs.iter().sum::<u64>() as f64 / allocs.len() as f64,
                allocs_per_txn_max: d.max as f64,
            }
        };
        let baseline = figures(&mut [0; 10]);
        let candidate = figures(&mut [0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
        assert_eq!(candidate.allocs_per_txn_p50, 0.0);
        let verdict = RegressionGuard::ITEM_0_1.check(&baseline, &candidate);
        let failed: Vec<Metric> = verdict.violations.iter().map(|v| v.metric).collect();
        assert_eq!(
            failed,
            vec![Metric::AllocsPerTxnMean, Metric::AllocsPerTxnMax]
        );
        assert!(
            RegressionGuard::ITEM_0_1
                .check(&baseline, &baseline)
                .passed()
        );
    }

    /// S0.1.4 (toaster): the versioned storage under the toaster's 512 MiB completes the fixed
    /// work with exact conservation, its storage drawing from the budget and never past it.
    #[test]
    fn s0_1_4_a_toaster_budget_run_completes_conserved_within_its_cap() {
        let _turn = engine_turn();
        const TOASTER_BYTES: u64 = 512 << 20;
        let storage = Storage::Versioned {
            memory_bytes: NonZero::new(TOASTER_BYTES),
        };
        let cfg = config(storage, 300, 1000);
        let dir = tempfile::tempdir().unwrap();
        let report = run(&cfg, dir.path(), Bank::transfer).unwrap();
        assert_eq!(report.committed + report.aborts_total, 300);
        assert_eq!(report.checksum.rows, 1000);
        assert_eq!(report.checksum.balance_sum, 0);
        let held = report.budget_held_bytes.unwrap();
        assert!(held > 0 && held <= TOASTER_BYTES, "held {held}");
        let json = report.to_json().unwrap();
        assert_eq!(json["memory_budget_bytes"], TOASTER_BYTES);
    }

    /// A report line read back gives the guard the same figures, and an identical candidate
    /// passes.
    #[test]
    fn a_report_line_round_trips_its_gated_figures_and_passes_against_itself() {
        let _turn = engine_turn();
        let cfg = config(Storage::Wal, 40, 16);
        let dir = tempfile::tempdir().unwrap();
        let report = run(&cfg, dir.path(), Bank::transfer).unwrap();
        let figures = report.figures().unwrap();
        let line = report.to_json().unwrap().to_string();
        let read = GateFigures::from_json(&serde_json::from_str(&line).unwrap()).unwrap();
        assert_eq!(read, figures);
        assert!(RegressionGuard::ITEM_0_1.check(&read, &figures).passed());
    }

    fn args(line: &str) -> Vec<String> {
        line.split_whitespace().map(str::to_owned).collect()
    }

    #[test]
    fn the_command_line_is_parsed_once_into_a_run_or_refused_typed() {
        let parsed = Args::parse(&args("--txns 500 --storage versioned --mode cpu")).unwrap();
        assert_eq!(
            parsed.config,
            RunConfig {
                storage: VERSIONED,
                mode: Mode::Cpu,
                txns: NonZero::new(500).unwrap(),
                warmup: 500,
                accounts: NonZero::new(100_000).unwrap(),
                seed: DEFAULT_SEED,
            }
        );
        assert_eq!(
            Args::parse(&args("--txns 5 --storage wal --mode cpu --memory-bytes 9")),
            Err(ArgError::MemoryWithoutVersioned)
        );
        assert_eq!(
            Args::parse(&args("--txns 0 --storage wal --mode cpu")),
            Err(ArgError::BadValue {
                flag: "--txns",
                value: "0".into()
            })
        );
        assert_eq!(
            Args::parse(&args("--storage wal --mode cpu")),
            Err(ArgError::Missing("--txns"))
        );
        assert_eq!(
            Args::parse(&args("--txns 5 --storage lsm --mode cpu")),
            Err(ArgError::BadValue {
                flag: "--storage",
                value: "lsm".into()
            })
        );
        assert_eq!(
            Args::parse(&args("--txns 5 --storage wal --mode cpu --txns")),
            Err(ArgError::MissingValue("--txns"))
        );
    }
}
