//! The suite's databases (`crate::suite`), each as it ships or as Amphora runs: each opens fresh,
//! takes the load in transactions, and gives each client a session of its own that runs a
//! statement's parts and takes every column of every row it answers. A write is acknowledged as each
//! database acknowledges a durable commit:
//! - **amphora** / **amphora-pg**: reads on the store's readers, on what is committed; writes handed
//!   to its writer (one group: the suite's data isn't split by key), committed with whatever else
//!   came, and answered once its flusher made them durable. `amphora` opens SQLite dialect;
//!   `amphora-pg` opens PostgreSQL dialect (`Db::open_postgres_sharing`). AMPHORA_STORAGE=versioned
//!   selects versioned storage (required for `--columnar`); otherwise the pager row-store runs.
//!   AMPHORA_PACK_LOG=1 packs its log; AMPHORA_PAGE_LOG=1 logs a page a frame (the log before
//!   decision 37, for comparing against the mixed log Amphora ships in one binary);
//!   AMPHORA_READER_PAGES sets each reader's page budget, AMPHORA_WRITER_PAGES its writer's;
//!   AMPHORA_COMMIT_ROWS the statements a commit takes at most; AMPHORA_SHARED_PAGES unset or
//!   `process` shares the process's pool among its connections, `0` none, `<pages>` a pool of its
//!   own;
//! - **turso**: upstream Turso at 3e09a82 with its defaults, a connection a client;
//! - **sqlite**: SQLite in WAL with `synchronous = FULL` (on macOS through `F_FULLFSYNC`), a
//!   connection a client; **sqlite-tuned** the same, its page cache and memory map given what
//!   Amphora's process pool takes of this machine's memory (`sqlite.rs`);
//! - **postgres**, **orioledb**, **cedardb**: a connection a client, as `pg.rs` sets each up;
//! - **mysql**: InnoDB, a pooled connection a client;
//! - **clickhouse**: over HTTP, as it ships; parameters inlined as literals (its HTTP interface's
//!   typed parameters need a type each), no transactions.

use std::collections::HashMap;
use std::num::NonZero;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::suite::{Dialect, Kind, P};

/// Which storage engine backs Amphora (`AMPHORA_STORAGE=versioned` vs the pager row-store).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AmphoraStorage {
    Row,
    Versioned,
}

impl AmphoraStorage {
    /// Parses a CLI `--storage` value (`row` or `versioned`).
    pub fn parse(raw: &str) -> anyhow::Result<Self> {
        match raw {
            "row" => Ok(Self::Row),
            "versioned" => Ok(Self::Versioned),
            other => anyhow::bail!("unknown --storage {other:?} (expected row or versioned)"),
        }
    }

    /// Parses an `AMPHORA_STORAGE` environment value, failing closed on typos or unknown values.
    pub fn parse_env(raw: Option<&str>) -> anyhow::Result<Self> {
        let env = amphora_engine::storage::versioned::switch::ENV;
        match raw {
            None | Some("") | Some("row") => Ok(Self::Row),
            Some("versioned") => Ok(Self::Versioned),
            Some(other) => anyhow::bail!(
                "invalid {env}={other:?} (expected unset, \"row\", or \"versioned\"; set {env}=versioned for versioned storage)"
            ),
        }
    }

    /// Reads and validates `AMPHORA_STORAGE` at the CLI/benchmark boundary.
    pub fn from_env() -> anyhow::Result<Self> {
        let env = amphora_engine::storage::versioned::switch::ENV;
        match std::env::var(env) {
            Ok(v) => Self::parse_env(Some(&v)),
            Err(std::env::VarError::NotPresent) => Ok(Self::Row),
            Err(std::env::VarError::NotUnicode(_)) => anyhow::bail!(
                "{env} must be valid UTF-8 (expected unset, \"row\", or \"versioned\"; set {env}=versioned for versioned storage)"
            ),
        }
    }

    /// Reads the active storage backend through the engine's own switch
    /// (`amphora_engine::storage::versioned::switch::asked`), matching `Db::open_sharing` and
    /// `Db::open_postgres_sharing`.
    #[cfg(test)]
    pub fn active() -> Self {
        if amphora_engine::storage::versioned::switch::asked() {
            Self::Versioned
        } else {
            Self::Row
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Row => "row",
            Self::Versioned => "versioned",
        }
    }
}

/// A database the suite runs against.
pub trait Target: Send + Sync {
    fn dialect(&self) -> Dialect;
    /// Active storage backend when the target selects between storage engines (e.g. Amphora's
    /// `"versioned"` vs `"row"`).
    fn storage(&self) -> Option<&'static str> {
        None
    }
    /// `stmts`, each with its parameters, in one transaction, durably: the tables, the load, the
    /// indexes.
    fn setup(&self, stmts: &[(String, Vec<P>)]) -> anyhow::Result<()>;
    /// The load and the indexes are in: everything they wrote into the database's own files, as its
    /// checkpoint puts it, so no run reads against what the load left to copy (SQLite checkpoints
    /// as it loads; Amphora's loader leaves the whole load in its log for the store's checkpointer).
    /// Timed as `settle_s`. A database with no such statement does nothing here.
    fn settle(&self) -> anyhow::Result<()> {
        Ok(())
    }
    /// The load and the indexes are in: the runs begin.
    fn ready(&self) -> anyhow::Result<()> {
        Ok(())
    }
    /// A client's session.
    fn session(&self) -> anyhow::Result<Box<dyn Session>>;
    /// What the database says of itself after the runs.
    fn stats(&self) -> serde_json::Value {
        serde_json::Value::Null
    }
}

/// A client's connection.
pub trait Session: Send {
    /// `stmts` with `params` (a list each): a read's rows taken whole, how many came; a write's
    /// statements in one transaction, returned once durable. `began` is when its caller began it:
    /// what a deadline counts from, so a session reads no clock of its own.
    fn run(
        &mut self,
        began: Instant,
        kind: Kind,
        stmts: &[String],
        params: &[Vec<P>],
    ) -> anyhow::Result<usize>;
    /// A read's rows with every value as [`Cell::text`] writes it, untimed: the answer check
    /// (`bench/suite_answers.py`) holds each database's to another's.
    fn answer(
        &mut self,
        stmts: &[String],
        params: &[Vec<P>],
    ) -> anyhow::Result<Vec<Vec<Option<String>>>> {
        let _ = (stmts, params);
        anyhow::bail!("no answer check here")
    }
    /// The plan the database makes for `sql` with `params` (its EXPLAIN), a line a step.
    fn explain(&mut self, sql: &str, params: &[P]) -> anyhow::Result<Vec<String>> {
        let _ = (sql, params);
        anyhow::bail!("no EXPLAIN here")
    }
}

/// A value of a read's answer, whatever the database returned it as.
pub enum Cell<'a> {
    Null,
    Int(i64),
    Real(f64),
    Text(&'a str),
    Blob(&'a [u8]),
}

impl Cell<'_> {
    /// The value as the answer check compares it: an integer in decimal; a real as Rust writes an
    /// f64 (the shortest text that reads back as the same f64), `.0` added to a whole one so it
    /// stays apart from an integer; text as it is; a blob as `x'..'` in hex; NULL as none.
    pub fn text(&self) -> Option<String> {
        Some(match self {
            Cell::Null => return None,
            Cell::Int(i) => i.to_string(),
            Cell::Real(f) => {
                let s = f.to_string();
                if s.bytes().all(|b| b.is_ascii_digit() || b == b'-') {
                    format!("{s}.0")
                } else {
                    s
                }
            }
            Cell::Text(t) => (*t).to_owned(),
            Cell::Blob(b) => format!(
                "x'{}'",
                b.iter().map(|x| format!("{x:02x}")).collect::<String>()
            ),
        })
    }
}

/// `reuse`: the file databases (Amphora, Turso, SQLite) open the database a run left in `dir`
/// instead of a new one (`--reuse`); the servers keep their data where they keep it.
pub fn open(
    target: &str,
    dir: &str,
    dsn: Option<&str>,
    clients: usize,
    reuse: bool,
) -> anyhow::Result<Arc<dyn Target>> {
    let dsn = |local: &str| dsn.unwrap_or(local).to_owned();
    anyhow::ensure!(
        !reuse
            || matches!(
                target,
                "amphora" | "amphora-pg" | "turso" | "sqlite" | "sqlite-tuned" | "duckdb"
            ),
        "--reuse opens a file database a run left behind: amphora, amphora-pg, turso, sqlite, sqlite-tuned or duckdb, not {target}"
    );
    Ok(match target {
        "amphora" => Arc::new(Amphora::open(dir, clients, reuse, Dialect::Sqlite)?),
        "amphora-pg" => Arc::new(Amphora::open(
            dir,
            clients,
            reuse,
            Dialect::AmphoraPostgres,
        )?),
        "turso" => Arc::new(Turso::open(dir, reuse)?),
        "mvcc" => Arc::new(mvcc_target::Mvcc::open(dir)?),
        "sqlite" => Arc::new(Sqlite::open(dir, reuse, crate::sqlite::Memory::Defaults)?),
        "sqlite-tuned" => Arc::new(Sqlite::open(dir, reuse, crate::sqlite::Memory::Amphoras)?),
        "duckdb" => Arc::new(DuckDb::open(dir, reuse)?),
        "postgres" => Arc::new(Pg::open(
            &dsn("postgres://postgres@127.0.0.1:55432/postgres"),
            PgKind::Postgres,
        )?),
        "orioledb" => Arc::new(Pg::open(
            &dsn("postgres://postgres@127.0.0.1:55433/postgres"),
            PgKind::Orioledb,
        )?),
        "cedardb" => Arc::new(Pg::open(
            &dsn("postgres://postgres:amphorabenchlocalonly2026@127.0.0.1:55434/postgres"),
            PgKind::Cedardb,
        )?),
        "mysql" => Arc::new(MySql::open(
            &dsn("mysql://root@127.0.0.1:33306/convo"),
            clients + 4,
        )?),
        "clickhouse" => Arc::new(ClickHouse::open(
            &dsn("http://127.0.0.1:58123"),
            clients + 4,
        )?),
        t => anyhow::bail!(
            "the suite has no target {t} (amphora, amphora-pg, mvcc, turso, sqlite, sqlite-tuned, duckdb, postgres, orioledb, cedardb, mysql, clickhouse)"
        ),
    })
}

fn fresh(dir: &str) -> anyhow::Result<PathBuf> {
    let dir = Path::new(dir);
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir)?;
    Ok(dir.join("suite.db"))
}

/// The suite's database in `dir`: a new one, or with `reuse` the one a run left there.
fn suite_db(dir: &str, reuse: bool) -> anyhow::Result<PathBuf> {
    if !reuse {
        return fresh(dir);
    }
    let path = Path::new(dir).join("suite.db");
    anyhow::ensure!(path.exists(), "--reuse: no database at {}", path.display());
    Ok(path)
}

/// A session's prepared statements by their SQL. A run has a handful, so one is found by looking at
/// each: hashing the SQL is work of the suite's that the database would be charged for on every run.
struct Prepared<S>(Vec<(String, S)>);

impl<S> Prepared<S> {
    /// `sql`'s statement, as `prepare` makes it the first time.
    fn statement(
        &mut self,
        sql: &str,
        prepare: impl FnOnce() -> anyhow::Result<S>,
    ) -> anyhow::Result<&mut S> {
        let at = match self.0.iter().position(|(known, _)| known == sql) {
            Some(at) => at,
            None => {
                self.0.push((sql.to_owned(), prepare()?));
                self.0.len() - 1
            }
        };
        Ok(&mut self.0[at].1)
    }
}

/// How long a statement waits for another writer before it fails: each engine's deadline and the
/// busy timeout of SQLite and Turso, whose own busy handlers do the waiting.
pub(crate) const WAIT: Duration = Duration::from_secs(120);

// ---------------------------------------------------------------------------------------------
// Amphora

mod amphora_target {
    use super::*;
    use amphora::db::Db;
    use amphora::groups::Groups;
    use amphora::store::{Checkpointed, Config, Engine, Flush, Opener};
    use amphora_engine::Value;

    /// A write: its statements and their parameters, applied in the writer's transaction.
    pub struct SqlRow {
        stmts: Arc<Vec<&'static str>>,
        params: Vec<Vec<P>>,
    }

    const HOLDING_TABLE: &str = "CREATE TABLE IF NOT EXISTS __suite_holding(one INTEGER PRIMARY KEY, holding BLOB NOT NULL)";
    const HOLDING_TABLE_PG: &str = "CREATE TABLE IF NOT EXISTS __suite_holding(one INTEGER PRIMARY KEY, holding BYTEA NOT NULL)";

    pub struct SqlEngine {
        db: Db,
        dialect: Dialect,
        reader_pages: Option<i64>,
    }

    pub fn value(p: &P) -> Value {
        match p {
            P::I(i) => Value::from_i64(*i),
            P::F(f) => Value::from_f64(*f),
            P::T(s) => Value::from_text(s.clone()),
            P::B(b) => Value::from_slice(b).unwrap_or(Value::Null),
            P::Z(z) => Value::from_i64(i64::from(*z)),
            P::N => Value::Null,
        }
    }

    fn cell(v: &Value) -> Option<String> {
        match v {
            Value::Null => Cell::Null,
            Value::Numeric(amphora_engine::Numeric::Integer(i)) => Cell::Int(*i),
            Value::Numeric(amphora_engine::Numeric::Float(f)) => Cell::Real(f64::from(*f)),
            Value::Text(t) => Cell::Text(t.as_str()),
            Value::Blob(b) => Cell::Blob(b),
        }
        .text()
    }

    /// Every row of each statement, every value as the answer check writes it.
    fn answer_all(
        db: &mut Db,
        stmts: &[&'static str],
        params: &[Vec<P>],
    ) -> anyhow::Result<Vec<Vec<Option<String>>>> {
        let mut rows = Vec::new();
        for (sql, ps) in stmts.iter().zip(params) {
            db.query(sql, ps.iter().map(value), |r| {
                rows.push(r.get_values().map(cell).collect());
                Ok(true)
            })?;
        }
        Ok(rows)
    }

    /// The holding a bench engine's group keeps with its rows, as Amphora's own engine keeps it
    /// (CP-T1.9, docs/design/reshard.md, "A group's holding"): `Groups::start` asks every engine
    /// for it, and a run stops at open without it.
    pub fn holding(db: &mut Db) -> anyhow::Result<Option<Vec<u8>>> {
        holding_sql(db, HOLDING_TABLE)
    }

    fn holding_sql(db: &mut Db, create_table: &str) -> anyhow::Result<Option<Vec<u8>>> {
        db.exec(create_table)?;
        let mut kept = None;
        db.query(
            "SELECT holding FROM __suite_holding WHERE one = 0",
            [],
            |r| {
                kept = r.get_value(0).to_blob().map(<[u8]>::to_vec);
                Ok(false)
            },
        )?;
        Ok(kept)
    }

    /// Keeps `holding` in place of the one kept before, durable before it returns.
    pub fn keep_holding(db: &mut Db, holding: &[u8]) -> anyhow::Result<()> {
        keep_holding_sql(db, HOLDING_TABLE, holding)
    }

    fn keep_holding_sql(db: &mut Db, create_table: &str, holding: &[u8]) -> anyhow::Result<()> {
        let bytes = Value::from_slice(holding).map_err(|e| anyhow::anyhow!("{e}"))?;
        db.transaction(|db| {
            db.exec(create_table)?;
            db.query("INSERT INTO __suite_holding(one, holding) VALUES (0, ?1) ON CONFLICT(one) DO UPDATE SET holding = excluded.holding", [bytes], |_| Ok(true))
        })?;
        (db.flusher())()?;
        Ok(())
    }

    /// Every row of each statement, every column taken: how many rows.
    fn read_all(db: &mut Db, stmts: &[&'static str], params: &[Vec<P>]) -> anyhow::Result<usize> {
        let mut n = 0;
        for (sql, ps) in stmts.iter().zip(params) {
            db.query(sql, ps.iter().map(value), |r| {
                for v in r.get_values() {
                    std::hint::black_box(v);
                }
                n += 1;
                Ok(true)
            })?;
        }
        Ok(n)
    }

    impl Engine for SqlEngine {
        type Row = SqlRow;
        type Reader = Db;

        fn key(_row: &SqlRow) -> &str {
            ""
        }

        /// Its parameters: its statements are shared by every row of its kind.
        fn row_bytes(row: &SqlRow) -> usize {
            let list = std::mem::size_of::<SqlRow>().saturating_add(
                row.params
                    .capacity()
                    .saturating_mul(std::mem::size_of::<Vec<P>>()),
            );
            row.params.iter().fold(list, |n, ps| {
                ps.iter().fold(
                    n.saturating_add(ps.capacity().saturating_mul(std::mem::size_of::<P>())),
                    |n, p| {
                        n.saturating_add(match p {
                            P::T(s) => s.capacity(),
                            P::B(b) => b.capacity(),
                            P::I(_) | P::F(_) | P::Z(_) | P::N => 0,
                        })
                    },
                )
            })
        }

        fn apply(&mut self, rows: &[SqlRow]) -> anyhow::Result<usize> {
            self.db.transaction(|db| {
                for row in rows {
                    read_all(db, &row.stmts, &row.params)?;
                }
                Ok(rows.len())
            })
        }

        // As many statements to a commit as the writer's cache holds the pages of (store.md, decision 23).
        fn apply_batches(
            &mut self,
            rows: &[SqlRow],
            ends: &[usize],
        ) -> anyhow::Result<(usize, usize)> {
            let mut start = 0;
            let batches = ends.iter().map(|&end| {
                let batch = rows.get(start..end).unwrap_or_default();
                start = end;
                batch
            });
            let mut written = 0;
            let committed = self.db.transaction_while_room(batches, |db, batch| {
                for row in batch {
                    read_all(db, &row.stmts, &row.params)?;
                }
                written += batch.len();
                Ok(())
            })?;
            Ok((committed, written))
        }

        fn flusher(&self) -> Option<Flush> {
            Some(self.db.flusher())
        }

        fn holding(&mut self) -> anyhow::Result<Option<Vec<u8>>> {
            let table = if self.dialect == Dialect::AmphoraPostgres {
                HOLDING_TABLE_PG
            } else {
                HOLDING_TABLE
            };
            holding_sql(&mut self.db, table)
        }

        fn keep_holding(&mut self, holding: &[u8]) -> anyhow::Result<()> {
            let table = if self.dialect == Dialect::AmphoraPostgres {
                HOLDING_TABLE_PG
            } else {
                HOLDING_TABLE
            };
            keep_holding_sql(&mut self.db, table, holding)
        }

        fn opener(&self) -> Option<Opener<Db>> {
            let (open, pages) = (self.db.opener(), self.reader_pages);
            Some(Arc::new(move || {
                let r = open()?;
                if let Some(p) = pages {
                    r.keep_pages(p)?;
                }
                Ok(r)
            }))
        }

        fn checkpoint(reader: &mut Db) -> anyhow::Result<Checkpointed> {
            reader.checkpoint()
        }

        // As Amphora's own engine reports it (database.rs): the checkpointer then leaves a log
        // within its bound uncopied (docs/design/store.md, decision 35). Without it the store can't
        // tell and copies the log into the file every period, with a flush of the file each time.
        fn uncopied(reader: &mut Db) -> anyhow::Result<Option<Checkpointed>> {
            Ok(Some(reader.uncopied()))
        }

        fn restart_log(&mut self) -> anyhow::Result<bool> {
            self.db.restart_log()
        }
    }

    pub struct Amphora {
        dialect: Dialect,
        storage: AmphoraStorage,
        loader: Mutex<Option<Db>>,
        groups: OnceLock<Arc<Groups<SqlEngine>>>,
        /// Statements made `'static` once each (the engine's statement cache keeps them by
        /// address).
        sql: Arc<Mutex<HashMap<String, &'static str>>>,
        readers: usize,
        reader_pages: Option<i64>,
        commit_rows: Option<usize>,
        /// Where its groups keep the groups retired (CP-T1.9).
        retired: PathBuf,
        /// The pages its connections share, if they do: their counts go into the run's stats.
        pool: Option<Arc<amphora::db::SharedPages>>,
    }

    fn leak(cache: &Mutex<HashMap<String, &'static str>>, s: &str) -> anyhow::Result<&'static str> {
        let mut cache = cache.lock().map_err(|_| anyhow::anyhow!("poisoned"))?;
        if let Some(found) = cache.get(s) {
            return Ok(found);
        }
        let leaked: &'static str = Box::leak(s.to_owned().into_boxed_str());
        cache.insert(s.to_owned(), leaked);
        Ok(leaked)
    }

    pub(super) fn resolve_amphora_reuse_path(
        dir: &str,
        storage: AmphoraStorage,
    ) -> anyhow::Result<PathBuf> {
        let path = Path::new(dir).join("suite.db");
        let versioned_dir = PathBuf::from(format!("{}-versioned", path.display()));
        let env = amphora_engine::storage::versioned::switch::ENV;
        match (storage, path.exists(), versioned_dir.is_dir()) {
            (_, false, false) => anyhow::bail!("--reuse: no database at {}", path.display()),
            (AmphoraStorage::Versioned, _, false) => anyhow::bail!(
                "--reuse with {env}=versioned: no versioned storage at {}",
                versioned_dir.display()
            ),
            (AmphoraStorage::Row, _, true) => anyhow::bail!(
                "--reuse: {} has versioned storage at {}; set {env}=versioned to reopen it",
                path.display(),
                versioned_dir.display()
            ),
            _ => Ok(path),
        }
    }

    impl Amphora {
        pub fn open(
            dir: &str,
            clients: usize,
            reuse: bool,
            dialect: Dialect,
        ) -> anyhow::Result<Self> {
            let sharing = amphora_sharing()?;
            let pool = match &sharing {
                amphora::db::Sharing::Process => Some(amphora::db::process_pages()),
                amphora::db::Sharing::Pool(pool) => Some(pool.clone()),
                amphora::db::Sharing::Off => None,
            };
            let storage = AmphoraStorage::from_env()?;
            let path = if !reuse {
                fresh(dir)?
            } else {
                resolve_amphora_reuse_path(dir, storage)?
            };
            let db = if dialect == Dialect::AmphoraPostgres {
                Db::open_postgres_sharing(&path, &sharing)?
            } else {
                Db::open_sharing(&path, &sharing)?
            };
            if std::env::var("AMPHORA_PACK_LOG").ok().as_deref() == Some("1") {
                db.log_format(amphora::db::LogFormat::Packed)?;
            }
            if std::env::var("AMPHORA_PAGE_LOG").ok().as_deref() == Some("1") {
                db.log_format(amphora::db::LogFormat::Pages)?;
            }
            if let Some(pages) = std::env::var("AMPHORA_WRITER_PAGES")
                .ok()
                .and_then(|v| v.parse().ok())
            {
                db.keep_pages(pages)?;
            }
            let reader_pages = std::env::var("AMPHORA_READER_PAGES")
                .ok()
                .and_then(|v| v.parse().ok());
            let commit_rows = std::env::var("AMPHORA_COMMIT_ROWS")
                .ok()
                .and_then(|v| v.parse().ok());
            let retired = path.with_file_name("suite.retired");
            Ok(Self {
                dialect,
                storage,
                loader: Mutex::new(Some(db)),
                groups: OnceLock::new(),
                sql: Arc::new(Mutex::new(HashMap::new())),
                readers: clients.max(1),
                reader_pages,
                commit_rows,
                retired,
                pool,
            })
        }
    }

    impl Target for Amphora {
        fn dialect(&self) -> Dialect {
            self.dialect
        }

        fn storage(&self) -> Option<&'static str> {
            Some(self.storage.as_str())
        }

        fn setup(&self, stmts: &[(String, Vec<P>)]) -> anyhow::Result<()> {
            let mut loader = self
                .loader
                .lock()
                .map_err(|_| anyhow::anyhow!("poisoned"))?;
            let db = loader
                .as_mut()
                .ok_or_else(|| anyhow::anyhow!("the store has started"))?;
            let leaked: Vec<&'static str> = stmts
                .iter()
                .map(|(s, _)| leak(&self.sql, s))
                .collect::<anyhow::Result<_>>()?;
            db.transaction(|db| {
                for (sql, (_, ps)) in leaked.iter().zip(stmts) {
                    db.query(sql, ps.iter().map(value), |_| Ok(true))?;
                }
                Ok(())
            })?;
            db.flusher()()?;
            Ok(())
        }

        fn settle(&self) -> anyhow::Result<()> {
            let mut loader = self
                .loader
                .lock()
                .map_err(|_| anyhow::anyhow!("poisoned"))?;
            let db = loader
                .as_mut()
                .ok_or_else(|| anyhow::anyhow!("the store has started"))?;
            // Flush pending log frames before checkpointing so both row-store WAL and versioned
            // storage settle from a durable frontier.
            (db.flusher())()?;
            // Query (not `exec`) so the returned `(busy, log, checkpointed)` row is verified:
            // `PRAGMA wal_checkpoint(TRUNCATE)` checkpoints versioned storage and runs CLOCK
            // clean-page reclamation only when `busy == 0` and WAL is active (`log >= 0`).
            let mut outcome: Option<(i64, i64, i64)> = None;
            db.query("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                let busy = r.get::<i64>(0).unwrap_or(-1);
                let log = r.get::<i64>(1).unwrap_or(-1);
                let copied = r.get::<i64>(2).unwrap_or(-1);
                outcome = Some((busy, log, copied));
                Ok(false)
            })?;
            let Some((busy, log, _copied)) = outcome else {
                anyhow::bail!("PRAGMA wal_checkpoint(TRUNCATE) returned no status row");
            };
            if busy != 0 {
                anyhow::bail!(
                    "PRAGMA wal_checkpoint(TRUNCATE) was blocked (busy={busy}, storage={})",
                    self.storage.as_str()
                );
            }
            // If WAL was inactive (`log < 0`), `PRAGMA wal_checkpoint` short-circuited before
            // invoking versioned storage checkpointing; drive `Db::checkpoint` directly so
            // versioned storage is never left unsettled.
            if self.storage == AmphoraStorage::Versioned && log < 0 {
                let _ = db.checkpoint()?;
            }
            Ok(())
        }

        fn ready(&self) -> anyhow::Result<()> {
            let db = self
                .loader
                .lock()
                .map_err(|_| anyhow::anyhow!("poisoned"))?
                .take()
                .ok_or_else(|| anyhow::anyhow!("started twice"))?;
            let mut slot = Some(SqlEngine {
                db,
                dialect: self.dialect,
                reader_pages: self.reader_pages,
            });
            // As many readers as clients: a read never waits for another's reader.
            let defaults = Config::default();
            let config = Config {
                readers: self.readers,
                commit_rows: self.commit_rows.unwrap_or(defaults.commit_rows),
                ..defaults
            };
            let groups = Groups::start(1, config, &self.retired, |_| {
                slot.take().ok_or_else(|| anyhow::anyhow!("one group"))
            })?;
            self.groups
                .set(Arc::new(groups))
                .map_err(|_| anyhow::anyhow!("started twice"))?;
            Ok(())
        }

        fn session(&self) -> anyhow::Result<Box<dyn Session>> {
            let groups = self
                .groups
                .get()
                .ok_or_else(|| anyhow::anyhow!("not started"))?
                .clone();
            Ok(Box::new(AmphoraSession {
                groups,
                sql: self.sql.clone(),
                known: None,
            }))
        }

        fn stats(&self) -> serde_json::Value {
            let Some(g) = self.groups.get() else {
                return serde_json::Value::Null;
            };
            let c = g.counters().into_iter().next().unwrap_or_default();
            serde_json::json!({
                "storage": self.storage.as_str(),
                "commits": c.commits, "rows": c.rows, "busy_ms": c.busy_ms, "apply_ms": c.apply_ms,
                "flushes": c.flushes, "flush_ms": c.flush_ms, "failed": c.failed, "timeouts": c.timeouts,
                "checkpoints": c.checkpoints, "checkpoint_ms": c.checkpoint_ms, "restarts": c.restarts,
                "restart_ms": c.restart_ms, "longest_us": c.longest_us,
                "pool": self.pool.as_ref().map(|p| {
                    let n = p.counts();
                    serde_json::json!({ "hits": n.hits, "misses": n.misses, "added": n.added, "held": p.len(), "capacity": p.capacity() })
                }),
            })
        }
    }

    struct AmphoraSession {
        groups: Arc<Groups<SqlEngine>>,
        sql: Arc<Mutex<HashMap<String, &'static str>>>,
        /// The run's statements made `'static`, and the address of the list they came in: a session
        /// is one run's, so it has one list.
        known: Option<(usize, Arc<Vec<&'static str>>)>,
    }

    /// The store has no reader now: the read goes to its writer, which keeps what it is given, so
    /// only then are the read's parameters copied.
    #[derive(Debug)]
    struct NoReader;

    impl std::fmt::Display for NoReader {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("the store has no reader now")
        }
    }

    impl std::error::Error for NoReader {}

    impl Session for AmphoraSession {
        fn run(
            &mut self,
            began: Instant,
            kind: Kind,
            stmts: &[String],
            params: &[Vec<P>],
        ) -> anyhow::Result<usize> {
            let at = stmts.as_ptr() as usize;
            let leaked = match &mut self.known {
                Some((known, l)) if *known == at && l.len() == stmts.len() => l,
                known => {
                    let l = stmts
                        .iter()
                        .map(|s| leak(&self.sql, s))
                        .collect::<anyhow::Result<Vec<_>>>()?;
                    &mut known.insert((at, Arc::new(l))).1
                }
            };
            let until = began + WAIT;
            match kind {
                Kind::Read => {
                    let read = self.groups.read_committed(
                        "",
                        until,
                        |db| read_all(db, leaked, params),
                        |_: &mut SqlEngine| Err(NoReader.into()),
                    );
                    if !matches!(&read, Err(e) if e.is::<NoReader>()) {
                        return read;
                    }
                    let (s, p) = (leaked.clone(), params.to_vec());
                    self.groups.read_committed(
                        "",
                        until,
                        |db| read_all(db, leaked, params),
                        move |e: &mut SqlEngine| read_all(&mut e.db, &s, &p),
                    )
                }
                Kind::Write => {
                    let ticket = self.groups.put_wait(
                        vec![SqlRow {
                            stmts: leaked.clone(),
                            params: params.to_vec(),
                        }],
                        until,
                    )?;
                    self.groups.durable(&ticket, until)?;
                    Ok(0)
                }
            }
        }

        fn answer(
            &mut self,
            stmts: &[String],
            params: &[Vec<P>],
        ) -> anyhow::Result<Vec<Vec<Option<String>>>> {
            let leaked = Arc::new(
                stmts
                    .iter()
                    .map(|s| leak(&self.sql, s))
                    .collect::<anyhow::Result<Vec<_>>>()?,
            );
            let (s1, p1) = (leaked.clone(), params.to_vec());
            let (s2, p2) = (leaked, params.to_vec());
            self.groups.read_committed(
                "",
                Instant::now() + WAIT,
                move |db| answer_all(db, &s1, &p1),
                move |e: &mut SqlEngine| answer_all(&mut e.db, &s2, &p2),
            )
        }

        fn explain(&mut self, sql: &str, params: &[P]) -> anyhow::Result<Vec<String>> {
            // AMPHORA_EQP_JSON=1: the plan with the optimizer's estimates (EXPLAIN QUERY PLAN FORMAT=JSON).
            let format = if std::env::var("AMPHORA_EQP_JSON").ok().as_deref() == Some("1") {
                "FORMAT=JSON "
            } else {
                ""
            };
            let plan = leak(&self.sql, &format!("EXPLAIN QUERY PLAN {format}{sql}"))?;
            let p = params.to_vec();
            let lines = move |db: &mut Db| -> anyhow::Result<Vec<String>> {
                let mut out = Vec::new();
                db.query(plan, p.iter().map(value), |r| {
                    out.push(
                        r.get_values()
                            .map(|v| v.to_string())
                            .collect::<Vec<_>>()
                            .join(" | "),
                    );
                    Ok(true)
                })?;
                Ok(out)
            };
            let on_writer = lines.clone();
            self.groups.read_committed(
                "",
                Instant::now() + WAIT,
                lines,
                move |e: &mut SqlEngine| on_writer(&mut e.db),
            )
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        /// A read on a store whose readers are all gone runs on its writer, with the parameters it
        /// was given: the same rows as on a reader.
        #[test]
        fn a_read_with_no_reader_answers_on_the_writer() {
            let sql = vec!["SELECT v FROM kv WHERE id >= ?".to_owned()];
            let rows_from = |readers: usize| {
                let dir = tempfile::tempdir().unwrap();
                let db = dir.path().join("db");
                let mut target =
                    Amphora::open(db.to_str().unwrap(), 1, false, Dialect::Sqlite).unwrap();
                target.readers = readers;
                target
                    .setup(&[
                        ("CREATE TABLE kv(id INTEGER PRIMARY KEY, v)".into(), vec![]),
                        (
                            "INSERT INTO kv VALUES (1, 'a'), (2, 'b'), (3, 'c')".into(),
                            vec![],
                        ),
                    ])
                    .unwrap();
                target.ready().unwrap();
                let mut session = target.session().unwrap();
                [1, 2, 4].map(|id| {
                    session
                        .run(Instant::now(), Kind::Read, &sql, &[vec![P::I(id)]])
                        .unwrap()
                })
            };
            assert_eq!(rows_from(0), [3, 2, 0]);
            assert_eq!(rows_from(1), [3, 2, 0]);
        }
    }
}

pub use amphora_target::{
    holding as amphora_holding, keep_holding as amphora_keep_holding, value as amphora_value,
};

/// How the bench's Amphora databases share the pages their connections read (docs/design/store.md,
/// decisions 20, 26 and 46): `AMPHORA_SHARED_PAGES` unset or `process`, the process's pool (a
/// quarter of the memory it may use), as Amphora's owned entry points open; 0, none; a number, a
/// pool of that many pages. A packed log (`AMPHORA_PACK_LOG=1`) shares none.
pub fn amphora_sharing() -> anyhow::Result<amphora::db::Sharing> {
    use amphora::db::{SharedPages, Sharing};
    if std::env::var("AMPHORA_PACK_LOG").ok().as_deref() == Some("1") {
        return Ok(Sharing::Off);
    }
    Ok(
        match std::env::var("AMPHORA_SHARED_PAGES").ok().as_deref() {
            None | Some("process") => Sharing::Process,
            Some("0") => Sharing::Off,
            Some(pages) => {
                let pages = pages.parse::<usize>().map_err(|e| {
                    anyhow::anyhow!(
                        "AMPHORA_SHARED_PAGES={pages}: {e} (a number of pages, 0 or process)"
                    )
                })?;
                Sharing::Pool(Arc::new(SharedPages::new(pages)))
            }
        },
    )
}
use amphora_target::Amphora;

// ---------------------------------------------------------------------------------------------
// Amphora's engine in MVCC (`PRAGMA journal_mode = 'mvcc'`): a connection a client, every write in
// `BEGIN CONCURRENT`, tried again when it conflicts with another, every commit flushed
// (`synchronous = FULL`). Measures the engine's concurrent writers on their own, without the store.

mod mvcc_target {
    use super::*;
    use amphora_engine::{
        ConnectOpts, Connection, Database, DatabaseOpts, IO, LimboError, OpenOptions, PlatformIO,
        SqliteDialect, Statement, StepResult, Value,
    };

    pub struct Mvcc {
        io: Arc<dyn IO>,
        db: Arc<Database>,
        /// The checkpointing thread's stop (AMPHORA_MVCC_CHECKPOINT_MS), set when the target goes.
        checkpointer: Option<Arc<crate::Stop>>,
    }

    impl Drop for Mvcc {
        fn drop(&mut self) {
            if let Some(stop) = &self.checkpointer {
                stop.stop();
            }
        }
    }

    impl Mvcc {
        pub fn open(dir: &str) -> anyhow::Result<Self> {
            let path = fresh(dir)?;
            let name = path
                .to_str()
                .ok_or_else(|| anyhow::anyhow!("a path that isn't UTF-8"))?;
            let io: Arc<dyn IO> = Arc::new(PlatformIO::new().map_err(|e| anyhow::anyhow!("{e}"))?);
            let db = Database::open(
                io.clone(),
                name,
                OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new()),
            )
            .map_err(|e| anyhow::anyhow!("{e}"))?;
            // AMPHORA_MVCC_CHECKPOINT_MS: commits never checkpoint; a thread of its own does, this
            // often (unset: each commit past the log's threshold checkpoints, as the engine ships).
            let background = std::env::var("AMPHORA_MVCC_CHECKPOINT_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .map(Duration::from_millis);
            let mut m = Self {
                io,
                db,
                checkpointer: None,
            };
            let mut s = m.connect()?;
            let mut rows = 0;
            if let Err(Retry) = s.step("PRAGMA journal_mode = 'mvcc'", &[], &mut rows)? {
                anyhow::bail!("couldn't turn MVCC on");
            }
            if let Some(every) = background {
                if let Err(Retry) =
                    s.step("PRAGMA mvcc_checkpoint_threshold = -1", &[], &mut rows)?
                {
                    anyhow::bail!("couldn't turn inline checkpoints off");
                }
                let mut c = m.connect()?;
                let stop = Arc::new(crate::Stop::default());
                m.checkpointer = Some(stop.clone());
                // Every `every`, until the target goes: the period is the setting's, a timed wait on
                // the stop.
                std::thread::Builder::new()
                    .name("mvcc-checkpoint".into())
                    .spawn(move || {
                        while !stop.wait_until(Instant::now() + every) {
                            let mut rows = 0;
                            if let Err(e) =
                                c.step("PRAGMA wal_checkpoint(TRUNCATE)", &[], &mut rows)
                            {
                                eprintln!("mvcc checkpoint: {e:#}");
                            }
                        }
                    })?;
            }
            Ok(m)
        }

        fn connect(&self) -> anyhow::Result<MvccSession> {
            let conn = self
                .db
                .connect(ConnectOpts::new())
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let mut s = MvccSession {
                io: self.io.clone(),
                conn,
                stmts: Prepared(Vec::new()),
            };
            let mut rows = 0;
            if let Err(Retry) = s.step("PRAGMA synchronous = FULL", &[], &mut rows)? {
                anyhow::bail!("couldn't set synchronous");
            }
            Ok(s)
        }
    }

    impl Target for Mvcc {
        fn dialect(&self) -> Dialect {
            Dialect::Sqlite
        }

        fn setup(&self, stmts: &[(String, Vec<P>)]) -> anyhow::Result<()> {
            let mut s = self.connect()?;
            let sql: Vec<String> = stmts.iter().map(|(s, _)| s.clone()).collect();
            let params: Vec<Vec<P>> = stmts.iter().map(|(_, p)| p.clone()).collect();
            s.transaction("BEGIN", &sql, &params)
        }

        fn session(&self) -> anyhow::Result<Box<dyn Session>> {
            Ok(Box::new(self.connect()?))
        }
    }

    pub struct MvccSession {
        io: Arc<dyn IO>,
        conn: Arc<Connection>,
        stmts: Prepared<Statement>,
    }

    /// A statement that met another writer (a conflict, a busy database): the transaction goes again.
    struct Retry;

    impl MvccSession {
        fn step(
            &mut self,
            sql: &str,
            params: &[P],
            rows: &mut usize,
        ) -> anyhow::Result<Result<(), Retry>> {
            let (io, conn) = (&self.io, &self.conn);
            let stmt = self.stmts.statement(sql, || {
                conn.prepare(sql).map_err(|e| anyhow::anyhow!("{e}"))
            })?;
            stmt.reset().map_err(|e| anyhow::anyhow!("{e}"))?;
            for (i, p) in params.iter().enumerate() {
                stmt.bind_at(
                    NonZero::new(i + 1).ok_or_else(|| anyhow::anyhow!("parameter 0"))?,
                    value(p),
                )
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            }
            let waker = crate::unpark_waker();
            loop {
                match stmt.step_with_waker(&waker) {
                    Ok(StepResult::Row) => {
                        if let Some(r) = stmt.row() {
                            for v in r.get_values() {
                                std::hint::black_box(v);
                            }
                        }
                        *rows += 1;
                    }
                    Ok(StepResult::Done) => return Ok(Ok(())),
                    Ok(StepResult::IO | StepResult::Yield) => {
                        io.step().map_err(|e| anyhow::anyhow!("{e}"))?
                    }
                    Ok(StepResult::Sleep { duration }) => {
                        // Busy: until the engine wakes this thread (the lock released) or its deadline; a wake for
                        // no reason only steps again.
                        std::thread::park_timeout(duration);
                        io.step().map_err(|e| anyhow::anyhow!("{e}"))?;
                    }
                    Ok(StepResult::Busy) => return Ok(Err(Retry)),
                    Err(
                        LimboError::Busy
                        | LimboError::BusySnapshot
                        | LimboError::WriteWriteConflict
                        | LimboError::CommitDependencyAborted
                        | LimboError::TxTerminated,
                    ) => {
                        return Ok(Err(Retry));
                    }
                    Ok(StepResult::Interrupt) => anyhow::bail!("interrupted"),
                    Err(e) => return Err(anyhow::anyhow!("{e}")),
                }
            }
        }

        /// `stmts` in one transaction begun by `begin`, tried again while it meets another writer.
        fn transaction(
            &mut self,
            begin: &str,
            stmts: &[String],
            params: &[Vec<P>],
        ) -> anyhow::Result<()> {
            let began = Instant::now();
            loop {
                let mut rows = 0;
                let attempt = (|| -> anyhow::Result<Result<(), Retry>> {
                    if let Err(r) = self.step(begin, &[], &mut rows)? {
                        return Ok(Err(r));
                    }
                    for (s, p) in stmts.iter().zip(params) {
                        if let Err(r) = self.step(s, p, &mut rows)? {
                            return Ok(Err(r));
                        }
                    }
                    self.step("COMMIT", &[], &mut rows)
                })();
                match attempt {
                    Ok(Ok(())) => return Ok(()),
                    Ok(Err(Retry)) => {
                        if !self.conn.get_auto_commit() {
                            let _ = self.step("ROLLBACK", &[], &mut rows);
                        }
                        if began.elapsed() > WAIT {
                            anyhow::bail!("the transaction kept meeting other writers");
                        }
                    }
                    Err(e) => {
                        if !self.conn.get_auto_commit() {
                            let _ = self.step("ROLLBACK", &[], &mut rows);
                        }
                        return Err(e);
                    }
                }
            }
        }
    }

    fn value(p: &P) -> Value {
        match p {
            P::I(i) => Value::from_i64(*i),
            P::F(f) => Value::from_f64(*f),
            P::T(s) => Value::from_text(s.clone()),
            P::B(b) => Value::from_slice(b).unwrap_or(Value::Null),
            P::Z(z) => Value::from_i64(i64::from(*z)),
            P::N => Value::Null,
        }
    }

    impl Session for MvccSession {
        fn run(
            &mut self,
            began: Instant,
            kind: Kind,
            stmts: &[String],
            params: &[Vec<P>],
        ) -> anyhow::Result<usize> {
            match kind {
                Kind::Write => {
                    self.transaction("BEGIN CONCURRENT", stmts, params)?;
                    Ok(0)
                }
                _ => 'again: loop {
                    let mut rows = 0;
                    for (s, p) in stmts.iter().zip(params) {
                        if let Err(Retry) = self.step(s, p, &mut rows)? {
                            if began.elapsed() > WAIT {
                                anyhow::bail!("the database stayed busy");
                            }
                            continue 'again;
                        }
                    }
                    return Ok(rows);
                },
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Turso (upstream)

struct Turso {
    io: Arc<dyn turso_core::IO>,
    db: Arc<turso_core::Database>,
}

impl Turso {
    fn open(dir: &str, reuse: bool) -> anyhow::Result<Self> {
        let path = suite_db(dir, reuse)?;
        let name = path
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("a path that isn't UTF-8"))?;
        let io: Arc<dyn turso_core::IO> =
            Arc::new(turso_core::PlatformIO::new().map_err(|e| anyhow::anyhow!("{e}"))?);
        let db = turso_core::Database::open(
            io.clone(),
            name,
            turso_core::OpenOptions::new(Arc::new(turso_core::SqliteDialect))
                .db_opts(turso_core::DatabaseOpts::new()),
        )
        .map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(Self { io, db })
    }

    fn connect(&self) -> anyhow::Result<TursoSession> {
        let conn = self
            .db
            .connect(turso_core::ConnectOpts::new())
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        conn.set_busy_timeout(WAIT);
        Ok(TursoSession {
            io: self.io.clone(),
            conn,
            stmts: Prepared(Vec::new()),
        })
    }
}

impl Target for Turso {
    fn dialect(&self) -> Dialect {
        Dialect::Sqlite
    }

    fn setup(&self, stmts: &[(String, Vec<P>)]) -> anyhow::Result<()> {
        let mut s = self.connect()?;
        let sql: Vec<String> = stmts.iter().map(|(s, _)| s.clone()).collect();
        let params: Vec<Vec<P>> = stmts.iter().map(|(_, p)| p.clone()).collect();
        s.transaction(&sql, &params)
    }

    fn settle(&self) -> anyhow::Result<()> {
        let mut s = self.connect()?;
        let mut rows = 0;
        s.step("PRAGMA wal_checkpoint(TRUNCATE)", &[], &mut rows)
    }

    fn session(&self) -> anyhow::Result<Box<dyn Session>> {
        Ok(Box::new(self.connect()?))
    }
}

struct TursoSession {
    io: Arc<dyn turso_core::IO>,
    conn: Arc<turso_core::Connection>,
    stmts: Prepared<turso_core::Statement>,
}

fn turso_value(p: &P) -> turso_core::Value {
    match p {
        P::I(i) => turso_core::Value::from_i64(*i),
        P::F(f) => turso_core::Value::from_f64(*f),
        P::T(s) => turso_core::Value::from_text(s.clone()),
        P::B(b) => turso_core::Value::from_slice(b).unwrap_or(turso_core::Value::Null),
        P::Z(z) => turso_core::Value::from_i64(i64::from(*z)),
        P::N => turso_core::Value::Null,
    }
}

impl TursoSession {
    fn step(&mut self, sql: &str, params: &[P], rows: &mut usize) -> anyhow::Result<()> {
        let (io, conn) = (&self.io, &self.conn);
        let stmt = self.stmts.statement(sql, || {
            conn.prepare(sql).map_err(|e| anyhow::anyhow!("{e}"))
        })?;
        stmt.reset().map_err(|e| anyhow::anyhow!("{e}"))?;
        for (i, p) in params.iter().enumerate() {
            stmt.bind_at(
                NonZero::new(i + 1).ok_or_else(|| anyhow::anyhow!("parameter 0"))?,
                turso_value(p),
            )
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        }
        loop {
            match stmt.step() {
                Ok(turso_core::StepResult::Row) => {
                    if let Some(r) = stmt.row() {
                        for v in r.get_values() {
                            std::hint::black_box(v);
                        }
                    }
                    *rows += 1;
                }
                Ok(turso_core::StepResult::Done) => return Ok(()),
                // Sleep is the busy handler's backoff: Turso's own SDK steps again through it
                // (sdk-kit's `step_inner`), so its handler does the waiting.
                Ok(
                    turso_core::StepResult::IO
                    | turso_core::StepResult::Yield
                    | turso_core::StepResult::Sleep { .. },
                ) => io.step().map_err(|e| anyhow::anyhow!("{e}"))?,
                Ok(turso_core::StepResult::Busy) => anyhow::bail!("busy past the busy timeout"),
                Ok(turso_core::StepResult::Interrupt) => anyhow::bail!("interrupted"),
                Err(e) => return Err(anyhow::anyhow!("{e}")),
            }
        }
    }

    /// `stmts` in one transaction.
    fn transaction(&mut self, stmts: &[String], params: &[Vec<P>]) -> anyhow::Result<()> {
        let mut rows = 0;
        let done = (|| -> anyhow::Result<()> {
            self.step("BEGIN IMMEDIATE", &[], &mut rows)?;
            for (s, p) in stmts.iter().zip(params) {
                self.step(s, p, &mut rows)?;
            }
            self.step("COMMIT", &[], &mut rows)
        })();
        if done.is_err() {
            let _ = self.step("ROLLBACK", &[], &mut rows);
        }
        done
    }
}

fn turso_cell(v: &turso_core::Value) -> Option<String> {
    match v {
        turso_core::Value::Null => Cell::Null,
        turso_core::Value::Numeric(turso_core::Numeric::Integer(i)) => Cell::Int(*i),
        turso_core::Value::Numeric(turso_core::Numeric::Float(f)) => Cell::Real(f64::from(*f)),
        turso_core::Value::Text(t) => Cell::Text(t.as_str()),
        turso_core::Value::Blob(b) => Cell::Blob(b),
    }
    .text()
}

impl Session for TursoSession {
    fn answer(
        &mut self,
        stmts: &[String],
        params: &[Vec<P>],
    ) -> anyhow::Result<Vec<Vec<Option<String>>>> {
        let mut out = Vec::new();
        for (sql, ps) in stmts.iter().zip(params) {
            let mut stmt = self.conn.prepare(sql).map_err(|e| anyhow::anyhow!("{e}"))?;
            for (i, p) in ps.iter().enumerate() {
                stmt.bind_at(
                    NonZero::new(i + 1).ok_or_else(|| anyhow::anyhow!("parameter 0"))?,
                    turso_value(p),
                )
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            }
            loop {
                match stmt.step().map_err(|e| anyhow::anyhow!("{e}"))? {
                    turso_core::StepResult::Row => {
                        if let Some(r) = stmt.row() {
                            out.push(r.get_values().map(turso_cell).collect());
                        }
                    }
                    turso_core::StepResult::Done => break,
                    turso_core::StepResult::IO | turso_core::StepResult::Yield => {
                        self.io.step().map_err(|e| anyhow::anyhow!("{e}"))?
                    }
                    other => anyhow::bail!("the answer stopped: {other:?}"),
                }
            }
        }
        Ok(out)
    }

    fn explain(&mut self, sql: &str, params: &[P]) -> anyhow::Result<Vec<String>> {
        let mut stmt = self
            .conn
            .prepare(format!("EXPLAIN QUERY PLAN {sql}"))
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        for (i, p) in params.iter().enumerate() {
            stmt.bind_at(
                NonZero::new(i + 1).ok_or_else(|| anyhow::anyhow!("parameter 0"))?,
                turso_value(p),
            )
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        }
        let mut out = Vec::new();
        loop {
            match stmt.step().map_err(|e| anyhow::anyhow!("{e}"))? {
                turso_core::StepResult::Row => {
                    if let Some(r) = stmt.row() {
                        out.push(
                            r.get_values()
                                .map(|v| v.to_string())
                                .collect::<Vec<_>>()
                                .join(" | "),
                        );
                    }
                }
                turso_core::StepResult::Done => return Ok(out),
                turso_core::StepResult::IO | turso_core::StepResult::Yield => {
                    self.io.step().map_err(|e| anyhow::anyhow!("{e}"))?
                }
                other => anyhow::bail!("EXPLAIN stopped: {other:?}"),
            }
        }
    }

    fn run(
        &mut self,
        _began: Instant,
        kind: Kind,
        stmts: &[String],
        params: &[Vec<P>],
    ) -> anyhow::Result<usize> {
        match (kind, stmts) {
            (Kind::Write, [_, _, ..]) => self.transaction(stmts, params).map(|()| 0),
            _ => {
                let mut rows = 0;
                for (s, p) in stmts.iter().zip(params) {
                    self.step(s, p, &mut rows)?;
                }
                Ok(rows)
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// SQLite

struct Sqlite {
    path: PathBuf,
    memory: crate::sqlite::Memory,
}

impl Sqlite {
    fn open(dir: &str, reuse: bool, memory: crate::sqlite::Memory) -> anyhow::Result<Self> {
        Self::open_with_version(dir, reuse, memory, rusqlite::version())
    }

    fn open_with_version(
        dir: &str,
        reuse: bool,
        memory: crate::sqlite::Memory,
        linked_version: &str,
    ) -> anyhow::Result<Self> {
        crate::vanilla::check_sqlite_version(linked_version)?;
        Ok(Self {
            path: suite_db(dir, reuse)?,
            memory,
        })
    }

    fn connect(&self) -> anyhow::Result<rusqlite::Connection> {
        crate::vanilla::require_sqlite_version()?;
        let c = rusqlite::Connection::open(&self.path)?;
        crate::sqlite::configure(&c, self.memory, WAIT)?;
        Ok(c)
    }
}

pub fn sqlite_value(p: &P) -> rusqlite::types::Value {
    use rusqlite::types::Value;
    match p {
        P::I(i) => Value::Integer(*i),
        P::F(f) => Value::Real(*f),
        P::T(s) => Value::Text(s.clone()),
        P::B(b) => Value::Blob(b.clone()),
        P::Z(z) => Value::Integer(i64::from(*z)),
        P::N => Value::Null,
    }
}

/// Every row of `sql`, every column taken: how many.
fn sqlite_rows(c: &rusqlite::Connection, sql: &str, params: &[P]) -> anyhow::Result<usize> {
    let mut stmt = c.prepare_cached(sql)?;
    let columns = stmt.column_count();
    let mut rows = stmt.query(rusqlite::params_from_iter(params.iter().map(sqlite_value)))?;
    let mut n = 0;
    while let Some(r) = rows.next()? {
        for i in 0..columns {
            std::hint::black_box(r.get_ref(i)?);
        }
        n += 1;
    }
    Ok(n)
}

impl Target for Sqlite {
    fn dialect(&self) -> Dialect {
        Dialect::Sqlite
    }

    fn setup(&self, stmts: &[(String, Vec<P>)]) -> anyhow::Result<()> {
        let mut c = self.connect()?;
        let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        for (s, p) in stmts {
            sqlite_rows(&tx, s, p)?;
        }
        tx.commit()?;
        Ok(())
    }

    fn settle(&self) -> anyhow::Result<()> {
        let c = self.connect()?;
        sqlite_rows(&c, "PRAGMA wal_checkpoint(TRUNCATE)", &[])?;
        Ok(())
    }

    fn session(&self) -> anyhow::Result<Box<dyn Session>> {
        Ok(Box::new(SqliteSession { c: self.connect()? }))
    }

    fn stats(&self) -> serde_json::Value {
        serde_json::json!({
            "engine": "sqlite",
            "version": rusqlite::version(),
        })
    }
}

struct SqliteSession {
    c: rusqlite::Connection,
}

impl Session for SqliteSession {
    fn answer(
        &mut self,
        stmts: &[String],
        params: &[Vec<P>],
    ) -> anyhow::Result<Vec<Vec<Option<String>>>> {
        use rusqlite::types::ValueRef;
        let mut out = Vec::new();
        for (sql, ps) in stmts.iter().zip(params) {
            let mut stmt = self.c.prepare_cached(sql)?;
            let columns = stmt.column_count();
            let mut rows = stmt.query(rusqlite::params_from_iter(ps.iter().map(sqlite_value)))?;
            while let Some(r) = rows.next()? {
                let mut row = Vec::with_capacity(columns);
                for col in 0..columns {
                    row.push(
                        match r.get_ref(col)? {
                            ValueRef::Null => Cell::Null,
                            ValueRef::Integer(i) => Cell::Int(i),
                            ValueRef::Real(f) => Cell::Real(f),
                            ValueRef::Text(t) => Cell::Text(std::str::from_utf8(t)?),
                            ValueRef::Blob(b) => Cell::Blob(b),
                        }
                        .text(),
                    );
                }
                out.push(row);
            }
        }
        Ok(out)
    }

    fn explain(&mut self, sql: &str, params: &[P]) -> anyhow::Result<Vec<String>> {
        let mut stmt = self.c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let mut rows = stmt.query(rusqlite::params_from_iter(params.iter().map(sqlite_value)))?;
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            out.push(r.get::<_, String>(3)?);
        }
        Ok(out)
    }

    fn run(
        &mut self,
        _began: Instant,
        kind: Kind,
        stmts: &[String],
        params: &[Vec<P>],
    ) -> anyhow::Result<usize> {
        if kind == Kind::Write && stmts.len() > 1 {
            let tx = self
                .c
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            for (s, p) in stmts.iter().zip(params) {
                sqlite_rows(&tx, s, p)?;
            }
            tx.commit()?;
            return Ok(0);
        }
        let mut n = 0;
        for (s, p) in stmts.iter().zip(params) {
            n += sqlite_rows(&self.c, s, p)?;
        }
        Ok(n)
    }
}

// ---------------------------------------------------------------------------------------------
// DuckDB

struct DuckDb {
    conn: Mutex<duckdb::Connection>,
}

impl DuckDb {
    fn open(dir: &str, reuse: bool) -> anyhow::Result<Self> {
        let path = suite_db(dir, reuse)?;
        let conn = duckdb::Connection::open(&path)?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn clone_conn(&self) -> anyhow::Result<duckdb::Connection> {
        let guard = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("duckdb connection lock poisoned"))?;
        Ok(guard.try_clone()?)
    }
}

fn duckdb_value(p: &P) -> duckdb::types::Value {
    use duckdb::types::Value;
    match p {
        P::I(i) => Value::BigInt(*i),
        P::F(f) => Value::Double(*f),
        P::T(s) => Value::Text(s.clone()),
        P::B(b) => Value::Blob(b.clone()),
        P::Z(z) => Value::Boolean(*z),
        P::N => Value::Null,
    }
}

fn duckdb_rows(c: &duckdb::Connection, sql: &str, params: &[P]) -> anyhow::Result<usize> {
    let mut stmt = c.prepare(sql)?;
    if sql.trim_start().starts_with("SELECT") || sql.trim_start().starts_with("WITH") {
        let mut rows = stmt.query(duckdb::params_from_iter(params.iter().map(duckdb_value)))?;
        let mut n = 0;
        while let Some(r) = rows.next()? {
            let columns = r.as_ref().column_count();
            for i in 0..columns {
                std::hint::black_box(r.get_ref(i)?);
            }
            n += 1;
        }
        Ok(n)
    } else {
        stmt.execute(duckdb::params_from_iter(params.iter().map(duckdb_value)))?;
        Ok(0)
    }
}

fn duckdb_cell(v: duckdb::types::ValueRef<'_>) -> anyhow::Result<Option<String>> {
    use duckdb::types::ValueRef;
    Ok(match v {
        ValueRef::Null => Cell::Null.text(),
        ValueRef::Boolean(b) => Cell::Int(i64::from(b)).text(),
        ValueRef::TinyInt(i) => Cell::Int(i64::from(i)).text(),
        ValueRef::SmallInt(i) => Cell::Int(i64::from(i)).text(),
        ValueRef::Int(i) => Cell::Int(i64::from(i)).text(),
        ValueRef::BigInt(i) => Cell::Int(i).text(),
        ValueRef::HugeInt(i) => Some(i.to_string()),
        ValueRef::UTinyInt(i) => Cell::Int(i64::from(i)).text(),
        ValueRef::USmallInt(i) => Cell::Int(i64::from(i)).text(),
        ValueRef::UInt(i) => Cell::Int(i64::from(i)).text(),
        ValueRef::UBigInt(i) => Some(i.to_string()),
        ValueRef::Float(f) => Cell::Real(f64::from(f)).text(),
        ValueRef::Double(f) => Cell::Real(f).text(),
        ValueRef::Decimal(d) => Some(d.to_string()),
        ValueRef::Text(t) => Cell::Text(std::str::from_utf8(t)?).text(),
        ValueRef::Blob(b) => Cell::Blob(b).text(),
        other => Some(format!("{other:?}")),
    })
}

impl Target for DuckDb {
    fn dialect(&self) -> Dialect {
        Dialect::DuckDb
    }

    fn setup(&self, stmts: &[(String, Vec<P>)]) -> anyhow::Result<()> {
        let c = self.clone_conn()?;
        c.execute_batch("BEGIN TRANSACTION")?;
        let res = (|| -> anyhow::Result<()> {
            for (s, p) in stmts {
                duckdb_rows(&c, s, p)?;
            }
            c.execute_batch("COMMIT")?;
            Ok(())
        })();
        if res.is_err() {
            let _ = c.execute_batch("ROLLBACK");
        }
        res
    }

    fn settle(&self) -> anyhow::Result<()> {
        let c = self.clone_conn()?;
        c.execute_batch("CHECKPOINT")?;
        Ok(())
    }

    fn session(&self) -> anyhow::Result<Box<dyn Session>> {
        Ok(Box::new(DuckDbSession {
            c: self.clone_conn()?,
        }))
    }

    fn stats(&self) -> serde_json::Value {
        let Ok(c) = self.clone_conn() else {
            return serde_json::Value::Null;
        };
        let version = c
            .query_row("SELECT version()", [], |r| r.get::<_, String>(0))
            .ok();
        let memory_usage_bytes = c
            .query_row(
                "SELECT coalesce(sum(memory_usage_bytes), 0)::BIGINT FROM duckdb_memory()",
                [],
                |r| r.get::<_, i64>(0),
            )
            .ok();
        serde_json::json!({
            "engine": "duckdb",
            "version": version,
            "memory_usage_bytes": memory_usage_bytes,
        })
    }
}

struct DuckDbSession {
    c: duckdb::Connection,
}

impl Session for DuckDbSession {
    fn answer(
        &mut self,
        stmts: &[String],
        params: &[Vec<P>],
    ) -> anyhow::Result<Vec<Vec<Option<String>>>> {
        let mut out = Vec::new();
        for (sql, ps) in stmts.iter().zip(params) {
            let mut stmt = self.c.prepare(sql)?;
            let mut rows = stmt.query(duckdb::params_from_iter(ps.iter().map(duckdb_value)))?;
            while let Some(r) = rows.next()? {
                let columns = r.as_ref().column_count();
                let mut row = Vec::with_capacity(columns);
                for col in 0..columns {
                    row.push(duckdb_cell(r.get_ref(col)?)?);
                }
                out.push(row);
            }
        }
        Ok(out)
    }

    fn explain(&mut self, sql: &str, params: &[P]) -> anyhow::Result<Vec<String>> {
        let inlined = inline(sql, params);
        let mut stmt = self.c.prepare(&format!("EXPLAIN {inlined}"))?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            let val: String = r.get(1)?;
            out.extend(val.lines().map(str::to_owned));
        }
        Ok(out)
    }

    fn run(
        &mut self,
        _began: Instant,
        kind: Kind,
        stmts: &[String],
        params: &[Vec<P>],
    ) -> anyhow::Result<usize> {
        if kind == Kind::Write && stmts.len() > 1 {
            self.c.execute_batch("BEGIN TRANSACTION")?;
            let res = (|| -> anyhow::Result<usize> {
                for (s, p) in stmts.iter().zip(params) {
                    duckdb_rows(&self.c, s, p)?;
                }
                self.c.execute_batch("COMMIT")?;
                Ok(0)
            })();
            if res.is_err() {
                let _ = self.c.execute_batch("ROLLBACK");
            }
            return res;
        }
        let mut n = 0;
        for (s, p) in stmts.iter().zip(params) {
            n += duckdb_rows(&self.c, s, p)?;
        }
        Ok(n)
    }
}

// ---------------------------------------------------------------------------------------------
// PostgreSQL, OrioleDB, CedarDB

#[derive(Clone, Copy, PartialEq, Eq)]
enum PgKind {
    Postgres,
    Orioledb,
    Cedardb,
}

struct Pg {
    dsn: String,
    kind: PgKind,
    info: crate::pg::PgServerInfo,
}

/// A column's bytes as the server sent them: every column taken, whatever its type.
struct Raw(usize);

impl<'a> postgres::types::FromSql<'a> for Raw {
    fn from_sql(
        _: &postgres::types::Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Raw(raw.len()))
    }

    fn accepts(_: &postgres::types::Type) -> bool {
        true
    }
}

/// A column's value decoded by its type for the answer check: a boolean as SQLite keeps one (1 or
/// 0), NUMERIC in decimal, JSONB as its text.
struct PgCell(Option<String>);

impl<'a> postgres::types::FromSql<'a> for PgCell {
    fn from_sql(
        ty: &postgres::types::Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        use postgres::types::Type;
        let cell = match *ty {
            Type::BOOL => Cell::Int(i64::from(<bool as postgres::types::FromSql>::from_sql(
                ty, raw,
            )?)),
            Type::INT2 => Cell::Int(i64::from(<i16 as postgres::types::FromSql>::from_sql(
                ty, raw,
            )?)),
            Type::INT4 => Cell::Int(i64::from(<i32 as postgres::types::FromSql>::from_sql(
                ty, raw,
            )?)),
            Type::INT8 => Cell::Int(<i64 as postgres::types::FromSql>::from_sql(ty, raw)?),
            Type::FLOAT4 => Cell::Real(f64::from(<f32 as postgres::types::FromSql>::from_sql(
                ty, raw,
            )?)),
            Type::FLOAT8 => Cell::Real(<f64 as postgres::types::FromSql>::from_sql(ty, raw)?),
            Type::NUMERIC => {
                return Ok(PgCell(Some(
                    numeric_text(raw).ok_or("a NUMERIC cut short")?,
                )));
            }
            Type::BYTEA => Cell::Blob(raw),
            // JSONB's binary form is a version byte, then the document's text.
            Type::JSONB => Cell::Text(std::str::from_utf8(raw.get(1..).unwrap_or_default())?),
            _ => Cell::Text(std::str::from_utf8(raw)?),
        };
        Ok(PgCell(cell.text()))
    }

    fn from_sql_null(
        _: &postgres::types::Type,
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(PgCell(None))
    }

    fn accepts(_: &postgres::types::Type) -> bool {
        true
    }
}

/// NUMERIC's binary form (PostgreSQL's numeric.c, `numeric_send`) in decimal: digit count, weight
/// of the first base-10000 digit, sign, display scale, then the digits.
fn numeric_text(raw: &[u8]) -> Option<String> {
    let u = |i: usize| {
        raw.get(i..i + 2)
            .map(|b| b.iter().fold(0u16, |n, &x| (n << 8) | u16::from(x)))
    };
    let (n, weight, sign, scale) = (
        usize::from(u(0)?),
        u(2)?.cast_signed(),
        u(4)?,
        usize::from(u(6)?),
    );
    match sign {
        0xC000 => return Some("NaN".into()),
        0xD000 => return Some("Infinity".into()),
        0xF000 => return Some("-Infinity".into()),
        _ => {}
    }
    let digits: Vec<u16> = (0..n).map(|i| u(8 + 2 * i)).collect::<Option<_>>()?;
    // The digit at exponent `e` (base 10000) sits at index weight - e.
    let at = |e: i16| {
        usize::try_from(weight.checked_sub(e)?)
            .ok()
            .and_then(|i| digits.get(i).copied())
            .or(Some(0))
    };
    let mut s = String::new();
    if sign == 0x4000 {
        s.push('-');
    }
    if weight < 0 {
        s.push('0');
    }
    for e in (0..=weight).rev() {
        let d = at(e)?;
        if e == weight {
            s.push_str(&d.to_string());
        } else {
            s.push_str(&format!("{d:04}"));
        }
    }
    if scale > 0 {
        let mut frac = String::new();
        let mut e: i16 = -1;
        while frac.len() < scale {
            frac.push_str(&format!("{:04}", at(e)?));
            e = e.checked_sub(1)?;
        }
        frac.truncate(scale);
        s.push('.');
        s.push_str(&frac);
    }
    Some(s)
}

fn pg_params(params: &[P]) -> Vec<Box<dyn postgres::types::ToSql + Sync>> {
    params
        .iter()
        .map(|p| -> Box<dyn postgres::types::ToSql + Sync> {
            match p {
                P::I(i) => Box::new(*i),
                P::F(f) => Box::new(*f),
                P::T(s) => Box::new(s.clone()),
                P::B(b) => Box::new(b.clone()),
                P::Z(z) => Box::new(*z),
                P::N => Box::new(None::<String>),
            }
        })
        .collect()
}

impl Pg {
    fn open(dsn: &str, kind: PgKind) -> anyhow::Result<Self> {
        let mut pg = Self {
            dsn: dsn.to_owned(),
            kind,
            info: crate::pg::PgServerInfo::default(),
        };
        let mut c = pg.client()?;
        pg.info = crate::pg::PgServerInfo::query(&mut c);
        if kind == PgKind::Postgres
            && pg.info.macos_writethrough_ok(cfg!(target_os = "macos")) == Some(false)
        {
            eprintln!(
                "note: PostgreSQL wal_sync_method is {:?}; configure -c wal_sync_method=fsync_writethrough on macOS for F_FULLFSYNC parity",
                pg.info.wal_sync_method.as_deref().unwrap_or("")
            );
        }
        if kind == PgKind::Orioledb {
            c.batch_execute("CREATE EXTENSION IF NOT EXISTS orioledb")?;
        }
        c.batch_execute(
            "DROP TABLE IF EXISTS items; DROP TABLE IF EXISTS owners; DROP TABLE IF EXISTS regions",
        )?;
        Ok(pg)
    }

    fn client(&self) -> anyhow::Result<postgres::Client> {
        let mut c = postgres::Client::connect(&self.dsn, postgres::NoTls)?;
        match self.kind {
            PgKind::Postgres | PgKind::Orioledb => {
                c.batch_execute("SET synchronous_commit = on")?;
            }
            PgKind::Cedardb => {
                c.batch_execute("SET async_commit = off")?;
            }
        }
        Ok(c)
    }
}

impl Target for Pg {
    fn dialect(&self) -> Dialect {
        Dialect::Postgres
    }

    fn setup(&self, stmts: &[(String, Vec<P>)]) -> anyhow::Result<()> {
        let mut c = self.client()?;
        // VACUUM runs outside a transaction.
        if let [(s, p)] = stmts
            && p.is_empty()
            && s.starts_with("VACUUM")
        {
            c.batch_execute(s)?;
            return Ok(());
        }
        let mut tx = c.transaction()?;
        for (s, p) in stmts {
            let s = if self.kind == PgKind::Orioledb && s.starts_with("CREATE TABLE") {
                format!("{s} USING orioledb")
            } else {
                s.clone()
            };
            let s = crate::suite::placeholders(Dialect::Postgres, &s);
            let owned = pg_params(p);
            let refs: Vec<&(dyn postgres::types::ToSql + Sync)> =
                owned.iter().map(|b| b.as_ref()).collect();
            tx.execute(s.as_str(), &refs).map_err(|e| {
                anyhow::anyhow!("{e} (in: {})", s.chars().take(200).collect::<String>())
            })?;
        }
        tx.commit()?;
        Ok(())
    }

    fn settle(&self) -> anyhow::Result<()> {
        self.client()?.batch_execute("CHECKPOINT")?;
        Ok(())
    }

    fn session(&self) -> anyhow::Result<Box<dyn Session>> {
        Ok(Box::new(PgSession {
            c: self.client()?,
            stmts: HashMap::new(),
        }))
    }

    fn stats(&self) -> serde_json::Value {
        self.info.to_json()
    }
}

struct PgSession {
    c: postgres::Client,
    stmts: HashMap<String, postgres::Statement>,
}

impl PgSession {
    fn statement(&mut self, sql: &str) -> anyhow::Result<postgres::Statement> {
        if let Some(s) = self.stmts.get(sql) {
            return Ok(s.clone());
        }
        let s = self.c.prepare(sql)?;
        self.stmts.insert(sql.to_owned(), s.clone());
        Ok(s)
    }
}

fn pg_rows(rows: &[postgres::Row]) -> anyhow::Result<usize> {
    for r in rows {
        for i in 0..r.len() {
            let v: Option<Raw> = r.try_get(i)?;
            std::hint::black_box(v.map(|raw| raw.0));
        }
    }
    Ok(rows.len())
}

impl Session for PgSession {
    fn answer(
        &mut self,
        stmts: &[String],
        params: &[Vec<P>],
    ) -> anyhow::Result<Vec<Vec<Option<String>>>> {
        let mut out = Vec::new();
        for (sql, ps) in stmts.iter().zip(params) {
            let s = self.statement(sql)?;
            let owned = pg_params(ps);
            let refs: Vec<&(dyn postgres::types::ToSql + Sync)> =
                owned.iter().map(|b| b.as_ref()).collect();
            for r in self.c.query(&s, &refs)? {
                out.push(
                    (0..r.len())
                        .map(|i| r.try_get::<_, PgCell>(i).map(|c| c.0))
                        .collect::<Result<_, _>>()?,
                );
            }
        }
        Ok(out)
    }

    fn explain(&mut self, sql: &str, params: &[P]) -> anyhow::Result<Vec<String>> {
        let owned = pg_params(params);
        let refs: Vec<&(dyn postgres::types::ToSql + Sync)> =
            owned.iter().map(|b| b.as_ref()).collect();
        let rows = self.c.query(format!("EXPLAIN {sql}").as_str(), &refs)?;
        rows.iter()
            .map(|r| r.try_get::<_, String>(0).map_err(Into::into))
            .collect()
    }

    fn run(
        &mut self,
        _began: Instant,
        kind: Kind,
        stmts: &[String],
        params: &[Vec<P>],
    ) -> anyhow::Result<usize> {
        let prepared: Vec<postgres::Statement> = stmts
            .iter()
            .map(|s| self.statement(s))
            .collect::<anyhow::Result<_>>()?;
        if kind == Kind::Write && stmts.len() > 1 {
            let mut tx = self.c.transaction()?;
            for (s, p) in prepared.iter().zip(params) {
                let owned = pg_params(p);
                let refs: Vec<&(dyn postgres::types::ToSql + Sync)> =
                    owned.iter().map(|b| b.as_ref()).collect();
                pg_rows(&tx.query(s, &refs)?)?;
            }
            tx.commit()?;
            return Ok(0);
        }
        let mut n = 0;
        for (s, p) in prepared.iter().zip(params) {
            let owned = pg_params(p);
            let refs: Vec<&(dyn postgres::types::ToSql + Sync)> =
                owned.iter().map(|b| b.as_ref()).collect();
            n += pg_rows(&self.c.query(s, &refs)?)?;
        }
        Ok(n)
    }
}

// ---------------------------------------------------------------------------------------------
// MySQL

struct MySql {
    pool: mysql::Pool,
}

fn mysql_params(params: &[P]) -> mysql::Params {
    if params.is_empty() {
        return mysql::Params::Empty;
    }
    mysql::Params::Positional(
        params
            .iter()
            .map(|p| match p {
                P::I(i) => mysql::Value::Int(*i),
                P::F(f) => mysql::Value::Double(*f),
                P::T(s) => mysql::Value::Bytes(s.clone().into_bytes()),
                P::B(b) => mysql::Value::Bytes(b.clone()),
                P::Z(z) => mysql::Value::Int(i64::from(*z)),
                P::N => mysql::Value::NULL,
            })
            .collect(),
    )
}

/// Every row of `sql` on `q`, every column taken: how many.
fn mysql_rows(
    q: &mut impl mysql::prelude::Queryable,
    sql: &str,
    params: &[P],
) -> anyhow::Result<usize> {
    let mut n = 0;
    let result = q.exec_iter(sql, mysql_params(params))?;
    for row in result {
        let row = row?;
        for i in 0..row.len() {
            std::hint::black_box(row.as_ref(i));
        }
        n += 1;
    }
    Ok(n)
}

impl MySql {
    fn open(dsn: &str, connections: usize) -> anyhow::Result<Self> {
        use mysql::prelude::Queryable;
        let constraints = mysql::PoolConstraints::new(1, connections.max(2))
            .ok_or_else(|| anyhow::anyhow!("bad pool size"))?;
        let opts = mysql::OptsBuilder::from_opts(mysql::Opts::from_url(dsn)?)
            .pool_opts(mysql::PoolOpts::default().with_constraints(constraints));
        let pool = mysql::Pool::new(opts)?;
        let mut c = pool.get_conn()?;
        for t in ["items", "owners", "regions"] {
            c.query_drop(format!("DROP TABLE IF EXISTS {t}"))?;
        }
        Ok(Self { pool })
    }
}

impl Target for MySql {
    fn dialect(&self) -> Dialect {
        Dialect::MySql
    }

    fn setup(&self, stmts: &[(String, Vec<P>)]) -> anyhow::Result<()> {
        let mut c = self.pool.get_conn()?;
        let mut tx = c.start_transaction(mysql::TxOpts::default())?;
        for (s, p) in stmts {
            mysql_rows(&mut tx, s, p).map_err(|e| {
                anyhow::anyhow!("{e} (in: {})", s.chars().take(200).collect::<String>())
            })?;
        }
        tx.commit()?;
        Ok(())
    }

    fn session(&self) -> anyhow::Result<Box<dyn Session>> {
        Ok(Box::new(MySqlSession {
            c: self.pool.get_conn()?,
        }))
    }
}

struct MySqlSession {
    c: mysql::PooledConn,
}

impl Session for MySqlSession {
    fn explain(&mut self, sql: &str, params: &[P]) -> anyhow::Result<Vec<String>> {
        use mysql::prelude::Queryable;
        let rows: Vec<String> = self
            .c
            .exec(format!("EXPLAIN FORMAT=TREE {sql}"), mysql_params(params))?;
        Ok(rows
            .iter()
            .flat_map(|r| r.lines().map(str::to_owned).collect::<Vec<_>>())
            .collect())
    }

    fn run(
        &mut self,
        _began: Instant,
        kind: Kind,
        stmts: &[String],
        params: &[Vec<P>],
    ) -> anyhow::Result<usize> {
        if kind == Kind::Write && stmts.len() > 1 {
            let mut tx = self.c.start_transaction(mysql::TxOpts::default())?;
            for (s, p) in stmts.iter().zip(params) {
                mysql_rows(&mut tx, s, p)?;
            }
            tx.commit()?;
            return Ok(0);
        }
        let mut n = 0;
        for (s, p) in stmts.iter().zip(params) {
            n += mysql_rows(&mut self.c, s, p)?;
        }
        Ok(n)
    }
}

// ---------------------------------------------------------------------------------------------
// ClickHouse

struct ClickHouse {
    agent: ureq::Agent,
    url: String,
}

/// `sql` with each `?` outside quotes replaced by its parameter as a literal.
fn inline(sql: &str, params: &[P]) -> String {
    let mut out = String::with_capacity(sql.len() + params.len() * 16);
    let (mut next, mut quoted) = (params.iter(), false);
    for ch in sql.chars() {
        match ch {
            '\'' => {
                quoted = !quoted;
                out.push(ch);
            }
            '?' if !quoted => match next.next() {
                Some(P::I(i)) => out.push_str(&i.to_string()),
                Some(P::F(f)) => out.push_str(&format!("{f:?}")),
                Some(P::T(s)) => {
                    out.push('\'');
                    for c in s.chars() {
                        if c == '\'' || c == '\\' {
                            out.push('\\');
                        }
                        out.push(c);
                    }
                    out.push('\'');
                }
                Some(P::B(b)) => {
                    out.push_str("unhex('");
                    for byte in b {
                        out.push_str(&format!("{byte:02x}"));
                    }
                    out.push_str("')");
                }
                Some(P::Z(z)) => out.push_str(if *z { "true" } else { "false" }),
                Some(P::N) | None => out.push_str("NULL"),
            },
            _ => out.push(ch),
        }
    }
    out
}

impl ClickHouse {
    fn open(url: &str, connections: usize) -> anyhow::Result<Self> {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .max_idle_connections(connections)
            .max_idle_connections_per_host(connections)
            .max_idle_age(Duration::from_secs(5))
            .no_delay(true)
            .http_status_as_error(false)
            .build()
            .into();
        let ch = Self {
            agent,
            url: format!("{}/", url.trim_end_matches('/')),
        };
        for t in ["items", "owners", "regions"] {
            ch.post(&format!("DROP TABLE IF EXISTS {t} SYNC"))?;
        }
        Ok(ch)
    }

    fn post(&self, sql: &str) -> anyhow::Result<String> {
        post(&self.agent, &self.url, sql)
    }
}

fn post(agent: &ureq::Agent, url: &str, sql: &str) -> anyhow::Result<String> {
    let mut response = agent.post(url).send(sql.to_owned())?;
    let status = response.status();
    let text = response.body_mut().read_to_string()?;
    if !status.is_success() {
        anyhow::bail!(
            "ClickHouse said {status}: {}",
            text.trim().chars().take(300).collect::<String>()
        );
    }
    Ok(text)
}

impl Target for ClickHouse {
    fn dialect(&self) -> Dialect {
        Dialect::ClickHouse
    }

    fn setup(&self, stmts: &[(String, Vec<P>)]) -> anyhow::Result<()> {
        for (s, p) in stmts {
            self.post(&inline(s, p))?;
        }
        Ok(())
    }

    fn session(&self) -> anyhow::Result<Box<dyn Session>> {
        Ok(Box::new(ClickHouseSession {
            agent: self.agent.clone(),
            url: self.url.clone(),
        }))
    }
}

struct ClickHouseSession {
    agent: ureq::Agent,
    url: String,
}

impl Session for ClickHouseSession {
    fn explain(&mut self, sql: &str, params: &[P]) -> anyhow::Result<Vec<String>> {
        let out = post(
            &self.agent,
            &self.url,
            &format!("EXPLAIN indexes = 1 {} FORMAT TSV", inline(sql, params)),
        )?;
        Ok(out.lines().map(str::to_owned).collect())
    }

    fn run(
        &mut self,
        _began: Instant,
        kind: Kind,
        stmts: &[String],
        params: &[Vec<P>],
    ) -> anyhow::Result<usize> {
        let mut n = 0;
        for (s, p) in stmts.iter().zip(params) {
            let sql = inline(s, p);
            if kind == Kind::Read || s.starts_with("SELECT") {
                let out = post(&self.agent, &self.url, &format!("{sql} FORMAT TSV"))?;
                for line in out.lines() {
                    std::hint::black_box(line.split('\t').count());
                    n += 1;
                }
            } else {
                post(&self.agent, &self.url, &sql)?;
            }
        }
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::{AmphoraStorage, Cell, Sqlite, numeric_text};
    use crate::suite::{Dialect, Kind, P};

    fn expected_env_storage() -> &'static str {
        if std::env::var("AMPHORA_STORAGE").ok().as_deref() == Some("versioned") {
            "versioned"
        } else {
            "row"
        }
    }

    /// Whether Amphora answers `sql` on the versioned database at `path`, open here, by its direct
    /// plan: with no primary key in its `WHERE`, the one that searches a secondary index.
    fn answers_directly(path: &std::path::Path, sql: &str) -> bool {
        use amphora_engine::{ConnectOpts, Database, OpenOptions, PlatformIO, SqliteDialect};
        use std::sync::Arc;

        let options = OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage();
        let io = Arc::new(PlatformIO::new().unwrap());
        let engine = Database::open(io, path.to_str().unwrap(), options).unwrap();
        let connection = engine
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let direct = connection.prepare(sql).unwrap().is_direct_point_select();
        direct
    }

    /// AC-NS.2.1, against SQLite 3.54.1: `WHERE indexed = ?` finds the same rows for values at the
    /// edges of every type, through one reader kept while rows are updated, deleted and put back
    /// beneath it: by the direct plan in an ascending index of an INTEGER and of a TEXT column, and
    /// by the search it leaves the rest to in an index of a column without a type, of each other
    /// collation, descending and of two columns.
    #[test]
    fn a_secondary_lookup_answers_as_sqlite_does_while_rows_change() {
        use amphora::db::Db;

        crate::vanilla::require_sqlite_version().unwrap();
        let text = |s: &str| P::T(s.to_owned());
        let mut values = vec![
            P::N,
            P::F(-0.0),
            P::F(0.5),
            P::F(-0.5),
            P::F(3.0),
            P::F(1e300),
            P::F(-1e300),
            P::F(9_007_199_254_740_992.0),
            P::F(9.3e18),
            P::B(vec![]),
            P::B(vec![0]),
            P::B(b"abc".to_vec()),
            P::B(vec![0xff; 12]),
        ];
        for bits in [0u32, 1, 7, 8, 15, 16, 23, 24, 31, 32, 47, 48, 53, 62] {
            let at = 1i64 << bits;
            values.extend([at - 1, at, at + 1, -at - 1, -at, 1 - at].map(P::I));
        }
        values.extend([i64::MIN, i64::MIN + 1, i64::MAX - 1, i64::MAX].map(P::I));
        values.extend(
            [
                "",
                " ",
                "a",
                "A",
                "a ",
                "abc",
                "ABC",
                "abc  ",
                "abcdefgh",
                "ABCDEFGH",
                "abcdefgh ",
                "abcdefghi",
                "abcdefghj",
                "é",
                "É",
                "日本語",
                "日本語の",
                "😀😀😀",
                "0",
                "1",
                "3.0",
            ]
            .map(text),
        );
        values.extend((0..4).map(|i| text(&format!("{}{i}", "shared/prefix/".repeat(5)))));
        values.extend((0..1500i64).map(|i| P::I(i * 977 + 5)));
        values.extend((0..1500).map(|i| text(&format!("abcdefgh{i:05}"))));
        values.extend((0..40).map(|i| P::I(i % 8 + 100)));

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ours");
        let ours = Db::open_versioned(&path).unwrap();
        let reader = ours.opener()().unwrap();
        let theirs = rusqlite::Connection::open_in_memory().unwrap();
        let both = |sql: &str, params: &[P]| {
            ours.query_owned(sql, params.iter().map(super::amphora_value), |_| Ok(true))
                .unwrap();
            super::sqlite_rows(&theirs, sql, params).unwrap();
        };
        // A table's name, its column, the index on it, and whether the direct plan answers it.
        let tables = [
            ("integers", "v INTEGER", "(v)", true),
            ("texts", "v TEXT", "(v)", true),
            ("plain", "v", "(v)", false),
            ("nocase", "v COLLATE NOCASE", "(v)", false),
            ("rtrim", "v COLLATE RTRIM", "(v)", false),
            ("descending", "v", "(v DESC)", false),
            ("composite", "v", "(v, w)", false),
        ];
        let lookup = |table: &str| format!("SELECT id, w FROM {table} WHERE v = ?1");
        for (table, column, index, direct) in tables {
            both(
                &format!("CREATE TABLE {table}(id INTEGER PRIMARY KEY, {column}, w INTEGER)"),
                &[],
            );
            both(&format!("CREATE INDEX {table}_v ON {table} {index}"), &[]);
            let sql = lookup(table);
            assert_eq!(answers_directly(&path, &sql), direct, "{table}");
        }
        let put = |nth: &dyn Fn(usize) -> bool| {
            for (table, ..) in tables {
                let sql = format!("INSERT INTO {table} VALUES (?1, ?2, ?3)");
                both("BEGIN", &[]);
                // Inserted far from the index's order, so its pages split all over.
                for n in (0..values.len()).map(|n| n * 1_009 % values.len()) {
                    if nth(n) {
                        both(
                            &sql,
                            &[P::I(n as i64), values[n].clone(), P::I(n as i64 * 3)],
                        );
                    }
                }
                both("COMMIT", &[]);
            }
        };
        let compare = |when: &str| {
            let mut found = 0;
            for (table, ..) in tables {
                let sql = lookup(table);
                for wanted in &values {
                    let mut got: Vec<(i64, i64)> = Vec::new();
                    reader
                        .query_owned(&sql, [super::amphora_value(wanted)], |r| {
                            got.push((r.get::<i64>(0).unwrap(), r.get::<i64>(1).unwrap()));
                            Ok(true)
                        })
                        .unwrap();
                    let mut stmt = theirs.prepare_cached(&sql).unwrap();
                    let mut want = stmt
                        .query_map([super::sqlite_value(wanted)], |r| {
                            Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))
                        })
                        .unwrap()
                        .collect::<Result<Vec<_>, _>>()
                        .unwrap();
                    got.sort_unstable();
                    want.sort_unstable();
                    assert_eq!(got, want, "{when}: {table} WHERE v = {wanted:?}");
                    found += want.len();
                }
            }
            found
        };
        assert_eq!(compare("empty"), 0);
        put(&|_| true);
        let loaded = compare("loaded");
        assert!(loaded > values.len() * tables.len(), "{loaded} rows found");
        for (table, ..) in tables {
            both(
                &format!("UPDATE {table} SET v = v || 'x', w = w + 1 WHERE id % 5 = 0"),
                &[],
            );
            both(&format!("UPDATE {table} SET v = id WHERE id % 11 = 0"), &[]);
        }
        compare("updated");
        for (table, ..) in tables {
            both(&format!("DELETE FROM {table} WHERE id % 3 = 0"), &[]);
        }
        compare("deleted");
        put(&|n| n % 3 == 0);
        compare("put back");
    }

    #[test]
    fn amphora_pg_opens_runs_lifecycle_and_reuses_real_postgres_dialect_db() {
        let dir = tempfile::tempdir().unwrap();
        let dir_str = dir.path().to_str().unwrap();
        let expected_storage = expected_env_storage();

        {
            let target = super::open("amphora-pg", dir_str, None, 2, false).unwrap();
            assert_eq!(target.dialect(), Dialect::AmphoraPostgres);
            assert_eq!(target.storage(), Some(expected_storage));
            assert_eq!(target.stats(), serde_json::Value::Null);

            let mut create = crate::suite::tables(Dialect::AmphoraPostgres, false)
                .into_iter()
                .map(|s| (s, vec![]))
                .collect::<Vec<_>>();
            create.push((
                "INSERT INTO regions (id, name) VALUES (?, ?)".to_owned(),
                vec![P::I(1), P::T("region-1".into())],
            ));
            create.push((
                "INSERT INTO owners (id, name, region, score) VALUES (?, ?, ?, ?)".to_owned(),
                vec![P::I(1), P::T("owner-1".into()), P::I(1), P::F(42.5)],
            ));
            create.push((
                "INSERT INTO items (id, k, grp, owner, price, qty, flag, created, name, body, data, doc, note) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)".to_owned(),
                crate::suite::item_params(1, 1),
            ));
            target.setup(&create).unwrap();
            for idx in crate::suite::indexes(Dialect::AmphoraPostgres) {
                target.setup(&[(idx, vec![])]).unwrap();
            }
            target.settle().unwrap();
            target.ready().unwrap();

            let mut session = target.session().unwrap();

            let pg_tables = session
                .answer(
                    &[
                        "SELECT c.relname FROM pg_class c WHERE c.relname IN ('items', 'owners', 'regions') ORDER BY c.relname"
                            .to_owned(),
                    ],
                    &[vec![]],
                )
                .unwrap();
            assert_eq!(
                pg_tables,
                vec![
                    vec![Some("items".to_owned())],
                    vec![Some("owners".to_owned())],
                    vec![Some("regions".to_owned())],
                ]
            );

            let read_rows = session
                .run(
                    Instant::now(),
                    Kind::Read,
                    &["SELECT id, doc->>'b' FROM items WHERE id = ?".to_owned()],
                    &[vec![P::I(1)]],
                )
                .unwrap();
            assert_eq!(read_rows, 1);

            let ans = session
                .answer(
                    &[
                        "SELECT id, qty, CAST(doc->>'a' AS BIGINT) FROM items WHERE id = ?"
                            .to_owned(),
                    ],
                    &[vec![P::I(1)]],
                )
                .unwrap();
            assert_eq!(ans.len(), 1);
            assert_eq!(ans[0][0].as_deref(), Some("1"));
            assert_eq!(ans[0][2], ans[0][1]);

            let plan = session
                .explain("SELECT price FROM items WHERE id = ?", &[P::I(1)])
                .unwrap();
            assert!(plan.iter().any(|l| l.contains("items")), "plan={plan:?}");

            let upsert_sql = crate::suite::statements("upsert", Dialect::AmphoraPostgres).unwrap();
            let mut updated = crate::suite::item_params(1, 1);
            updated[4] = P::F(99.25);
            updated[5] = P::I(77);
            session
                .run(Instant::now(), Kind::Write, &upsert_sql, &[updated])
                .unwrap();

            let after_write = session
                .answer(
                    &["SELECT price, qty FROM items WHERE id = ?".to_owned()],
                    &[vec![P::I(1)]],
                )
                .unwrap();
            assert_eq!(
                after_write,
                vec![vec![Some("99.25".to_owned()), Some("77".to_owned())]]
            );

            let stats = target.stats();
            assert_eq!(stats["storage"], expected_storage);
            assert!(stats["commits"].as_u64().unwrap() >= 1);
        }

        let reopened = super::open("amphora-pg", dir_str, None, 1, true).unwrap();
        assert_eq!(reopened.dialect(), Dialect::AmphoraPostgres);
        assert_eq!(reopened.storage(), Some(expected_storage));
        reopened.ready().unwrap();
        let mut session = reopened.session().unwrap();
        let persisted = session
            .answer(
                &["SELECT price, qty FROM items WHERE id = ?".to_owned()],
                &[vec![P::I(1)]],
            )
            .unwrap();
        assert_eq!(
            persisted,
            vec![vec![Some("99.25".to_owned()), Some("77".to_owned())]]
        );
        assert_eq!(reopened.stats()["storage"], expected_storage);
    }

    #[test]
    fn amphora_stats_and_storage_match_active_backend_for_both_targets() {
        let expected = expected_env_storage();
        assert_eq!(AmphoraStorage::active().as_str(), expected);
        assert_eq!(AmphoraStorage::Row.as_str(), "row");
        assert_eq!(AmphoraStorage::Versioned.as_str(), "versioned");

        for target_name in ["amphora", "amphora-pg"] {
            let dir = tempfile::tempdir().unwrap();
            let target =
                super::open(target_name, dir.path().to_str().unwrap(), None, 1, false).unwrap();
            assert_eq!(target.storage(), Some(expected), "target={target_name}");
            target.ready().unwrap();
            let stats = target.stats();
            assert_eq!(stats["storage"], expected, "target={target_name}");
        }
    }

    #[test]
    fn reuse_refuses_unsupported_targets_and_missing_database() {
        let dir = tempfile::tempdir().unwrap();
        let dir_str = dir.path().to_str().unwrap();

        let bad_target = super::open("mvcc", dir_str, None, 1, true)
            .err()
            .unwrap()
            .to_string();
        assert!(bad_target.contains("amphora-pg"));

        let missing = super::open("amphora-pg", dir_str, None, 1, true)
            .err()
            .unwrap()
            .to_string();
        assert!(missing.contains("no database"));
    }

    #[test]
    fn reuse_reopens_versioned_storage_dir_without_legacy_suite_db_file() {
        let dir = tempfile::tempdir().unwrap();
        let dir_str = dir.path().to_str().unwrap();

        // Empty directory fails for both storage modes with "no database".
        for storage in [AmphoraStorage::Row, AmphoraStorage::Versioned] {
            let err = super::amphora_target::resolve_amphora_reuse_path(dir_str, storage)
                .unwrap_err()
                .to_string();
            assert!(err.contains("no database"), "storage={storage:?}: {err}");
        }

        // Directory with ONLY `suite.db-versioned/` (no legacy `suite.db`) succeeds for Versioned
        // and rejects Row with an actionable hint.
        std::fs::create_dir(dir.path().join("suite.db-versioned")).unwrap();
        let resolved =
            super::amphora_target::resolve_amphora_reuse_path(dir_str, AmphoraStorage::Versioned)
                .unwrap();
        assert_eq!(resolved, dir.path().join("suite.db"));
        let row_err =
            super::amphora_target::resolve_amphora_reuse_path(dir_str, AmphoraStorage::Row)
                .unwrap_err()
                .to_string();
        assert!(row_err.contains("has versioned storage"), "{row_err}");

        // Live end-to-end reopen when running under `AMPHORA_STORAGE=versioned`.
        if expected_env_storage() == "versioned" {
            let live_dir = tempfile::tempdir().unwrap();
            let live_str = live_dir.path().to_str().unwrap();
            {
                let target = super::open("amphora", live_str, None, 1, false).unwrap();
                target
                    .setup(&[
                        ("CREATE TABLE t(x INTEGER)".to_owned(), vec![]),
                        ("INSERT INTO t VALUES (?)".to_owned(), vec![P::I(42)]),
                    ])
                    .unwrap();
                target.settle().unwrap();
            }
            let legacy = live_dir.path().join("suite.db");
            if legacy.exists() {
                std::fs::remove_file(&legacy).unwrap();
            }
            let reopened = super::open("amphora", live_str, None, 1, true).unwrap();
            reopened.ready().unwrap();
            let mut session = reopened.session().unwrap();
            let rows = session
                .answer(&["SELECT x FROM t".to_owned()], &[vec![]])
                .unwrap();
            assert_eq!(rows, vec![vec![Some("42".to_owned())]]);
        }
    }

    /// Fairness on durability: the suite's SQLite, both targets, commits through WAL with a sync at
    /// every commit, and on macOS that sync is `F_FULLFSYNC` as Amphora's is
    /// (crates/engine/io/unix.rs).
    #[test]
    fn suite_sqlite_connections_sync_every_commit_to_the_medium() {
        for memory in [
            crate::sqlite::Memory::Defaults,
            crate::sqlite::Memory::Amphoras,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let c = Sqlite::open(dir.path().to_str().unwrap(), false, memory)
                .unwrap()
                .connect()
                .unwrap();
            let one = |pragma: &str| -> String {
                c.query_row(&format!("PRAGMA {pragma}"), [], |r| {
                    r.get::<_, rusqlite::types::Value>(0)
                })
                .map(|v| match v {
                    rusqlite::types::Value::Integer(i) => i.to_string(),
                    rusqlite::types::Value::Text(t) => t,
                    other => format!("{other:?}"),
                })
                .unwrap()
            };
            assert_eq!(one("journal_mode"), "wal", "{memory:?}");
            assert_eq!(one("synchronous"), "2", "FULL, {memory:?}");
            assert_eq!(
                one("fullfsync"),
                if cfg!(target_os = "macos") { "1" } else { "0" },
                "{memory:?}"
            );
        }
    }

    /// `--target sqlite-tuned` runs the suite end to end: it sets up, and a client's session answers
    /// a read on a connection carrying Amphora's budget (a cache past SQLite's default -2000 KiB).
    #[test]
    fn the_suite_runs_sqlite_tuned_end_to_end() {
        use crate::suite::P;
        let dir = tempfile::tempdir().unwrap();
        let target =
            super::open("sqlite-tuned", dir.path().to_str().unwrap(), None, 1, false).unwrap();
        target
            .setup(&[
                ("CREATE TABLE t(x INTEGER)".to_owned(), vec![]),
                ("INSERT INTO t VALUES (?)".to_owned(), vec![P::I(7)]),
            ])
            .unwrap();
        let mut session = target.session().unwrap();
        let mut answer = |sql: &str| session.answer(&[sql.to_owned()], &[vec![]]).unwrap();
        assert_eq!(answer("SELECT x FROM t"), vec![vec![Some("7".to_owned())]]);
        assert_eq!(
            answer("SELECT cache_size < -2000 FROM pragma_cache_size()"),
            vec![vec![Some("1".to_owned())]]
        );
    }

    #[test]
    fn answer_values_keep_reals_apart_from_integers() {
        assert_eq!(Cell::Real(50.0).text().as_deref(), Some("50.0"));
        assert_eq!(Cell::Real(-3.0).text().as_deref(), Some("-3.0"));
        assert_eq!(Cell::Real(49.5).text().as_deref(), Some("49.5"));
        assert_eq!(Cell::Int(50).text().as_deref(), Some("50"));
        assert_eq!(Cell::Text("a b").text().as_deref(), Some("a b"));
        assert_eq!(Cell::Blob(&[0, 255]).text().as_deref(), Some("x'00ff'"));
        assert_eq!(Cell::Null.text(), None);
    }

    #[test]
    fn numeric_binary_reads_as_its_decimal() {
        // 12345.6780: 3 digits, weight 1, positive, scale 4; digits 1, 2345, 6780.
        let raw = [0, 3, 0, 1, 0, 0, 0, 4, 0, 1, 0x09, 0x29, 0x1a, 0x7c];
        assert_eq!(numeric_text(&raw).as_deref(), Some("12345.6780"));
        // -0.00001234: 1 digit, weight -2, negative, scale 8; digit 1234.
        let raw = [0, 1, 0xff, 0xfe, 0x40, 0, 0, 8, 0x04, 0xd2];
        assert_eq!(numeric_text(&raw).as_deref(), Some("-0.00001234"));
        // 10000: 1 digit, weight 1, scale 0: the trailing zero digit isn't sent.
        let raw = [0, 1, 0, 1, 0, 0, 0, 0, 0, 1];
        assert_eq!(numeric_text(&raw).as_deref(), Some("10000"));
        // 0 at scale 2: no digits.
        let raw = [0, 0, 0, 0, 0, 0, 0, 2];
        assert_eq!(numeric_text(&raw).as_deref(), Some("0.00"));
        assert_eq!(numeric_text(&[0, 1, 0, 0]), None);
    }

    #[test]
    fn amphora_storage_env_parser_fails_closed_on_typos_and_accepts_documented_values() {
        assert_eq!(
            AmphoraStorage::parse_env(None).unwrap(),
            AmphoraStorage::Row
        );
        assert_eq!(
            AmphoraStorage::parse_env(Some("")).unwrap(),
            AmphoraStorage::Row
        );
        assert_eq!(
            AmphoraStorage::parse_env(Some("row")).unwrap(),
            AmphoraStorage::Row
        );
        assert_eq!(
            AmphoraStorage::parse_env(Some("versioned")).unwrap(),
            AmphoraStorage::Versioned
        );
        for typo in ["versoined", "VERSIONED", "pager", "row "] {
            let err = AmphoraStorage::parse_env(Some(typo))
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("AMPHORA_STORAGE=versioned"),
                "error for {typo:?} must name valid values: {err}"
            );
            assert!(err.contains(typo), "error must echo typo {typo:?}: {err}");
        }
    }

    #[test]
    fn duckdb_suite_target_runs_reads_writes_answers_explain_and_reuse() {
        let dir = tempfile::tempdir().unwrap();
        let dir_str = dir.path().to_str().unwrap();
        {
            let target = super::open("duckdb", dir_str, None, 2, false).unwrap();
            assert_eq!(target.dialect(), Dialect::DuckDb);
            let mut setup_stmts: Vec<(String, Vec<P>)> =
                crate::suite::tables(Dialect::DuckDb, false)
                    .into_iter()
                    .map(|s| (s, vec![]))
                    .collect();
            setup_stmts.push((
                "INSERT INTO regions (id, name) VALUES (?, ?)".to_owned(),
                vec![P::I(1), P::T("region-1".into())],
            ));
            setup_stmts.push((
                "INSERT INTO owners (id, name, region, score) VALUES (?, ?, ?, ?)".to_owned(),
                vec![P::I(1), P::T("owner-1".into()), P::I(1), P::F(42.5)],
            ));
            setup_stmts.push((
                "INSERT INTO items (id, k, grp, owner, price, qty, flag, created, name, body, data, doc, note) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)".to_owned(),
                crate::suite::item_params(1, 1),
            ));
            target.setup(&setup_stmts).unwrap();
            for idx in crate::suite::indexes(Dialect::DuckDb) {
                target.setup(&[(idx, vec![])]).unwrap();
            }
            target.settle().unwrap();
            target.ready().unwrap();

            let mut session = target.session().unwrap();
            let ans = session
                .answer(&["SELECT COUNT(*) FROM items".to_owned()], &[vec![]])
                .unwrap();
            assert_eq!(ans, vec![vec![Some("1".to_owned())]]);

            let json_ans = session
                .answer(
                    &[crate::suite::statements("json_field", Dialect::DuckDb).unwrap()[0].clone()],
                    &[vec![P::I(1)]],
                )
                .unwrap();
            assert_eq!(json_ans.len(), 1);
            assert!(json_ans[0][0].is_some());

            let plan = session
                .explain("SELECT price FROM items WHERE id = ?", &[P::I(1)])
                .unwrap();
            assert!(!plan.is_empty());

            let upsert = crate::suite::statements("upsert", Dialect::DuckDb).unwrap();
            let mut updated = crate::suite::item_params(1, 1);
            updated[4] = P::F(88.5);
            updated[5] = P::I(55);
            session
                .run(Instant::now(), Kind::Write, &upsert, &[updated])
                .unwrap();

            let after = session
                .answer(
                    &["SELECT price, qty FROM items WHERE id = ?".to_owned()],
                    &[vec![P::I(1)]],
                )
                .unwrap();
            assert_eq!(
                after,
                vec![vec![Some("88.5".to_owned()), Some("55".to_owned())]]
            );

            let stats = target.stats();
            assert_eq!(stats["engine"], "duckdb");
            assert!(stats["version"].as_str().is_some());
        }

        let reopened = super::open("duckdb", dir_str, None, 1, true).unwrap();
        let mut session = reopened.session().unwrap();
        let persisted = session
            .answer(
                &["SELECT price, qty FROM items WHERE id = ?".to_owned()],
                &[vec![P::I(1)]],
            )
            .unwrap();
        assert_eq!(
            persisted,
            vec![vec![Some("88.5".to_owned()), Some("55".to_owned())]]
        );
    }

    #[test]
    fn sqlite_suite_open_enforces_required_sqlite_version_and_refuses_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let bad_dir = dir.path().join("bad-ver");
        let err = super::Sqlite::open_with_version(
            bad_dir.to_str().unwrap(),
            false,
            crate::sqlite::Memory::Defaults,
            "3.53.2",
        )
        .err()
        .expect("suite SQLite open must refuse mismatched version 3.53.2");
        let mismatch = err
            .downcast_ref::<crate::vanilla::SqliteVersionMismatch>()
            .expect("must return typed SqliteVersionMismatch");
        assert_eq!(mismatch.linked, "3.53.2");
        assert_eq!(
            mismatch.required,
            crate::vanilla::REQUIRED_SQLITE_VERSION_STR
        );
        assert!(
            !bad_dir.exists(),
            "refused open must fail before creating suite DB directory"
        );

        let ok_dir = dir.path().join("ok-ver");
        let opened = super::Sqlite::open_with_version(
            ok_dir.to_str().unwrap(),
            false,
            crate::sqlite::Memory::Defaults,
            crate::vanilla::REQUIRED_SQLITE_VERSION_STR,
        )
        .unwrap();
        let conn = opened.connect().unwrap();
        let ver: String = conn
            .query_row("SELECT sqlite_version()", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ver, crate::vanilla::REQUIRED_SQLITE_VERSION_STR);
    }
}
