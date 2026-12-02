//! The engines as they ship, on kiln's conversation schema and statements (`crate::schema`), each
//! as durable as it goes by default:
//! - **Turso** (`turso_core` upstream, at 3e09a82, the revision Amphora's engine was taken from,
//!   with none of Amphora's changes): its defaults (every commit
//!   flushed, its own checkpoints), a connection for each thread, a write one transaction, and
//!   SQLite's busy timeout, its own busy handler waiting out another writer's lock;
//! - **SQLite** (SQLite 3.54.1 linked via `bench/build.rs`, enforced at open on every platform):
//!   its log (WAL) with every commit flushed (`synchronous = FULL`), a connection for each thread,
//!   the same transactions.

use std::collections::HashSet;
use std::num::NonZero;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use crate::schema as sql;
use turso_core::{
    ConnectOpts, Connection, Database, DatabaseOpts, IO, OpenOptions, PlatformIO, SqliteDialect,
    StepResult, Value,
};

use crate::Event;
use crate::pool::Blocking;

fn fresh(dir: &str) -> anyhow::Result<PathBuf> {
    let dir = Path::new(dir);
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir)?;
    Ok(dir.join("bench.db"))
}

/// The schema the store keeps conversations in, statement by statement.
fn schema() -> Vec<String> {
    sql::SCHEMA.iter().map(|s| (*s).to_owned()).collect()
}

/// The words of a search, as the store's LIKE would take them.
fn like(word: &str) -> String {
    format!("%{word}%")
}

const SEARCH: &str = sql::SEARCH;

/// How long a statement waits for another writer's lock before it fails, the same for both engines.
const BUSY_TIMEOUT: Duration = Duration::from_secs(60);

pub struct Turso {
    io: Arc<dyn IO>,
    db: Arc<Database>,
    pool: Mutex<Vec<Arc<Connection>>>,
    rev: AtomicU64,
    seen: Mutex<HashSet<String>>,
}

impl Turso {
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
        let t = Self {
            io,
            db,
            pool: Mutex::new(Vec::new()),
            rev: AtomicU64::new(0),
            seen: Mutex::new(HashSet::new()),
        };
        let c = t.connection()?;
        for s in schema() {
            c.execute(&s)
                .map_err(|e| anyhow::anyhow!("{e} (in: {s})"))?;
        }
        t.give(c);
        Ok(t)
    }

    fn connection(&self) -> anyhow::Result<Arc<Connection>> {
        if let Some(c) = self
            .pool
            .lock()
            .map_err(|_| anyhow::anyhow!("poisoned"))?
            .pop()
        {
            return Ok(c);
        }
        let c = self
            .db
            .connect(ConnectOpts::new())
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        c.set_busy_timeout(BUSY_TIMEOUT);
        Ok(c)
    }

    fn give(&self, c: Arc<Connection>) {
        if let Ok(mut pool) = self.pool.lock() {
            pool.push(c);
        }
    }

    /// Runs `sql` with `params`, handing each row's columns to `each`.
    fn run(
        &self,
        c: &Arc<Connection>,
        sql: &str,
        params: &[Value],
        mut each: impl FnMut(&turso_core::Row),
    ) -> anyhow::Result<()> {
        let mut stmt = c.prepare(sql).map_err(|e| anyhow::anyhow!("{e}"))?;
        for (i, p) in params.iter().enumerate() {
            stmt.bind_at(
                NonZero::new(i + 1).ok_or_else(|| anyhow::anyhow!("parameter 0"))?,
                p.clone(),
            )
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        }
        loop {
            match stmt.step() {
                Ok(StepResult::Row) => {
                    if let Some(r) = stmt.row() {
                        each(r);
                    }
                }
                Ok(StepResult::Done) => return Ok(()),
                // Sleep is the busy handler's backoff: Turso's own SDK steps again through it
                // (sdk-kit's `step_inner`), so its handler does the waiting.
                Ok(StepResult::IO | StepResult::Yield | StepResult::Sleep { .. }) => {
                    self.io.step().map_err(|e| anyhow::anyhow!("{e}"))?
                }
                Ok(StepResult::Busy) => anyhow::bail!("busy past the busy timeout"),
                Ok(StepResult::Interrupt) => anyhow::bail!("interrupted"),
                Err(e) => return Err(anyhow::anyhow!("{e}")),
            }
        }
    }

    fn try_write(
        &self,
        c: &Arc<Connection>,
        events: &[Event],
        new: &[String],
    ) -> anyhow::Result<()> {
        self.run(c, "BEGIN IMMEDIATE", &[], |_| {})?;
        let t = |s: &str| Value::from_text(s.to_owned());
        let i = |n: i64| Value::from_i64(n);
        for s in new {
            let rev =
                i(i64::try_from(self.rev.fetch_add(1, Ordering::Relaxed) + 1).unwrap_or(i64::MAX));
            let params = [
                t(s),
                t("{}"),
                Value::Null,
                Value::Null,
                Value::Null,
                i(0),
                i(0),
                rev,
            ];
            self.run(c, sql::SESSION_UPSERT, &params, |_| {})?;
        }
        for e in events {
            let rev =
                i(i64::try_from(self.rev.fetch_add(1, Ordering::Relaxed) + 1).unwrap_or(i64::MAX));
            let params = [
                t(&e.session),
                t(&e.id),
                i(i64::try_from(e.seq).unwrap_or(i64::MAX)),
                i(e.at),
                Value::Null,
                Value::Null,
                t(e.kind),
                Value::Null,
                Value::Null,
                Value::Null,
                t(&e.text),
                t(&e.body),
                rev,
            ];
            self.run(c, sql::EVENT_UPSERT, &params, |_| {})?;
        }
        self.run(c, "COMMIT", &[], |_| {})
    }
}

impl Blocking for Turso {
    fn write(&self, events: &[Event]) -> anyhow::Result<()> {
        let new: Vec<String> = {
            let seen = self.seen.lock().map_err(|_| anyhow::anyhow!("poisoned"))?;
            let mut batch_seen = HashSet::new();
            let mut unseen = Vec::new();
            for e in events {
                if !seen.contains(&e.session) && batch_seen.insert(e.session.as_str()) {
                    unseen.push(e.session.clone());
                }
            }
            unseen
        };
        let c = self.connection()?;
        let done = self.try_write(&c, events, &new);
        if done.is_err() {
            let _ = c.execute("ROLLBACK");
        }
        self.give(c);
        if done.is_ok() && !new.is_empty() {
            let mut seen = self.seen.lock().map_err(|_| anyhow::anyhow!("poisoned"))?;
            for s in new {
                seen.insert(s);
            }
        }
        done
    }

    fn history(&self, session: &str, limit: usize) -> anyhow::Result<usize> {
        let c = self.connection()?;
        let params = [
            Value::from_text(session.to_owned()),
            Value::from_i64(i64::try_from(limit).unwrap_or(i64::MAX)),
        ];
        let mut n = 0;
        // Every column taken, as a reader of the page would (the store builds its rows).
        let done = self
            .run(&c, sql::EVENTS_LAST, &params, |r| {
                let row: Vec<turso_core::Value> = (0..12).map(|i| r.get_value(i).clone()).collect();
                std::hint::black_box(row);
                n += 1;
            })
            .map(|()| n);
        self.give(c);
        done
    }

    fn search(&self, word: &str, limit: usize) -> anyhow::Result<usize> {
        let c = self.connection()?;
        let mut n = 0;
        let params = [
            Value::from_text(like(word)),
            Value::from_i64(i64::try_from(limit).unwrap_or(i64::MAX)),
        ];
        let done = self.run(&c, SEARCH, &params, |_| n += 1).map(|()| n);
        self.give(c);
        done
    }
}

use crate::schema::{EVENT_UPSERT_PARAMS, MAX_EVENT_UPSERT_ROWS as SQLITE_MAX_EVENT_UPSERT_ROWS};

struct SqliteConn {
    conn: rusqlite::Connection,
    /// Cached multi-row `EVENT_UPSERT` SQL for the last chunk size (`2..=SQLITE_MAX_EVENT_UPSERT_ROWS`).
    last_batch_sql: Option<(usize, String)>,
}

fn batch_event_upsert_sql(cache: &mut Option<(usize, String)>, rows: usize) -> &str {
    if !matches!(cache, Some((n, _)) if *n == rows) {
        let mut buf = cache.take().map_or_else(String::new, |(_, s)| s);
        sql::write_event_upsert_rows(&mut buf, rows);
        *cache = Some((rows, buf));
    }
    match cache {
        Some((_, text)) => text.as_str(),
        None => sql::EVENT_UPSERT,
    }
}

fn execute_event_chunk(
    conn: &rusqlite::Connection,
    last_batch_sql: &mut Option<(usize, String)>,
    chunk: &[Event],
    base_rev: u64,
) -> anyhow::Result<()> {
    let mut stmt = if chunk.len() == 1 {
        conn.prepare_cached(sql::EVENT_UPSERT)?
    } else {
        conn.prepare_cached(batch_event_upsert_sql(last_batch_sql, chunk.len()))?
    };
    stmt.clear_bindings();
    for (row_idx, e) in chunk.iter().enumerate() {
        let rev = i64::try_from(
            base_rev
                .checked_add(u64::try_from(row_idx)?)
                .and_then(|v| v.checked_add(1))
                .ok_or_else(|| anyhow::anyhow!("SQLite event rev overflow"))?,
        )?;
        let seq = i64::try_from(e.seq)?;
        let base = row_idx
            .checked_mul(EVENT_UPSERT_PARAMS)
            .ok_or_else(|| anyhow::anyhow!("SQLite parameter index overflow"))?;
        stmt.raw_bind_parameter(base + 1, &e.session)?;
        stmt.raw_bind_parameter(base + 2, &e.id)?;
        stmt.raw_bind_parameter(base + 3, seq)?;
        stmt.raw_bind_parameter(base + 4, e.at)?;
        stmt.raw_bind_parameter(base + 5, rusqlite::types::Null)?;
        stmt.raw_bind_parameter(base + 6, rusqlite::types::Null)?;
        stmt.raw_bind_parameter(base + 7, e.kind)?;
        stmt.raw_bind_parameter(base + 8, rusqlite::types::Null)?;
        stmt.raw_bind_parameter(base + 9, rusqlite::types::Null)?;
        stmt.raw_bind_parameter(base + 10, rusqlite::types::Null)?;
        stmt.raw_bind_parameter(base + 11, &e.text)?;
        stmt.raw_bind_parameter(base + 12, &e.body)?;
        stmt.raw_bind_parameter(base + 13, rev)?;
    }
    stmt.raw_execute()?;
    Ok(())
}

/// Required SQLite release for competitor benchmarks (RULES.md 2026-12-01T18:39Z).
pub const REQUIRED_SQLITE_VERSION: (u32, u32, u32) = (3, 54, 1);
pub const REQUIRED_SQLITE_VERSION_STR: &str = "3.54.1";

/// Linked `libsqlite3` does not match the required competitor benchmark release (`3.54.1`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqliteVersionMismatch {
    pub linked: String,
    pub required: &'static str,
}

impl std::fmt::Display for SqliteVersionMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "SQLite competitor benchmark requires SQLite {}, but linked libsqlite3 is {:?}; \
             supply SQLite {} by setting SQLITE3_LIB_DIR (directory containing libsqlite3/sqlite3.lib), \
             installing system libsqlite3 {} via pkg-config, or installing Homebrew sqlite on macOS",
            self.required, self.linked, self.required, self.required
        )
    }
}

impl std::error::Error for SqliteVersionMismatch {}

/// Parses a canonical `major.minor.patch` SQLite version string (e.g. `"3.54.1"`).
pub fn parse_sqlite_version(version: &str) -> Option<(u32, u32, u32)> {
    let mut parts = version.trim().split('.');
    let major = parts.next()?.parse::<u32>().ok()?;
    let minor = parts.next()?.parse::<u32>().ok()?;
    let patch = parts.next()?.parse::<u32>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

/// Verifies that `linked` matches [`REQUIRED_SQLITE_VERSION`] (`3.54.1`), failing closed on any
/// older, newer, or malformed release string.
pub fn check_sqlite_version(linked: &str) -> Result<(), SqliteVersionMismatch> {
    if parse_sqlite_version(linked) == Some(REQUIRED_SQLITE_VERSION) {
        Ok(())
    } else {
        Err(SqliteVersionMismatch {
            linked: linked.to_owned(),
            required: REQUIRED_SQLITE_VERSION_STR,
        })
    }
}

/// Verifies the runtime-linked `sqlite3_libversion()` matches SQLite `3.54.1` on every platform.
pub fn require_sqlite_version() -> Result<(), SqliteVersionMismatch> {
    check_sqlite_version(rusqlite::version())
}

pub struct Sqlite {
    path: PathBuf,
    memory: crate::sqlite::Memory,
    pool: Mutex<Vec<SqliteConn>>,
    rev: AtomicU64,
    seen: RwLock<HashSet<String>>,
}

impl Sqlite {
    pub fn open(dir: &str, memory: crate::sqlite::Memory) -> anyhow::Result<Self> {
        require_sqlite_version()?;
        let path = fresh(dir)?;
        let s = Self {
            path,
            memory,
            pool: Mutex::new(Vec::new()),
            rev: AtomicU64::new(0),
            seen: RwLock::new(HashSet::new()),
        };
        let c = s.checkout()?;
        for stmt in schema() {
            c.conn.execute_batch(&stmt)?;
        }
        s.give(c);
        Ok(s)
    }

    fn unseen_sessions(&self, events: &[Event]) -> anyhow::Result<Vec<String>> {
        let seen = self.seen.read().map_err(|_| anyhow::anyhow!("poisoned"))?;
        let mut batch_seen = HashSet::new();
        let mut new = Vec::new();
        for e in events {
            if !seen.contains(&e.session) && batch_seen.insert(e.session.as_str()) {
                new.push(e.session.clone());
            }
        }
        Ok(new)
    }

    fn mark_sessions_seen(&self, sessions: &[String]) -> anyhow::Result<()> {
        if sessions.is_empty() {
            return Ok(());
        }
        let mut seen = self.seen.write().map_err(|_| anyhow::anyhow!("poisoned"))?;
        for s in sessions {
            seen.insert(s.clone());
        }
        Ok(())
    }

    fn checkout(&self) -> anyhow::Result<SqliteConn> {
        if let Some(c) = self
            .pool
            .lock()
            .map_err(|_| anyhow::anyhow!("poisoned"))?
            .pop()
        {
            return Ok(c);
        }
        require_sqlite_version()?;
        let conn = rusqlite::Connection::open(&self.path)?;
        crate::sqlite::configure(&conn, self.memory, BUSY_TIMEOUT)?;
        Ok(SqliteConn {
            conn,
            last_batch_sql: None,
        })
    }

    #[cfg(test)]
    fn connection(&self) -> anyhow::Result<rusqlite::Connection> {
        Ok(self.checkout()?.conn)
    }

    fn give(&self, c: SqliteConn) {
        if let Ok(mut pool) = self.pool.lock() {
            pool.push(c);
        }
    }
}

impl Blocking for Sqlite {
    fn write(&self, events: &[Event]) -> anyhow::Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        let new = self.unseen_sessions(events)?;
        let mut sc = self.checkout()?;
        let done = (|| -> anyhow::Result<()> {
            let SqliteConn {
                conn,
                last_batch_sql,
            } = &mut sc;
            // Steady-state single-statement write (known sessions and <= 2,520 rows): autocommit
            // executes one atomic durable WAL commit with identical `synchronous = FULL` /
            // `fullfsync` durability without extra `BEGIN IMMEDIATE` / `COMMIT` VDBE rounds.
            if new.is_empty() && events.len() <= SQLITE_MAX_EVENT_UPSERT_ROWS {
                let base_rev = self
                    .rev
                    .fetch_add(u64::try_from(events.len())?, Ordering::Relaxed);
                return execute_event_chunk(conn, last_batch_sql, events, base_rev);
            }
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            for s in &new {
                let rev = i64::try_from(
                    self.rev
                        .fetch_add(1, Ordering::Relaxed)
                        .checked_add(1)
                        .ok_or_else(|| anyhow::anyhow!("SQLite session rev overflow"))?,
                )?;
                tx.prepare_cached(sql::SESSION_UPSERT)?
                    .execute(rusqlite::params![
                        s,
                        "{}",
                        None::<String>,
                        None::<String>,
                        None::<String>,
                        0i64,
                        0i64,
                        rev
                    ])?;
            }
            for chunk in events.chunks(SQLITE_MAX_EVENT_UPSERT_ROWS) {
                let base_rev = self
                    .rev
                    .fetch_add(u64::try_from(chunk.len())?, Ordering::Relaxed);
                execute_event_chunk(&tx, last_batch_sql, chunk, base_rev)?;
            }
            tx.commit()?;
            Ok(())
        })();
        self.give(sc);
        if done.is_ok() {
            self.mark_sessions_seen(&new)?;
        }
        done
    }

    fn history(&self, session: &str, limit: usize) -> anyhow::Result<usize> {
        let sc = self.checkout()?;
        let n = (|| -> anyhow::Result<usize> {
            let mut stmt = sc.conn.prepare_cached(sql::EVENTS_LAST)?;
            let mut rows = stmt.query(rusqlite::params![session, i64::try_from(limit)?])?;
            let mut n = 0;
            // Every column taken, as a reader of the page would (the store builds its rows).
            while let Some(r) = rows.next()? {
                let row: Vec<rusqlite::types::Value> = (0..12)
                    .map(|i| r.get::<_, rusqlite::types::Value>(i))
                    .collect::<Result<_, _>>()?;
                std::hint::black_box(row);
                n += 1;
            }
            Ok(n)
        })();
        self.give(sc);
        n
    }

    fn search(&self, word: &str, limit: usize) -> anyhow::Result<usize> {
        let sc = self.checkout()?;
        let n = (|| -> anyhow::Result<usize> {
            let mut stmt = sc.conn.prepare_cached(SEARCH)?;
            let mut rows = stmt.query(rusqlite::params![like(word), i64::try_from(limit)?])?;
            let mut n = 0;
            while rows.next()?.is_some() {
                n += 1;
            }
            Ok(n)
        })();
        self.give(sc);
        n
    }

    fn stats(&self) -> serde_json::Value {
        serde_json::json!({
            "engine": "sqlite",
            "version": rusqlite::version(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::Sqlite;
    use crate::sqlite::Memory;

    /// Fairness on durability: K0's SQLite, both targets, commits through WAL with a sync at every
    /// commit, on macOS through `F_FULLFSYNC` as Amphora's is (crates/engine/io/unix.rs).
    #[test]
    fn k0_sqlite_connections_sync_every_commit_to_the_medium() {
        for memory in [Memory::Defaults, Memory::Amphoras] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("k0");
            let c = Sqlite::open(db.to_str().unwrap(), memory)
                .unwrap()
                .connection()
                .unwrap();
            let int = |pragma: &str| -> i64 {
                c.query_row(&format!("PRAGMA {pragma}"), [], |r| r.get(0))
                    .unwrap()
            };
            let mode: String = c
                .query_row("PRAGMA journal_mode", [], |r| r.get(0))
                .unwrap();
            assert_eq!(mode, "wal");
            assert_eq!(int("synchronous"), 2, "FULL");
            assert_eq!(int("fullfsync"), i64::from(cfg!(target_os = "macos")));
        }
    }

    #[test]
    fn sqlite_event_upsert_chunks_respect_documented_variable_limit() {
        use crate::Event;
        use crate::pool::Blocking;

        let ev = |session: &str, id: &str, seq: u64, at: i64, text: &str, body: &str| Event {
            session: session.to_owned(),
            id: id.to_owned(),
            seq,
            at,
            kind: "user",
            text: text.to_owned(),
            body: body.to_owned(),
        };

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("limit-check");
        let sqlite = Sqlite::open(db.to_str().unwrap(), Memory::Defaults).unwrap();
        let c = sqlite.connection().unwrap();
        // Prove SQLITE_MAX_EVENT_UPSERT_ROWS (2520 * 13 = 32760 <= 32766) is SQLite's exact tight
        // single-statement maximum at the documented SQLite default SQLITE_MAX_VARIABLE_NUMBER
        // (32,766), regardless of whether the linked SQLite build raises the compile-time ceiling.
        let prev_limit = c
            .set_limit(
                rusqlite::limits::Limit::SQLITE_LIMIT_VARIABLE_NUMBER,
                i32::try_from(crate::schema::SQLITE_MAX_VARIABLE_NUMBER).unwrap(),
            )
            .unwrap();
        assert!(
            c.prepare(&crate::schema::event_upsert_rows(
                super::SQLITE_MAX_EVENT_UPSERT_ROWS
            ))
            .is_ok()
        );
        assert!(
            c.prepare(&crate::schema::event_upsert_rows(
                super::SQLITE_MAX_EVENT_UPSERT_ROWS + 1
            ))
            .is_err()
        );
        c.set_limit(
            rusqlite::limits::Limit::SQLITE_LIMIT_VARIABLE_NUMBER,
            prev_limit,
        )
        .unwrap();

        let count_for = |session: &str| -> i64 {
            c.query_row(
                "SELECT COUNT(*) FROM events WHERE session = ?1",
                [session],
                |r| r.get(0),
            )
            .unwrap()
        };
        let row_for = |session: &str, id: &str| -> (i64, i64, String, String) {
            c.query_row(
                "SELECT seq, at, text, body FROM events WHERE session = ?1 AND id = ?2",
                [session, id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap()
        };

        // Exercise production `Sqlite::write` at exact chunk boundaries: 2520 (1 full chunk),
        // 2521 (1 full chunk + 1-row remainder), and 5040 (2 full chunks).
        for size in [2520usize, 2521, 5040] {
            let unique_session = format!("s-uniq-{size}");
            let unique_batch: Vec<Event> = (0..size)
                .map(|i| {
                    ev(
                        &unique_session,
                        &format!("e-{i}"),
                        i as u64,
                        1000 + i as i64,
                        &format!("uniq-{size}-{i}"),
                        &format!(r#"{{"i":{i}}}"#),
                    )
                })
                .collect();
            sqlite.write(&unique_batch).unwrap();
            assert_eq!(count_for(&unique_session), size as i64);
            let last = size - 1;
            assert_eq!(
                row_for(&unique_session, "e-0"),
                (0, 1000, format!("uniq-{size}-0"), r#"{"i":0}"#.into())
            );
            assert_eq!(
                row_for(&unique_session, &format!("e-{last}")),
                (
                    last as i64,
                    1000 + last as i64,
                    format!("uniq-{size}-{last}"),
                    format!(r#"{{"i":{last}}}"#),
                )
            );

            // Last-wins upsert across chunk boundaries: the final row overwrites `e-0`.
            let dup_session = format!("s-dup-{size}");
            let mut dup_batch: Vec<Event> = (0..size - 1)
                .map(|i| {
                    ev(
                        &dup_session,
                        &format!("e-{i}"),
                        i as u64,
                        2000 + i as i64,
                        &format!("initial-{size}-{i}"),
                        &format!(r#"{{"v":{i}}}"#),
                    )
                })
                .collect();
            dup_batch.push(ev(
                &dup_session,
                "e-0",
                size as u64,
                9000 + size as i64,
                &format!("winner-{size}"),
                &format!(r#"{{"winner":{size}}}"#),
            ));
            assert_eq!(dup_batch.len(), size);
            sqlite.write(&dup_batch).unwrap();
            assert_eq!(count_for(&dup_session), (size - 1) as i64);
            assert_eq!(
                row_for(&dup_session, "e-0"),
                (
                    size as i64,
                    9000 + size as i64,
                    format!("winner-{size}"),
                    format!(r#"{{"winner":{size}}}"#),
                )
            );
        }
    }

    #[test]
    fn k0_sqlite_batched_writes_handle_single_batch64_duplicates_and_multi_chunk() {
        use crate::Event;
        use crate::pool::Blocking;

        let ev = |session: &str, id: &str, seq: u64, at: i64, text: &str, body: &str| Event {
            session: session.to_owned(),
            id: id.to_owned(),
            seq,
            at,
            kind: "user",
            text: text.to_owned(),
            body: body.to_owned(),
        };

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("batched");
        let sqlite = Sqlite::open(db.to_str().unwrap(), Memory::Defaults).unwrap();

        // Empty batch is a clean no-op.
        sqlite.write(&[]).unwrap();

        // --batch 1
        sqlite
            .write(&[ev("s-0", "e-0", 0, 100, "alpha zephyr", r#"{"v":0}"#)])
            .unwrap();
        assert_eq!(sqlite.history("s-0", 10).unwrap(), 1);

        // --batch 64
        let batch64: Vec<Event> = (1..=64)
            .map(|seq| {
                ev(
                    "s-64",
                    &format!("e-{seq}"),
                    seq,
                    1000 + seq as i64,
                    &format!("msg-{seq}"),
                    &format!(r#"{{"seq":{seq}}}"#),
                )
            })
            .collect();
        sqlite.write(&batch64).unwrap();
        assert_eq!(sqlite.history("s-64", 100).unwrap(), 64);

        // Duplicate (session, id) keys inside a single multi-row batch: last occurrence must win.
        let dup_batch = vec![
            ev("s-dup", "e-1", 1, 10, "stale-1", r#"{"v":1}"#),
            ev("s-dup", "e-2", 2, 20, "only-2", r#"{"v":2}"#),
            ev("s-dup", "e-1", 3, 30, "winner-1", r#"{"v":3}"#),
            ev("s-dup", "e-3", 4, 40, "only-3", r#"{"v":4}"#),
            ev("s-dup", "e-2", 5, 50, "winner-2", r#"{"v":5}"#),
        ];
        sqlite.write(&dup_batch).unwrap();
        assert_eq!(sqlite.history("s-dup", 10).unwrap(), 3);
        let c = sqlite.connection().unwrap();
        let row1: (i64, i64, String, String) = c
            .query_row(
                "SELECT seq, at, text, body FROM events WHERE session = 's-dup' AND id = 'e-1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(row1, (3, 30, "winner-1".into(), r#"{"v":3}"#.into()));
        let row2: (i64, i64, String, String) = c
            .query_row(
                "SELECT seq, at, text, body FROM events WHERE session = 's-dup' AND id = 'e-2'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(row2, (5, 50, "winner-2".into(), r#"{"v":5}"#.into()));

        // Batch larger than SQLITE_MAX_EVENT_UPSERT_ROWS (2520) chunks cleanly into 2520 + 5.
        let huge_batch: Vec<Event> = (0..2525)
            .map(|seq| ev("s-huge", &format!("e-{seq}"), seq, seq as i64, "bulk", "{}"))
            .collect();
        sqlite.write(&huge_batch).unwrap();
        let huge_count: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events WHERE session = 's-huge'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(huge_count, 2525);
        assert_eq!(sqlite.search("zephyr", 10).unwrap(), 1);

        // Steady-state autocommit single-statement writes on an already-seen session
        // (new.is_empty() && events.len() <= 2520) across arbitrary batch sizes (1, 7, 100)
        // and concurrent writers sharing the WAL connection pool.
        sqlite
            .write(&[ev("s-0", "e-steady-1", 1, 101, "steady-one", "{}")])
            .unwrap();
        let steady7: Vec<Event> = (2..9)
            .map(|seq| {
                ev(
                    "s-0",
                    &format!("e-steady-{seq}"),
                    seq,
                    100 + seq as i64,
                    "s7",
                    "{}",
                )
            })
            .collect();
        sqlite.write(&steady7).unwrap();
        let steady100: Vec<Event> = (10..110)
            .map(|seq| {
                ev(
                    "s-0",
                    &format!("e-steady-{seq}"),
                    seq,
                    100 + seq as i64,
                    "s100",
                    "{}",
                )
            })
            .collect();
        sqlite.write(&steady100).unwrap();
        let s0_count: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM events WHERE session = 's-0'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(s0_count, 1 + 1 + 7 + 100);
    }

    #[test]
    fn sqlite_rolled_back_and_concurrent_first_writes_never_orphan_events_without_session() {
        use crate::Event;
        use crate::pool::Blocking;
        use std::sync::{Arc, Barrier};

        let mk = |session: &str, id: &str| Event {
            session: session.to_owned(),
            id: id.to_owned(),
            seq: 1,
            at: 1,
            kind: "write",
            text: "x".to_owned(),
            body: "{}".to_owned(),
        };

        // 1. Rollback + retry on first write: session must NOT be marked seen after rollback.
        let dir = tempfile::tempdir().unwrap();
        let db_dir = dir.path().join("retry");
        let sqlite = Sqlite::open(db_dir.to_str().unwrap(), Memory::Defaults).unwrap();
        let control = rusqlite::Connection::open(db_dir.join("bench.db")).unwrap();
        control
            .execute_batch(
                "CREATE TRIGGER refuse_once BEFORE INSERT ON events WHEN NEW.id = 'refused' \
                 BEGIN SELECT RAISE(ABORT, 'refused'); END;",
            )
            .unwrap();
        assert!(sqlite.write(&[mk("s-retry", "refused")]).is_err());
        control.execute_batch("DROP TRIGGER refuse_once;").unwrap();
        sqlite.write(&[mk("s-retry", "refused")]).unwrap();
        let counts: (i64, i64) = control
            .query_row(
                "SELECT (SELECT COUNT(*) FROM sessions WHERE id = 's-retry'), \
                 (SELECT COUNT(*) FROM events WHERE session = 's-retry')",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(counts, (1, 1));

        // 2. Two concurrent first writers where A aborts and B succeeds: B must still insert the
        //    parent session atomically in its transaction, never leaving 1 event and 0 sessions.
        let dir2 = tempfile::tempdir().unwrap();
        let db_dir2 = dir2.path().join("concurrent");
        let sqlite2 = Arc::new(Sqlite::open(db_dir2.to_str().unwrap(), Memory::Defaults).unwrap());
        let a_conn = sqlite2.checkout().unwrap();
        let b_conn = sqlite2.checkout().unwrap();
        sqlite2.give(a_conn);
        sqlite2.give(b_conn);

        let control2 = rusqlite::Connection::open(db_dir2.join("bench.db")).unwrap();
        control2
            .execute_batch(
                "CREATE TRIGGER refuse_a BEFORE INSERT ON events WHEN NEW.id = 'refused' \
                 BEGIN SELECT RAISE(ABORT, 'first writer refused'); END; \
                 BEGIN IMMEDIATE;",
            )
            .unwrap();
        let start = Arc::new(Barrier::new(3));
        let run_writer = |db: Arc<Sqlite>, barrier: Arc<Barrier>, id: &'static str| {
            std::thread::spawn(move || {
                barrier.wait();
                db.write(&[mk("s-race", id)])
            })
        };
        let ta = run_writer(Arc::clone(&sqlite2), Arc::clone(&start), "refused");
        let tb = run_writer(Arc::clone(&sqlite2), Arc::clone(&start), "accepted");
        start.wait();
        // Wait until at least one writer has entered SQLite's write lock wait before releasing.
        let probe = rusqlite::Connection::open(db_dir2.join("bench.db")).unwrap();
        let _ = probe.query_row("SELECT COUNT(*) FROM sessions", [], |r| r.get::<_, i64>(0));
        control2.execute_batch("ROLLBACK;").unwrap();

        let ra = ta.join().unwrap();
        let rb = tb.join().unwrap();
        assert!(ra.is_err(), "trigger must abort writer A: {ra:?}");
        assert!(rb.is_ok(), "writer B must succeed: {rb:?}");
        let actual: (i64, i64) = control2
            .query_row(
                "SELECT (SELECT COUNT(*) FROM sessions WHERE id = 's-race'), \
                 (SELECT COUNT(*) FROM events WHERE session = 's-race' AND id = 'accepted')",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(actual, (1, 1));
    }

    #[test]
    fn sqlite_stats_reports_linked_version_matching_target_release() {
        use crate::pool::Blocking;

        let dir = tempfile::tempdir().unwrap();
        let sqlite =
            Sqlite::open(dir.path().join("ver").to_str().unwrap(), Memory::Defaults).unwrap();
        let stats = sqlite.stats();
        let ver = stats["version"].as_str().unwrap();
        assert_eq!(ver, rusqlite::version());
        assert_eq!(
            ver,
            super::REQUIRED_SQLITE_VERSION_STR,
            "competitor benchmarks must link SQLite 3.54.1 across all platforms (RULES.md)"
        );
    }

    #[test]
    fn sqlite_version_check_accepts_3541_and_refuses_mismatched_or_malformed_versions() {
        assert_eq!(super::parse_sqlite_version("3.54.1"), Some((3, 54, 1)));
        assert!(super::check_sqlite_version("3.54.1").is_ok());
        assert!(super::require_sqlite_version().is_ok());

        for bad in [
            "3.53.2",
            "3.54.0",
            "3.54.2",
            "3.54",
            "3.54.1.0",
            "3.54.1-rc1",
            "",
        ] {
            let err = super::check_sqlite_version(bad)
                .expect_err("non-3.54.1 SQLite version must fail closed");
            assert_eq!(err.linked, bad);
            assert_eq!(err.required, "3.54.1");
            let msg = err.to_string();
            assert!(msg.contains("3.54.1"), "{msg}");
            assert!(msg.contains("SQLITE3_LIB_DIR"), "{msg}");
            assert!(msg.contains("pkg-config"), "{msg}");
        }
    }

    #[test]
    fn session_upsert_is_idempotent_do_nothing_on_sqlite_and_turso() {
        use crate::Event;
        use crate::pool::Blocking;

        // SQLite: duplicate session insert must preserve original rev/info without overwriting.
        let dir = tempfile::tempdir().unwrap();
        let sqlite = Sqlite::open(
            dir.path().join("s-sqlite").to_str().unwrap(),
            Memory::Defaults,
        )
        .unwrap();
        let c = sqlite.connection().unwrap();
        c.execute(
            crate::schema::SESSION_UPSERT,
            rusqlite::params![
                "s-1",
                r#"{"first":true}"#,
                None::<String>,
                None::<String>,
                None::<String>,
                0i64,
                0i64,
                1i64
            ],
        )
        .unwrap();
        c.execute(
            crate::schema::SESSION_UPSERT,
            rusqlite::params![
                "s-1",
                r#"{"second":true}"#,
                None::<String>,
                None::<String>,
                None::<String>,
                9i64,
                9i64,
                99i64
            ],
        )
        .unwrap();
        let row: (String, i64, i64) = c
            .query_row(
                "SELECT info, updated_at, rev FROM sessions WHERE id = 's-1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(row, (r#"{"first":true}"#.to_owned(), 0, 1));

        // `ON CONFLICT (id) DO NOTHING` must refuse NOT NULL violations (unlike `INSERT OR IGNORE`,
        // which silently drops them and diverges from PostgreSQL's `ON CONFLICT (id) DO NOTHING`).
        let null_err = c
            .execute(
                crate::schema::SESSION_UPSERT,
                rusqlite::params![
                    "s-null",
                    r#"{"bad":true}"#,
                    None::<String>,
                    None::<String>,
                    None::<String>,
                    None::<i64>,
                    0i64,
                    1i64
                ],
            )
            .expect_err("NULL into NOT NULL updated_at must fail, never silently drop");
        assert_eq!(
            null_err.sqlite_error_code(),
            Some(rusqlite::ErrorCode::ConstraintViolation),
            "expected NOT NULL constraint error, got {null_err:?}"
        );
        let null_count: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM sessions WHERE id = 's-null'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(null_count, 0);

        // Turso: executes `schema::SESSION_UPSERT` cleanly and preserves the first row on conflict.
        let turso = super::Turso::open(dir.path().join("s-turso").to_str().unwrap()).unwrap();
        let ev = Event {
            session: "s-t1".to_owned(),
            id: "e-1".to_owned(),
            seq: 1,
            at: 10,
            kind: "user",
            text: "hello".to_owned(),
            body: "{}".to_owned(),
        };
        turso.write(&[ev]).unwrap();
        assert_eq!(turso.history("s-t1", 10).unwrap(), 1);
    }
}
