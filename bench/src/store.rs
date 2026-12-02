//! Amphora: kiln's conversation schema as an engine on `amphora::store` (one writer with a group
//! commit, durable by its flusher, readers of their own). A write is handed to the store and waited
//! for until it is durable; a read takes the session's latest page whole.

use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use amphora::db::Db;
use amphora::groups::Groups;
use amphora::store::{Checkpointed, Config, Engine, Flush, Opener};
use amphora_engine::Value;

use crate::schema;
use crate::suite_db::AmphoraStorage;
use crate::{Done, Driver, Event};

pub enum Row {
    Session(String),
    Event(Event),
}

/// Validated K0 configuration for [`Amphora`], parsed once at the CLI/env boundary.
#[derive(Clone)]
pub struct AmphoraConfig {
    pub groups: NonZeroUsize,
    pub storage: AmphoraStorage,
    pub store: Config,
    pub pack_log: bool,
    pub writer_pages: Option<i64>,
    pub reader_pages: Option<i64>,
    pub sharing: amphora::db::Sharing,
}

fn parse_env_opt<T>(name: &str) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    match std::env::var(name) {
        Ok(raw) => raw
            .trim()
            .parse::<T>()
            .map(Some)
            .map_err(|e| anyhow::anyhow!("{name}={raw:?} is invalid: {e}")),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => anyhow::bail!("{name} must be valid UTF-8"),
    }
}

impl AmphoraConfig {
    /// Builds [`AmphoraConfig`] from the environment with optional CLI overrides for `--groups`
    /// and `--storage`. Invalid environment or CLI values fail fast at startup.
    pub fn resolve(
        cli_groups: Option<NonZeroUsize>,
        cli_storage: Option<AmphoraStorage>,
    ) -> anyhow::Result<Self> {
        let active_storage = AmphoraStorage::from_env()?;
        if let Some(requested) = cli_storage
            && requested != active_storage
        {
            let env = amphora_engine::storage::versioned::switch::ENV;
            match requested {
                AmphoraStorage::Versioned => anyhow::bail!(
                    "--storage versioned requires {env}=versioned in the environment (active storage is \"{}\")",
                    active_storage.as_str()
                ),
                AmphoraStorage::Row => anyhow::bail!(
                    "--storage row conflicts with {env}=versioned in the environment; unset {env} or pass --storage versioned"
                ),
            }
        }

        let groups = match cli_groups {
            Some(g) => g,
            None => parse_env_opt::<NonZeroUsize>("AMPHORA_GROUPS")?.unwrap_or(NonZeroUsize::MIN),
        };
        let defaults = Config::default();
        let store = Config {
            flushers: parse_env_opt::<usize>("AMPHORA_FLUSHERS")?.unwrap_or(defaults.flushers),
            checkpoint_every: parse_env_opt::<u64>("AMPHORA_CHECKPOINT_MS")?
                .map_or(defaults.checkpoint_every, Duration::from_millis),
            log_frames: parse_env_opt::<u64>("AMPHORA_LOG_FRAMES")?.unwrap_or(defaults.log_frames),
            commit_rows: parse_env_opt::<usize>("AMPHORA_COMMIT_ROWS")?
                .unwrap_or(defaults.commit_rows),
            ..defaults
        };
        let pack_log = match parse_env_opt::<i64>("AMPHORA_PACK_LOG")? {
            None | Some(0) => false,
            Some(1) => true,
            Some(other) => anyhow::bail!("AMPHORA_PACK_LOG={other} must be 0 or 1"),
        };
        let writer_pages = parse_env_opt::<i64>("AMPHORA_WRITER_PAGES")?;
        let reader_pages = parse_env_opt::<i64>("AMPHORA_READER_PAGES")?;
        let sharing = crate::suite_db::amphora_sharing()?;
        Ok(Self {
            groups,
            storage: active_storage,
            store,
            pack_log,
            writer_pages,
            reader_pages,
            sharing,
        })
    }
}

pub struct Convo {
    db: Db,
    rev: i64,
    reader_pages: Option<i64>,
    /// Reusable exact-arity multi-row `EVENT_UPSERT` SQL buffer (`(row_count, sql)`).
    last_batch_sql: Option<(usize, String)>,
    /// Total `EVENT_UPSERT` SQL statements executed across all commits on this group.
    event_statements: u64,
}

/// The slowest COMMIT and commit, in µs (where a slow commit waits); the first is unused.
static SLOWEST: (AtomicU64, AtomicU64, AtomicU64) =
    (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));

/// Returns the exact SQL statement for upserting `rows` events without a hardcoded chunk ladder.
/// Single-row batches use the static [`schema::EVENT_UPSERT`]; larger batches reuse `cache`
/// across identical sizes and rebuild in-place when the batch size changes.
pub(crate) fn event_upsert_sql(cache: &mut Option<(usize, String)>, rows: usize) -> &str {
    if rows <= 1 {
        return schema::EVENT_UPSERT;
    }
    let needs_build = !matches!(cache, Some((n, _)) if *n == rows);
    if needs_build {
        let mut buf = cache.take().map_or_else(String::new, |(_, s)| s);
        schema::write_event_upsert_rows(&mut buf, rows);
        *cache = Some((rows, buf));
    }
    match cache {
        Some((_, text)) => text.as_str(),
        None => schema::EVENT_UPSERT,
    }
}

/// An event's thirteen columns, in the upsert's order. Static strings (`kind`) borrow without
/// allocating.
fn event_params(e: &Event, rev: i64) -> [Value; 13] {
    [
        t(&e.session),
        t(&e.id),
        Value::from_i64(i64::try_from(e.seq).unwrap_or(i64::MAX)),
        Value::from_i64(e.at),
        Value::Null,
        Value::Null,
        Value::from_text(e.kind),
        Value::Null,
        Value::Null,
        Value::Null,
        t(&e.text),
        t(&e.body),
        Value::from_i64(rev),
    ]
}

fn t(s: &str) -> Value {
    Value::from_text(s.to_owned())
}

impl Engine for Convo {
    type Row = Row;
    type Reader = Db;

    fn key(row: &Row) -> &str {
        match row {
            Row::Session(id) => id,
            Row::Event(e) => &e.session,
        }
    }

    fn row_bytes(row: &Row) -> usize {
        let owned = match row {
            Row::Session(id) => id.capacity(),
            Row::Event(e) => [&e.session, &e.id, &e.text, &e.body]
                .iter()
                .fold(0usize, |n, s| n.saturating_add(s.capacity())),
        };
        std::mem::size_of::<Row>().saturating_add(owned)
    }

    fn apply(&mut self, rows: &[Row]) -> anyhow::Result<usize> {
        let n = rows.len();
        let began = Instant::now();
        // Each row gets its sequential revision number, matching single-row statement order.
        let first = self.rev;
        let mut events: Vec<(&Event, i64)> = Vec::with_capacity(n);
        let last_batch_sql = &mut self.last_batch_sql;
        let mut stmts_ran = 0u64;
        let applied = self.db.transaction(|db| {
            let mut rev = first;
            for row in rows {
                rev = rev.saturating_add(1);
                match row {
                    Row::Session(id) => {
                        let params = [
                            t(id),
                            Value::from_text("{}"),
                            Value::Null,
                            Value::Null,
                            Value::Null,
                            Value::from_i64(0),
                            Value::from_i64(0),
                            Value::from_i64(rev),
                        ];
                        db.query(schema::SESSION_UPSERT, params, |_| Ok(true))?;
                    }
                    Row::Event(e) => events.push((e, rev)),
                }
            }
            // Emit one exact-arity statement per chunk up to SQLite's documented
            // SQLITE_MAX_VARIABLE_NUMBER bound (32,766 / 13 = 2,520 rows).
            for chunk in events.chunks(schema::MAX_EVENT_UPSERT_ROWS) {
                let sql = event_upsert_sql(last_batch_sql, chunk.len());
                let params = chunk.iter().flat_map(|(e, rev)| event_params(e, *rev));
                db.query_owned(sql, params, |_| Ok(true))?;
                stmts_ran = stmts_ran.saturating_add(1);
            }
            // The store's revision number, persisted atomically with its rows.
            db.query(
                schema::META_SET,
                [Value::from_text("rev"), Value::from_text(rev.to_string())],
                |_| Ok(true),
            )?;
            Ok((Instant::now(), rev))
        });
        let (rows_done, rev) = applied?;
        self.event_statements = self.event_statements.saturating_add(stmts_ran);
        SLOWEST.1.fetch_max(
            u64::try_from(rows_done.elapsed().as_micros()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        SLOWEST.2.fetch_max(
            u64::try_from(began.elapsed().as_micros()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.rev = rev;
        Ok(n)
    }

    fn flusher(&self) -> Option<Flush> {
        Some(self.db.flusher())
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

    fn uncopied(reader: &mut Db) -> anyhow::Result<Option<Checkpointed>> {
        Ok(Some(reader.uncopied()))
    }

    fn restart_log(&mut self) -> anyhow::Result<bool> {
        self.db.restart_log()
    }

    fn holding(&mut self) -> anyhow::Result<Option<Vec<u8>>> {
        crate::suite_db::amphora_holding(&mut self.db)
    }

    fn keep_holding(&mut self, holding: &[u8]) -> anyhow::Result<()> {
        crate::suite_db::amphora_keep_holding(&mut self.db, holding)
    }
}

/// A session's latest page, every column taken.
fn page(db: &mut Db, session: &str, limit: usize) -> anyhow::Result<usize> {
    let mut n = 0;
    let params = [
        t(session),
        Value::from_i64(i64::try_from(limit).unwrap_or(i64::MAX)),
    ];
    db.query(schema::EVENTS_LAST, params, |r| {
        let row: Vec<Value> = (0..schema::EVENT_COLUMNS)
            .map(|i| r.get_value(i).clone())
            .collect();
        std::hint::black_box(row);
        n += 1;
        Ok(true)
    })?;
    Ok(n)
}

/// A session's latest page's event ids, newest first.
fn page_ids(db: &mut Db, session: &str, limit: usize) -> anyhow::Result<Vec<String>> {
    let mut ids = Vec::new();
    let params = [
        t(session),
        Value::from_i64(i64::try_from(limit).unwrap_or(i64::MAX)),
    ];
    db.query(schema::EVENTS_LAST, params, |r| {
        ids.push(r.get_value(1).to_text().unwrap_or_default().to_owned());
        Ok(true)
    })?;
    Ok(ids)
}

fn search_on(db: &mut Db, word: &str, limit: usize) -> anyhow::Result<usize> {
    let mut n = 0;
    let params = [
        Value::from_text(format!("%{word}%")),
        Value::from_i64(i64::try_from(limit).unwrap_or(i64::MAX)),
    ];
    db.query(schema::SEARCH, params, |_| {
        n += 1;
        Ok(true)
    })?;
    Ok(n)
}

const WAIT: Duration = Duration::from_secs(60);

pub struct Amphora {
    groups: Groups<Convo>,
    storage: AmphoraStorage,
    seen: Arc<RwLock<HashSet<String>>>,
}

impl Amphora {
    #[cfg(test)]
    pub fn open(dir: &str) -> anyhow::Result<Self> {
        Self::open_with_config(dir, AmphoraConfig::resolve(None, None)?)
    }

    pub fn open_with_config(dir: &str, cfg: AmphoraConfig) -> anyhow::Result<Self> {
        let dir = std::path::Path::new(dir);
        let _ = std::fs::remove_dir_all(dir);
        std::fs::create_dir_all(dir)?;
        let sharing = cfg.sharing;
        let pack_log = cfg.pack_log;
        let writer_pages = cfg.writer_pages;
        let reader_pages = cfg.reader_pages;
        let groups = Groups::start(
            cfg.groups.get(),
            cfg.store,
            &dir.join("bench.retired"),
            |g| {
                let db = Db::open_sharing(&dir.join(format!("bench-{g}.db")), &sharing)?;
                if pack_log {
                    db.log_format(amphora::db::LogFormat::Packed)?;
                }
                for s in schema::SCHEMA {
                    db.exec(s)?;
                }
                if let Some(p) = writer_pages {
                    db.keep_pages(p)?;
                }
                Ok(Convo {
                    db,
                    rev: 0,
                    reader_pages,
                    last_batch_sql: None,
                    event_statements: 0,
                })
            },
        )?;
        Ok(Self {
            groups,
            storage: cfg.storage,
            seen: Arc::new(RwLock::new(HashSet::new())),
        })
    }

    fn unseen_sessions(&self, events: &[Event]) -> anyhow::Result<Vec<String>> {
        // Fast steady-state path: shared read lock and zero String clones once sessions exist.
        let seen = self
            .seen
            .read()
            .map_err(|_| anyhow::anyhow!("seen lock poisoned"))?;
        let mut batch_seen = HashSet::new();
        let mut unseen = Vec::new();
        for e in events {
            if !seen.contains(&e.session) && batch_seen.insert(e.session.as_str()) {
                unseen.push(e.session.clone());
            }
        }
        Ok(unseen)
    }
}

impl Driver for Amphora {
    fn write(&self, events: Vec<Event>, done: Done) -> anyhow::Result<()> {
        let new_sessions = self.unseen_sessions(&events)?;
        let mut rows = Vec::with_capacity(new_sessions.len() + events.len());
        for s in &new_sessions {
            rows.push(Row::Session(s.clone()));
        }
        rows.extend(events.into_iter().map(Row::Event));
        // Publish newly created sessions into `seen` only after the group's commit and durable
        // flush succeed so retries and simultaneous first writers never orphan an event.
        let seen = Arc::clone(&self.seen);
        self.groups
            .put_then(rows, Instant::now() + WAIT, move |answer| {
                if answer.is_ok()
                    && !new_sessions.is_empty()
                    && let Ok(mut guard) = seen.write()
                {
                    for s in new_sessions {
                        guard.insert(s);
                    }
                }
                done(answer.map_err(anyhow::Error::from))
            })?;
        Ok(())
    }

    fn history(&self, session: &str, limit: usize) -> anyhow::Result<usize> {
        let s: Arc<str> = Arc::from(session);
        let w = Arc::clone(&s);
        self.groups.read_committed(
            session,
            Instant::now() + WAIT,
            move |db| page(db, &s, limit),
            move |e| page(&mut e.db, &w, limit),
        )
    }

    fn page(&self, session: &str, limit: usize) -> anyhow::Result<Vec<String>> {
        let s: Arc<str> = Arc::from(session);
        let w = Arc::clone(&s);
        self.groups.read_committed(
            session,
            Instant::now() + WAIT,
            move |db| page_ids(db, &s, limit),
            move |e| page_ids(&mut e.db, &w, limit),
        )
    }

    fn search(&self, word: &str, limit: usize) -> anyhow::Result<usize> {
        let s: Arc<str> = Arc::from(word);
        let w = Arc::clone(&s);
        let each = self.groups.read_each(
            Instant::now() + WAIT,
            true,
            move |db| search_on(db, &s, limit),
            move |e| search_on(&mut e.db, &w, limit),
        )?;
        Ok(each.into_iter().sum::<usize>().min(limit))
    }

    fn stats(&self) -> serde_json::Value {
        let mut all = amphora::meter::Counters::default();
        let mut longest = vec![0u64; 5];
        for c in self.groups.counters() {
            all.commits += c.commits;
            all.rows += c.rows;
            all.busy_ms = all.busy_ms.max(c.busy_ms);
            all.apply_ms += c.apply_ms;
            all.flushes += c.flushes;
            all.flush_ms += c.flush_ms;
            all.dropped += c.dropped;
            all.failed += c.failed;
            all.timeouts += c.timeouts;
            all.checkpoints += c.checkpoints;
            all.checkpoint_ms += c.checkpoint_ms;
            all.restarts += c.restarts;
            all.restart_wait_ms += c.restart_wait_ms;
            all.restart_ms += c.restart_ms;
            for (l, x) in longest.iter_mut().zip(&c.longest_us) {
                *l = (*l).max(*x);
            }
        }
        let c = all;
        serde_json::json!({
            "storage": self.storage.as_str(),
            "groups": self.groups.len(),
            "commits": c.commits, "rows": c.rows, "busy_ms": c.busy_ms, "apply_ms": c.apply_ms,
            "flushes": c.flushes, "flush_ms": c.flush_ms, "dropped": c.dropped, "failed": c.failed, "timeouts": c.timeouts,
            "checkpoints": c.checkpoints, "checkpoint_ms": c.checkpoint_ms, "restarts": c.restarts, "restart_wait_ms": c.restart_wait_ms,
            "restart_ms": c.restart_ms, "longest_us": longest,
            "slowest_commit_stmt_us": SLOWEST.1.load(Ordering::Relaxed),
            "slowest_apply_us": SLOWEST.2.load(Ordering::Relaxed),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_event(session: &str, id: &str, seq: u64) -> Event {
        Event {
            session: session.into(),
            id: id.into(),
            seq,
            at: i64::try_from(seq).unwrap() * 10,
            kind: "user",
            text: format!("quorum-{seq}"),
            body: format!(r#"{{"seq":{seq}}}"#),
        }
    }

    // Lane Q5 (decision 40): K0's mixed phase opens on `--target amphora` and reads what it wrote.
    #[test]
    fn q5_k0_amphora_opens_and_reads_what_it_wrote() {
        let dir = tempfile::tempdir().unwrap();
        let amphora = Amphora::open(dir.path().join("k0").to_str().unwrap()).unwrap();
        let events: Vec<Event> = (0..3)
            .map(|seq| Event {
                session: "s-000001".into(),
                id: format!("e-{seq}"),
                seq,
                at: 0,
                kind: "user",
                text: "quorum".into(),
                body: "{}".into(),
            })
            .collect();
        let (tx, rx) = std::sync::mpsc::channel();
        amphora
            .write(events, Box::new(move |r| drop(tx.send(r))))
            .unwrap();
        rx.recv().unwrap().unwrap();
        assert_eq!(amphora.history("s-000001", 50).unwrap(), 3);
        assert_eq!(amphora.history("s-000002", 50).unwrap(), 0);
        assert_eq!(amphora.page("s-000001", 50).unwrap(), ["e-2", "e-1", "e-0"]);
        drop(amphora);
    }

    /// Arbitrary batch sizes (1, 7, 100, 1000) each run in exactly 1 SQL statement (no picked
    /// `CHUNKS` ladder), chunking only at SQLite's documented `MAX_EVENT_UPSERT_ROWS` (2520),
    /// with every row and `meta.rev` persisted accurately on disk.
    #[test]
    fn convo_apply_uses_exact_batch_statements_without_picked_chunk_ladder() {
        let dir = tempfile::tempdir().unwrap();
        let db =
            Db::open_sharing(&dir.path().join("batch.db"), &amphora::db::Sharing::Off).unwrap();
        for s in schema::SCHEMA {
            db.exec(s).unwrap();
        }
        let mut convo = Convo {
            db,
            rev: 0,
            reader_pages: None,
            last_batch_sql: None,
            event_statements: 0,
        };

        let mut expected_total_rows = 0usize;
        for (idx, size) in [1usize, 7, 100, 1000].into_iter().enumerate() {
            let session = format!("s-batch-{idx}");
            let mut batch = Vec::with_capacity(size + 1);
            batch.push(Row::Session(session.clone()));
            for seq in 0..size {
                batch.push(Row::Event(mk_event(
                    &session,
                    &format!("e-{seq}"),
                    seq as u64,
                )));
            }
            let stmts_before = convo.event_statements;
            let written = convo.apply(&batch).unwrap();
            assert_eq!(written, size + 1);
            assert_eq!(
                convo.event_statements - stmts_before,
                1,
                "batch size {size} must execute in exactly 1 SQL statement"
            );
            expected_total_rows += size;

            let mut count = 0i64;
            convo
                .db
                .query(
                    "SELECT COUNT(*) FROM events WHERE session = ?1",
                    [Value::from_text(session)],
                    |r| {
                        count = r.get::<i64>(0).unwrap();
                        Ok(false)
                    },
                )
                .unwrap();
            assert_eq!(count, i64::try_from(size).unwrap());
        }

        // Batch exceeding MAX_EVENT_UPSERT_ROWS (2520) chunks strictly at the SQLite spec limit:
        // 2521 events -> 2 statements (2520 + 1).
        let over = schema::MAX_EVENT_UPSERT_ROWS + 1;
        let mut over_batch = Vec::with_capacity(over + 1);
        over_batch.push(Row::Session("s-over".into()));
        for seq in 0..over {
            over_batch.push(Row::Event(mk_event(
                "s-over",
                &format!("e-{seq}"),
                seq as u64,
            )));
        }
        let stmts_before = convo.event_statements;
        convo.apply(&over_batch).unwrap();
        assert_eq!(convo.event_statements - stmts_before, 2);
        expected_total_rows += over;

        let mut persisted_rev = String::new();
        convo
            .db
            .query("SELECT value FROM meta WHERE key = 'rev'", [], |r| {
                persisted_rev = r.get_value(0).to_text().unwrap().to_owned();
                Ok(false)
            })
            .unwrap();
        assert_eq!(persisted_rev, convo.rev.to_string());
        assert_eq!(
            usize::try_from(convo.rev).unwrap(),
            expected_total_rows + 5 // 5 sessions + all events
        );
    }

    #[test]
    fn event_upsert_sql_reuses_exact_arity_buffer_and_matches_schema_writer() {
        let mut cache = None;
        assert_eq!(event_upsert_sql(&mut cache, 1), schema::EVENT_UPSERT);
        assert!(cache.is_none());

        let sql7 = event_upsert_sql(&mut cache, 7).to_owned();
        assert_eq!(sql7, schema::event_upsert_rows(7));
        assert!(sql7.contains("?91)"));
        assert!(!sql7.contains("?92"));

        let sql100 = event_upsert_sql(&mut cache, 100).to_owned();
        assert_eq!(sql100, schema::event_upsert_rows(100));
        assert!(sql100.contains("?1300)"));
    }

    #[test]
    fn amphora_config_validates_groups_and_storage_matches_active_backend() {
        let active = AmphoraStorage::active();
        let ok = AmphoraConfig::resolve(Some(NonZeroUsize::new(4).unwrap()), Some(active)).unwrap();
        assert_eq!(ok.groups.get(), 4);
        assert_eq!(ok.storage, active);

        let opposite = match active {
            AmphoraStorage::Row => AmphoraStorage::Versioned,
            AmphoraStorage::Versioned => AmphoraStorage::Row,
        };
        assert!(AmphoraConfig::resolve(None, Some(opposite)).is_err());
    }

    #[test]
    fn amphora_unseen_sessions_does_not_publish_before_durable_commit() {
        let dir = tempfile::tempdir().unwrap();
        let amphora = Amphora::open(dir.path().join("seen").to_str().unwrap()).unwrap();
        let evs = vec![mk_event("s-new", "e-1", 1), mk_event("s-new", "e-2", 2)];
        // Querying unseen_sessions must NOT publish `s-new` into `seen` before durable commit.
        let first = amphora.unseen_sessions(&evs).unwrap();
        let second = amphora.unseen_sessions(&evs).unwrap();
        assert_eq!(first, vec!["s-new".to_owned()]);
        assert_eq!(second, vec!["s-new".to_owned()]);

        let (tx, rx) = std::sync::mpsc::channel();
        amphora
            .write(evs.clone(), Box::new(move |r| drop(tx.send(r))))
            .unwrap();
        rx.recv().unwrap().unwrap();

        // Only after durable commit does `s-new` become cached as seen.
        assert!(amphora.unseen_sessions(&evs).unwrap().is_empty());
    }
}
