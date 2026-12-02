//! Servers speaking Postgres's protocol, on kiln's conversation schema and statements
//! (`crate::schema`, in Postgres's dialect), each as durable as PostgreSQL ships:
//! - Steady-state single-event writes (`new.is_empty() && events.len() == 1`) execute the prepared
//!   upsert directly in autocommit mode (1 TCP RTT instead of `BEGIN`/`execute`/`COMMIT`, identical
//!   `synchronous_commit = on` durability).
//! - Multi-row writes (`--batch N`, preload) execute a single prepared `UNNEST($1::text[], ...)`
//!   upsert in 1 SQL round-trip after deduplicating intra-batch `(session, id)` keys (keeping the
//!   last occurrence so PostgreSQL never raises `21000` `cardinality_violation` while preserving
//!   exact sequential `ON CONFLICT DO UPDATE` semantics).
//! - **PostgreSQL** (servers/postgres.sh);
//! - **OrioleDB**: PostgreSQL with every table in OrioleDB's access method (`USING orioledb`), its
//!   row-level log written into PostgreSQL's and flushed at commit the same way
//!   (servers/orioledb.sh);
//! - **CedarDB**: on a drive with a volatile write cache, as most are, it acknowledges a commit
//!   before flushing it unless told otherwise (its docs, "Write Caching"), so each connection sets
//!   `async_commit = off` (servers/cedardb.sh).
//!
//! Every run starts from empty tables, dropped and made again (the events' ids repeat from run to
//! run). A client a pool thread at most, kept in a pool as `vanilla.rs` keeps its connections, each
//! with its single-row workload statements prepared on connect and its multi-row `UNNEST`
//! statements prepared lazily on the first multi-row write so engines without multi-arg `UNNEST`
//! array casts never fail `--batch 1` on connect.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};

use postgres::{Client, GenericClient, NoTls, Statement};

use crate::Event;
use crate::pool::Blocking;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    Postgres,
    Orioledb,
    Cedardb,
}

/// `crate::schema::SCHEMA` in Postgres's dialect: SQLite's INTEGER (64 bits) as BIGINT, `by`
/// quoted (a keyword in Postgres), and text compared by bytes (`COLLATE "C"`, as SQLite's, Turso's
/// and Amphora's BINARY does, where each image's default compares by its locale's rules, slower).
/// CedarDB refuses the clause: its tables take its own default.
const TABLES: [&str; 3] = [
    "CREATE TABLE meta (key TEXT COLLATE \"C\" PRIMARY KEY, value TEXT NOT NULL)",
    "CREATE TABLE sessions (id TEXT COLLATE \"C\" PRIMARY KEY, info TEXT, meta TEXT, state TEXT, changes TEXT, updated_at BIGINT NOT NULL DEFAULT 0, closed_at BIGINT, epoch BIGINT NOT NULL DEFAULT 0, rev BIGINT NOT NULL DEFAULT 0, machine TEXT)",
    "CREATE TABLE events (session TEXT COLLATE \"C\" NOT NULL, id TEXT COLLATE \"C\" NOT NULL, seq BIGINT NOT NULL, at BIGINT NOT NULL, parent TEXT, \"by\" TEXT, kind TEXT NOT NULL, level TEXT, tool TEXT, status TEXT, text TEXT COLLATE \"C\" NOT NULL, body TEXT NOT NULL, rev BIGINT NOT NULL DEFAULT 0, PRIMARY KEY (session, id))",
];

const INDEXES: [&str; 4] = [
    "CREATE INDEX events_by_seq ON events (session, seq)",
    "CREATE INDEX events_by_time ON events (at)",
    "CREATE INDEX sessions_by_rev ON sessions (rev)",
    "CREATE INDEX events_by_rev ON events (rev)",
];

const SESSION_UPSERT: &str = "INSERT INTO sessions (id, info, meta, state, changes, updated_at, epoch, rev) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
    ON CONFLICT (id) DO UPDATE SET
        info = COALESCE(EXCLUDED.info, sessions.info),
        meta = COALESCE(EXCLUDED.meta, sessions.meta),
        state = COALESCE(EXCLUDED.state, sessions.state),
        changes = COALESCE(EXCLUDED.changes, sessions.changes),
        updated_at = EXCLUDED.updated_at,
        epoch = GREATEST(EXCLUDED.epoch, sessions.epoch),
        rev = EXCLUDED.rev";

const SESSION_UPSERT_BATCH: &str =
    "INSERT INTO sessions (id, info, meta, state, changes, updated_at, epoch, rev)
    SELECT u.id, '{}', NULL::text, NULL::text, NULL::text, 0::bigint, 0::bigint, u.rev
    FROM UNNEST($1::text[], $2::bigint[]) AS u(id, rev)
    ON CONFLICT (id) DO UPDATE SET
        info = COALESCE(EXCLUDED.info, sessions.info),
        meta = COALESCE(EXCLUDED.meta, sessions.meta),
        state = COALESCE(EXCLUDED.state, sessions.state),
        changes = COALESCE(EXCLUDED.changes, sessions.changes),
        updated_at = EXCLUDED.updated_at,
        epoch = GREATEST(EXCLUDED.epoch, sessions.epoch),
        rev = EXCLUDED.rev";

const EVENT_UPSERT: &str = "INSERT INTO events (session, id, seq, at, parent, \"by\", kind, level, tool, status, text, body, rev) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
    ON CONFLICT (session, id) DO UPDATE SET
        seq = EXCLUDED.seq, at = EXCLUDED.at, parent = EXCLUDED.parent, \"by\" = EXCLUDED.\"by\", kind = EXCLUDED.kind,
        level = EXCLUDED.level, tool = EXCLUDED.tool, status = EXCLUDED.status, text = EXCLUDED.text, body = EXCLUDED.body,
        rev = EXCLUDED.rev";

const EVENT_UPSERT_BATCH: &str = "INSERT INTO events (session, id, seq, at, parent, \"by\", kind, level, tool, status, text, body, rev)
    SELECT u.session, u.id, u.seq, u.at, NULL::text, NULL::text, u.kind, NULL::text, NULL::text, NULL::text, u.text, u.body, u.rev
    FROM UNNEST($1::text[], $2::text[], $3::bigint[], $4::bigint[], $5::text[], $6::text[], $7::text[], $8::bigint[])
        AS u(session, id, seq, at, kind, text, body, rev)
    ON CONFLICT (session, id) DO UPDATE SET
        seq = EXCLUDED.seq, at = EXCLUDED.at, parent = EXCLUDED.parent, \"by\" = EXCLUDED.\"by\", kind = EXCLUDED.kind,
        level = EXCLUDED.level, tool = EXCLUDED.tool, status = EXCLUDED.status, text = EXCLUDED.text, body = EXCLUDED.body,
        rev = EXCLUDED.rev";

const EVENTS_LAST: &str = "SELECT session, id, seq, at, parent, \"by\", kind, level, tool, status, text, body FROM events WHERE session = $1 ORDER BY seq DESC LIMIT $2";

const SEARCH: &str = "SELECT session, id FROM events WHERE text LIKE $1 ORDER BY at DESC LIMIT $2";

/// A row of `EVENTS_LAST`, each column as the store reads it.
type EventRow = (
    String,
    String,
    i64,
    i64,
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    String,
);

/// Round-trip shape chosen for a `Pg::write` call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WritePlan {
    AutocommitSingleEvent,
    AutocommitBatchEvents,
    Transaction {
        batch_sessions: bool,
        batch_events: bool,
    },
}

fn plan_write(new_sessions: usize, deduped_events: usize) -> Option<WritePlan> {
    if deduped_events == 0 {
        return None;
    }
    if new_sessions == 0 {
        return Some(if deduped_events == 1 {
            WritePlan::AutocommitSingleEvent
        } else {
            WritePlan::AutocommitBatchEvents
        });
    }
    Some(WritePlan::Transaction {
        batch_sessions: new_sessions > 1,
        batch_events: deduped_events > 1,
    })
}

/// Returns indices into `events` retaining only the last occurrence of each `(session, id)` key,
/// in ascending order.
///
/// PostgreSQL raises SQLSTATE `21000` (`ON CONFLICT DO UPDATE command cannot affect row a second
/// time`) if a single `UNNEST` upsert contains duplicate `(session, id)` keys. Keeping the last
/// occurrence preserves exact sequential `ON CONFLICT DO UPDATE` semantics.
pub(crate) fn dedup_last_event_indices(events: &[Event]) -> Vec<usize> {
    if events.len() <= 1 {
        return (0..events.len()).collect();
    }
    let mut seen: HashSet<(&str, &str)> = HashSet::with_capacity(events.len());
    let mut kept: Vec<usize> = Vec::with_capacity(events.len());
    for (idx, e) in events.iter().enumerate().rev() {
        if seen.insert((e.session.as_str(), e.id.as_str())) {
            kept.push(idx);
        }
    }
    kept.reverse();
    kept
}

fn execute_single_session<G: GenericClient>(
    client: &mut G,
    stmt: &Statement,
    session: &str,
    rev: i64,
) -> anyhow::Result<()> {
    client.execute(
        stmt,
        &[
            &session,
            &"{}",
            &None::<&str>,
            &None::<&str>,
            &None::<&str>,
            &0i64,
            &0i64,
            &rev,
        ],
    )?;
    Ok(())
}

fn execute_batch_sessions<G: GenericClient>(
    client: &mut G,
    stmt: &Statement,
    sessions: &[String],
    rev_base: u64,
) -> anyhow::Result<()> {
    let mut ids: Vec<&str> = Vec::with_capacity(sessions.len());
    let mut revs: Vec<i64> = Vec::with_capacity(sessions.len());
    for (idx, s) in sessions.iter().enumerate() {
        let rev_u64 = rev_base
            .checked_add(u64::try_from(idx)?)
            .and_then(|v| v.checked_add(1))
            .ok_or_else(|| anyhow::anyhow!("PostgreSQL session rev overflow"))?;
        ids.push(s.as_str());
        revs.push(i64::try_from(rev_u64)?);
    }
    client.execute(stmt, &[&ids, &revs])?;
    Ok(())
}

fn execute_single_event<G: GenericClient>(
    client: &mut G,
    stmt: &Statement,
    e: &Event,
    rev: i64,
) -> anyhow::Result<()> {
    let seq = i64::try_from(e.seq)?;
    client.execute(
        stmt,
        &[
            &e.session,
            &e.id,
            &seq,
            &e.at,
            &None::<&str>,
            &None::<&str>,
            &e.kind,
            &None::<&str>,
            &None::<&str>,
            &None::<&str>,
            &e.text,
            &e.body,
            &rev,
        ],
    )?;
    Ok(())
}

/// Columnar arrays bound to [`EVENT_UPSERT_BATCH`]'s `UNNEST($1..$8)` parameters.
struct EventBatchColumns<'a> {
    sessions: Vec<&'a str>,
    ids: Vec<&'a str>,
    seqs: Vec<i64>,
    ats: Vec<i64>,
    kinds: Vec<&'a str>,
    texts: Vec<&'a str>,
    bodies: Vec<&'a str>,
    revs: Vec<i64>,
}

impl<'a> EventBatchColumns<'a> {
    fn from_events(events: &'a [Event], kept: &[usize], rev_base: u64) -> anyhow::Result<Self> {
        let cap = kept.len();
        let mut cols = Self {
            sessions: Vec::with_capacity(cap),
            ids: Vec::with_capacity(cap),
            seqs: Vec::with_capacity(cap),
            ats: Vec::with_capacity(cap),
            kinds: Vec::with_capacity(cap),
            texts: Vec::with_capacity(cap),
            bodies: Vec::with_capacity(cap),
            revs: Vec::with_capacity(cap),
        };

        for &idx in kept {
            let e = events
                .get(idx)
                .ok_or_else(|| anyhow::anyhow!("deduplicated event index out of range"))?;
            let rev_u64 = rev_base
                .checked_add(u64::try_from(idx)?)
                .and_then(|v| v.checked_add(1))
                .ok_or_else(|| anyhow::anyhow!("PostgreSQL event rev overflow"))?;
            cols.sessions.push(e.session.as_str());
            cols.ids.push(e.id.as_str());
            cols.seqs.push(i64::try_from(e.seq)?);
            cols.ats.push(e.at);
            cols.kinds.push(e.kind);
            cols.texts.push(e.text.as_str());
            cols.bodies.push(e.body.as_str());
            cols.revs.push(i64::try_from(rev_u64)?);
        }

        Ok(cols)
    }
}

fn execute_batch_events<G: GenericClient>(
    client: &mut G,
    stmt: &Statement,
    events: &[Event],
    kept: &[usize],
    rev_base: u64,
) -> anyhow::Result<()> {
    let cols = EventBatchColumns::from_events(events, kept, rev_base)?;
    client.execute(
        stmt,
        &[
            &cols.sessions,
            &cols.ids,
            &cols.seqs,
            &cols.ats,
            &cols.kinds,
            &cols.texts,
            &cols.bodies,
            &cols.revs,
        ],
    )?;
    Ok(())
}

fn get_or_prepare<'a, S, E>(
    slot: &'a mut Option<S>,
    sql: &str,
    prepare: impl FnOnce(&str) -> Result<S, E>,
) -> Result<&'a S, E> {
    let stmt = match slot.take() {
        Some(existing) => existing,
        None => prepare(sql)?,
    };
    Ok(&*slot.insert(stmt))
}

enum BatchOrSingle<'a, S> {
    Single(&'a S),
    Batch(&'a S),
}

enum PreparedWrite<'a, S> {
    AutocommitSingleEvent(&'a S),
    AutocommitBatchEvents(&'a S),
    Transaction {
        sessions: BatchOrSingle<'a, S>,
        events: BatchOrSingle<'a, S>,
    },
}

/// Workload statements on one PostgreSQL connection.
///
/// Single-row statements are prepared eagerly on connect; multi-row `UNNEST` statements are
/// prepared lazily on the first write plan that requires them so `--batch 1` runs on engines
/// without multi-argument `UNNEST` array casts (e.g. CedarDB) never fail on connect.
struct Prepared<S> {
    session_upsert: S,
    session_upsert_batch: Option<S>,
    event_upsert: S,
    event_upsert_batch: Option<S>,
    last: S,
    search: S,
}

impl<S> Prepared<S> {
    fn init<E>(mut prepare: impl FnMut(&str) -> Result<S, E>) -> Result<Self, E> {
        Ok(Self {
            session_upsert: prepare(SESSION_UPSERT)?,
            session_upsert_batch: None,
            event_upsert: prepare(EVENT_UPSERT)?,
            event_upsert_batch: None,
            last: prepare(EVENTS_LAST)?,
            search: prepare(SEARCH)?,
        })
    }

    fn prepare_for_plan<E>(
        &mut self,
        plan: WritePlan,
        mut prepare: impl FnMut(&str) -> Result<S, E>,
    ) -> Result<PreparedWrite<'_, S>, E> {
        match plan {
            WritePlan::AutocommitSingleEvent => {
                Ok(PreparedWrite::AutocommitSingleEvent(&self.event_upsert))
            }
            WritePlan::AutocommitBatchEvents => {
                let stmt =
                    get_or_prepare(&mut self.event_upsert_batch, EVENT_UPSERT_BATCH, prepare)?;
                Ok(PreparedWrite::AutocommitBatchEvents(stmt))
            }
            WritePlan::Transaction {
                batch_sessions,
                batch_events,
            } => {
                let sessions = if batch_sessions {
                    BatchOrSingle::Batch(get_or_prepare(
                        &mut self.session_upsert_batch,
                        SESSION_UPSERT_BATCH,
                        &mut prepare,
                    )?)
                } else {
                    BatchOrSingle::Single(&self.session_upsert)
                };
                let events = if batch_events {
                    BatchOrSingle::Batch(get_or_prepare(
                        &mut self.event_upsert_batch,
                        EVENT_UPSERT_BATCH,
                        &mut prepare,
                    )?)
                } else {
                    BatchOrSingle::Single(&self.event_upsert)
                };
                Ok(PreparedWrite::Transaction { sessions, events })
            }
        }
    }
}

/// A client with the workload's statements prepared on it.
struct Conn {
    client: Client,
    stmts: Prepared<Statement>,
}

/// Durability and configuration snapshot queried once from PostgreSQL (targeting PG 19
/// `REL_19_0`, without hardcoding any major version).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PgServerInfo {
    pub server_version: Option<String>,
    pub server_version_num: Option<u32>,
    pub fsync: Option<String>,
    pub synchronous_commit: Option<String>,
    pub full_page_writes: Option<String>,
    pub wal_sync_method: Option<String>,
    pub shared_buffers: Option<String>,
    pub max_wal_size: Option<String>,
}

impl PgServerInfo {
    /// On macOS, PostgreSQL's `fsync_writethrough` issues `F_FULLFSYNC` matching Amphora and
    /// SQLite `PRAGMA fullfsync = ON`; other `wal_sync_method` values flush only to the drive
    /// cache. Returns `None` outside macOS or when the GUC was not reported.
    pub(crate) fn macos_writethrough_ok(&self, is_macos: bool) -> Option<bool> {
        if !is_macos {
            return None;
        }
        self.wal_sync_method
            .as_deref()
            .map(|m| m.eq_ignore_ascii_case("fsync_writethrough"))
    }

    pub(crate) fn query(client: &mut Client) -> Self {
        let mut show = |name: &str| -> Option<String> {
            client
                .query_one(&format!("SHOW {name}"), &[])
                .ok()
                .and_then(|r| r.try_get::<_, String>(0).ok())
        };
        let server_version = show("server_version");
        let server_version_num = show("server_version_num").and_then(|s| s.parse::<u32>().ok());
        Self {
            server_version,
            server_version_num,
            fsync: show("fsync"),
            synchronous_commit: show("synchronous_commit"),
            full_page_writes: show("full_page_writes"),
            wal_sync_method: show("wal_sync_method"),
            shared_buffers: show("shared_buffers"),
            max_wal_size: show("max_wal_size"),
        }
    }

    pub(crate) fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "server_version": self.server_version,
            "server_version_num": self.server_version_num,
            "fsync": self.fsync,
            "synchronous_commit": self.synchronous_commit,
            "full_page_writes": self.full_page_writes,
            "wal_sync_method": self.wal_sync_method,
            "shared_buffers": self.shared_buffers,
            "max_wal_size": self.max_wal_size,
            "macos_writethrough_ok": self.macos_writethrough_ok(cfg!(target_os = "macos")),
        })
    }
}

pub struct Pg {
    dsn: String,
    engine: Engine,
    pool: Mutex<Vec<Conn>>,
    rev: AtomicU64,
    seen: RwLock<HashSet<String>>,
    info: PgServerInfo,
}

impl Pg {
    pub fn connect(dsn: &str, engine: Engine) -> anyhow::Result<Self> {
        let mut pg = Self {
            dsn: dsn.to_owned(),
            engine,
            pool: Mutex::new(Vec::new()),
            rev: AtomicU64::new(0),
            seen: RwLock::new(HashSet::new()),
            info: PgServerInfo::default(),
        };
        let mut client = pg.client()?;
        pg.info = PgServerInfo::query(&mut client);
        if engine == Engine::Postgres
            && pg.info.macos_writethrough_ok(cfg!(target_os = "macos")) == Some(false)
        {
            eprintln!(
                "note: PostgreSQL wal_sync_method is {:?}; configure -c wal_sync_method=fsync_writethrough on macOS for F_FULLFSYNC parity",
                pg.info.wal_sync_method.as_deref().unwrap_or("")
            );
        }
        if engine == Engine::Orioledb {
            client.batch_execute("CREATE EXTENSION IF NOT EXISTS orioledb")?;
        }
        for table in ["events", "sessions", "meta"] {
            client.batch_execute(&format!("DROP TABLE IF EXISTS {table}"))?;
        }
        let using = if engine == Engine::Orioledb {
            " USING orioledb"
        } else {
            ""
        };
        for table in TABLES {
            let table = if engine == Engine::Cedardb {
                table.replace(" COLLATE \"C\"", "")
            } else {
                table.to_owned()
            };
            client
                .batch_execute(&format!("{table}{using}"))
                .map_err(|e| anyhow::anyhow!("{e} (in: {table}{using})"))?;
        }
        for index in INDEXES {
            client
                .batch_execute(index)
                .map_err(|e| anyhow::anyhow!("{e} (in: {index})"))?;
        }
        let conn = Self::prepare(client)?;
        pg.give(conn);
        Ok(pg)
    }

    /// A new client, as durable as the module's docs say.
    fn client(&self) -> anyhow::Result<Client> {
        let mut client = Client::connect(&self.dsn, NoTls)?;
        match self.engine {
            Engine::Postgres | Engine::Orioledb => {
                client.batch_execute("SET synchronous_commit = on")?;
            }
            Engine::Cedardb => {
                client.batch_execute("SET async_commit = off")?;
            }
        }
        Ok(client)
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
        // Sort so simultaneous multi-session first writers acquire row locks in one order.
        new.sort();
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

    fn prepare(mut client: Client) -> anyhow::Result<Conn> {
        let stmts = Prepared::init(|sql| client.prepare(sql))?;
        Ok(Conn { client, stmts })
    }

    fn connection(&self) -> anyhow::Result<Conn> {
        if let Some(c) = self
            .pool
            .lock()
            .map_err(|_| anyhow::anyhow!("poisoned"))?
            .pop()
        {
            return Ok(c);
        }
        Self::prepare(self.client()?)
    }

    /// Back to the pool, unless its connection is gone.
    fn give(&self, c: Conn) {
        if c.client.is_closed() {
            return;
        }
        if let Ok(mut pool) = self.pool.lock() {
            pool.push(c);
        }
    }
}

impl Blocking for Pg {
    fn write(&self, events: &[Event]) -> anyhow::Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        let new = self.unseen_sessions(events)?;
        let kept = dedup_last_event_indices(events);
        let Some(plan) = plan_write(new.len(), kept.len()) else {
            return Ok(());
        };
        let session_rev_base = if new.is_empty() {
            0
        } else {
            self.rev
                .fetch_add(u64::try_from(new.len())?, Ordering::Relaxed)
        };
        let event_rev_base = self
            .rev
            .fetch_add(u64::try_from(events.len())?, Ordering::Relaxed);

        let mut c = self.connection()?;
        let done = (|| -> anyhow::Result<()> {
            let prepared = c
                .stmts
                .prepare_for_plan(plan, |sql| c.client.prepare(sql))?;
            match prepared {
                PreparedWrite::AutocommitSingleEvent(stmt) => {
                    let idx = *kept
                        .first()
                        .ok_or_else(|| anyhow::anyhow!("missing event index"))?;
                    let e = events
                        .get(idx)
                        .ok_or_else(|| anyhow::anyhow!("event index out of range"))?;
                    let rev_u64 = event_rev_base
                        .checked_add(u64::try_from(idx)?)
                        .and_then(|v| v.checked_add(1))
                        .ok_or_else(|| anyhow::anyhow!("PostgreSQL event rev overflow"))?;
                    execute_single_event(&mut c.client, stmt, e, i64::try_from(rev_u64)?)
                }
                PreparedWrite::AutocommitBatchEvents(stmt) => {
                    execute_batch_events(&mut c.client, stmt, events, &kept, event_rev_base)
                }
                PreparedWrite::Transaction {
                    sessions,
                    events: event_stmt,
                } => {
                    let mut tx = c.client.transaction()?;
                    match sessions {
                        BatchOrSingle::Batch(stmt) => {
                            execute_batch_sessions(&mut tx, stmt, &new, session_rev_base)?;
                        }
                        BatchOrSingle::Single(stmt) => {
                            if let Some(session) = new.first() {
                                let rev_u64 = session_rev_base.checked_add(1).ok_or_else(|| {
                                    anyhow::anyhow!("PostgreSQL session rev overflow")
                                })?;
                                execute_single_session(
                                    &mut tx,
                                    stmt,
                                    session,
                                    i64::try_from(rev_u64)?,
                                )?;
                            }
                        }
                    }
                    match event_stmt {
                        BatchOrSingle::Batch(stmt) => {
                            execute_batch_events(&mut tx, stmt, events, &kept, event_rev_base)?;
                        }
                        BatchOrSingle::Single(stmt) => {
                            let idx = *kept
                                .first()
                                .ok_or_else(|| anyhow::anyhow!("missing event index"))?;
                            let e = events
                                .get(idx)
                                .ok_or_else(|| anyhow::anyhow!("event index out of range"))?;
                            let rev_u64 = event_rev_base
                                .checked_add(u64::try_from(idx)?)
                                .and_then(|v| v.checked_add(1))
                                .ok_or_else(|| anyhow::anyhow!("PostgreSQL event rev overflow"))?;
                            execute_single_event(&mut tx, stmt, e, i64::try_from(rev_u64)?)?;
                        }
                    }
                    tx.commit()?;
                    Ok(())
                }
            }
        })();
        self.give(c);
        if done.is_ok() {
            self.mark_sessions_seen(&new)?;
        }
        done
    }

    fn history(&self, session: &str, limit: usize) -> anyhow::Result<usize> {
        let mut c = self.connection()?;
        let done = (|| -> anyhow::Result<usize> {
            let rows = c
                .client
                .query(&c.stmts.last, &[&session, &i64::try_from(limit)?])?;
            // Every column taken, as a reader of the page would (the store builds its rows).
            for r in &rows {
                let row: EventRow = (
                    r.try_get(0)?,
                    r.try_get(1)?,
                    r.try_get(2)?,
                    r.try_get(3)?,
                    r.try_get(4)?,
                    r.try_get(5)?,
                    r.try_get(6)?,
                    r.try_get(7)?,
                    r.try_get(8)?,
                    r.try_get(9)?,
                    r.try_get(10)?,
                    r.try_get(11)?,
                );
                std::hint::black_box(row);
            }
            Ok(rows.len())
        })();
        self.give(c);
        done
    }

    fn search(&self, word: &str, limit: usize) -> anyhow::Result<usize> {
        let mut c = self.connection()?;
        let done = (|| -> anyhow::Result<usize> {
            Ok(c.client
                .query(
                    &c.stmts.search,
                    &[&format!("%{word}%"), &i64::try_from(limit)?],
                )?
                .len())
        })();
        self.give(c);
        done
    }

    fn stats(&self) -> serde_json::Value {
        self.info.to_json()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(session: &str, id: &str, seq: u64, text: &str) -> Event {
        Event {
            session: session.to_owned(),
            id: id.to_owned(),
            seq,
            at: 100,
            kind: "user",
            text: text.to_owned(),
            body: "{}".to_owned(),
        }
    }

    #[test]
    fn dedup_last_event_indices_keeps_last_occurrence_per_primary_key_in_order() {
        assert_eq!(dedup_last_event_indices(&[]), Vec::<usize>::new());
        assert_eq!(dedup_last_event_indices(&[ev("s1", "e1", 0, "a")]), vec![0]);

        // Duplicate (s1, e1) at indices 0 and 2, and (s1, e2) at indices 1 and 4:
        // earlier occurrences are dropped while preserving last-occurrence order.
        let batch = vec![
            ev("s1", "e1", 0, "first"),
            ev("s1", "e2", 1, "middle"),
            ev("s1", "e1", 2, "latest"),
            ev("s2", "e1", 0, "other-session-same-id"),
            ev("s1", "e2", 3, "latest-e2"),
        ];
        assert_eq!(dedup_last_event_indices(&batch), vec![2, 3, 4]);

        // All duplicates collapse to the final index.
        let all_same = vec![
            ev("s1", "e1", 0, "v1"),
            ev("s1", "e1", 1, "v2"),
            ev("s1", "e1", 2, "v3"),
        ];
        assert_eq!(dedup_last_event_indices(&all_same), vec![2]);
    }

    #[test]
    fn write_plan_uses_autocommit_for_known_sessions_and_batches_multi_row_upserts() {
        assert_eq!(plan_write(0, 0), None);
        assert_eq!(plan_write(0, 1), Some(WritePlan::AutocommitSingleEvent));
        assert_eq!(plan_write(0, 64), Some(WritePlan::AutocommitBatchEvents));
        assert_eq!(
            plan_write(1, 1),
            Some(WritePlan::Transaction {
                batch_sessions: false,
                batch_events: false,
            })
        );
        assert_eq!(
            plan_write(1, 64),
            Some(WritePlan::Transaction {
                batch_sessions: false,
                batch_events: true,
            })
        );
        assert_eq!(
            plan_write(3, 64),
            Some(WritePlan::Transaction {
                batch_sessions: true,
                batch_events: true,
            })
        );
    }

    #[test]
    fn lazy_batch_statements_are_deferred_until_multi_row_writes() {
        // An engine that rejects multi-argument UNNEST array casts must still connect and run
        // every `--batch 1` write plan cleanly.
        let reject_unnest = |sql: &str| -> Result<String, &'static str> {
            if sql.contains("UNNEST") {
                Err("UNNEST unsupported")
            } else {
                Ok(sql.to_owned())
            }
        };
        let mut limited = Prepared::init(reject_unnest).unwrap();
        assert!(limited.session_upsert_batch.is_none());
        assert!(limited.event_upsert_batch.is_none());
        assert!(matches!(
            limited
                .prepare_for_plan(plan_write(1, 1).unwrap(), reject_unnest)
                .unwrap(),
            PreparedWrite::Transaction {
                sessions: BatchOrSingle::Single(_),
                events: BatchOrSingle::Single(_),
            }
        ));
        assert!(matches!(
            limited
                .prepare_for_plan(plan_write(0, 1).unwrap(), reject_unnest)
                .unwrap(),
            PreparedWrite::AutocommitSingleEvent(_)
        ));
        assert!(
            limited
                .prepare_for_plan(plan_write(0, 2).unwrap(), reject_unnest)
                .is_err()
        );
        assert!(limited.event_upsert_batch.is_none());
        assert!(
            limited
                .prepare_for_plan(plan_write(2, 2).unwrap(), reject_unnest)
                .is_err()
        );
        assert!(limited.session_upsert_batch.is_none());

        // On an engine supporting UNNEST, each batch statement is prepared once on first need
        // and reused thereafter.
        let mut prepared_sql: Vec<String> = Vec::new();
        let mut stmts = Prepared::init(|sql| -> Result<String, ()> {
            prepared_sql.push(sql.to_owned());
            Ok(sql.to_owned())
        })
        .unwrap();
        assert_eq!(
            prepared_sql,
            vec![SESSION_UPSERT, EVENT_UPSERT, EVENTS_LAST, SEARCH]
        );
        prepared_sql.clear();

        // Single-row writes prepare nothing new.
        let _ = stmts
            .prepare_for_plan(plan_write(1, 1).unwrap(), |sql| -> Result<String, ()> {
                prepared_sql.push(sql.to_owned());
                Ok(sql.to_owned())
            })
            .unwrap();
        let _ = stmts
            .prepare_for_plan(plan_write(0, 1).unwrap(), |sql| -> Result<String, ()> {
                prepared_sql.push(sql.to_owned());
                Ok(sql.to_owned())
            })
            .unwrap();
        assert!(prepared_sql.is_empty());

        // First multi-row event write prepares only EVENT_UPSERT_BATCH; second reuses cache.
        for _ in 0..2 {
            let _ = stmts
                .prepare_for_plan(plan_write(0, 64).unwrap(), |sql| -> Result<String, ()> {
                    prepared_sql.push(sql.to_owned());
                    Ok(sql.to_owned())
                })
                .unwrap();
        }
        assert_eq!(prepared_sql, vec![EVENT_UPSERT_BATCH]);
        assert!(stmts.session_upsert_batch.is_none());
        prepared_sql.clear();

        // First multi-session batch prepares only SESSION_UPSERT_BATCH (EVENT_UPSERT_BATCH is cached).
        for _ in 0..2 {
            let _ = stmts
                .prepare_for_plan(plan_write(3, 64).unwrap(), |sql| -> Result<String, ()> {
                    prepared_sql.push(sql.to_owned());
                    Ok(sql.to_owned())
                })
                .unwrap();
        }
        assert_eq!(prepared_sql, vec![SESSION_UPSERT_BATCH]);
    }

    #[test]
    fn dedup_batch_columns_match_sequential_single_row_upserts_and_live_pg_if_set() {
        use std::collections::BTreeMap;

        let batch = vec![
            ev("s1", "e1", 0, "stale-1"),
            ev("s1", "e2", 1, "stale-2"),
            ev("s2", "e1", 0, "other-session"),
            ev("s1", "e1", 2, "winner-1"),
            ev("s1", "e3", 3, "unique-3"),
            ev("s1", "e2", 4, "winner-2"),
        ];

        // Independent sequential single-row upsert oracle (matching ON CONFLICT (session, id) DO UPDATE).
        type RowState<'a> = (i64, i64, &'a str, &'a str, &'a str, i64);
        type LiveRow = (String, String, i64, i64, String, String, String);

        let rev_base = 100u64;
        let mut oracle: BTreeMap<(&str, &str), RowState<'_>> = BTreeMap::new();
        for (idx, e) in batch.iter().enumerate() {
            oracle.insert(
                (e.session.as_str(), e.id.as_str()),
                (
                    e.seq as i64,
                    e.at,
                    e.kind,
                    e.text.as_str(),
                    e.body.as_str(),
                    (rev_base + idx as u64 + 1) as i64,
                ),
            );
        }

        let kept = dedup_last_event_indices(&batch);
        let cols = EventBatchColumns::from_events(&batch, &kept, rev_base).unwrap();
        assert_eq!(cols.sessions.len(), oracle.len());
        let mut actual: BTreeMap<(&str, &str), RowState<'_>> = BTreeMap::new();
        for i in 0..cols.sessions.len() {
            let prev = actual.insert(
                (cols.sessions[i], cols.ids[i]),
                (
                    cols.seqs[i],
                    cols.ats[i],
                    cols.kinds[i],
                    cols.texts[i],
                    cols.bodies[i],
                    cols.revs[i],
                ),
            );
            assert!(prev.is_none(), "duplicate PK passed to UNNEST");
        }
        assert_eq!(actual, oracle);

        // Live PostgreSQL check when PG_DSN is provided in the test environment.
        if let Ok(dsn) = std::env::var("PG_DSN") {
            let read_events = |dsn: &str| -> Vec<LiveRow> {
                let mut client = Client::connect(dsn, NoTls).unwrap();
                client
                    .query(
                        "SELECT session, id, seq, at, kind, text, body FROM events ORDER BY session, id",
                        &[],
                    )
                    .unwrap()
                    .into_iter()
                    .map(|r| {
                        (
                            r.get(0),
                            r.get(1),
                            r.get(2),
                            r.get(3),
                            r.get(4),
                            r.get(5),
                            r.get(6),
                        )
                    })
                    .collect()
            };

            // Sequential single-row baseline (--batch 1): UNNEST statements stay unprepared.
            let pg_seq = Pg::connect(&dsn, Engine::Postgres).unwrap();
            {
                let pool = pg_seq.pool.lock().unwrap();
                assert!(pool[0].stmts.session_upsert_batch.is_none());
                assert!(pool[0].stmts.event_upsert_batch.is_none());
            }
            for e in &batch {
                pg_seq.write(std::slice::from_ref(e)).unwrap();
            }
            {
                let pool = pg_seq.pool.lock().unwrap();
                assert!(pool[0].stmts.session_upsert_batch.is_none());
                assert!(pool[0].stmts.event_upsert_batch.is_none());
            }
            let expected_rows = read_events(&dsn);

            // Single batched write with duplicate keys and multiple new sessions.
            let pg_batch = Pg::connect(&dsn, Engine::Postgres).unwrap();
            pg_batch.write(&batch).unwrap();
            {
                let pool = pg_batch.pool.lock().unwrap();
                assert!(pool[0].stmts.session_upsert_batch.is_some());
                assert!(pool[0].stmts.event_upsert_batch.is_some());
            }
            let actual_rows = read_events(&dsn);
            assert_eq!(actual_rows, expected_rows);
        }
    }

    #[test]
    fn pg_server_info_classifies_pg19_and_macos_fsync_writethrough() {
        let pg19_wt = PgServerInfo {
            server_version: Some("19.0 (Homebrew)".into()),
            server_version_num: Some(190000),
            fsync: Some("on".into()),
            synchronous_commit: Some("on".into()),
            full_page_writes: Some("on".into()),
            wal_sync_method: Some("fsync_writethrough".into()),
            shared_buffers: Some("128MB".into()),
            max_wal_size: Some("1GB".into()),
        };
        assert_eq!(pg19_wt.macos_writethrough_ok(true), Some(true));
        assert_eq!(pg19_wt.macos_writethrough_ok(false), None);

        let pg19_plain = PgServerInfo {
            wal_sync_method: Some("fsync".into()),
            ..pg19_wt.clone()
        };
        assert_eq!(pg19_plain.macos_writethrough_ok(true), Some(false));
        assert_eq!(pg19_plain.macos_writethrough_ok(false), None);

        let json = pg19_wt.to_json();
        assert_eq!(json["server_version"], "19.0 (Homebrew)");
        assert_eq!(json["server_version_num"], 190000);
        assert_eq!(json["synchronous_commit"], "on");
        assert_eq!(json["wal_sync_method"], "fsync_writethrough");
    }

    #[test]
    fn pg_unseen_sessions_does_not_publish_before_commit_and_sorts_deterministically() {
        let pg = Pg {
            dsn: String::new(),
            engine: Engine::Postgres,
            pool: Mutex::new(Vec::new()),
            rev: AtomicU64::new(0),
            seen: RwLock::new(HashSet::new()),
            info: PgServerInfo::default(),
        };
        let events = vec![
            ev("s-b", "e1", 1, "b"),
            ev("s-a", "e2", 2, "a"),
            ev("s-b", "e3", 3, "b2"),
        ];
        // Calling unseen_sessions twice without commit must still report both sessions sorted.
        assert_eq!(
            pg.unseen_sessions(&events).unwrap(),
            vec!["s-a".to_owned(), "s-b".to_owned()]
        );
        assert_eq!(
            pg.unseen_sessions(&events).unwrap(),
            vec!["s-a".to_owned(), "s-b".to_owned()]
        );
        pg.mark_sessions_seen(&["s-a".to_owned()]).unwrap();
        assert_eq!(pg.unseen_sessions(&events).unwrap(), vec!["s-b".to_owned()]);
    }
}
