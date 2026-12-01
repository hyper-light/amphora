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
//! with the workload's statements prepared on it.

use std::collections::HashSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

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

fn execute_batch_events<G: GenericClient>(
    client: &mut G,
    stmt: &Statement,
    events: &[Event],
    kept: &[usize],
    rev_base: u64,
) -> anyhow::Result<()> {
    let cap = kept.len();
    let mut sessions: Vec<&str> = Vec::with_capacity(cap);
    let mut ids: Vec<&str> = Vec::with_capacity(cap);
    let mut seqs: Vec<i64> = Vec::with_capacity(cap);
    let mut ats: Vec<i64> = Vec::with_capacity(cap);
    let mut kinds: Vec<&str> = Vec::with_capacity(cap);
    let mut texts: Vec<&str> = Vec::with_capacity(cap);
    let mut bodies: Vec<&str> = Vec::with_capacity(cap);
    let mut revs: Vec<i64> = Vec::with_capacity(cap);

    for &idx in kept {
        let e = events
            .get(idx)
            .ok_or_else(|| anyhow::anyhow!("deduplicated event index out of range"))?;
        let rev_u64 = rev_base
            .checked_add(u64::try_from(idx)?)
            .and_then(|v| v.checked_add(1))
            .ok_or_else(|| anyhow::anyhow!("PostgreSQL event rev overflow"))?;
        sessions.push(e.session.as_str());
        ids.push(e.id.as_str());
        seqs.push(i64::try_from(e.seq)?);
        ats.push(e.at);
        kinds.push(e.kind);
        texts.push(e.text.as_str());
        bodies.push(e.body.as_str());
        revs.push(i64::try_from(rev_u64)?);
    }

    client.execute(
        stmt,
        &[&sessions, &ids, &seqs, &ats, &kinds, &texts, &bodies, &revs],
    )?;
    Ok(())
}

/// A client with the workload's statements prepared on it.
struct Conn {
    client: Client,
    session_upsert: Statement,
    session_upsert_batch: Statement,
    event_upsert: Statement,
    event_upsert_batch: Statement,
    last: Statement,
    search: Statement,
}

pub struct Pg {
    dsn: String,
    engine: Engine,
    pool: Mutex<Vec<Conn>>,
    rev: AtomicU64,
    seen: Mutex<HashSet<String>>,
}

impl Pg {
    pub fn connect(dsn: &str, engine: Engine) -> anyhow::Result<Self> {
        let pg = Self {
            dsn: dsn.to_owned(),
            engine,
            pool: Mutex::new(Vec::new()),
            rev: AtomicU64::new(0),
            seen: Mutex::new(HashSet::new()),
        };
        let mut client = pg.client()?;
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
        if self.engine == Engine::Cedardb {
            client.batch_execute("SET async_commit = off")?;
        }
        Ok(client)
    }

    fn prepare(mut client: Client) -> anyhow::Result<Conn> {
        Ok(Conn {
            session_upsert: client.prepare(SESSION_UPSERT)?,
            session_upsert_batch: client.prepare(SESSION_UPSERT_BATCH)?,
            event_upsert: client.prepare(EVENT_UPSERT)?,
            event_upsert_batch: client.prepare(EVENT_UPSERT_BATCH)?,
            last: client.prepare(EVENTS_LAST)?,
            search: client.prepare(SEARCH)?,
            client,
        })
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
        let new: Vec<String> = {
            let mut seen = self.seen.lock().map_err(|_| anyhow::anyhow!("poisoned"))?;
            events
                .iter()
                .filter(|e| seen.insert(e.session.clone()))
                .map(|e| e.session.clone())
                .collect()
        };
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
            match plan {
                WritePlan::AutocommitSingleEvent => {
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
                    execute_single_event(&mut c.client, &c.event_upsert, e, i64::try_from(rev_u64)?)
                }
                WritePlan::AutocommitBatchEvents => execute_batch_events(
                    &mut c.client,
                    &c.event_upsert_batch,
                    events,
                    &kept,
                    event_rev_base,
                ),
                WritePlan::Transaction {
                    batch_sessions,
                    batch_events,
                } => {
                    let mut tx = c.client.transaction()?;
                    if batch_sessions {
                        execute_batch_sessions(
                            &mut tx,
                            &c.session_upsert_batch,
                            &new,
                            session_rev_base,
                        )?;
                    } else if let Some(session) = new.first() {
                        let rev_u64 = session_rev_base
                            .checked_add(1)
                            .ok_or_else(|| anyhow::anyhow!("PostgreSQL session rev overflow"))?;
                        execute_single_session(
                            &mut tx,
                            &c.session_upsert,
                            session,
                            i64::try_from(rev_u64)?,
                        )?;
                    }
                    if batch_events {
                        execute_batch_events(
                            &mut tx,
                            &c.event_upsert_batch,
                            events,
                            &kept,
                            event_rev_base,
                        )?;
                    } else {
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
                        execute_single_event(&mut tx, &c.event_upsert, e, i64::try_from(rev_u64)?)?;
                    }
                    tx.commit()?;
                    Ok(())
                }
            }
        })();
        self.give(c);
        done
    }

    fn history(&self, session: &str, limit: usize) -> anyhow::Result<usize> {
        let mut c = self.connection()?;
        let done = (|| -> anyhow::Result<usize> {
            let rows = c
                .client
                .query(&c.last, &[&session, &i64::try_from(limit)?])?;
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
                .query(&c.search, &[&format!("%{word}%"), &i64::try_from(limit)?])?
                .len())
        })();
        self.give(c);
        done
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
}
