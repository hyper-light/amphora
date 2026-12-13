//! U05/CP-T1.1: one bounded prepared-statement cache for static and dynamic SQL. Checking a
//! statement out removes it until the caller returns it, so stepping and nested row callbacks
//! never hold the cache mutex, and a statement in use is never handed out twice. It keeps at most
//! `amphora_api::TX_MAX` statements and `amphora_api::SQL_MAX` bytes of their text. Returning a
//! statement makes it most recently used; eviction takes the least recently used, until both
//! budgets hold. Oversized entries execute normally and are simply not retained. The recency order
//! is a list linked through the map, so taking, returning and evicting a statement each cost a few
//! map operations, never a search of the order (docs/design/store.md, decision 34). An entry also
//! carries whether the session's validation accepted its text: only the session sets that mark,
//! and it goes with the entry when the entry is evicted, replaced or dropped for a schema change
//! or a restore (decision 36).

use amphora_engine::{Statement, schema::Schema};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Debug, thiserror::Error)]
pub(super) enum Error {
    #[error("the prepared-statement cache lock was poisoned")]
    Poisoned,
    #[error("the prepared-statement cache accounting is inconsistent")]
    Accounting,
    #[error("resetting a prepared statement failed: {0}")]
    Reset(String),
}
type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy)]
struct Limits {
    entries: usize,
    sql_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        // Administrative bounds, not a throughput tuning claim: one API batch's statement
        // count and one maximum SQL request's text retained per connection (U05).
        Self {
            entries: amphora_api::TX_MAX,
            sql_bytes: amphora_api::SQL_MAX,
        }
    }
}

/// A kept statement in the slab, its validation mark, and its intrusive doubly-linked recency
/// neighbours (indexed into `StatementMap::slots` so unlinking and eviction need zero extra map
/// hashes).
struct Slot {
    text: Arc<str>,
    statement: Box<Statement>,
    validated: bool,
    older: Option<usize>,
    newer: Option<usize>,
}

/// Bounded LRU statement storage with an O(1) MRU hot slot checked before touching the hash map
/// and an integer-indexed intrusive doubly-linked slab for older entries (0 SipHash, 0 `Arc::clone`,
/// and 0 map mutation on repeated prepared SQL).
#[derive(Default)]
struct StatementMap {
    /// Most recently returned statement when not currently checked out; disjoint from `index`.
    mru: Option<Taken>,
    slots: Vec<Option<Slot>>,
    free: Vec<usize>,
    index: HashMap<Arc<str>, usize>,
    live_slots: usize,
    oldest: Option<usize>,
    newest: Option<usize>,
}

impl StatementMap {
    #[inline]
    fn len(&self) -> usize {
        self.live_slots
            .saturating_add(usize::from(self.mru.is_some()))
    }

    fn take_slot(&mut self, slot_id: usize) -> Result<Taken> {
        let slot = self
            .slots
            .get_mut(slot_id)
            .and_then(Option::take)
            .ok_or(Error::Accounting)?;
        match slot.older {
            Some(older_id) => {
                self.slots
                    .get_mut(older_id)
                    .and_then(Option::as_mut)
                    .ok_or(Error::Accounting)?
                    .newer = slot.newer;
            }
            None => self.oldest = slot.newer,
        }
        match slot.newer {
            Some(newer_id) => {
                self.slots
                    .get_mut(newer_id)
                    .and_then(Option::as_mut)
                    .ok_or(Error::Accounting)?
                    .older = slot.older;
            }
            None => self.newest = slot.older,
        }
        self.live_slots = self.live_slots.checked_sub(1).ok_or(Error::Accounting)?;
        self.free.push(slot_id);
        Ok(Taken {
            text: slot.text,
            statement: slot.statement,
            validated: slot.validated,
            taken_epoch: 0,
        })
    }

    fn remove_from_slots(&mut self, sql: &str) -> Result<Option<Taken>> {
        if self.index.is_empty() {
            return Ok(None);
        }
        let Some(slot_id) = self.index.remove(sql) else {
            return Ok(None);
        };
        self.take_slot(slot_id).map(Some)
    }

    fn pop_oldest_slot(&mut self) -> Result<Taken> {
        let oldest_id = self.oldest.ok_or(Error::Accounting)?;
        let taken = self.take_slot(oldest_id)?;
        if self.index.remove(taken.text.as_ref()) != Some(oldest_id) {
            return Err(Error::Accounting);
        }
        Ok(taken)
    }

    fn push_slot(&mut self, taken: Taken) -> Result<()> {
        let slot_id = match self.free.pop() {
            Some(id) => id,
            None => {
                let id = self.slots.len();
                self.slots.push(None);
                id
            }
        };
        let prev_newest = self.newest;
        match prev_newest {
            Some(newest_id) => {
                self.slots
                    .get_mut(newest_id)
                    .and_then(Option::as_mut)
                    .ok_or(Error::Accounting)?
                    .newer = Some(slot_id);
            }
            None => self.oldest = Some(slot_id),
        }
        self.newest = Some(slot_id);
        let key = Arc::clone(&taken.text);
        let slot = Slot {
            text: taken.text,
            statement: taken.statement,
            validated: taken.validated,
            older: prev_newest,
            newer: None,
        };
        let dest = self.slots.get_mut(slot_id).ok_or(Error::Accounting)?;
        if dest.replace(slot).is_some() {
            return Err(Error::Accounting);
        }
        if self.index.insert(key, slot_id).is_some() {
            return Err(Error::Accounting);
        }
        self.live_slots = self.live_slots.checked_add(1).ok_or(Error::Accounting)?;
        Ok(())
    }
}

#[derive(Default)]
struct State {
    statements: StatementMap,
    sql_bytes: usize,
    schema: Option<(Arc<Schema>, u32)>,
    /// Connection schema generation matching `schema` (`0` when unset or aligned without a
    /// connection generation).
    schema_gen: u64,
    /// Monotonic mutation epoch bumped on every statement checkout, admission, eviction, or
    /// schema reset (`0` reserved for "no epoch match").
    epoch: u64,
}
impl State {
    #[inline]
    fn bump_epoch(&mut self) -> u64 {
        let next = self.epoch.wrapping_add(1);
        self.epoch = if next == 0 { 1 } else { next };
        self.epoch
    }

    /// Takes `sql`'s statement out with its kept text and mark, checking the O(1) MRU hot slot
    /// before touching the hash map or slab.
    #[inline]
    fn remove(&mut self, sql: &str) -> Result<Option<Taken>> {
        if self
            .statements
            .mru
            .as_ref()
            .is_some_and(|hot| hot.text.as_ref() == sql)
        {
            let mut taken = self.statements.mru.take().ok_or(Error::Accounting)?;
            self.sql_bytes = self
                .sql_bytes
                .checked_sub(taken.text.len())
                .ok_or(Error::Accounting)?;
            taken.taken_epoch = self.bump_epoch();
            return Ok(Some(taken));
        }
        let Some(mut taken) = self.statements.remove_from_slots(sql)? else {
            return Ok(None);
        };
        self.sql_bytes = self
            .sql_bytes
            .checked_sub(taken.text.len())
            .ok_or(Error::Accounting)?;
        taken.taken_epoch = self.bump_epoch();
        Ok(Some(taken))
    }

    /// Makes `current` the schema entries are kept under. A change of schema hands back every
    /// entry kept under the old one, for the caller to drop once the lock is released.
    fn align(&mut self, current: &Arc<Schema>, schema_gen: u64) -> Option<State> {
        if self.schema.as_ref().is_some_and(|(held, version)| {
            Arc::ptr_eq(held, current) && *version == current.schema_version
        }) {
            if schema_gen != 0 {
                self.schema_gen = schema_gen;
            }
            return None;
        }
        let previous = std::mem::take(self);
        self.schema = Some((Arc::clone(current), current.schema_version));
        self.schema_gen = schema_gen;
        Some(previous)
    }

    /// Admits `(sql, statement)` into the MRU slot while enforcing `limits`, returning any
    /// replaced/evicted entries for drop outside the mutex.
    fn admit(
        &mut self,
        sql: &str,
        cached: Option<(Arc<str>, u64)>,
        statement: Box<Statement>,
        validated: bool,
        limits: Limits,
        retired: &mut Vec<Taken>,
    ) -> Result<()> {
        let (text, taken_epoch) = match cached {
            Some((text, epoch)) => (Some(text), epoch),
            None => (None, 0),
        };
        // O(1) steady-state return: when `mru` is empty and either no older statements exist in
        // `index` OR the cache epoch is unchanged since this exact entry was checked out (proving
        // `sql` is disjoint from `index` even when setup/other queries sit in `index`), return it
        // directly to `mru` with 0 SipHash, 0 map probes, 0 Arc clones, and 0 Vec allocs.
        if self.statements.mru.is_none()
            && (self.statements.index.is_empty() || (taken_epoch != 0 && self.epoch == taken_epoch))
        {
            let bytes = self
                .sql_bytes
                .checked_add(sql.len())
                .ok_or(Error::Accounting)?;
            if self.statements.len() < limits.entries && bytes <= limits.sql_bytes {
                self.bump_epoch();
                self.statements.mru = Some(Taken {
                    text: text.unwrap_or_else(|| Arc::from(sql)),
                    statement,
                    validated,
                    taken_epoch: 0,
                });
                self.sql_bytes = bytes;
                return Ok(());
            }
        }
        if let Some(prior) = self.remove(sql)? {
            retired.push(prior);
        }
        if let Some(prev_mru) = self.statements.mru.take() {
            self.statements.push_slot(prev_mru)?;
        }
        // Both budgets are administrative and finite. At most the entry budget's number of
        // evictions can occur; the extra iteration admits the new statement afterward.
        let attempts = limits.entries.checked_add(1).ok_or(Error::Accounting)?;
        for _ in 0..attempts {
            let bytes = self
                .sql_bytes
                .checked_add(sql.len())
                .ok_or(Error::Accounting)?;
            if self.statements.len() < limits.entries && bytes <= limits.sql_bytes {
                self.bump_epoch();
                self.statements.mru = Some(Taken {
                    text: text.unwrap_or_else(|| Arc::from(sql)),
                    statement,
                    validated,
                    taken_epoch: 0,
                });
                self.sql_bytes = bytes;
                return Ok(());
            }
            let evicted = self.statements.pop_oldest_slot()?;
            self.sql_bytes = self
                .sql_bytes
                .checked_sub(evicted.text.len())
                .ok_or(Error::Accounting)?;
            retired.push(evicted);
        }
        Err(Error::Accounting)
    }
}

/// A statement taken out of the cache: the text it was kept under (handed back to
/// [`Cache::put`] so a return keys it without copying the text again), the statement, its
/// validation mark, and the cache epoch at checkout for O(1) uncontended return.
pub(super) struct Taken {
    pub(super) text: Arc<str>,
    pub(super) statement: Box<Statement>,
    pub(super) validated: bool,
    pub(super) taken_epoch: u64,
}

#[derive(Default)]
pub(super) struct Cache {
    state: Mutex<State>,
    limits: Limits,
}
impl Cache {
    fn locked(&self) -> Result<MutexGuard<'_, State>> {
        self.state.lock().map_err(|_| Error::Poisoned)
    }

    /// Reads `(schema, schema_gen)` atomically consistent with `conn`: `schema_gen` is non-zero
    /// only if no schema mutation raced the snapshot load.
    fn capture_conn_schema(conn: &amphora_engine::Connection) -> (Arc<Schema>, u64) {
        let gen_before = conn.local_schema_generation();
        let schema = conn.current_schema();
        let gen_after = conn.local_schema_generation();
        let stable_gen = if gen_before == gen_after {
            gen_after
        } else {
            0
        };
        (schema, stable_gen)
    }

    /// Keep the schema Arc, rather than its address alone, so allocator reuse cannot make a
    /// stale schema look current. The cookie also fences any in-place metadata update.
    pub(super) fn schema(&self, current: &Arc<Schema>) -> Result<()> {
        let previous = self.locked()?.align(current, 0);
        drop(previous);
        Ok(())
    }

    /// Takes `sql`'s statement out, with whether the session's validation accepted its text,
    /// under the lock that also makes `schema` current ([`Cache::schema`]).
    pub(super) fn take(&self, sql: &str, schema: &Arc<Schema>) -> Result<Option<Taken>> {
        let (previous, taken) = {
            let mut state = self.locked()?;
            let previous = state.align(schema, 0);
            (previous, state.remove(sql))
        };
        drop(previous);
        taken
    }

    /// Lock-free schema-generation fast path of [`Cache::take`] for steady-state [`crate::db::Db`]
    /// queries: avoids `Connection::current_schema()`'s `RwLock` + `Arc::clone` whenever the
    /// connection's monotonic schema generation has not moved.
    pub(super) fn take_for_conn(
        &self,
        sql: &str,
        conn: &amphora_engine::Connection,
    ) -> Result<(u64, Option<Taken>)> {
        let cur_gen = conn.local_schema_generation();
        if cur_gen != 0 {
            let mut state = self.locked()?;
            if state.schema_gen == cur_gen {
                let taken = state.remove(sql)?;
                return Ok((cur_gen, taken));
            }
        }
        let (schema, stable_gen) = Self::capture_conn_schema(conn);
        let (previous, taken) = {
            let mut state = self.locked()?;
            let previous = state.align(&schema, stable_gen);
            (previous, state.remove(sql))
        };
        drop(previous);
        Ok((stable_gen, taken?))
    }

    /// Only successfully executed/prepared statements are returned here. Reset before taking
    /// the lock, and clear parameters so cached statements retain no request values or blobs.
    /// `validated` says the session's validation accepted the text; nothing else may set it.
    /// `current` becomes the schema entries are kept under ([`Cache::schema`]), and the statement
    /// is kept only if it was `prepared` under that same schema. `text` is the text the statement
    /// was taken out under ([`Taken`]), if it came from the cache.
    pub(super) fn put(
        &self,
        sql: &str,
        text: Option<Arc<str>>,
        mut statement: Box<Statement>,
        validated: bool,
        prepared: &Arc<Schema>,
        current: &Arc<Schema>,
    ) -> Result<()> {
        if !(Arc::ptr_eq(prepared, current) && prepared.schema_version == current.schema_version) {
            self.schema(current)?;
            drop(statement);
            return Ok(());
        }
        statement.reset().map_err(|e| Error::Reset(e.to_string()))?;
        statement.clear_bindings();
        if self.limits.entries == 0 || sql.len() > self.limits.sql_bytes {
            return self.schema(current);
        }
        let mut retired = Vec::new();
        let previous;
        {
            let mut state = self.locked()?;
            previous = state.align(current, 0);
            state.admit(
                sql,
                text.map(|t| (t, 0)),
                statement,
                validated,
                self.limits,
                &mut retired,
            )?;
        }
        // Finalization can touch the engine; no engine work happens while holding the mutex.
        drop(retired);
        drop(previous);
        Ok(())
    }

    /// Lock-free schema-generation fast path of [`Cache::put`] paired with [`Cache::take_for_conn`].
    pub(super) fn put_for_conn(
        &self,
        sql: &str,
        cached: Option<(Arc<str>, u64)>,
        mut statement: Box<Statement>,
        validated: bool,
        prepared_gen: u64,
        conn: &amphora_engine::Connection,
    ) -> Result<()> {
        let cur_gen = conn.local_schema_generation();
        if prepared_gen == 0 || cur_gen != prepared_gen {
            let (current, stable_gen) = Self::capture_conn_schema(conn);
            let previous = self.locked()?.align(&current, stable_gen);
            drop(previous);
            drop(statement);
            return Ok(());
        }
        if !statement.is_clean_for_cache_return() {
            statement.reset().map_err(|e| Error::Reset(e.to_string()))?;
            statement.clear_bindings();
        }
        if self.limits.entries == 0 || sql.len() > self.limits.sql_bytes {
            let needs_align = self.locked()?.schema_gen != cur_gen;
            if needs_align {
                let (current, stable_gen) = Self::capture_conn_schema(conn);
                let previous = self.locked()?.align(&current, stable_gen);
                drop(previous);
            }
            return Ok(());
        }
        let mut retired = Vec::new();
        {
            let mut state = self.locked()?;
            if state.schema_gen == cur_gen {
                state.admit(sql, cached, statement, validated, self.limits, &mut retired)?;
                drop(state);
                drop(retired);
                return Ok(());
            }
        }
        let (current, stable_gen) = Self::capture_conn_schema(conn);
        if stable_gen != prepared_gen {
            let previous = self.locked()?.align(&current, stable_gen);
            drop(previous);
            drop(statement);
            return Ok(());
        }
        let previous;
        {
            let mut state = self.locked()?;
            previous = state.align(&current, stable_gen);
            state.admit(sql, cached, statement, validated, self.limits, &mut retired)?;
        }
        drop(retired);
        drop(previous);
        Ok(())
    }

    pub(super) fn clear(&self) -> Result<()> {
        let previous = {
            let mut state = self.locked()?;
            std::mem::take(&mut *state)
        };
        drop(previous);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use amphora_engine::{StepResult, Value};
    use std::num::NonZero;
    use std::path::Path;

    fn put(cache: &Cache, db: &crate::db::Db, sql: &str, statement: Statement) -> Result<()> {
        let schema = db.conn.current_schema();
        cache.put(sql, None, Box::new(statement), false, &schema, &schema)
    }

    fn take(cache: &Cache, db: &crate::db::Db, sql: &str) -> Result<Option<(Statement, bool)>> {
        let taken = cache.take(sql, &db.conn.current_schema())?;
        Ok(taken.map(|taken| (*taken.statement, taken.validated)))
    }

    #[test]
    fn u05_cached_statements_release_parameters_and_evict_by_both_budgets() -> anyhow::Result<()> {
        let db = crate::db::Db::open_with(
            Path::new("cache-test.db"),
            Arc::new(amphora_engine::MemoryIO::new()),
        )?;
        let cache = Cache {
            state: Mutex::default(),
            limits: Limits {
                entries: 2,
                sql_bytes: 32,
            },
        };
        let mut statement = db.conn.prepare("SELECT ?1")?;
        statement.bind_at(
            NonZero::new(1).ok_or_else(|| anyhow::anyhow!("parameter index"))?,
            Value::from_text("prior request".to_owned()),
        )?;
        put(&cache, &db, "SELECT ?1", statement)?;
        let (mut statement, _) = take(&cache, &db, "SELECT ?1")?
            .ok_or_else(|| anyhow::anyhow!("cached statement missing"))?;
        assert!(matches!(statement.step()?, StepResult::Row));
        assert!(
            matches!(
                statement.row().map(|row| row.get_value(0)),
                Some(Value::Null)
            ),
            "request values are cleared before retention"
        );
        put(&cache, &db, "SELECT ?1", statement)?;
        put(&cache, &db, "SELECT 2", db.conn.prepare("SELECT 2")?)?;
        put(&cache, &db, "SELECT 3", db.conn.prepare("SELECT 3")?)?;
        assert!(
            take(&cache, &db, "SELECT ?1")?.is_none(),
            "least recently used entry was evicted"
        );
        let (statement, _) = take(&cache, &db, "SELECT 2")?
            .ok_or_else(|| anyhow::anyhow!("second statement missing"))?;
        put(&cache, &db, "SELECT 2", statement)?;
        put(&cache, &db, "SELECT 4", db.conn.prepare("SELECT 4")?)?;
        assert!(
            take(&cache, &db, "SELECT 3")?.is_none(),
            "checkout and return refreshes recency"
        );
        assert!(take(&cache, &db, "SELECT 2")?.is_some());
        cache.clear()?;
        assert!(take(&cache, &db, "SELECT 4")?.is_none());
        let bytes = Cache {
            state: Mutex::default(),
            limits: Limits {
                entries: 3,
                sql_bytes: 16,
            },
        };
        put(&bytes, &db, "SELECT 2", db.conn.prepare("SELECT 2")?)?;
        put(&bytes, &db, "SELECT 3", db.conn.prepare("SELECT 3")?)?;
        put(
            &bytes,
            &db,
            "SELECT 12345",
            db.conn.prepare("SELECT 12345")?,
        )?;
        assert!(
            take(&bytes, &db, "SELECT 2")?.is_none() && take(&bytes, &db, "SELECT 3")?.is_none(),
            "SQL byte budget evicts while entry slots remain"
        );
        assert!(take(&bytes, &db, "SELECT 12345")?.is_some());
        Ok(())
    }

    // Kiln plan 01a18d12142c7789a40e959ccdf52bd1, step 2. Do: fill a cache at its own bounds with
    // TX_MAX + 1 statements, taking and returning the first before the last goes in. Expect: the
    // second-oldest evicted, the first kept, TX_MAX held (AC-T1.1.1; store.md, decision 34).
    #[test]
    fn a_full_cache_evicts_its_least_recently_used_statement() -> anyhow::Result<()> {
        let db = crate::db::Db::open_with(
            Path::new("lru-test.db"),
            Arc::new(amphora_engine::MemoryIO::new()),
        )?;
        let cache = Cache::default();
        let max = amphora_api::TX_MAX;
        for n in 0..max {
            let sql = format!("SELECT {n}");
            put(&cache, &db, &sql, db.conn.prepare(&sql)?)?;
        }
        let (first, _) = take(&cache, &db, "SELECT 0")?
            .ok_or_else(|| anyhow::anyhow!("the first statement is missing"))?;
        put(&cache, &db, "SELECT 0", first)?;
        let last = format!("SELECT {max}");
        put(&cache, &db, &last, db.conn.prepare(&last)?)?;
        assert_eq!(
            cache.locked()?.statements.len(),
            max,
            "the cache holds its bound"
        );
        assert!(
            take(&cache, &db, "SELECT 1")?.is_none(),
            "the least recently used, the second-oldest, went"
        );
        assert!(
            take(&cache, &db, "SELECT 0")?.is_some(),
            "the first, taken and returned, stayed"
        );
        assert!(take(&cache, &db, &last)?.is_some());
        Ok(())
    }

    #[test]
    fn mru_hot_slot_nested_checkout_eviction_and_schema_invalidation() -> anyhow::Result<()> {
        let db = crate::db::Db::open_with(
            Path::new("mru-cache-test.db"),
            Arc::new(amphora_engine::MemoryIO::new()),
        )?;
        db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")?;
        let cache = Cache {
            state: Mutex::default(),
            limits: Limits {
                entries: 2,
                sql_bytes: 128,
            },
        };
        // Populate MRU via take_for_conn / put_for_conn.
        let sql_a = "SELECT id FROM t WHERE id = ?1";
        let (gen1, miss) = cache.take_for_conn(sql_a, &db.conn)?;
        assert!(miss.is_none());
        assert_ne!(gen1, 0);
        let stmt_a = Box::new(db.conn.prepare(sql_a)?);
        cache.put_for_conn(sql_a, None, stmt_a, true, gen1, &db.conn)?;
        assert!(cache.locked()?.statements.mru.is_some());
        assert!(cache.locked()?.statements.index.is_empty());

        // Nested checkout of the same SQL while checked out must not hand out the in-use handle.
        let (gen2, outer) = cache.take_for_conn(sql_a, &db.conn)?;
        let outer = outer.ok_or_else(|| anyhow::anyhow!("MRU hit missing"))?;
        assert!(outer.validated);
        assert!(cache.take_for_conn(sql_a, &db.conn)?.1.is_none());
        let nested_stmt = Box::new(db.conn.prepare(sql_a)?);
        cache.put_for_conn(sql_a, None, nested_stmt, false, gen2, &db.conn)?;
        cache.put_for_conn(
            sql_a,
            Some((outer.text, outer.taken_epoch)),
            outer.statement,
            outer.validated,
            gen2,
            &db.conn,
        )?;
        assert_eq!(cache.locked()?.statements.len(), 1);
        let (_, back) = cache.take_for_conn(sql_a, &db.conn)?;
        let back = back.ok_or_else(|| anyhow::anyhow!("outer return missing"))?;
        assert!(back.validated);
        cache.put_for_conn(
            sql_a,
            Some((back.text, back.taken_epoch)),
            back.statement,
            back.validated,
            gen2,
            &db.conn,
        )?;

        // Demotion + exact LRU eviction across MRU and intrusive slab.
        let sql_b = "SELECT v FROM t WHERE id = ?1";
        let sql_c = "SELECT id, v FROM t WHERE id = ?1";
        cache.put_for_conn(
            sql_b,
            None,
            Box::new(db.conn.prepare(sql_b)?),
            false,
            gen2,
            &db.conn,
        )?;
        // O(1) epoch-matched MRU round-trip while older entries live in `index`.
        assert!(!cache.locked()?.statements.index.is_empty());
        let (_, hot_b) = cache.take_for_conn(sql_b, &db.conn)?;
        let hot_b = hot_b.ok_or_else(|| anyhow::anyhow!("MRU hit with populated index missing"))?;
        assert_ne!(hot_b.taken_epoch, 0);
        assert_eq!(cache.locked()?.epoch, hot_b.taken_epoch);
        cache.put_for_conn(
            sql_b,
            Some((hot_b.text, hot_b.taken_epoch)),
            hot_b.statement,
            hot_b.validated,
            gen2,
            &db.conn,
        )?;
        assert_eq!(cache.locked()?.statements.len(), 2);
        assert_eq!(cache.locked()?.statements.index.len(), 1);
        // Touch sql_a so sql_b becomes LRU and gets evicted by sql_c.
        let (_, hit_a) = cache.take_for_conn(sql_a, &db.conn)?;
        let hit_a = hit_a.ok_or_else(|| anyhow::anyhow!("slab hit missing"))?;
        cache.put_for_conn(
            sql_a,
            Some((hit_a.text, hit_a.taken_epoch)),
            hit_a.statement,
            hit_a.validated,
            gen2,
            &db.conn,
        )?;
        cache.put_for_conn(
            sql_c,
            None,
            Box::new(db.conn.prepare(sql_c)?),
            false,
            gen2,
            &db.conn,
        )?;
        assert_eq!(cache.locked()?.statements.len(), 2);
        assert!(cache.take_for_conn(sql_b, &db.conn)?.1.is_none());

        // DDL invalidates MRU + slab via connection schema_generation bump.
        db.exec("CREATE TABLE t2 (k INTEGER PRIMARY KEY)")?;
        assert_ne!(db.conn.local_schema_generation(), gen2);
        assert!(cache.take_for_conn(sql_c, &db.conn)?.1.is_none());
        assert!(cache.take_for_conn(sql_a, &db.conn)?.1.is_none());
        assert_eq!(cache.locked()?.statements.len(), 0);
        Ok(())
    }
}
