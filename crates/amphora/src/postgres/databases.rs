//! Node-side PostgreSQL database registry and RAII session binding (`R48 §4.2`).
//!
//! [`PgDatabases`] replaces a single node-wide [`PgRuntime`] with a unified registry for both
//! standalone and replicated modes: `control` (`postgres`, `GroupId(1)`) is held directly without
//! map indirection, `catalog` holds the latest committed [`PgCatalog`] snapshot read once at login
//! and on `pg_database` queries, `open` tracks hosted database groups on this node, and
//! `shared_log` owns the node-shared multi-group `postgres-raft.log` (dropped last, after all
//! open replicas release their group handles).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use crate::database::replicated::SharedPgLog;
use crate::postgres::catalog::{CANNOT_CONNECT_NOW, DatabaseRow, PgCatalog};
use crate::postgres::host::{DatabaseOpDone, run_create_database, run_drop_database};
use crate::postgres::runtime::{PgRuntime, ReplicatedPgOpen};
use crate::postgres::wire::{PgError, SqlState};
use crate::replication::ReplicaHandle;
use crate::reshard::{GroupId, NodeId};

/// One hosted PostgreSQL database on this node: its catalog row, its home [`PgRuntime`], and an
/// exact atomic count of live client sessions bound to it (`R48 §4.2`).
pub struct PgDatabase {
    pub row: Arc<DatabaseRow>,
    pub home: PgRuntime,
    sessions: AtomicUsize,
    /// Set when `DROP DATABASE ... WITH (FORCE)` or isolated group failure retires this runtime so
    /// already-bound sessions immediately terminate cleanly (`57P01` / `57P03`).
    evicted: AtomicBool,
}

impl PgDatabase {
    /// Wraps a database row and its opened home [`PgRuntime`] with zero live sessions.
    #[must_use]
    pub fn new(row: Arc<DatabaseRow>, home: PgRuntime) -> Arc<Self> {
        Arc::new(Self {
            row,
            home,
            sessions: AtomicUsize::new(0),
            evicted: AtomicBool::new(false),
        })
    }

    /// Marks this database handle evicted so active sessions fail closed on their next statement.
    pub fn evict(&self) {
        self.evicted.store(true, Ordering::Release);
    }

    /// Returns `true` once this database was force-dropped or evicted due to an isolated failure.
    #[must_use]
    pub fn is_evicted(&self) -> bool {
        self.evicted.load(Ordering::Acquire)
    }

    /// The catalog row describing this database.
    #[must_use]
    pub fn row(&self) -> &Arc<DatabaseRow> {
        &self.row
    }

    /// The home [`PgRuntime`] serving this database's catalog, sequences, and unsplit tables.
    #[must_use]
    pub fn home(&self) -> &PgRuntime {
        &self.home
    }

    /// Exact count of currently bound client sessions (`DROP DATABASE` checks this in `W48A-3`).
    #[must_use]
    pub fn sessions(&self) -> usize {
        self.sessions.load(Ordering::Acquire)
    }

    /// Binds one client session to this database, returning an RAII [`DatabaseTarget`] guard.
    #[must_use]
    pub fn bind(self: &Arc<Self>) -> DatabaseTarget {
        let _ = self
            .sessions
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                Some(n.saturating_add(1))
            });
        DatabaseTarget {
            db: Arc::clone(self),
        }
    }
}

/// RAII session handle bound once at login (`R48 §4.2`).
///
/// Increments [`PgDatabase::sessions`] on bind and decrements it on [`Drop`] so disconnects and
/// unwinds never leak live session counts.
pub struct DatabaseTarget {
    db: Arc<PgDatabase>,
}

impl DatabaseTarget {
    /// The hosted [`PgDatabase`] this session is bound to.
    #[must_use]
    pub fn database(&self) -> &Arc<PgDatabase> {
        &self.db
    }

    /// Canonical database name returned by `current_database()`.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.db.row.name
    }

    /// The catalog row for this session's database.
    #[must_use]
    pub fn row(&self) -> &Arc<DatabaseRow> {
        &self.db.row
    }

    /// The home [`PgRuntime`] for this session's database.
    #[must_use]
    pub fn home(&self) -> &PgRuntime {
        &self.db.home
    }
}

impl Drop for DatabaseTarget {
    fn drop(&mut self) {
        let _ = self
            .db
            .sessions
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                Some(n.saturating_sub(1))
            });
    }
}

struct DatabaseOpSlot {
    result: Option<Result<DatabaseOpDone, PgError>>,
    waker: Option<Waker>,
}

/// Non-blocking async waiter for an off-shard `CREATE DATABASE` or `DROP DATABASE` operation
/// (`event-driven`: wakes the session's `Waker` on completion without blocking any `hyper-rt` shard).
pub(crate) struct DatabaseOpWaiter {
    slot: Arc<Mutex<DatabaseOpSlot>>,
}

impl DatabaseOpWaiter {
    fn spawn(
        work: impl FnOnce() -> Result<DatabaseOpDone, PgError> + Send + 'static,
    ) -> Result<Self, PgError> {
        let slot = Arc::new(Mutex::new(DatabaseOpSlot {
            result: None,
            waker: None,
        }));
        let worker_slot = Arc::clone(&slot);
        std::thread::Builder::new()
            .name("amphora.pg-db-op".into())
            .spawn(move || {
                let res = work();
                let waker = {
                    let mut guard = worker_slot.lock().unwrap_or_else(PoisonError::into_inner);
                    guard.result = Some(res);
                    guard.waker.take()
                };
                if let Some(waker) = waker {
                    waker.wake();
                }
            })
            .map_err(|err| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    format!("spawning database operation worker: {err}"),
                )
            })?;
        Ok(Self { slot })
    }

    pub(crate) fn poll(&self, cx: &mut Context<'_>) -> Poll<Result<DatabaseOpDone, PgError>> {
        let mut guard = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(res) = guard.result.take() {
            return Poll::Ready(res);
        }
        guard.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// Node-wide PostgreSQL database registry (`R48 §4.2`): one unified path for standalone and
/// replicated modes across TCP, UDS, and `--pg-shm`.
pub struct PgDatabases {
    /// Control database (`postgres`, `GroupId(1)`), held directly without map lookup.
    control: Arc<PgDatabase>,
    /// Latest committed catalog snapshot (read once per login and on `pg_database` queries).
    catalog: RwLock<Arc<PgCatalog>>,
    /// Event-driven change notification for waiters on `catalog` or `open` state (`CREATE`/`DROP`).
    catalog_changed: (Mutex<u64>, Condvar),
    /// All databases open on this node, indexed by home [`GroupId`].
    open: RwLock<BTreeMap<GroupId, Arc<PgDatabase>>>,
    /// Serializes standalone `__amphora_pg_databases` commits.
    standalone_catalog_lock: Mutex<()>,
    /// Default preferred leader stored on newly created rows (`W48A-4` overrides via rebalance).
    default_lead: NodeId,
    /// Local node identity (`NodeId(1)` in standalone mode).
    node_id: NodeId,
    /// Deadline used for control-group consensus & lifecycle waits.
    deadline: Duration,
    /// Event-driven wake bell into the dedicated [`crate::postgres::host::GroupHost`] thread.
    host_wake: RwLock<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Cumulative non-control group failures drained and isolated by [`GroupHost`].
    isolated_failures_drained: AtomicU64,
    /// Shared multi-group `postgres-raft.log` in replicated mode (`None` in standalone mode).
    /// Declared last so `control` and `open` release their group handles before the log closes.
    shared_log: Option<SharedPgLog>,
}

impl PgDatabases {
    /// Creates a standalone registry holding only the `postgres` control database.
    #[must_use]
    pub fn standalone(runtime: PgRuntime) -> Arc<Self> {
        Self::new_inner(NodeId(1), NodeId(1), Duration::from_secs(30), runtime, None)
    }

    /// Opens the replicated `postgres` control database (`GroupId(1)`) on the node's shared
    /// multi-group `postgres-raft.log` and wraps both in [`PgDatabases`].
    pub(crate) fn open_replicated(open: ReplicatedPgOpen<'_>) -> anyhow::Result<Arc<Self>> {
        let node_id = NodeId(open.config.node_id);
        let deadline = open.deadline;
        let lead = NodeId(
            open.config
                .voters
                .first()
                .copied()
                .unwrap_or(open.config.node_id),
        );
        let (runtime, shared_log) = PgRuntime::open_replicated(open)?;
        Ok(Self::new_inner(
            lead,
            node_id,
            deadline,
            runtime,
            Some(shared_log),
        ))
    }

    fn new_inner(
        lead: NodeId,
        node_id: NodeId,
        deadline: Duration,
        runtime: PgRuntime,
        shared_log: Option<SharedPgLog>,
    ) -> Arc<Self> {
        let catalog = Arc::new(PgCatalog::initial(lead));
        let control_row = catalog
            .databases
            .values()
            .next()
            .cloned()
            .unwrap_or_else(|| Arc::new(DatabaseRow::control(lead)));
        let control = PgDatabase::new(Arc::clone(&control_row), runtime);
        let mut open = BTreeMap::new();
        open.insert(control_row.home, Arc::clone(&control));
        Arc::new(Self {
            control,
            catalog: RwLock::new(catalog),
            catalog_changed: (Mutex::new(0), Condvar::new()),
            open: RwLock::new(open),
            standalone_catalog_lock: Mutex::new(()),
            default_lead: lead,
            node_id,
            deadline,
            host_wake: RwLock::new(None),
            isolated_failures_drained: AtomicU64::new(0),
            shared_log,
        })
    }

    /// Direct reference to the `postgres` control database (`GroupId(1)`).
    #[must_use]
    pub fn control(&self) -> &Arc<PgDatabase> {
        &self.control
    }

    /// Default preferred leader node ID for new databases.
    #[must_use]
    pub(crate) fn default_lead(&self) -> NodeId {
        self.default_lead
    }

    /// Local node ID (`NodeId(1)` in standalone mode).
    #[must_use]
    pub(crate) fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Shared multi-group `postgres-raft.log` in replicated mode (`None` in standalone mode).
    #[must_use]
    pub(crate) fn shared_log(&self) -> Option<&SharedPgLog> {
        self.shared_log.as_ref()
    }

    /// All group IDs persisted in the shared `postgres-raft.log` (empty in standalone mode).
    pub fn shared_log_groups(&self) -> Result<Vec<GroupId>, amphora_api::Refusal> {
        match &self.shared_log {
            Some(log) => log.groups(),
            None => Ok(Vec::new()),
        }
    }

    /// Serializes standalone `__amphora_pg_databases` transactions.
    pub(crate) fn lock_standalone_catalog(&self) -> MutexGuard<'_, ()> {
        self.standalone_catalog_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Attaches the dedicated `GroupHost` event-driven wakeup callback.
    pub(crate) fn set_host_wake(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        *self
            .host_wake
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(wake);
    }

    /// Clears the `GroupHost` wakeup callback on shutdown.
    pub(crate) fn clear_host_wake(&self) {
        *self
            .host_wake
            .write()
            .unwrap_or_else(PoisonError::into_inner) = None;
    }

    /// Whether a live [`crate::postgres::host::GroupHost`] is attached to this registry.
    #[must_use]
    pub(crate) fn has_host(&self) -> bool {
        self.host_wake
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /// Rings `GroupHost` event-driven (`ZERO` polling).
    pub(crate) fn wake_host(&self) {
        let cb = self
            .host_wake
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(cb) = cb {
            cb();
        }
    }

    fn notify_catalog_waiters(&self) {
        let (lock, cv) = &self.catalog_changed;
        let mut seq = lock.lock().unwrap_or_else(PoisonError::into_inner);
        *seq = seq.wrapping_add(1);
        cv.notify_all();
    }

    /// Event-driven wait on [`PgCatalog`] and open-group updates bounded strictly by `until`.
    pub(crate) fn wait_catalog_until<T>(
        &self,
        until: Instant,
        mut check: impl FnMut(&PgCatalog) -> Option<Result<T, PgError>>,
    ) -> Result<T, PgError> {
        let (lock, cv) = &self.catalog_changed;
        let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            let snap = self.catalog();
            if let Some(done) = check(&snap) {
                return done;
            }
            let now = Instant::now();
            let Some(remaining) = until.checked_duration_since(now) else {
                return Err(PgError::error(
                    SqlState::new("57014"),
                    "timed out waiting for database lifecycle transition",
                ));
            };
            if remaining.is_zero() {
                return Err(PgError::error(
                    SqlState::new("57014"),
                    "timed out waiting for database lifecycle transition",
                ));
            }
            let (next_guard, _) = cv
                .wait_timeout(guard, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            guard = next_guard;
        }
    }

    /// Returns an immutable snapshot of the current [`PgCatalog`].
    #[must_use]
    pub fn catalog(&self) -> Arc<PgCatalog> {
        Arc::clone(&self.catalog.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Replaces the live [`PgCatalog`] snapshot and notifies any waiting `CREATE`/`DROP` sessions.
    pub fn set_catalog(&self, catalog: Arc<PgCatalog>) {
        *self.catalog.write().unwrap_or_else(PoisonError::into_inner) = catalog;
        self.notify_catalog_waiters();
    }

    /// Registers an opened database group on this node and notifies waiters.
    pub fn register_open(&self, db: Arc<PgDatabase>) {
        self.open
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(db.row.home, db);
        self.notify_catalog_waiters();
    }

    /// Removes `group` from the live open map (never removes the control group).
    pub fn unregister_open(&self, group: GroupId) {
        if group == self.control.row.home {
            return;
        }
        self.open
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&group);
        self.notify_catalog_waiters();
    }

    /// Marks non-control `group` unavailable (`57P03` on new logins, `57P01` on existing sessions)
    /// without affecting the control database or any other hosted database (`R48 §4.2`).
    pub fn mark_group_unavailable(&self, group: GroupId) {
        if group == self.control.row.home {
            return;
        }
        let removed = self
            .open
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&group);
        if let Some(db) = removed {
            db.evict();
        }
        self.notify_catalog_waiters();
    }

    /// Records that [`crate::postgres::host::GroupHost`] finished draining an isolated non-control
    /// group failure (`R48 §4.2`), returning the cumulative count and waking catalog waiters.
    pub(crate) fn record_isolated_failure_drained(&self) -> u64 {
        let count = self
            .isolated_failures_drained
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1);
        self.notify_catalog_waiters();
        count
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn isolated_failures_drained(&self) -> u64 {
        self.isolated_failures_drained.load(Ordering::Acquire)
    }

    /// Returns `true` when `group` is currently open on this node.
    #[must_use]
    pub fn is_group_open(&self, group: GroupId) -> bool {
        if group == self.control.row.home {
            return true;
        }
        self.open
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&group)
    }

    /// Returns the open [`PgDatabase`] handle for `group` when currently hosted on this node.
    #[must_use]
    pub fn open_database(&self, group: GroupId) -> Option<Arc<PgDatabase>> {
        if group == self.control.row.home {
            return Some(Arc::clone(&self.control));
        }
        self.open
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&group)
            .cloned()
    }

    /// All open non-control database Raft replica handles (`GroupId(2+)`) for graceful shutdown
    /// settling (`Daemon::shutdown`).
    #[must_use]
    pub(crate) fn open_user_replicas(&self) -> Vec<(GroupId, ReplicaHandle)> {
        self.open
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter_map(|(&group, db)| {
                if group == self.control.row.home {
                    None
                } else {
                    db.home().replica.clone().map(|rep| (group, rep))
                }
            })
            .collect()
    }

    /// Spawns a non-blocking `CREATE DATABASE` operation running off the `hyper-rt` shard.
    pub(crate) fn start_create_database(
        self: &Arc<Self>,
        name: String,
        owner: String,
    ) -> Result<DatabaseOpWaiter, PgError> {
        if !self.has_host() {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "CREATE DATABASE requires a running database host",
            ));
        }
        let dbs = Arc::clone(self);
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        DatabaseOpWaiter::spawn(move || run_create_database(&dbs, &name, &owner, until))
    }

    /// Spawns a non-blocking `DROP DATABASE` operation running off the `hyper-rt` shard.
    pub(crate) fn start_drop_database(
        self: &Arc<Self>,
        name: String,
        session_db: String,
        missing_ok: bool,
        force: bool,
    ) -> Result<DatabaseOpWaiter, PgError> {
        if !self.has_host() {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "DROP DATABASE requires a running database host",
            ));
        }
        let dbs = Arc::clone(self);
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        DatabaseOpWaiter::spawn(move || {
            run_drop_database(&dbs, &name, &session_db, missing_ok, force, until)
        })
    }

    /// Block-derived multi-group capacity of the shared `postgres-raft.log` in replicated mode
    /// (`None` in standalone mode).
    #[must_use]
    pub fn shared_log_capacity(&self) -> Option<usize> {
        self.shared_log.as_ref().map(SharedPgLog::max_groups)
    }

    /// Live session count for `group` (zero if not open).
    #[must_use]
    pub fn sessions_for(&self, group: GroupId) -> usize {
        if group == self.control.row.home {
            return self.control.sessions();
        }
        self.open
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&group)
            .map_or(0, |db| db.sessions())
    }

    /// Resolves `(database, user)` once at login and binds an RAII [`DatabaseTarget`] (`R48 §4.2`).
    ///
    /// - Exact database match first, else role-name default resolves to `"postgres"`, else `3D000`.
    /// - Non-`Ready` (`Creating` / `Dropping`) or not-yet-open groups refuse `57P03`.
    /// - Control database (`postgres`, `GroupId(1)`) binds `self.control` directly without taking
    ///   the `open` map lock.
    pub fn bind_login(&self, database: &str, user: &str) -> Result<DatabaseTarget, PgError> {
        let catalog = self.catalog();
        let row = catalog
            .resolve_login(database, user)
            .map_err(|refusal| refusal.to_pg_error())?;
        if row.home == self.control.row.home {
            return Ok(self.control.bind());
        }
        let open = self
            .open
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&row.home)
            .cloned();
        match open {
            Some(db) if !db.is_evicted() => Ok(db.bind()),
            Some(_) | None => Err(PgError::fatal(
                CANNOT_CONNECT_NOW,
                format!("database \"{}\" is not open on this node yet", row.name),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres::catalog::{DatabaseState, POSTGRES_DB_NAME, RangeMap};
    use crate::postgres::wire::{Severity, SqlState};

    fn standalone_runtime(dir: &std::path::Path, name: &str) -> PgRuntime {
        let budget = crate::memory::process();
        PgRuntime::open(&dir.join(name), &budget, 4, false).unwrap()
    }

    #[test]
    fn w48a_1_databases_bind_login_and_raii_session_refcount() {
        let dir = tempfile::tempdir().unwrap();
        let dbs = PgDatabases::standalone(standalone_runtime(dir.path(), "postgres.db"));
        assert_eq!(dbs.control().sessions(), 0);

        // Exact match + role fallback both bind `postgres` and track exact live session count.
        let t1 = dbs.bind_login("postgres", "alice").unwrap();
        assert_eq!(t1.name(), POSTGRES_DB_NAME);
        assert_eq!(dbs.control().sessions(), 1);

        let t2 = dbs.bind_login("alice", "alice").unwrap();
        assert_eq!(t2.name(), POSTGRES_DB_NAME);
        assert_eq!(dbs.control().sessions(), 2);

        // Dropping a target (including during unwind) decrements back cleanly with zero leak.
        let unwind_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let t3 = dbs.bind_login("postgres", "bob").unwrap();
            assert_eq!(dbs.control().sessions(), 3);
            let _hold = t3;
            panic!("simulated session abort");
        }));
        assert!(unwind_res.is_err());
        assert_eq!(dbs.control().sessions(), 2);

        drop(t1);
        assert_eq!(dbs.control().sessions(), 1);
        drop(t2);
        assert_eq!(dbs.control().sessions(), 0);
    }

    #[test]
    fn w48a_1_databases_bind_login_routes_second_database_and_refuses_3d000_57p03() {
        let dir = tempfile::tempdir().unwrap();
        let dbs = PgDatabases::standalone(standalone_runtime(dir.path(), "postgres.db"));

        // Unknown DB -> 3D000.
        let err = dbs.bind_login("ghost", "alice").err().unwrap();
        assert_eq!(err.severity, Severity::Fatal);
        assert_eq!(err.code, SqlState::INVALID_CATALOG_NAME);

        // Add `app` (Ready, not yet open -> 57P03), `making` (Creating -> 57P03), `leaving`
        // (Dropping -> 57P03) to catalog snapshot.
        let mut next = (*dbs.catalog()).clone();
        next.epoch = 1;
        let app_row = Arc::new(DatabaseRow {
            oid: 16384,
            name: "app".to_owned(),
            owner: "alice".to_owned(),
            state: DatabaseState::Ready,
            home: GroupId(2),
            lead: NodeId(1),
            ranges: RangeMap::default(),
        });
        next.databases
            .insert("app".to_owned(), Arc::clone(&app_row));
        next.databases.insert(
            "making".to_owned(),
            Arc::new(DatabaseRow {
                oid: 16385,
                name: "making".to_owned(),
                owner: "alice".to_owned(),
                state: DatabaseState::Creating { op: 1 },
                home: GroupId(3),
                lead: NodeId(1),
                ranges: RangeMap::default(),
            }),
        );
        next.databases.insert(
            "leaving".to_owned(),
            Arc::new(DatabaseRow {
                oid: 16386,
                name: "leaving".to_owned(),
                owner: "alice".to_owned(),
                state: DatabaseState::Dropping {
                    op: 2,
                    force: false,
                },
                home: GroupId(4),
                lead: NodeId(1),
                ranges: RangeMap::default(),
            }),
        );
        dbs.set_catalog(Arc::new(next));

        assert_eq!(
            dbs.bind_login("app", "alice").err().unwrap().code,
            CANNOT_CONNECT_NOW
        );
        assert_eq!(
            dbs.bind_login("making", "alice").err().unwrap().code,
            CANNOT_CONNECT_NOW
        );
        assert_eq!(
            dbs.bind_login("leaving", "alice").err().unwrap().code,
            CANNOT_CONNECT_NOW
        );

        // Once Group 2 is registered open, `app` binds cleanly with its own session counter.
        let app_db = PgDatabase::new(app_row, standalone_runtime(dir.path(), "app.db"));
        dbs.register_open(app_db);
        let bound = dbs.bind_login("app", "alice").unwrap();
        assert_eq!(bound.name(), "app");
        assert_eq!(dbs.sessions_for(GroupId(2)), 1);
        assert_eq!(dbs.sessions_for(GroupId(1)), 0);
        drop(bound);
        assert_eq!(dbs.sessions_for(GroupId(2)), 0);
    }
}
