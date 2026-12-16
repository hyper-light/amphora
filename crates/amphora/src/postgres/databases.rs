//! Node-side PostgreSQL database registry and RAII session binding (`R48 §4.2`).
//!
//! [`PgDatabases`] replaces a single node-wide [`PgRuntime`] with a unified registry for both
//! standalone and replicated modes: `control` (`postgres`, `GroupId(1)`) is held directly without
//! map indirection, `catalog` holds the latest committed [`PgCatalog`] snapshot read once at login
//! and on `pg_database` queries, `open` tracks hosted database groups on this node, and
//! `shared_log` owns the node-shared multi-group `postgres-raft.log` (dropped last, after all
//! open replicas release their group handles).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use crate::database::replicated::SharedPgLog;
use crate::postgres::catalog::{CANNOT_CONNECT_NOW, DatabaseRow, PgCatalog};
use crate::postgres::runtime::{PgRuntime, ReplicatedPgOpen};
use crate::postgres::wire::PgError;
use crate::reshard::{GroupId, NodeId};

/// One hosted PostgreSQL database on this node: its catalog row, its home [`PgRuntime`], and an
/// exact atomic count of live client sessions bound to it (`R48 §4.2`).
pub struct PgDatabase {
    pub row: Arc<DatabaseRow>,
    pub home: PgRuntime,
    sessions: AtomicUsize,
}

impl PgDatabase {
    /// Wraps a database row and its opened home [`PgRuntime`] with zero live sessions.
    #[must_use]
    pub fn new(row: Arc<DatabaseRow>, home: PgRuntime) -> Arc<Self> {
        Arc::new(Self {
            row,
            home,
            sessions: AtomicUsize::new(0),
        })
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

/// Node-wide PostgreSQL database registry (`R48 §4.2`): one unified path for standalone and
/// replicated modes across TCP, UDS, and `--pg-shm`.
pub struct PgDatabases {
    /// Control database (`postgres`, `GroupId(1)`), held directly without map lookup.
    control: Arc<PgDatabase>,
    /// Latest committed catalog snapshot (read once per login and on `pg_database` queries).
    catalog: RwLock<Arc<PgCatalog>>,
    /// All databases open on this node, indexed by home [`GroupId`].
    open: RwLock<BTreeMap<GroupId, Arc<PgDatabase>>>,
    /// Shared multi-group `postgres-raft.log` in replicated mode (`None` in standalone mode).
    /// Declared last so `control` and `open` release their group handles before the log closes.
    shared_log: Option<SharedPgLog>,
}

impl PgDatabases {
    /// Creates a standalone registry holding only the `postgres` control database.
    #[must_use]
    pub fn standalone(runtime: PgRuntime) -> Arc<Self> {
        Self::new_inner(NodeId(1), runtime, None)
    }

    /// Creates a replicated registry holding the `postgres` control database (`GroupId(1)`) and
    /// owning the node's shared multi-group `postgres-raft.log`.
    #[must_use]
    pub(crate) fn replicated(
        lead: NodeId,
        runtime: PgRuntime,
        shared_log: SharedPgLog,
    ) -> Arc<Self> {
        Self::new_inner(lead, runtime, Some(shared_log))
    }

    /// Opens the replicated `postgres` control database (`GroupId(1)`) on the node's shared
    /// multi-group `postgres-raft.log` and wraps both in [`PgDatabases`].
    pub(crate) fn open_replicated(open: ReplicatedPgOpen<'_>) -> anyhow::Result<Arc<Self>> {
        let lead = NodeId(
            open.config
                .voters
                .first()
                .copied()
                .unwrap_or(open.config.node_id),
        );
        let (runtime, shared_log) = PgRuntime::open_replicated(open)?;
        Ok(Self::replicated(lead, runtime, shared_log))
    }

    fn new_inner(lead: NodeId, runtime: PgRuntime, shared_log: Option<SharedPgLog>) -> Arc<Self> {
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
            open: RwLock::new(open),
            shared_log,
        })
    }

    /// Direct reference to the `postgres` control database (`GroupId(1)`).
    #[must_use]
    pub fn control(&self) -> &Arc<PgDatabase> {
        &self.control
    }

    /// Returns an immutable snapshot of the current [`PgCatalog`].
    #[must_use]
    pub fn catalog(&self) -> Arc<PgCatalog> {
        Arc::clone(&self.catalog.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Replaces the live [`PgCatalog`] snapshot (used by control-group catalog apply in `W48A-3`
    /// and tests).
    pub fn set_catalog(&self, catalog: Arc<PgCatalog>) {
        *self.catalog.write().unwrap_or_else(PoisonError::into_inner) = catalog;
    }

    /// Registers an opened database group on this node (used by group host in `W48A-3` and tests).
    pub fn register_open(&self, db: Arc<PgDatabase>) {
        self.open
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(db.row.home, db);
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
            Some(db) => Ok(db.bind()),
            None => Err(PgError::fatal(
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
