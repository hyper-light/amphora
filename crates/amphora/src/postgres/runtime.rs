//! The PostgreSQL 19 runtime the daemon runs its sessions on (docs/design/postgres.md): the
//! database, and either its standalone commit stack ([`Committer`] behind [`Coalescer`]) or its
//! dedicated `Versioned` Raft [`ReplicaHandle`] in replicated mode (`S2b`).

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use amphora_api::replication::{Durability, QuorumPolicy, ReplicaConfig};
use anyhow::{Context as _, anyhow};

use crate::memory::{Budget, StorageMemory};
use crate::postgres::coalesce::Coalescer;
use crate::postgres::execute::{Committer, Database};
use crate::replication::ReplicaHandle;

/// One server's PostgreSQL database and either its standalone commit stack or Raft replica handle.
pub struct PgRuntime {
    pub db: Arc<Database>,
    pub commits: Option<Committer>,
    pub coalescer: Option<Coalescer>,
    /// Dedicated Raft replica handle for `postgres.db` + `postgres-raft.log` when running in
    /// replicated cluster mode (`None` in standalone mode).
    pub replica: Option<ReplicaHandle>,
    /// Whether a session must take TLS before its startup.
    pub require_tls: bool,
}

/// Parameters for opening a Raft-replicated PostgreSQL 19 [`PgRuntime`].
pub(crate) struct ReplicatedPgOpen<'a> {
    pub path: &'a Path,
    pub log_path: &'a Path,
    pub config: ReplicaConfig,
    pub durability: Durability,
    pub policy: QuorumPolicy,
    pub budget: &'a Arc<Budget>,
    pub require_tls: bool,
    pub deadline: Duration,
    pub until: Instant,
}

impl PgRuntime {
    /// Opens a standalone PostgreSQL database at `path`, its memory charged to `budget`, with a
    /// commit stack sized for `session_limit` sessions.
    pub fn open(
        path: &Path,
        budget: &Arc<Budget>,
        session_limit: usize,
        require_tls: bool,
    ) -> anyhow::Result<Self> {
        let path_str = path
            .to_str()
            .ok_or_else(|| anyhow!("non-UTF-8 postgres database path {}", path.display()))?;
        let db = Arc::new(
            Database::open(path_str, Arc::new(StorageMemory(Arc::clone(budget))))
                .with_context(|| format!("opening postgres database {}", path.display()))?,
        );
        let commits = Committer::new(session_limit);
        let coalescer = Coalescer::new(&db, commits.clone(), Arc::clone(budget), session_limit);
        Ok(Self {
            db,
            commits: Some(commits),
            coalescer: Some(coalescer),
            replica: None,
            require_tls,
        })
    }

    /// Opens a Raft-replicated PostgreSQL 19 database at `open.path` (`postgres.db`) +
    /// `open.log_path` (`postgres-raft.log`) on the unified `Versioned` Raft `Machine`.
    pub(crate) fn open_replicated(open: ReplicatedPgOpen<'_>) -> anyhow::Result<Self> {
        let descriptor = crate::descriptors::process()
            .map_err(|e| anyhow!("postgres replica descriptor budget: {e}"))?
            .take("open descriptors", 1)
            .map_err(|e| anyhow!("postgres replica descriptor budget: {e}"))?;
        let lock_file = crate::database::exclusive_file(open.path)
            .map_err(|e| anyhow!("locking postgres database {}: {e}", open.path.display()))?;
        let lease = crate::database::Owned::new(Arc::new(lock_file), descriptor, None);
        let replica =
            crate::database::replicated::start_postgres(crate::database::replicated::ReplicaOpen {
                path: open.path,
                log_path: open.log_path,
                config: open.config,
                durability: open.durability,
                policy: open.policy,
                lease,
                until: open.until,
            })
            .map_err(|e| anyhow!("starting replicated postgres group: {e}"))?;
        let db = Arc::new(
            Database::from_replicated(
                replica.clone(),
                open.deadline,
                Arc::new(StorageMemory(Arc::clone(open.budget))),
            )
            .with_context(|| {
                format!(
                    "opening replicated postgres database {}",
                    open.path.display()
                )
            })?,
        );
        Ok(Self {
            db,
            commits: None,
            coalescer: None,
            replica: Some(replica),
            require_tls: open.require_tls,
        })
    }
}
