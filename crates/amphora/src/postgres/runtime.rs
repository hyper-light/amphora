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

    /// Opens a Raft-replicated PostgreSQL 19 database at `path` (`postgres.db`) + `log_path`
    /// (`postgres-raft.log`) on the unified `Versioned` Raft `Machine`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_replicated(
        path: &Path,
        log_path: &Path,
        config: ReplicaConfig,
        durability: Durability,
        policy: QuorumPolicy,
        budget: &Arc<Budget>,
        require_tls: bool,
        deadline: Duration,
        until: Instant,
    ) -> anyhow::Result<Self> {
        let descriptor = crate::descriptors::process()
            .map_err(|e| anyhow!("postgres replica descriptor budget: {e}"))?
            .take("open descriptors", 1)
            .map_err(|e| anyhow!("postgres replica descriptor budget: {e}"))?;
        let lock_file = crate::database::exclusive_file(path)
            .map_err(|e| anyhow!("locking postgres database {}: {e}", path.display()))?;
        let lease = crate::database::Owned::new(Arc::new(lock_file), descriptor, None);
        let replica = crate::database::replicated::start_postgres(
            path, log_path, config, durability, policy, lease, until,
        )
        .map_err(|e| anyhow!("starting replicated postgres group: {e}"))?;
        let db = Arc::new(
            Database::from_replicated(
                replica.clone(),
                deadline,
                Arc::new(StorageMemory(Arc::clone(budget))),
            )
            .with_context(|| format!("opening replicated postgres database {}", path.display()))?,
        );
        Ok(Self {
            db,
            commits: None,
            coalescer: None,
            replica: Some(replica),
            require_tls,
        })
    }
}
