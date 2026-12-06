//! The PostgreSQL 19 runtime the daemon runs its sessions on (docs/design/postgres.md): the
//! database, and the commit stack every session shares, [`Committer`] behind [`Coalescer`].
//! `amphora postgres` builds the same stack itself in [`crate::postgres::listener`].

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context as _, anyhow};

use crate::memory::{Budget, StorageMemory};
use crate::postgres::coalesce::Coalescer;
use crate::postgres::execute::{Committer, Database};

/// One server's PostgreSQL database and the commit stack its sessions share.
pub struct PgRuntime {
    pub db: Arc<Database>,
    pub commits: Committer,
    pub coalescer: Coalescer,
    /// Whether a session must take TLS before its startup.
    pub require_tls: bool,
}

impl PgRuntime {
    /// Opens the database at `path`, its memory charged to `budget`, with a commit stack sized
    /// for `session_limit` sessions.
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
            commits,
            coalescer,
            require_tls,
        })
    }
}
