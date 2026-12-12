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

/// Probes whether a legacy Store database file (`<db>`, `-wal`, `-wal2`) is populated or a
/// dangling symlink, matching `Database::owner`'s `check_no_legacy_store_db` boundary check.
fn probe_populated_legacy_file(candidate: &Path) -> anyhow::Result<bool> {
    match std::fs::symlink_metadata(candidate) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(anyhow!(
            "checking legacy database file {}: {err}",
            candidate.display(),
        )),
        Ok(lmeta) if lmeta.file_type().is_symlink() => match std::fs::metadata(candidate) {
            Ok(meta) => Ok(meta.is_dir() || meta.len() > 0),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Err(anyhow!(
                "{} is a dangling symlink; refusing to open {}",
                candidate.display(),
                candidate.display(),
            )),
            Err(err) => Err(anyhow!(
                "checking legacy database file {}: {err}",
                candidate.display(),
            )),
        },
        Ok(lmeta) => Ok(lmeta.is_dir() || lmeta.len() > 0),
    }
}

/// Validates a replicated group's database path (`state.db` or `postgres.db`) before any lock,
/// secret, Raft log, or sibling storage directory is created. Resolves symlinks cleanly without
/// creating missing parents so standalone versioned directories, dangling symlinks, ambiguous
/// canonical-vs-raw `-versioned` directories, and populated legacy Store files fail closed before
/// touching disk (`REV-L114-L116` Blocker #4).
pub(crate) fn validate_replicated_storage(
    raw_path: &Path,
    log_path: &Path,
    has_bootstrap: bool,
    check_legacy_store: bool,
) -> anyhow::Result<()> {
    let resolved = crate::database::resolved_path(raw_path)
        .map_err(|e| anyhow!("resolving {}: {e}", raw_path.display()))?;
    match crate::database::probe_versioned_paths(&resolved, raw_path) {
        crate::database::VersionedPathProbe::Absent => {
            if check_legacy_store {
                let [resolved_wal, resolved_wal2] = crate::db::log_paths(&resolved);
                let [raw_wal, raw_wal2] = crate::db::log_paths(raw_path);
                for candidate in [
                    resolved.as_path(),
                    resolved_wal.as_path(),
                    resolved_wal2.as_path(),
                    raw_path,
                    raw_wal.as_path(),
                    raw_wal2.as_path(),
                ] {
                    if probe_populated_legacy_file(candidate)? {
                        return Err(anyhow!(
                            "{} already exists as legacy Store storage (without {}); a replicated group serves versioned storage only and refuses to shadow an existing legacy database",
                            candidate.display(),
                            crate::database::versioned_dir_of(&resolved).display(),
                        ));
                    }
                }
            }
            Ok(())
        }
        crate::database::VersionedPathProbe::Present {
            db_path,
            versioned_dir,
        } => {
            if has_bootstrap {
                return Ok(());
            }
            let allow_replicated = match std::fs::symlink_metadata(log_path) {
                Ok(meta) if meta.file_type().is_symlink() && !log_path.exists() => {
                    return Err(anyhow!(
                        "{} is a dangling symlink; refusing to open {}",
                        log_path.display(),
                        db_path.display(),
                    ));
                }
                Ok(_) => true,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    crate::replication::bootstrap::is_replica_unleased(&db_path).map_err(|e| {
                        anyhow!("checking replica marker {}: {e}", db_path.display())
                    })?
                }
                Err(err) => {
                    return Err(anyhow!(
                        "checking replica log {}: {err}",
                        log_path.display()
                    ));
                }
            };
            if !allow_replicated {
                return Err(anyhow!(
                    "{} uses standalone versioned storage ({}) without an existing Raft log or bootstrap declaration; a replicated group refuses to adopt it",
                    db_path.display(),
                    versioned_dir.display(),
                ));
            }
            Ok(())
        }
        crate::database::VersionedPathProbe::Ambiguous {
            canonical_dir,
            raw_dir,
        } => Err(anyhow!(
            "{} resolves to two distinct versioned storage directories ({} and {})",
            raw_path.display(),
            canonical_dir.display(),
            raw_dir.display(),
        )),
        crate::database::VersionedPathProbe::DanglingSymlink { versioned_dir } => Err(anyhow!(
            "{} is a dangling symlink; refusing to open {}",
            versioned_dir.display(),
            raw_path.display(),
        )),
        crate::database::VersionedPathProbe::Error { versioned_dir, err } => {
            Err(anyhow!("probing {}: {err}", versioned_dir.display()))
        }
    }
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
    /// A standalone database's versioned storage at `open.path`, with no replication log beside it
    /// and no first image declared, is refused before anything is made, as
    /// `Database::open_replicated` refuses it (`database.rs`, the versioned path probe).
    pub(crate) fn open_replicated(open: ReplicatedPgOpen<'_>) -> anyhow::Result<Self> {
        validate_replicated_storage(
            open.path,
            open.log_path,
            open.config.bootstrap.is_some(),
            false,
        )?;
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
