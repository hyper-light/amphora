//! The PostgreSQL 19 runtime the daemon runs its sessions on (docs/design/postgres.md): the
//! database, and either its standalone commit stack ([`Committer`] behind [`Coalescer`]) or its
//! dedicated `Versioned` Raft [`ReplicaHandle`] in replicated mode (`S2b`).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use amphora_api::replication::{Durability, QuorumPolicy, ReplicaConfig};
use anyhow::{Context as _, anyhow};

use crate::database::replicated::{MemberOpen, SharedPgLog};
use crate::memory::{Budget, StorageMemory};
use crate::postgres::catalog::CONTROL_GROUP_ID;
use crate::postgres::coalesce::Coalescer;
use crate::postgres::execute::{Committer, Database};
use crate::replication::ReplicaHandle;
use crate::reshard::GroupId;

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
    /// Open-descriptor charge held for standalone database groups (replicated groups hold their
    /// descriptor charge inside `Owned` on the replica owner).
    pub(crate) _descriptor: Option<crate::descriptors::Held>,
}

/// Parameters for opening a Raft-replicated non-control PostgreSQL database group (`GroupId(2+)`)
/// on the node's shared multi-group `postgres-raft.log` (`R48 §4.1, §4.4`).
pub(crate) struct ReplicatedPgGroupOpen<'a> {
    pub group: GroupId,
    pub db_path: &'a Path,
    pub shared_log: &'a SharedPgLog,
    pub config: ReplicaConfig,
    pub durability: Durability,
    pub policy: QuorumPolicy,
    pub budget: &'a Arc<Budget>,
    pub require_tls: bool,
    pub deadline: Duration,
    pub until: Instant,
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

/// Verifies that an existing `-versioned` directory can actually be traversed and read before
/// startup creates locks, secrets, or sibling database files (`REV-L125-L127` P2 #3).
pub(crate) fn check_versioned_dir_accessible(versioned_dir: &Path) -> anyhow::Result<()> {
    // `metadata(dir/.)` requires traverse (`x`) permission on `dir` itself (unlike `stat(dir)`),
    // and `read_dir(dir)` requires read (`r`) permission, portably across Unix and Windows.
    std::fs::metadata(versioned_dir.join("."))
        .with_context(|| format!("traversing versioned storage {}", versioned_dir.display()))?;
    let mut entries = std::fs::read_dir(versioned_dir)
        .with_context(|| format!("reading versioned storage {}", versioned_dir.display()))?;
    if let Some(first) = entries.next() {
        first.with_context(|| {
            format!(
                "reading entries of versioned storage {}",
                versioned_dir.display()
            )
        })?;
    }
    Ok(())
}

/// Refuses populated legacy Store files (`<db>`, `-wal`, `-wal2`) on both resolved and raw paths
/// when versioned storage is absent so PG never silently serves an empty DB beside legacy data
/// (`REV-L125-L127` P2 #2).
fn check_no_populated_legacy_files(
    resolved: &Path,
    raw_path: &Path,
    role: &str,
) -> anyhow::Result<()> {
    let [resolved_wal, resolved_wal2] = crate::db::log_paths(resolved);
    let [raw_wal, raw_wal2] = crate::db::log_paths(raw_path);
    for candidate in [
        resolved,
        resolved_wal.as_path(),
        resolved_wal2.as_path(),
        raw_path,
        raw_wal.as_path(),
        raw_wal2.as_path(),
    ] {
        if probe_populated_legacy_file(candidate)? {
            return Err(anyhow!(
                "{} already exists as legacy Store storage (without {}); {role} serves versioned storage only and refuses to shadow an existing legacy database",
                candidate.display(),
                crate::database::versioned_dir_of(resolved).display(),
            ));
        }
    }
    Ok(())
}

/// Validates and selects the canonical database path for standalone PostgreSQL storage
/// (`REV-L125-L127` P2 #1–#3): resolves symlink aliases to their physical versioned store, refuses
/// ambiguous two-directory layouts and dangling/wrong-type `-versioned` entries, refuses populated
/// legacy Store files when versioned storage is absent, and checks traverse/read access on present
/// `-versioned` directories before startup touches disk.
pub(crate) fn resolve_standalone_pg_path(raw_path: &Path) -> anyhow::Result<PathBuf> {
    let resolved = crate::database::resolved_path(raw_path)
        .map_err(|e| anyhow!("resolving {}: {e}", raw_path.display()))?;
    match crate::database::probe_versioned_paths(&resolved, raw_path) {
        crate::database::VersionedPathProbe::Absent => {
            check_no_populated_legacy_files(&resolved, raw_path, "standalone PostgreSQL")?;
            Ok(resolved)
        }
        crate::database::VersionedPathProbe::Present {
            db_path,
            versioned_dir,
        } => {
            check_versioned_dir_accessible(&versioned_dir)?;
            Ok(db_path)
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

/// Validates a replicated group's database path (`state.db` or `postgres.db`) before any lock,
/// secret, Raft log, or sibling storage directory is created. Resolves symlinks cleanly without
/// creating missing parents so standalone versioned directories, dangling symlinks, ambiguous
/// canonical-vs-raw `-versioned` directories, unreadable storage directories, and populated legacy
/// Store files fail closed before touching disk (`REV-L114-L116` Blocker #4, `REV-L125-L127` P2).
pub(crate) fn validate_replicated_storage(
    raw_path: &Path,
    log_path: &Path,
    has_bootstrap: bool,
) -> anyhow::Result<()> {
    let resolved = crate::database::resolved_path(raw_path)
        .map_err(|e| anyhow!("resolving {}: {e}", raw_path.display()))?;
    match crate::database::probe_versioned_paths(&resolved, raw_path) {
        crate::database::VersionedPathProbe::Absent => {
            check_no_populated_legacy_files(&resolved, raw_path, "a replicated group")?;
            Ok(())
        }
        crate::database::VersionedPathProbe::Present {
            db_path,
            versioned_dir,
        } => {
            check_versioned_dir_accessible(&versioned_dir)?;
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
        let selected = resolve_standalone_pg_path(path)?;
        let descriptor = crate::descriptors::process()
            .map_err(|e| anyhow!("postgres database descriptor budget: {e}"))?
            .take("pg database group", 1)
            .map_err(|e| anyhow!("postgres database descriptor budget: {e}"))?;
        let path_str = selected
            .to_str()
            .ok_or_else(|| anyhow!("non-UTF-8 postgres database path {}", selected.display()))?;
        let db = Arc::new(
            Database::open(path_str, Arc::new(StorageMemory(Arc::clone(budget))))
                .with_context(|| format!("opening postgres database {}", selected.display()))?,
        );
        let commits = Committer::new(session_limit);
        let coalescer = Coalescer::new(&db, commits.clone(), Arc::clone(budget), session_limit);
        Ok(Self {
            db,
            commits: Some(commits),
            coalescer: Some(coalescer),
            replica: None,
            require_tls,
            _descriptor: Some(descriptor),
        })
    }

    /// Opens a Raft-replicated non-control PostgreSQL database group (`GroupId(2+)`) stored under
    /// `<data_dir>/pg/<group_id>/db` on the node's existing [`SharedPgLog`] (`R48 §4.1, §4.4`),
    /// returning the runtime and its deterministic [`crate::database::replicated::ReplicaJoin`].
    pub(crate) fn open_replicated_group(
        open: ReplicatedPgGroupOpen<'_>,
    ) -> anyhow::Result<(Self, crate::database::replicated::ReplicaJoin)> {
        if open.shared_log.is_group_damaged(open.group) {
            return Err(anyhow!(
                "database group {} is quarantined due to damaged shared replication log records",
                open.group.0
            ));
        }
        if let Some(parent) = open.db_path.parent() {
            std::fs::create_dir_all(parent).with_context(|| {
                format!(
                    "creating group {} storage directory {}",
                    open.group.0,
                    parent.display()
                )
            })?;
        }
        let descriptor = crate::descriptors::process()
            .map_err(|e| anyhow!("postgres group {} descriptor budget: {e}", open.group.0))?
            .take("pg database group", 1)
            .map_err(|e| anyhow!("postgres group {} descriptor budget: {e}", open.group.0))?;
        let lock_file = crate::database::exclusive_file(open.db_path).map_err(|e| {
            anyhow!(
                "locking postgres group {} {}: {e}",
                open.group.0,
                open.db_path.display()
            )
        })?;
        let lease = crate::database::Owned::new(Arc::new(lock_file), descriptor, None);
        let (replica, join) = crate::database::replicated::start_postgres_joined(MemberOpen {
            path: open.db_path,
            log: open.shared_log.raft_log(open.group),
            config: open.config,
            durability: open.durability,
            policy: open.policy,
            lease,
            until: open.until,
        })
        .map_err(|e| anyhow!("starting replicated postgres group {}: {e}", open.group.0))?;
        let db = match Database::from_replicated(
            replica.clone(),
            open.deadline,
            Arc::new(StorageMemory(Arc::clone(open.budget))),
        ) {
            Ok(db) => Arc::new(db),
            Err(err) => {
                replica.supersede();
                drop(replica);
                join.join();
                return Err(err).with_context(|| {
                    format!(
                        "opening replicated postgres group {} database {}",
                        open.group.0,
                        open.db_path.display()
                    )
                });
            }
        };
        Ok((
            Self {
                db,
                commits: None,
                coalescer: None,
                replica: Some(replica),
                require_tls: open.require_tls,
                _descriptor: None,
            },
            join,
        ))
    }

    /// Opens a Raft-replicated PostgreSQL 19 control database (`postgres`, `GroupId(1)`) at
    /// `open.path` (`postgres.db`) on a shared multi-group `open.log_path` (`postgres-raft.log`)
    /// sized from its block-derived group capacity (`R48 §4.4`).
    ///
    /// A standalone database's versioned storage at `open.path`, with no replication log beside it
    /// and no first image declared, is refused before anything is made, as
    /// `Database::open_replicated` refuses it (`database.rs`, the versioned path probe).
    pub(crate) fn open_replicated(
        open: ReplicatedPgOpen<'_>,
    ) -> anyhow::Result<(Self, SharedPgLog)> {
        validate_replicated_storage(open.path, open.log_path, open.config.bootstrap.is_some())?;
        let descriptor = crate::descriptors::process()
            .map_err(|e| anyhow!("postgres replica descriptor budget: {e}"))?
            .take("open descriptors", 1)
            .map_err(|e| anyhow!("postgres replica descriptor budget: {e}"))?;
        let lock_file = crate::database::exclusive_file(open.path)
            .map_err(|e| anyhow!("locking postgres database {}: {e}", open.path.display()))?;
        let lease = crate::database::Owned::new(Arc::new(lock_file), descriptor, None);
        let shared_log = SharedPgLog::open(open.log_path, open.config.node_id)
            .map_err(|e| anyhow!("opening shared postgres replication log: {e}"))?;
        let replica = match crate::database::replicated::start_postgres(MemberOpen {
            path: open.path,
            log: shared_log.raft_log(CONTROL_GROUP_ID),
            config: open.config,
            durability: open.durability,
            policy: open.policy,
            lease,
            until: open.until,
        }) {
            Ok(replica) => replica,
            Err(err) => {
                shared_log.cleanup_if_created(open.path);
                return Err(anyhow!("starting replicated postgres group: {err}"));
            }
        };
        let db = match Database::from_replicated(
            replica.clone(),
            open.deadline,
            Arc::new(StorageMemory(Arc::clone(open.budget))),
        ) {
            Ok(db) => Arc::new(db),
            Err(err) => {
                drop(replica);
                shared_log.cleanup_if_created(open.path);
                return Err(err).with_context(|| {
                    format!(
                        "opening replicated postgres database {}",
                        open.path.display()
                    )
                });
            }
        };
        Ok((
            Self {
                db,
                commits: None,
                coalescer: None,
                replica: Some(replica),
                require_tls: open.require_tls,
                _descriptor: None,
            },
            shared_log,
        ))
    }
}
