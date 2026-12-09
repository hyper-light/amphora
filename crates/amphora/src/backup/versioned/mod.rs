//! Self-contained online backup, redo shipper, exact-cut PITR restorer, retention expirer, and
//! paced continuous restore-and-check module for `Versioned` storage
//! (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5; CP-T1.12, AC-T1.12.1, AC-T1.12.3, AC-T1.12.4,
//! AC-MB.1.2, T-T1.12.C8, T-T1.12.D2, T-T1.12.X2).
//!
//! Supports both standalone `Versioned` databases (cut via monotonic causal `commit_sec` carried
//! in redo record headers) and replicated Raft `Versioned` databases (cut via deterministic
//! `raft_index` plus quorum-committed [`PitrClose`] entries), across both SQLite 3.54.1 and
//! PostgreSQL 19.0 dialects.

mod base;
mod check;
pub mod format;
pub mod plan;
mod restore;
mod ship;
mod shipping;

#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use amphora_engine::storage::versioned::txn_arena::HeaderMetadata;

pub use check::{
    CheckRequest, VersionedCheckOutcome, digest_versioned, digest_versioned_paced,
    integrity_check_versioned, newest_versioned_second, open_versioned_database,
    restore_and_check_versioned, restore_and_check_versioned_at,
    restore_and_check_versioned_within,
};
pub use format::{
    ARCHIVE_FORMAT, DialectKind, HeaderMetaRecord, LIST_PAGE, Manifest, PitrCloseRecord,
    RedoSegment, RedoSegmentHead, SUM_BYTES, ThroughRecord,
};
pub use plan::{
    BaseKey, RedoSegmentKey, ReplicatedPlan, RetentionInput, StandalonePlan, ThroughKey, chunk_id,
    chunk_key,
};
pub use restore::{
    RestoreRequest, VersionedRestored, cleanup_restoring_versioned, expire_versioned,
    remove_versioned, restore_versioned, restore_versioned_paced, restore_versioned_within,
};
pub use ship::{VersionedShipper, VersionedShipperConfig};
pub use shipping::{
    SourceDigestFn, VersionedArchive, VersionedShipping, VersionedShippingHandle, VersionedStatus,
};

/// Quorum-committed Raft PITR close marker (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
///
/// Once committed in Raft, second `closed_sec` is closed and immutable: `up_to_index` is the final
/// committed Raft prefix at or before `closed_sec`. When a predecessor leader crashed before
/// committing its close, `unknown_from` marks the first ambiguous second so cuts at or past it
/// refuse with [`super::plan::Unrestorable::Inexact`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PitrClose {
    /// Committed Raft log index forming the exact prefix through `closed_sec`.
    pub up_to_index: u64,
    /// Strictly increasing Unix second closed by this marker.
    pub closed_sec: u64,
    /// Earliest ambiguous second after an unclosed leader crash, if any.
    pub unknown_from: Option<u64>,
}

/// Archiving and PITR cut discipline for a `Versioned` database (`§1.5`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ArchiveMode {
    /// Standalone database cut by monotonic causal `commit_sec` in redo record headers.
    Standalone,
    /// Replicated Raft database cut by deterministic `raft_index` and committed [`PitrClose`].
    Replicated,
}

/// Clock returning Unix seconds for standalone `through` markers and causal commit stamping.
pub type SecClock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Converts a nanosecond [`super::Clock`] into a Unix-second [`SecClock`] matching
/// [`super::second_of`] (`(s - 1, s]` ns -> second `s`).
#[must_use]
pub fn sec_clock_from_ns(clock: super::Clock) -> SecClock {
    Arc::new(move || super::second_of(clock()))
}

/// Unix seconds from the system wall clock (`0` before the Unix epoch).
#[must_use]
pub fn system_sec_clock() -> SecClock {
    sec_clock_from_ns(super::system_clock())
}

/// Directory storing a `Versioned` database's files (`<path>-versioned`).
#[must_use]
pub fn versioned_dir_of(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push("-versioned");
    PathBuf::from(name)
}

/// Staging path used while restoring a `Versioned` database (`<path>.restoring`), whose storage
/// directory is `<path>.restoring-versioned` (`safe-to-rerun`).
#[must_use]
pub fn restoring_base_of(path: &Path) -> PathBuf {
    crate::db::restoring_path(path)
}

/// Staging directory storing a restore in progress (`<path>.restoring-versioned`).
#[must_use]
pub fn restoring_versioned_dir_of(path: &Path) -> PathBuf {
    versioned_dir_of(&restoring_base_of(path))
}

/// Infers [`DialectKind`] from a committed [`HeaderMetadata`]: PostgreSQL databases carry a
/// non-zero monotonic `pg_next_oid` (`>= 16384`).
#[must_use]
pub const fn dialect_from_header(header: &HeaderMetadata) -> DialectKind {
    if header.pg_next_oid > 0 {
        DialectKind::Postgres
    } else {
        DialectKind::Sqlite
    }
}
