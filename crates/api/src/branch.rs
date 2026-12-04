//! Speculative copy-on-write database branching seam (`CLAUDE.md §9`).
//!
//! Aligned with `crates/engine/storage/versioned/branching.rs`: a fork allocates a branch
//! descriptor with an empty overlay (`0` bytes of base data copied), reads fall through an
//! iterative ancestor chain bounded by [`MAX_BRANCH_DEPTH`] (zero runtime recursion,
//! `CLAUDE.md §11`), optional `ttl_ms` leases expire deterministically once
//! `now_ms >= created_at_ms.saturating_add(ttl_ms)`, and merges detect value-based conflicts
//! comparing `parent @ fork_rev` against `parent @ head` for branch-modified keys, returning
//! either an atomic commit revision or exact three-way conflict witnesses.

use std::fmt;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::{FAMILY_MAX, Refusal, Rev, Row, Tx, Write, bound, invalid};

/// Canonical root branch name (aligned with `branching::BranchRegistry`).
pub const MAIN_BRANCH: &str = "main";

/// Maximum branch name length in bytes (matches [`FAMILY_MAX`]).
pub const BRANCH_NAME_MAX: usize = FAMILY_MAX;

/// Maximum nesting depth below `main` (`branching::MAX_BRANCH_DEPTH`, stored in a `u8`).
pub const MAX_BRANCH_DEPTH: u8 = u8::MAX;

/// Validated branch name parsed once at the API boundary.
///
/// Accepts 1 to [`BRANCH_NAME_MAX`] ASCII bytes from `a-z`, `A-Z`, `0-9`, `_`, `-`, `.`, `/` with
/// no leading/trailing `/`, no empty `//` segment, and no `..` traversal sequence.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BranchName(String);

impl BranchName {
    /// Parses and validates a raw branch name at the boundary.
    pub fn parse(raw: &str) -> Result<Self, Refusal> {
        if raw.is_empty() {
            return Err(invalid("branch name", "empty"));
        }
        bound("branch name", raw.len(), BRANCH_NAME_MAX)?;
        if raw.starts_with('/') || raw.ends_with('/') || raw.contains("//") || raw.contains("..") {
            return Err(invalid(
                "branch name",
                "must not start or end with '/' or contain '//' or '..'",
            ));
        }
        if !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/'))
        {
            return Err(invalid(
                "branch name",
                &format!("use 1 to {BRANCH_NAME_MAX} ASCII bytes of a-z, A-Z, 0-9, _, -, ., /"),
            ));
        }
        Ok(Self(raw.to_owned()))
    }

    /// Returns the canonical root branch name (`"main"`).
    #[must_use]
    pub fn main() -> Self {
        Self(MAIN_BRANCH.to_owned())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    pub fn is_main(&self) -> bool {
        self.0 == MAIN_BRANCH
    }
}

impl AsRef<str> for BranchName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for BranchName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<&str> for BranchName {
    type Error = Refusal;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl TryFrom<String> for BranchName {
    type Error = Refusal;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)?;
        Ok(Self(value))
    }
}

impl From<BranchName> for String {
    fn from(name: BranchName) -> Self {
        name.0
    }
}

impl PartialEq<str> for BranchName {
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl PartialEq<&str> for BranchName {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

impl PartialEq<String> for BranchName {
    fn eq(&self, other: &String) -> bool {
        self.0 == *other
    }
}

/// Generational branch identifier packed as `(slot << 32) | generation`
/// (aligned with `branching::BranchId::as_u64`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct BranchId(pub u64);

impl BranchId {
    /// Identifier of the root `main` branch (`slot = 0, generation = 0`).
    pub const MAIN: Self = Self(0);

    #[must_use]
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    #[must_use]
    pub const fn from_parts(slot: u32, generation: u32) -> Self {
        let [s0, s1, s2, s3] = slot.to_be_bytes();
        let [g0, g1, g2, g3] = generation.to_be_bytes();
        Self(u64::from_be_bytes([s0, s1, s2, s3, g0, g1, g2, g3]))
    }

    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    #[must_use]
    pub const fn slot(self) -> u32 {
        let [s0, s1, s2, s3, _, _, _, _] = self.0.to_be_bytes();
        u32::from_be_bytes([s0, s1, s2, s3])
    }

    #[must_use]
    pub const fn generation(self) -> u32 {
        let [_, _, _, _, g0, g1, g2, g3] = self.0.to_be_bytes();
        u32::from_be_bytes([g0, g1, g2, g3])
    }
}

/// Snapshot metadata describing one live branch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchInfo {
    pub id: BranchId,
    pub name: BranchName,
    pub parent: Option<BranchName>,
    pub fork_rev: Rev,
    pub created_at_ms: u64,
    pub overlay_bytes: u64,
    pub ttl_ms: Option<u64>,
}

/// Classification of one key's difference between two branch states.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum BranchDiffKind {
    Added,
    Modified,
    Removed,
}

/// One differing key returned by [`Branches::diff_branch`], ordered by `(family, key)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchDiffEntry {
    pub family: String,
    pub key: Vec<u8>,
    pub kind: BranchDiffKind,
}

/// Resume cursor for [`Branches::diff_branch`], naming the last `(family, key)` returned.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct BranchDiffCursor {
    pub family: String,
    pub key: Vec<u8>,
}

impl BranchDiffCursor {
    /// Constructs a boundary-validated diff cursor for `(family, key)`.
    pub fn new(family: impl Into<String>, key: impl Into<Vec<u8>>) -> Result<Self, Refusal> {
        let cursor = Self {
            family: family.into(),
            key: key.into(),
        };
        cursor.validate()?;
        Ok(cursor)
    }

    /// Validates `family` and `key` against boundary rules.
    pub fn validate(&self) -> Result<(), Refusal> {
        crate::family(&self.family)?;
        crate::key(&self.key)?;
        Ok(())
    }

    /// Creates a resume cursor positioned at `entry`'s `(family, key)`.
    #[must_use]
    pub fn from_entry(entry: &BranchDiffEntry) -> Self {
        Self {
            family: entry.family.clone(),
            key: entry.key.clone(),
        }
    }
}

/// One paginated slice of differences returned by [`Branches::diff_branch`], mirroring
/// [`crate::Page`] so callers iterate past [`crate::SCAN_MAX`] differences without silent
/// truncation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchDiffPage {
    pub entries: Vec<BranchDiffEntry>,
    /// `true` when additional differing keys exist strictly after the last returned entry.
    pub more: bool,
}

impl BranchDiffPage {
    /// Returns the resume cursor for the next page when `more` is `true` and `entries` is
    /// non-empty.
    #[must_use]
    pub fn next_cursor(&self) -> Option<BranchDiffCursor> {
        if self.more {
            self.entries.last().map(BranchDiffCursor::from_entry)
        } else {
            None
        }
    }
}

/// Conflict-handling policy for [`Branches::merge_branch`].
///
/// Conflict detection is value-based and compaction-independent: for every key modified on the
/// source branch, a conflict exists iff the parent's current value (`parent @ head`) differs from
/// its value at the fork snapshot (`parent @ fork_rev`). Because both `parent @ fork_rev` (pinned
/// by the live branch) and `parent @ head` remain readable regardless of compaction, compaction
/// never changes merge outcomes and an idle branch never pins post-fork tombstones on `"main"`.
/// An ABA cycle (`A -> B -> A`, including `None -> Some(v) -> None`) on the parent that restores
/// the exact `fork_rev` value does not conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MergeStrategy {
    /// Abort the merge without mutating either branch and return exact three-way conflict
    /// witnesses for every branch-modified key whose value on the parent differs between
    /// `parent @ fork_rev` and `parent @ head`.
    FailOnConflict,
    /// Overwrite conflicting target keys with the source branch's values.
    PreferBranch,
    /// Keep the target branch's newer values on conflicting keys and apply only non-conflicting
    /// writes from the source branch.
    PreferTarget,
}

/// Three-way conflict witness for one branch-modified key whose value on the parent changed
/// between `parent @ fork_rev` and `parent @ head`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeConflict {
    pub family: String,
    pub key: Vec<u8>,
    /// Value at the common ancestor (`parent @ fork_rev`), `None` if absent.
    pub base_value: Option<Vec<u8>>,
    /// Value written on the branch being merged, `None` if deleted.
    pub branch_value: Option<Vec<u8>>,
    /// Current value on the merge target (parent), `None` if deleted.
    pub target_value: Option<Vec<u8>>,
}

/// Result of [`Branches::merge_branch`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MergeOutcome {
    /// Branch merged atomically into its parent at `rev` applying `applied` key mutations; the
    /// source branch is dropped and its overlay memory reclaimed.
    Merged { rev: Rev, applied: usize },
    /// `MergeStrategy::FailOnConflict` detected concurrent writes on the target; neither branch
    /// nor target was modified.
    Conflicted { conflicts: Vec<MergeConflict> },
}

/// Lifecycle seam for copy-on-write speculative branches (`CLAUDE.md §9`).
pub trait Branches: Send + Sync {
    /// Creates a speculative branch named `name` forked off `parent` (`"main"` when `None`).
    ///
    /// Refuses invalid or duplicate names, unknown parents, zero `ttl_ms`, depth past
    /// [`MAX_BRANCH_DEPTH`], or exhausted branch budgets.
    fn create_branch(
        &self,
        name: &str,
        parent: Option<&str>,
        ttl_ms: Option<u64>,
        deadline: Instant,
    ) -> Result<BranchInfo, Refusal>;

    /// Lists all live (unexpired) branches in deterministic order (`"main"` first, then child
    /// branches by name), reaping any branches whose `ttl_ms` lease has elapsed.
    fn list_branches(&self, deadline: Instant) -> Result<Vec<BranchInfo>, Refusal>;

    /// Computes a paginated slice of up to `limit` (clamped at [`crate::SCAN_MAX`], `0` refused)
    /// net key differences in `(family, key)` order strictly after `after`.
    ///
    /// When `against` is `None`, compares `branch` against its fork baseline (`parent @ fork_rev`,
    /// or empty for `"main"`). When `against` is `Some(other)`, compares `branch`'s current
    /// logical state against `other`'s current logical state.
    ///
    /// Sets [`BranchDiffPage::more`] when additional differences remain past the returned page.
    fn diff_branch(
        &self,
        branch: &str,
        against: Option<&str>,
        after: Option<&BranchDiffCursor>,
        limit: usize,
        deadline: Instant,
    ) -> Result<BranchDiffPage, Refusal>;

    /// Atomically merges leaf branch `branch` into its parent under `strategy`.
    ///
    /// Refuses `"main"`, unknown or expired branches, branches with live children, and merges into
    /// `"main"` whose net writes exceed [`crate::TX_MAX`] or [`crate::REQUEST_MAX`]
    /// (`Refusal::TooLarge`) without mutating either branch.
    fn merge_branch(
        &self,
        branch: &str,
        strategy: MergeStrategy,
        deadline: Instant,
    ) -> Result<MergeOutcome, Refusal>;

    /// Drops leaf branch `branch` and reclaims 100% of its overlay bytes.
    ///
    /// Refuses `"main"`, unknown, expired, or already-dropped branches, and branches with live
    /// children.
    fn drop_branch(&self, branch: &str, deadline: Instant) -> Result<(), Refusal>;
}

/// Branch-scoped record reads and atomic commits, enabling branch isolation, diff, TTL expiry,
/// and three-way merge conformance testing across both simulators and live database backends
/// (`CLAUDE.md §9`).
pub trait BranchStore: Branches {
    /// Reads `(family, key)` as visible on `branch` (consulting the branch's overlay and falling
    /// through ancestors at each `fork_rev`).
    fn branch_get(
        &self,
        branch: &str,
        family: &str,
        key: &[u8],
        deadline: Instant,
    ) -> Result<Option<Row>, Refusal>;

    /// Commits a conditional record transaction scoped strictly to `branch`.
    fn branch_commit(&self, branch: &str, tx: Tx, deadline: Instant) -> Result<Rev, Refusal>;

    /// Convenience helper putting one `(family, key, value)` on `branch`.
    fn branch_put(
        &self,
        branch: &str,
        family: &str,
        key: &[u8],
        value: &[u8],
        deadline: Instant,
    ) -> Result<Rev, Refusal> {
        self.branch_commit(
            branch,
            Tx {
                conds: Vec::new(),
                writes: vec![Write::Put {
                    family: family.to_owned(),
                    key: key.to_vec(),
                    value: value.to_vec(),
                }],
            },
            deadline,
        )
    }

    /// Convenience helper deleting one `(family, key)` on `branch`.
    fn branch_delete(
        &self,
        branch: &str,
        family: &str,
        key: &[u8],
        deadline: Instant,
    ) -> Result<Rev, Refusal> {
        self.branch_commit(
            branch,
            Tx {
                conds: Vec::new(),
                writes: vec![Write::Delete {
                    family: family.to_owned(),
                    key: key.to_vec(),
                }],
            },
            deadline,
        )
    }
}

/// Validates a branch TTL argument (`Some(0)` is refused).
pub fn check_ttl_ms(ttl_ms: Option<u64>) -> Result<(), Refusal> {
    if ttl_ms == Some(0) {
        return Err(invalid("branch ttl_ms", "must be nonzero"));
    }
    Ok(())
}
