//! Online, asynchronous schema change (docs/design/DISTRIBUTED.md, item 14.6; Rae, Rollins,
//! Shute, Sodhi and Vingralek, "Online, Asynchronous Schema Change in F1", PVLDB 6(11), 2013).
//! A pure core with no clock, disk or network of its own (CLAUDE.md §9):
//!
//! - [`lease`]: the bounded schema lease every node checks per statement, the lease table, and
//!   the two-sided clock fence that keeps at most two adjacent schema versions in use.
//! - [`coordinator`]: the four-state machine (`Absent`, `DeleteOnly`, `WriteOnly`, `Public`),
//!   its compare-and-swap commits over a [`coordinator::SchemaStore`], cancel and revert, and the
//!   per-state write and read plans for SQLite and PostgreSQL catalogs.
//! - [`backfill`]: the resumable, idempotent, MVCC-guarded backfill and its closed-loop pacer.

pub mod backfill;
pub mod coordinator;
pub mod lease;

pub use backfill::{
    BackfillCursor, BackfillPaceBudget, BackfillResume, BackfillTarget, BatchResult,
    ForegroundPressure, InstallOutcome, ScanEnd, SnapshotRow, StorageFence, StoragePhase,
};
pub use coordinator::{
    BackfillContext, CatalogRow, ElementOp, ElementSchema, InMemoryMeta2SchemaStore, JobGoal,
    LeaseGrant, ReadPlan, RevertReason, SchemaCoordinator, SchemaDialect, SchemaJob,
    SchemaJobPhase, SchemaStore, StepOutcome, TableSchema, WritePlan, next_phase, read_plan,
    write_plan,
};
pub use lease::{
    LeaseClock, LeaseInstall, SchemaDirection, SchemaElementKind, SchemaElementState, SchemaLease,
    SchemaLeaseCache, SchemaRefusal,
};
