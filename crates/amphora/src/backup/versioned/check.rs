//! Continuous restore-and-check and dialect-accurate row digesting for `Versioned` storage
//! (`docs/design/backup.md`, "Restore-and-check"; `T-T1.12.C1`, `T-T1.12.C7`, `T-T1.12.C8`).
//!
//! Verifies both SQLite 3.54.1 and PostgreSQL 19.0 restored `Versioned` databases with
//! `PRAGMA integrity_check` and deterministic table-by-table [`RowDigest`] parity against the
//! source, counting outcomes in [`CheckCounters`] (`amphora_backup_checks_total`).

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use amphora_api::blobs::Blobs;
use amphora_engine::storage::versioned::memory::Source;
use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, Dialect, OpenOptions, PlatformIO,
    PostgresDialect, SqliteDialect, Value,
};
use amphora_engine_parser::ast::{Cmd, CreateTableBody, Stmt};
use amphora_engine_parser::parser::Parser;
use sha2::{Digest as _, Sha256};

use super::super::check::{Check, CheckCounters, CheckFailure, RowDigest};
use super::super::drill::{Pace, Stopped, Unpaced};
use super::super::plan::Unrestorable;
use super::ArchiveMode;
use super::format::DialectKind;
use super::plan;
use super::restore::{
    RestoreRequest, VersionedRestored, digest_step_bytes, load_archive_inventory,
    restore_versioned_within,
};
use crate::memory::{Budget as Memory, StorageMemory};

/// Outcome of one [`restore_and_check_versioned_within`] check, carrying both the canonical
/// [`Check`] enum and rich [`VersionedRestored`] details when passed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedCheckOutcome {
    pub check: Check,
    pub restored: Option<VersionedRestored>,
}

/// Parameters for [`restore_and_check_versioned_within`].
pub struct CheckRequest<'a> {
    pub blobs: &'a dyn Blobs,
    pub prefix: &'a str,
    pub second: u64,
    pub scratch: &'a Path,
    pub source: &'a dyn Fn(u64) -> anyhow::Result<Option<RowDigest>>,
    pub counters: &'a CheckCounters,
    pub memory: &'a Arc<Memory>,
    pub until: Instant,
}

/// Opens a `Versioned` [`Database`] and primary [`Connection`] at `path` under `dialect`, charging
/// storage memory to `memory`.
pub fn open_versioned_database(
    path: &Path,
    dialect: DialectKind,
    memory: Arc<Memory>,
) -> anyhow::Result<(Arc<Database>, Arc<Connection>)> {
    let name = path
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("database path is not UTF-8"))?;
    let io: Arc<dyn amphora_engine::IO> =
        Arc::new(PlatformIO::new().map_err(|e| anyhow::anyhow!("platform io: {e}"))?);
    let source: Arc<dyn Source> = Arc::new(StorageMemory(memory));
    let engine_dialect: Arc<dyn Dialect> = match dialect {
        DialectKind::Sqlite => Arc::new(SqliteDialect),
        DialectKind::Postgres => Arc::new(PostgresDialect::new()),
    };
    let mut opts = OpenOptions::new(engine_dialect)
        .with_versioned_storage()
        .with_memory(Arc::clone(&source));
    if dialect == DialectKind::Sqlite {
        opts = opts.db_opts(DatabaseOpts::new().with_without_rowid(true));
    }
    let db = Database::open(io, name, opts)
        .map_err(|e| anyhow::anyhow!("opening restored versioned database: {e}"))?;
    let conn = db
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(source),
        )
        .map_err(|e| anyhow::anyhow!("connecting to restored versioned database: {e}"))?;
    Ok((db, conn))
}

/// Computes the deterministic [`RowDigest`] of every user table in `conn` for `dialect`.
pub fn digest_versioned(conn: &Arc<Connection>, dialect: DialectKind) -> anyhow::Result<RowDigest> {
    digest_versioned_paced(conn, dialect, &mut Unpaced, u64::MAX)
}

/// [`digest_versioned`], yielding to `pace` every `step` row bytes (`T-T1.12.C7`, `T-T1.12.C8`).
pub fn digest_versioned_paced(
    conn: &Arc<Connection>,
    dialect: DialectKind,
    pace: &mut dyn Pace,
    step: u64,
) -> anyhow::Result<RowDigest> {
    let tables = list_user_tables(conn)?;
    let mut out = Vec::with_capacity(tables.len());
    let mut read = 0u64;
    pace.ready()?;
    for (table, sql) in tables {
        let quoted = table.replace('"', "\"\"");
        let order = row_order_for_dialect(&table, &sql, dialect)?;
        let query = format!("SELECT * FROM \"{quoted}\" ORDER BY {order}");
        let mut stmt = conn
            .prepare(&query)
            .map_err(|e| anyhow::anyhow!("preparing digest scan for {table}: {e}"))?;
        let mut hash = Sha256::new();
        let mut rows = 0u64;
        let mut pace_err: Option<anyhow::Error> = None;
        let run_res = stmt.run_with_row_callback(|row| {
            let values: Vec<Value> = row.get_values().cloned().collect();
            let line = format!("{values:?}\n");
            hash.update(line.as_bytes());
            rows = rows.saturating_add(1);
            read = read.saturating_add(u64::try_from(line.len()).unwrap_or(u64::MAX));
            if read >= step {
                match pace.done(None, read).and_then(|()| pace.ready()) {
                    Ok(()) => {
                        read = 0;
                    }
                    Err(e) => {
                        pace_err = Some(e);
                        return Err(amphora_engine::LimboError::Interrupt);
                    }
                }
            }
            Ok(())
        });
        if let Some(err) = pace_err {
            return Err(err);
        }
        run_res.map_err(|e| anyhow::anyhow!("digest scan for {table}: {e}"))?;
        out.push((table, rows, hash.finalize().into()));
    }
    pace.done(None, read)?;
    Ok(RowDigest(out))
}

/// Runs `PRAGMA integrity_check` on `conn` (which checks all B-link trees on `Versioned` storage
/// via `Switch::check`), paced through `pace`. Returns `Ok(Ok(()))` when the check reports `"ok"`,
/// `Ok(Err(details))` on integrity failure, or `Err` on I/O or `Stopped`.
pub fn integrity_check_versioned(
    conn: &Arc<Connection>,
    pace: &mut dyn Pace,
) -> anyhow::Result<Result<(), String>> {
    pace.ready()?;
    let mut stmt = conn
        .prepare("PRAGMA integrity_check")
        .map_err(|e| anyhow::anyhow!("preparing PRAGMA integrity_check: {e}"))?;
    let mut lines: Vec<String> = Vec::new();
    stmt.run_with_row_callback(|row| {
        if let Some(val) = row.get_values().next() {
            match val {
                Value::Text(t) => lines.push(t.as_str().to_owned()),
                other => lines.push(format!("{other:?}")),
            }
        }
        Ok(())
    })
    .map_err(|e| anyhow::anyhow!("running PRAGMA integrity_check: {e}"))?;
    pace.done(None, 0)?;
    if lines.as_slice() == ["ok"] {
        Ok(Ok(()))
    } else {
        Ok(Err(lines.join("; ")))
    }
}

/// Newest restorable second covered whole by the `Versioned` archive under `prefix`.
pub fn newest_versioned_second(
    blobs: &dyn Blobs,
    prefix: &str,
    until: Instant,
) -> anyhow::Result<Option<u64>> {
    let inv = load_archive_inventory(blobs, prefix, until)?;
    match inv.mode {
        ArchiveMode::Standalone => Ok(plan::newest_standalone_second(
            &inv.summaries,
            &inv.covered_keys,
            &inv.through_keys,
        )),
        ArchiveMode::Replicated => Ok(plan::newest_replicated_second(
            &inv.summaries,
            &inv.covered_keys,
            &inv.through_keys,
            &inv.closes,
        )?),
    }
}

/// Restores the newest whole second under `prefix` into `scratch` and verifies both
/// `PRAGMA integrity_check` and [`RowDigest`] parity against `source(second)`.
pub fn restore_and_check_versioned(
    blobs: &dyn Blobs,
    prefix: &str,
    scratch: &Path,
    source: &dyn Fn(u64) -> anyhow::Result<Option<RowDigest>>,
    counters: &CheckCounters,
    until: Instant,
) -> anyhow::Result<VersionedCheckOutcome> {
    let Some(second) = newest_versioned_second(blobs, prefix, until)? else {
        return Ok(VersionedCheckOutcome {
            check: Check::Empty,
            restored: None,
        });
    };
    restore_and_check_versioned_at(
        CheckRequest {
            blobs,
            prefix,
            second,
            scratch,
            source,
            counters,
            memory: &crate::memory::process(),
            until,
        },
        &mut Unpaced,
    )
}

/// [`restore_and_check_versioned`] at an explicit `req.second`, paced step by step through `pace`.
pub fn restore_and_check_versioned_at(
    req: CheckRequest<'_>,
    pace: &mut dyn Pace,
) -> anyhow::Result<VersionedCheckOutcome> {
    restore_and_check_versioned_within(req, pace)
}

/// Full parameterized restore-and-check charging chunk/segment streaming to `req.memory` and
/// driving `pace` across base chunks, redo segments, engine recovery, integrity check, and digest
/// (`T-T1.12.C8`). Returns `Err(Stopped)` uncounted when foreground shutdown stops the drill.
pub fn restore_and_check_versioned_within(
    req: CheckRequest<'_>,
    pace: &mut dyn Pace,
) -> anyhow::Result<VersionedCheckOutcome> {
    let outcome = run_check_second(&req, pace)?;
    record_check_counter(req.counters, &outcome.check);
    match &outcome.check {
        Check::Failed { second, why } => tracing::error!(
            target: "amphora.backup.check",
            event = "failed",
            second,
            why = ?why,
        ),
        other => tracing::info!(
            target: "amphora.backup.check",
            event = "checked",
            check = ?other,
        ),
    }
    Ok(outcome)
}

fn record_check_counter(counters: &CheckCounters, check: &Check) {
    let counter = match check {
        Check::Passed { .. } => &counters.passed,
        Check::Failed { .. } => &counters.failed,
        Check::SourceMoved { .. } => &counters.source_moved,
        Check::Expired { .. } => &counters.expired,
        Check::Empty => return,
    };
    counter.fetch_add(1, Ordering::Relaxed);
}

fn run_check_second(
    req: &CheckRequest<'_>,
    pace: &mut dyn Pace,
) -> anyhow::Result<VersionedCheckOutcome> {
    let restored = match restore_versioned_within(
        RestoreRequest {
            blobs: req.blobs,
            prefix: req.prefix,
            second: req.second,
            path: req.scratch,
            memory: req.memory,
            until: req.until,
        },
        pace,
    ) {
        Ok(restored) => restored,
        Err(e) if e.downcast_ref::<Stopped>().is_some() => return Err(e),
        Err(e) if matches!(e.downcast_ref(), Some(Unrestorable::BeforeArchive(_))) => {
            return Ok(VersionedCheckOutcome {
                check: Check::Expired { second: req.second },
                restored: None,
            });
        }
        Err(e) => {
            let lacks = e
                .downcast_ref::<Unrestorable>()
                .and_then(Unrestorable::lacks);
            let why = format!("{e:#}");
            let failure = match lacks {
                Some(lacks) => CheckFailure::Lacking { lacks, why },
                None => CheckFailure::Restore(why),
            };
            return Ok(VersionedCheckOutcome {
                check: Check::Failed {
                    second: req.second,
                    why: failure,
                },
                restored: None,
            });
        }
    };

    let (_db, conn) =
        match open_versioned_database(req.scratch, restored.dialect, Arc::clone(req.memory)) {
            Ok(opened) => opened,
            Err(e) => {
                return Ok(VersionedCheckOutcome {
                    check: Check::Failed {
                        second: req.second,
                        why: CheckFailure::Integrity(format!("{e:#}")),
                    },
                    restored: Some(restored),
                });
            }
        };
    match integrity_check_versioned(&conn, pace) {
        Ok(Ok(())) => {}
        Ok(Err(details)) => {
            return Ok(VersionedCheckOutcome {
                check: Check::Failed {
                    second: req.second,
                    why: CheckFailure::Integrity(details),
                },
                restored: Some(restored),
            });
        }
        Err(e) if e.downcast_ref::<Stopped>().is_some() => return Err(e),
        Err(e) => {
            return Ok(VersionedCheckOutcome {
                check: Check::Failed {
                    second: req.second,
                    why: CheckFailure::Integrity(format!("{e:#}")),
                },
                restored: Some(restored),
            });
        }
    }

    let got = digest_versioned_paced(&conn, restored.dialect, pace, digest_step_bytes(req.blobs))?;
    let Some(want) = (req.source)(req.second)? else {
        return Ok(VersionedCheckOutcome {
            check: Check::SourceMoved { second: req.second },
            restored: Some(restored),
        });
    };
    if got != want {
        return Ok(VersionedCheckOutcome {
            check: Check::Failed {
                second: req.second,
                why: CheckFailure::Rows {
                    source: want,
                    restored: got,
                },
            },
            restored: Some(restored),
        });
    }
    let summary = restored.into_restored();
    Ok(VersionedCheckOutcome {
        check: Check::Passed {
            second: req.second,
            restored: summary,
        },
        restored: Some(restored),
    })
}

fn list_user_tables(conn: &Arc<Connection>) -> anyhow::Result<Vec<(String, String)>> {
    let mut stmt = conn
        .prepare(
            "SELECT name, sql FROM sqlite_schema \
             WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )
        .map_err(|e| anyhow::anyhow!("listing tables from sqlite_schema: {e}"))?;
    let mut tables = Vec::new();
    stmt.run_with_row_callback(|row| {
        let mut vals = row.get_values();
        let name = match vals.next() {
            Some(Value::Text(t)) => t.as_str().to_owned(),
            _ => return Ok(()),
        };
        let sql = match vals.next() {
            Some(Value::Text(t)) => t.as_str().to_owned(),
            _ => return Ok(()),
        };
        tables.push((name, sql));
        Ok(())
    })
    .map_err(|e| anyhow::anyhow!("reading sqlite_schema rows: {e}"))?;
    Ok(tables)
}

fn row_order_for_dialect(table: &str, sql: &str, dialect: DialectKind) -> anyhow::Result<String> {
    let mut parser = Parser::new(sql.as_bytes());
    let Some(Cmd::Stmt(Stmt::CreateTable {
        body: CreateTableBody::ColumnsAndConstraints {
            columns, options, ..
        },
        ..
    })) = parser
        .next_cmd()
        .map_err(|e| anyhow::anyhow!("parsing table {table} schema: {e}"))?
    else {
        return Err(anyhow::anyhow!("table {table} is not a table of columns"));
    };
    if dialect == DialectKind::Sqlite && !options.contains_without_rowid() {
        return Ok("rowid".to_owned());
    }
    Ok((1..=columns.len())
        .map(|col| col.to_string())
        .collect::<Vec<_>>()
        .join(", "))
}
