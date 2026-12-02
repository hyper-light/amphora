//! COPY FROM STDIN on an engine connection (REL_19_0 src/backend/commands/copyfrom.c and copyfromparse.c):
//! rows arrive in CopyData messages across text, CSV, or binary formats, buffer into Memory::Budget-bounded
//! streaming waves, flush through a single wave seam, and finish on CopyDone or CopyFail.

use std::num::NonZero;
use std::sync::Arc;

use amphora_engine::dialect::postgres::to_engine;
use amphora_engine::schema::{IndexState, allow_user_dml};
use amphora_engine::{
    BulkInsertOpts, Connection, FkCheckMode, LimboError, Statement, Value as EngineValue,
};
use amphora_engine_parser::ast::ResolveType;
use amphora_pg_analysis::Value;
use amphora_pg_analysis::copy::{CopyIn as Spec, Event, Reader, Refused, copy_in};
use amphora_pg_parser::tree::{NodeId, Tree};

use super::execute::{Block, Executor, Ran, Stop, complete, engine, refusal};
use super::session::{Copy, Flow};
use super::wire::{self, PgError, SqlState};
use crate::memory::Charge;

/// One decoded and engine-converted COPY row waiting in the current wave.
struct BufferedRow {
    number: u64,
    values: Vec<EngineValue>,
}

impl AsRef<[EngineValue]> for BufferedRow {
    fn as_ref(&self) -> &[EngineValue] {
        &self.values
    }
}

/// A COPY under way.
pub(super) struct CopyIn {
    spec: Spec,
    reader: Reader,
    insert: Statement,
    rows: Vec<BufferedRow>,
    /// Whether this COPY target is eligible to flush waves through `Connection::bulk_insert_rows`.
    bulk_eligible: bool,
    /// Whether the current wave's charges include `bulk_insert_rows`'s transient flat-row copy.
    wave_bulk_charged: bool,
    wave_bytes: usize,
    wave_charged: usize,
    wave_held: Vec<Charge>,
    input_charged: usize,
    input_held: Vec<Charge>,
    copied: u64,
    /// Whether its transaction began with it: it ends with it.
    own: bool,
}

/// What goes on once a COPY has ended.
pub(super) enum Then {
    Query(super::execute::Query),
    /// An Execute, whose answer no ReadyForQuery ends.
    Execute,
}

/// Heap bytes owned by one [`EngineValue`] beyond its enum slot.
fn engine_value_bytes(value: &EngineValue) -> usize {
    match value {
        EngineValue::Text(text) => text.as_str().len(),
        EngineValue::Blob(blob) => blob.len(),
        EngineValue::Null | EngineValue::Numeric(_) => 0,
    }
}

/// Bytes held by one row's cell vector (both in [`BufferedRow::values`] and in
/// `Connection::bulk_insert_rows`'s transient flat `DirectRows` buffer).
fn row_cells_bytes(values: &[EngineValue]) -> usize {
    values
        .iter()
        .map(|val| std::mem::size_of::<EngineValue>().saturating_add(engine_value_bytes(val)))
        .fold(0, usize::saturating_add)
}

/// Bytes held by one [`BufferedRow`] entry in [`CopyIn::rows`].
fn buffered_row_bytes(cells_bytes: usize) -> usize {
    std::mem::size_of::<BufferedRow>().saturating_add(cells_bytes)
}

fn conflict_is_default_abort(conflict: Option<ResolveType>) -> bool {
    matches!(conflict, None | Some(ResolveType::Abort))
}

/// Maps engine execution errors during `COPY FROM STDIN` to exact PostgreSQL 19 SQLSTATEs.
fn copy_engine_error(relname: &str, error: LimboError) -> PgError {
    match error {
        LimboError::Constraint(message) => {
            if let Some(expr) = message.strip_prefix("CHECK constraint failed: ") {
                PgError::error(
                    SqlState::new("23514"),
                    format!(
                        "new row for relation \"{relname}\" violates check constraint \"{expr}\""
                    ),
                )
            } else {
                engine(LimboError::Constraint(message))
            }
        }
        LimboError::ForeignKeyConstraint(_) => PgError::error(
            SqlState::new("23503"),
            format!("insert or update on table \"{relname}\" violates foreign key constraint"),
        ),
        other => engine(other),
    }
}

/// Converts one decoded COPY row in table-column order into engine values in `spec.fields` order.
fn convert_row(spec: &Spec, row: &[Option<Value>]) -> Result<Vec<EngineValue>, PgError> {
    let mut converted = Vec::with_capacity(spec.fields.len());
    for &col_idx in &spec.fields {
        let column = spec.columns.get(col_idx).ok_or_else(|| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "a column of the copied table is missing",
            )
        })?;
        let value = row.get(col_idx).ok_or_else(|| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "a column value of the copied row is missing",
            )
        })?;
        let stored = match value {
            None => EngineValue::Null,
            Some(value) => to_engine(column.type_oid, value).map_err(engine)?,
        };
        converted.push(stored);
    }
    Ok(converted)
}

/// Returns `true` only when `spec` resolves unambiguously to an eligible `public`-schema B-tree
/// table for `Connection::bulk_insert_rows`'s fast path; otherwise fails closed to `copy_insert`.
fn is_bulk_eligible(
    conn: &Arc<Connection>,
    spec: &Spec,
    session: &amphora_pg_analysis::Session<'_>,
) -> bool {
    if spec.fields.is_empty() || !allow_user_dml(&spec.relname) {
        return false;
    }
    let Some(public_ns) = session.relations.namespace("public") else {
        return false;
    };
    let Some((rel_ns, rel_name)) = session.relations.name(spec.relation) else {
        return false;
    };
    if rel_ns != public_ns || rel_name != spec.relname {
        return false;
    }

    let schema = conn.current_schema();
    if schema.is_materialized_view(&spec.relname) {
        return false;
    }
    let Some(table) = schema.get_table(&spec.relname).and_then(|t| t.btree()) else {
        return false;
    };
    if !table.has_rowid
        || table.has_autoincrement
        || table.is_strict
        || table.has_virtual_columns
        || !conflict_is_default_abort(table.rowid_alias_conflict_clause)
        || table
            .unique_sets
            .iter()
            .any(|u| !conflict_is_default_abort(u.conflict_clause))
        || !schema
            .get_dependent_materialized_views(&table.name)
            .is_empty()
        || schema.get_triggers_for_table(&table.name).next().is_some()
    {
        return false;
    }

    for col in table.columns() {
        if col.is_generated()
            || col.dropped()
            || col.hidden()
            || col.is_array()
            || !conflict_is_default_abort(col.notnull_conflict_clause)
            || schema.get_type_def(&col.ty_str, false).is_some()
            || schema
                .resolve_type(&col.ty_str, false)
                .ok()
                .flatten()
                .is_some()
        {
            return false;
        }
    }

    let mut supplies_non_null_rowid_alias = false;
    for &col_idx in &spec.fields {
        let Some(spec_col) = spec.columns.get(col_idx) else {
            return false;
        };
        let Some((_, table_col)) = table.get_column(&spec_col.name) else {
            return false;
        };
        if table_col.is_rowid_alias()
            && table.pk_layout.forbids_null_rowid_alias()
            && table_col.notnull()
        {
            supplies_non_null_rowid_alias = true;
        }
    }

    let mut has_unique_index = false;
    for idx in schema.get_indices(&table.name) {
        if idx.where_clause.is_some()
            || idx.index_method.is_some()
            || idx.state != IndexState::Public
            || !idx.has_rowid
            || !conflict_is_default_abort(idx.on_conflict)
            || idx.columns.is_empty()
            || idx.columns.iter().any(|ic| ic.expr.is_some())
        {
            return false;
        }
        if idx.unique {
            has_unique_index = true;
        }
    }

    if conn.foreign_keys_enabled() {
        if schema.any_resolved_fks_referencing(&table.name) {
            return false;
        }
        if table
            .foreign_keys
            .iter()
            .any(|fk| fk.parent_table.eq_ignore_ascii_case(&table.name))
        {
            return false;
        }
    }

    // Automatic rowids on PostgreSQL versioned storage with a secondary UNIQUE index fail closed
    // inside `bulk_insert_rows` to multi-row SQL fallback; stay on the prepared `copy.insert`.
    if !supplies_non_null_rowid_alias && has_unique_index {
        return false;
    }

    true
}

impl Executor {
    /// `BeginCopyFrom` and the start of `CopyFrom`: the statement's transaction, CopyInResponse, and what FREEZE needs.
    pub(super) fn copy_begin(
        &mut self,
        sql: &str,
        tree: &Tree,
        id: NodeId,
        out: &mut Vec<u8>,
    ) -> Result<Box<CopyIn>, PgError> {
        let mut spec = {
            let session = self.analysis(None);
            copy_in(tree, id, &session)
                .map_err(|e| refusal(e, sql))?
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "not a COPY"))?
        };
        self.allow_omitted_defaults(&mut spec)?;
        let own = self.block == Block::None;
        if own {
            self.begin()?;
        } else {
            self.ensure_transaction()?;
        }
        let started = self.copy_started(&spec, own, out);
        if started.is_err() && own {
            self.end();
        }
        started
    }

    /// Defers `NOT NULL` checks for columns omitted from `COPY`'s column list that declare a
    /// `DEFAULT` so the engine applies the default expression during `INSERT` (still enforcing
    /// `NOT NULL` if the default evaluates to `NULL`).
    fn allow_omitted_defaults(&self, spec: &mut Spec) -> Result<(), PgError> {
        let has_omitted_not_null = spec
            .columns
            .iter()
            .enumerate()
            .any(|(idx, col)| col.not_null && !spec.fields.contains(&idx));
        if !has_omitted_not_null {
            return Ok(());
        }
        let mut stmt = self.prepare(
            "SELECT attname, atthasdef FROM pg_attribute WHERE attrelid = ?1 AND attnum > 0 AND attisdropped = 0 ORDER BY attnum",
        )?;
        stmt.bind_at(
            NonZero::<usize>::MIN,
            amphora_engine::Value::Numeric(amphora_engine::Numeric::Integer(i64::from(
                spec.relation,
            ))),
        )
        .map_err(engine)?;
        let rows = stmt.run_collect_rows().map_err(engine)?;
        for row in rows {
            let Some(amphora_engine::Value::Text(name)) = row.first() else {
                continue;
            };
            let has_default = matches!(
                row.get(1),
                Some(amphora_engine::Value::Numeric(
                    amphora_engine::Numeric::Integer(1)
                ))
            );
            if !has_default {
                continue;
            }
            if let Some((idx, col)) = spec
                .columns
                .iter_mut()
                .enumerate()
                .find(|(_, col)| col.name == name.as_str())
                && !spec.fields.contains(&idx)
            {
                col.not_null = false;
            }
        }
        Ok(())
    }

    fn copy_started(
        &mut self,
        spec: &Spec,
        own: bool,
        out: &mut Vec<u8>,
    ) -> Result<Box<CopyIn>, PgError> {
        let names: Vec<String> = spec
            .fields
            .iter()
            .map(|&at| {
                spec.columns
                    .get(at)
                    .map(|column| format!("\"{}\"", column.name.replace('"', "\"\"")))
                    .ok_or_else(|| {
                        PgError::error(
                            SqlState::INTERNAL_ERROR,
                            "a column of the copied table is missing",
                        )
                    })
            })
            .collect::<Result<_, _>>()?;
        let binds: Vec<String> = (1..=spec.fields.len()).map(|n| format!("?{n}")).collect();
        let text = if names.is_empty() {
            format!(
                "INSERT INTO \"{}\" DEFAULT VALUES",
                spec.relname.replace('"', "\"\"")
            )
        } else {
            format!(
                "INSERT INTO \"{}\"({}) VALUES ({})",
                spec.relname.replace('"', "\"\""),
                names.join(", "),
                binds.join(", ")
            )
        };
        let insert = self.prepare(&text)?;
        let bulk_eligible = {
            let conn = Arc::clone(&insert.get_program().connection);
            let session = self.analysis(None);
            is_bulk_eligible(&conn, spec, &session)
        };
        // ReceiveCopyBegin: overall format byte and per-column format codes (0 = text/csv, 1 = binary).
        let overall = spec.format.wire_format();
        let col_format = i16::from(overall);
        let count = i16::try_from(spec.fields.len())
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "a COPY has too many columns"))?;
        wire::message(out, b'G', |out| {
            out.push(overall);
            out.extend_from_slice(&count.to_be_bytes());
            for _ in 0..count {
                out.extend_from_slice(&col_format.to_be_bytes());
            }
        })?;
        if spec.freeze {
            if self.holds_a_ready_portal() {
                return Err(PgError::error(
                    SqlState::new("25000"),
                    "cannot perform COPY FREEZE because of prior transaction activity",
                ));
            }
            if !self.made_or_emptied(spec.relation) {
                return Err(PgError::error(
                    SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE,
                    "cannot perform COPY FREEZE because the table was not created or truncated in the current subtransaction",
                ));
            }
        }
        let reader = spec.reader();
        Ok(Box::new(CopyIn {
            spec: spec.clone(),
            reader,
            insert,
            rows: Vec::new(),
            bulk_eligible,
            wave_bulk_charged: true,
            wave_bytes: 0,
            wave_charged: 0,
            wave_held: Vec::new(),
            input_charged: 0,
            input_held: Vec::new(),
            copied: 0,
            own,
        }))
    }

    /// A message of a COPY under way: [`Flow::CopyIn`] while it goes on.
    pub(super) fn copy_message(
        &mut self,
        message: Copy<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let Some((mut copy, then)) = self.copying.take() else {
            return Ok(Flow::Done);
        };
        let ended = match message {
            Copy::Data(data) => {
                if let Err(error) = self.copy_data(&mut copy, data) {
                    Err(error)
                } else {
                    self.copying = Some((copy, then));
                    return Ok(Flow::CopyIn);
                }
            }
            Copy::Fail(reason) => Err(PgError::error(
                SqlState::new("57014"),
                format!("COPY from stdin failed: {reason}"),
            )
            .with_context(copy.spec.at_line(copy.reader.number().saturating_add(1)))),
            Copy::Done => self.copy_done(&mut copy, out),
        };
        match (ended, then) {
            (Ok(()), Then::Query(mut query)) => {
                query.at = query.at.saturating_add(1);
                self.run_query(query, None, out)
            }
            (Ok(()), Then::Execute) => {
                self.pipelining = true;
                Ok(Flow::Done)
            }
            (Err(error), then) => {
                if copy.own {
                    self.end();
                }
                drop(copy);
                self.refused(&error, out)?;
                Ok(match then {
                    Then::Query(_) => Flow::Done,
                    Then::Execute => Flow::Refused,
                })
            }
        }
    }

    /// Charges incoming bytes against `Memory::Budget`, flushing any buffered wave first if tight.
    fn reserve_input(&mut self, copy: &mut CopyIn, data_len: usize) -> Result<(), PgError> {
        let wanted = copy.reader.buffered_bytes().saturating_add(data_len);
        if wanted <= copy.input_charged {
            return Ok(());
        }
        let deficit = wanted.saturating_sub(copy.input_charged);
        let grant = deficit.max(copy.input_charged);
        if let Ok(charge) = self.charge(grant) {
            if let Some(charge) = charge {
                copy.input_held.push(charge);
            }
            copy.input_charged = copy.input_charged.saturating_add(grant);
            return Ok(());
        }
        if grant > deficit
            && let Ok(charge) = self.charge(deficit)
        {
            if let Some(charge) = charge {
                copy.input_held.push(charge);
            }
            copy.input_charged = copy.input_charged.saturating_add(deficit);
            return Ok(());
        }
        if !copy.rows.is_empty() {
            self.flush_wave(copy)?;
        }
        if let Some(charge) = self.charge(deficit)? {
            copy.input_held.push(charge);
        }
        copy.input_charged = copy.input_charged.saturating_add(deficit);
        Ok(())
    }

    /// Releases input charges once the streaming reader has drained every buffered byte.
    fn release_drained_input(copy: &mut CopyIn) {
        copy.reader.compact_if_empty();
        if copy.reader.buffered_bytes() == 0 {
            copy.input_held.clear();
            copy.input_charged = 0;
        }
    }

    /// Reserves `Memory::Budget` room for the next row in the current wave (including the
    /// transient flat-row copy `Connection::bulk_insert_rows` allocates when `bulk_eligible`);
    /// if full, flushes the wave and drops its charges before retrying once.
    fn reserve_wave(
        &mut self,
        copy: &mut CopyIn,
        buffered_bytes: usize,
        cells_bytes: usize,
    ) -> Result<(), PgError> {
        if !copy.wave_bulk_charged && !copy.rows.is_empty() {
            self.flush_wave(copy)?;
        }
        let bulk_overhead = if copy.bulk_eligible { cells_bytes } else { 0 };
        let row_total = buffered_bytes.saturating_add(bulk_overhead);
        let needed = copy.wave_bytes.saturating_add(row_total);
        if needed <= copy.wave_charged {
            copy.wave_bytes = needed;
            return Ok(());
        }
        let deficit = needed.saturating_sub(copy.wave_charged);
        let grant = deficit.max(copy.wave_charged);
        if let Ok(charge) = self.charge(grant) {
            if let Some(charge) = charge {
                copy.wave_held.push(charge);
            }
            copy.wave_charged = copy.wave_charged.saturating_add(grant);
            copy.wave_bytes = needed;
            return Ok(());
        }
        if grant > deficit
            && let Ok(charge) = self.charge(deficit)
        {
            if let Some(charge) = charge {
                copy.wave_held.push(charge);
            }
            copy.wave_charged = copy.wave_charged.saturating_add(deficit);
            copy.wave_bytes = needed;
            return Ok(());
        }
        if !copy.rows.is_empty() {
            self.flush_wave(copy)?;
        }
        // Re-read `bulk_eligible` after flushing in case the flushed wave fell back permanently.
        let bulk_overhead = if copy.bulk_eligible { cells_bytes } else { 0 };
        let row_total = buffered_bytes.saturating_add(bulk_overhead);
        match self.charge(row_total) {
            Ok(charge) => {
                if let Some(charge) = charge {
                    copy.wave_held.push(charge);
                }
                copy.wave_charged = row_total;
                copy.wave_bytes = row_total;
                copy.wave_bulk_charged = true;
                Ok(())
            }
            Err(_) if bulk_overhead > 0 => {
                if let Some(charge) = self.charge(buffered_bytes)? {
                    copy.wave_held.push(charge);
                }
                copy.wave_charged = buffered_bytes;
                copy.wave_bytes = buffered_bytes;
                copy.wave_bulk_charged = false;
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// CopyData: charge input, decode rows into budget-bounded waves, and flush completed waves.
    fn copy_data(&mut self, copy: &mut CopyIn, data: &[u8]) -> Result<(), PgError> {
        self.reserve_input(copy, data.len())?;
        copy.reader.push(data);
        self.copy_drain(copy, false)?;
        Self::release_drained_input(copy);
        if !copy.rows.is_empty() {
            self.flush_wave(copy)?;
        }
        Ok(())
    }

    /// Drains all complete rows currently buffered in `copy.reader`, through EOF when `eof`.
    fn copy_drain(&mut self, copy: &mut CopyIn, eof: bool) -> Result<(), PgError> {
        loop {
            let next = {
                let session = self.analysis(Some(self.began));
                copy.reader.next_row(&copy.spec, &session, eof)
            };
            match next {
                Ok(Event::More) => return Ok(()),
                Ok(Event::End) => {
                    Self::release_drained_input(copy);
                    return self.flush_wave(copy);
                }
                Ok(Event::Row { number, values, .. }) => {
                    let converted = match convert_row(&copy.spec, &values) {
                        Ok(converted) => converted,
                        Err(error) => {
                            drop(values);
                            if !copy.rows.is_empty() {
                                self.flush_wave(copy)?;
                            }
                            return Err(error.with_context(copy.spec.at_line(number)));
                        }
                    };
                    drop(values);
                    let cells = row_cells_bytes(&converted);
                    let buffered = buffered_row_bytes(cells);
                    self.reserve_wave(copy, buffered, cells)?;
                    copy.rows.push(BufferedRow {
                        number,
                        values: converted,
                    });
                }
                Err(Refused { error, context }) => {
                    if !copy.rows.is_empty() {
                        self.flush_wave(copy)?;
                    }
                    return Err(refusal(error, "").with_context(context));
                }
            }
        }
    }

    /// Single wave-flush seam: inserts the buffered wave through `Connection::bulk_insert_rows`
    /// when eligible (replaying row-by-row via `copy_insert` on row-level constraint failures for
    /// exact PG 19 `CONTEXT: COPY <table>, line <N>` attribution) and releases `Memory::Budget`
    /// charges strictly after dropping the row buffers (`free-before-refund`).
    fn flush_wave(&mut self, copy: &mut CopyIn) -> Result<(), PgError> {
        if copy.rows.is_empty() {
            copy.wave_bytes = 0;
            copy.wave_charged = 0;
            copy.wave_bulk_charged = true;
            copy.wave_held.clear();
            return Ok(());
        }
        let rows = std::mem::take(&mut copy.rows);
        let use_bulk = copy.bulk_eligible && copy.wave_bulk_charged;
        let result = if use_bulk {
            self.flush_wave_bulk(copy, &rows)
        } else {
            self.flush_wave_rows(copy, &rows)
        };
        drop(rows);
        copy.wave_bytes = 0;
        copy.wave_charged = 0;
        copy.wave_bulk_charged = true;
        copy.wave_held.clear();
        result
    }

    fn flush_wave_bulk(&mut self, copy: &mut CopyIn, rows: &[BufferedRow]) -> Result<(), PgError> {
        let Some(first_number) = rows.first().map(|row| row.number) else {
            return Ok(());
        };
        let col_names: Vec<&str> = copy
            .spec
            .fields
            .iter()
            .map(|&col_idx| {
                copy.spec
                    .columns
                    .get(col_idx)
                    .map(|col| col.name.as_str())
                    .ok_or_else(|| {
                        PgError::error(
                            SqlState::INTERNAL_ERROR,
                            "a column of the copied table is missing",
                        )
                    })
            })
            .collect::<Result<_, _>>()?;
        copy.insert.reset().map_err(engine)?;
        let conn = Arc::clone(&copy.insert.get_program().connection);
        // PG 19 `COPY FROM` is a single statement whose immediate FK checks (`RI_FKey_check_ins`)
        // run as AFTER triggers at statement end (`AfterTriggerEndQuery`), matching `PostBatch`.
        let outcome = conn.bulk_insert_rows(
            &copy.spec.relname,
            Some(&col_names),
            rows,
            BulkInsertOpts {
                fk_check_mode: FkCheckMode::PostBatch,
            },
        );
        drop(conn);
        match outcome {
            Ok(outcome) => {
                let expected = u64::try_from(rows.len()).map_err(|_| {
                    PgError::error(SqlState::INTERNAL_ERROR, "COPY wave row count overflow")
                })?;
                if outcome.used_fast_path {
                    if outcome.rows_inserted != expected {
                        return Err(PgError::error(
                            SqlState::INTERNAL_ERROR,
                            format!(
                                "COPY bulk insert count mismatch: inserted {} of {} rows",
                                outcome.rows_inserted, expected
                            ),
                        )
                        .with_context(copy.spec.at_line(first_number)));
                    }
                } else {
                    copy.bulk_eligible = false;
                }
                copy.copied = copy
                    .copied
                    .checked_add(outcome.rows_inserted)
                    .ok_or_else(|| {
                        PgError::error(SqlState::INTERNAL_ERROR, "COPY row count overflow")
                    })?;
                Ok(())
            }
            Err(
                error @ (LimboError::Constraint(_)
                | LimboError::ForeignKeyConstraint(_)
                | LimboError::Postgres { .. }),
            ) => {
                // `bulk_insert_rows` rolled back its statement savepoint atomically, leaving zero
                // rows from this wave applied. Replay row-by-row via `copy_insert` so the exact
                // lowest failing row produces PG 19 `CONTEXT: COPY <table>, line <N>` and SQLSTATE.
                self.flush_wave_rows(copy, rows)?;
                Err(copy_engine_error(&copy.spec.relname, error)
                    .with_context(copy.spec.at_line(first_number)))
            }
            Err(error) => Err(copy_engine_error(&copy.spec.relname, error)
                .with_context(copy.spec.at_line(first_number))),
        }
    }

    fn flush_wave_rows(&mut self, copy: &mut CopyIn, rows: &[BufferedRow]) -> Result<(), PgError> {
        let mut result = Ok(());
        for row in rows {
            let context = copy.spec.at_line(row.number);
            match self.copy_insert(copy, &row.values) {
                Ok(inserted) => {
                    copy.copied = copy.copied.checked_add(inserted).ok_or_else(|| {
                        PgError::error(SqlState::INTERNAL_ERROR, "COPY row count overflow")
                    })?;
                }
                Err(error) => {
                    result = Err(error.with_context(context));
                    break;
                }
            }
        }
        copy.insert.clear_bindings();
        result
    }

    fn copy_insert(&mut self, copy: &mut CopyIn, values: &[EngineValue]) -> Result<u64, PgError> {
        copy.insert.reset().map_err(engine)?;
        for (at, value) in values.iter().enumerate() {
            let index = at.checked_add(1).and_then(NonZero::new).ok_or_else(|| {
                PgError::error(SqlState::INTERNAL_ERROR, "a COPY has too many columns")
            })?;
            copy.insert.bind_at(index, value.clone()).map_err(engine)?;
        }
        match self.step(&mut copy.insert) {
            Ok(Ran::Done(changed)) => Ok(u64::try_from(changed.max(0)).unwrap_or(0)),
            // COPY doesn't wait for another session's transaction here.
            Ok(Ran::Waits(_)) => Err(engine(LimboError::SerializationFailure)),
            Err(error) => Err(copy_engine_error(&copy.spec.relname, error)),
        }
    }

    /// CopyDone: drains remaining rows, flushes the final wave, commits own transaction, and emits `COPY <N>`.
    fn copy_done(&mut self, copy: &mut CopyIn, out: &mut Vec<u8>) -> Result<(), PgError> {
        self.copy_drain(copy, true)?;
        Self::release_drained_input(copy);
        self.flush_wave(copy)?;
        if copy.own {
            self.conn_commit()?;
        }
        complete(out, &format!("COPY {}", copy.copied))
    }
}

impl Stop {
    /// A COPY began: its data is to come.
    pub(super) fn copy(copy: Box<CopyIn>) -> Self {
        Self::Copy(copy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use amphora_engine::{ConnectOpts, Database, PlatformIO, PostgresDialect};
    use amphora_pg_analysis::copy::{CopyFormat, HeaderMode};
    use amphora_pg_analysis::{Column, Relations};
    use amphora_pg_catalog::SearchPath;
    use amphora_pg_catalog::data::type_oid;

    struct CustomSchemaRelations {
        public_oid: u32,
        rel_ns: u32,
        rel_name: String,
    }

    impl Relations for CustomSchemaRelations {
        fn namespace(&self, name: &str) -> Option<u32> {
            if name == "public" {
                Some(self.public_oid)
            } else {
                None
            }
        }

        fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
            if namespace == self.rel_ns && name == self.rel_name {
                Some(16384)
            } else {
                None
            }
        }

        fn name(&self, oid: u32) -> Option<(u32, String)> {
            (oid == 16384).then(|| (self.rel_ns, self.rel_name.clone()))
        }

        fn namespace_name(&self, oid: u32) -> Option<String> {
            if oid == self.public_oid {
                Some("public".to_owned())
            } else {
                Some("custom".to_owned())
            }
        }

        fn columns(&self, _oid: u32) -> Vec<Column> {
            vec![Column {
                name: "id".to_owned(),
                type_oid: type_oid::INT4,
                typmod: -1,
                not_null: false,
            }]
        }

        fn primary_key(&self, _relation: u32) -> Vec<usize> {
            Vec::new()
        }

        fn index(&self, _relation: u32, _name: &str) -> bool {
            false
        }
    }

    #[test]
    fn bulk_eligibility_rejects_non_public_schema_and_empty_fields() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("copy_elig.db");
        let db = Database::open_file(
            Arc::new(PlatformIO::new().unwrap()),
            path.to_str().unwrap(),
            Arc::new(PostgresDialect::new()),
        )
        .unwrap();
        let conn = db
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(amphora_engine::storage::versioned::memory::machine()),
            )
            .unwrap();
        conn.execute("CREATE TABLE items (id int)").unwrap();

        let tz = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let base_spec = Spec {
            relation: 16384,
            relname: "items".to_owned(),
            columns: vec![Column {
                name: "id".to_owned(),
                type_oid: type_oid::INT4,
                typmod: -1,
                not_null: false,
            }],
            fields: vec![0],
            format: CopyFormat::Text {
                delimiter: b'\t',
                null: "\\N".to_owned(),
                header: HeaderMode::None,
            },
            freeze: false,
        };

        // Positive control: `public` schema with non-empty fields is eligible.
        let public_rel = CustomSchemaRelations {
            public_oid: 2200,
            rel_ns: 2200,
            rel_name: "items".to_owned(),
        };
        let path_pub = SearchPath::new(&["public"], "ada", None, |n| public_rel.namespace(n));
        let sess_pub = amphora_pg_analysis::Session {
            path: &path_pub,
            relations: &public_rel,
            time_zone: &tz,
            now: None,
        };
        assert!(is_bulk_eligible(&conn, &base_spec, &sess_pub));

        // Non-public schema fails closed to `copy_insert`.
        let custom_rel = CustomSchemaRelations {
            public_oid: 2200,
            rel_ns: 9999,
            rel_name: "items".to_owned(),
        };
        let sess_custom = amphora_pg_analysis::Session {
            path: &path_pub,
            relations: &custom_rel,
            time_zone: &tz,
            now: None,
        };
        assert!(!is_bulk_eligible(&conn, &base_spec, &sess_custom));

        // Empty column list (`DEFAULT VALUES`) fails closed to `copy_insert`.
        let mut empty_fields = base_spec;
        empty_fields.fields.clear();
        assert!(!is_bulk_eligible(&conn, &empty_fields, &sess_pub));
    }
}
