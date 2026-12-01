//! COPY FROM STDIN on an engine connection (REL_19_0 src/backend/commands/copyfrom.c and copyfromparse.c):
//! rows arrive in CopyData messages across text, CSV, or binary formats, buffer into Memory::Budget-bounded
//! streaming waves, flush through a single wave seam, and finish on CopyDone or CopyFail.

use std::num::NonZero;

use amphora_engine::dialect::postgres::to_engine;
use amphora_engine::{LimboError, Statement};
use amphora_pg_analysis::Value;
use amphora_pg_analysis::array::Dimension;
use amphora_pg_analysis::copy::{CopyIn as Spec, Event, Reader, Refused, copy_in};
use amphora_pg_parser::tree::{NodeId, Tree};

use super::execute::{Block, Executor, Ran, Stop, complete, engine, refusal};
use super::session::{Copy, Flow};
use super::wire::{self, PgError, SqlState};
use crate::memory::Charge;

/// A COPY under way.
pub(super) struct CopyIn {
    spec: Spec,
    reader: Reader,
    insert: Statement,
    rows: Vec<(u64, Vec<Option<Value>>)>,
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

/// Heap bytes owned by a non-array [`Value`] beyond its enum slot.
fn scalar_bytes(value: &Value) -> usize {
    match value {
        Value::Text(s) | Value::Numeric(s) | Value::Unknown(s) => s.len(),
        Value::Bool(_)
        | Value::Char(_)
        | Value::Int4(_)
        | Value::Int8(_)
        | Value::Oid(_)
        | Value::Timestamp(_)
        | Value::Array(_) => 0,
    }
}

/// Heap bytes owned by a [`Value`] beyond its enum slot (flat: PostgreSQL array elements are scalars).
fn value_bytes(value: &Value) -> usize {
    match value {
        Value::Array(array) => array
            .dimensions
            .len()
            .saturating_mul(std::mem::size_of::<Dimension>())
            .saturating_add(
                array
                    .elements
                    .iter()
                    .map(|el| {
                        std::mem::size_of::<Option<Value>>()
                            .saturating_add(el.as_ref().map_or(0, scalar_bytes))
                    })
                    .fold(0, usize::saturating_add),
            ),
        other => scalar_bytes(other),
    }
}

/// Bytes held by one buffered row entry in `CopyIn::rows`.
fn row_bytes(row: &[Option<Value>]) -> usize {
    std::mem::size_of::<(u64, Vec<Option<Value>>)>().saturating_add(
        row.iter()
            .map(|slot| {
                std::mem::size_of::<Option<Value>>()
                    .saturating_add(slot.as_ref().map_or(0, value_bytes))
            })
            .fold(0, usize::saturating_add),
    )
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

    /// Reserves `Memory::Budget` room for the next row in the current wave; if full, flushes the
    /// wave and drops its charges before retrying once.
    fn reserve_wave(&mut self, copy: &mut CopyIn, row_size: usize) -> Result<(), PgError> {
        let needed = copy.wave_bytes.saturating_add(row_size);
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
            if let Some(charge) = self.charge(row_size)? {
                copy.wave_held.push(charge);
            }
            copy.wave_charged = row_size;
            copy.wave_bytes = row_size;
            return Ok(());
        }
        if let Some(charge) = self.charge(row_size)? {
            copy.wave_held.push(charge);
        }
        copy.wave_charged = row_size;
        copy.wave_bytes = row_size;
        Ok(())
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
                    let needed = row_bytes(&values);
                    self.reserve_wave(copy, needed)?;
                    copy.rows.push((number, values));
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

    /// Single wave-flush seam: inserts the buffered wave and releases its `Memory::Budget` charges
    /// immediately after dropping the row buffers. Downstream `W4-B2` wires straight into this helper.
    fn flush_wave(&mut self, copy: &mut CopyIn) -> Result<(), PgError> {
        if copy.rows.is_empty() {
            copy.wave_bytes = 0;
            copy.wave_charged = 0;
            copy.wave_held.clear();
            return Ok(());
        }
        let rows = std::mem::take(&mut copy.rows);
        let result = (|| {
            for (number, row) in &rows {
                let context = copy.spec.at_line(*number);
                self.copy_insert(copy, row)
                    .map_err(|error| error.with_context(context))?;
                copy.copied = copy.copied.saturating_add(1);
            }
            Ok(())
        })();
        drop(rows);
        copy.wave_bytes = 0;
        copy.wave_charged = 0;
        copy.wave_held.clear();
        result
    }

    fn copy_insert(&mut self, copy: &mut CopyIn, row: &[Option<Value>]) -> Result<(), PgError> {
        copy.insert.reset().map_err(engine)?;
        for (at, &col_idx) in copy.spec.fields.iter().enumerate() {
            let column = copy.spec.columns.get(col_idx).ok_or_else(|| {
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
                None => amphora_engine::Value::Null,
                Some(value) => to_engine(column.type_oid, value).map_err(engine)?,
            };
            let index = at.checked_add(1).and_then(NonZero::new).ok_or_else(|| {
                PgError::error(SqlState::INTERNAL_ERROR, "a COPY has too many columns")
            })?;
            copy.insert.bind_at(index, stored).map_err(engine)?;
        }
        match self.step(&mut copy.insert) {
            Ok(Ran::Done(_)) => Ok(()),
            // COPY doesn't wait for another session's transaction here.
            Ok(Ran::Waits(_)) => Err(engine(LimboError::SerializationFailure)),
            Err(LimboError::Constraint(message)) => {
                if let Some(expr) = message.strip_prefix("CHECK constraint failed: ") {
                    Err(PgError::error(
                        SqlState::new("23514"),
                        format!(
                            "new row for relation \"{}\" violates check constraint \"{expr}\"",
                            copy.spec.relname
                        ),
                    ))
                } else {
                    Err(engine(LimboError::Constraint(message)))
                }
            }
            Err(error) => Err(engine(error)),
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
