//! The SQLite wire's `Q` connections as the daemon serves them (SQLITE-W2 / W2-5, `T-T1.3.1`):
//! one connection's pipelined request loop over TCP, TLS, or multi-shard local sockets
//! (`hyper_rt::local::serve`), streaming adjacent buffered point lookups in engine-chosen read
//! bursts, coalescing outgoing frames via `try_write_vectored`, and holding fenced answers behind
//! exact commit durability (`Storage::register_durable_waker`).

use std::io::IoSlice;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use amphora_api::{Refusal, Statement as WireStatement, Value};
use amphora_engine::LimboError;
use amphora_engine::storage::versioned::switch::DurableFence;
use anyhow::{anyhow, bail, ensure};
use hyper_rt::local::LocalStream;
use hyper_rt::runtime::Runtime;
use hyper_rt::tcp::{ConnectionBudget, TcpStream};

use crate::daemon::{
    AsyncStream, DaemonContext, SqlEngine, answer_or_refuse, handle_local_connection, with_deadline,
};
use crate::lifecycle::{InFlightGuard, Refused};
use crate::memory::{Budget, Use};
use crate::metrics_http::Protocol;
use crate::serve::{SQL_VERSION, SQL_VERSION_MIN, SQL_VERSION_PREPARED, SqlAnswer, SqlRequest};
use crate::sqlite_wire::{
    BurstStep, FrameReader, FrameWriter, Next, PreparedExec, Session, WriteReply,
    decode_prepared_exec,
};

/// Serves one `Q` connection, its requests pipelined: every whole request buffered is run and
/// answered into one buffer before the connection writes, and those answers leave in one
/// non-blocking vectored write when socket room permits. Adjacent buffered read-only lookups run
/// inside a scoped engine-chosen read burst (`Connection::begin_read_burst`) that always ends
/// before any write, control request, non-fast-path read, or socket read.
pub(crate) async fn run_native_q_loop(
    stream: &mut AsyncStream,
    ctx: &Arc<DaemonContext>,
    protocol: Protocol,
    refused_admission: Option<Refused>,
) -> anyhow::Result<()> {
    if let Some(refused) = refused_admission {
        return refuse_admission(stream, ctx, refused).await;
    }
    let mut agreed: Option<u32> = None;
    let mut reader = FrameReader::new(amphora_api::REQUEST_MAX, Arc::clone(&ctx.budget));
    let mut writer = FrameWriter::new(Arc::clone(&ctx.budget));
    let mut engine = SqlEngine::for_connection(ctx);
    let mut ended = false;
    // Held from a batch's first request until its last answer has left, so graceful shutdown
    // waits for answers held on commit durability.
    let mut batch: Option<InFlightGuard> = None;
    let mut frame_deadline: Option<Instant> = None;
    let mut skip_burst_remaining: usize = 0;
    loop {
        let batch_started = Instant::now();
        let batch_until = batch_started
            .checked_add(ctx.deadline)
            .unwrap_or(batch_started);
        let batch_ctx = BatchCtx {
            ctx,
            version: agreed.unwrap_or(0),
            until: batch_until,
        };
        if let SqlEngine::Sqlite(Ok(session)) = &mut engine {
            session.set_burst_timeout(ctx.deadline);
        }
        let mut drained = false;
        let mut metrics = BatchMetrics::default();
        {
            let mut burst_charge = BurstCharge::new(&ctx.budget);
            let mut params_scratch: Vec<Value> = Vec::new();
            while !writer.full() {
                if ended {
                    drained = true;
                    break;
                }
                let frame_start = reader.position();
                let range = match reader.next() {
                    Ok(Next::Frame(range)) => {
                        frame_deadline = None;
                        range
                    }
                    Ok(Next::More) => {
                        drained = true;
                        break;
                    }
                    Err(refusal) => {
                        let at = writer.len();
                        writer.push_refusal(refusal)?;
                        writer.answered(at, None);
                        ended = true;
                        drained = true;
                        break;
                    }
                };
                if batch.is_none() {
                    batch = ctx.lifecycle.enter_in_flight().ok();
                }
                if let (SqlEngine::Sqlite(Ok(session)), Some(version)) = (&mut engine, agreed) {
                    let try_burst = skip_burst_remaining == 0;
                    if skip_burst_remaining > 0 {
                        skip_burst_remaining = skip_burst_remaining.saturating_sub(1);
                    }
                    if version >= SQL_VERSION_PREPARED
                        && let Some(exec_res) =
                            decode_prepared_exec(reader.payload(range.clone()), &mut params_scratch)
                    {
                        let exec = match exec_res {
                            Ok(exec) => exec,
                            Err(err) => {
                                let at = writer.len();
                                let refusal = amphora_api::invalid("SQL request", &err.to_string());
                                writer.push_refusal(refusal)?;
                                writer.answered(at, None);
                                continue;
                            }
                        };
                        if let Err(refusal) = burst_charge
                            .cover_exec_params(&params_scratch, params_scratch.capacity())
                        {
                            params_scratch = Vec::new();
                            let at = writer.len();
                            answer_or_refuse(&mut writer, Err(refusal), version, false)?;
                            writer.answered(at, None);
                            continue;
                        }
                        if let Err(refusal) = admit_request(ctx, &mut batch) {
                            params_scratch.clear();
                            let at = writer.len();
                            answer_or_refuse(&mut writer, Err(refusal), version, false)?;
                            writer.answered(at, None);
                            continue;
                        }
                        let req_ctx = BatchCtx {
                            version,
                            ..batch_ctx
                        };
                        match exec {
                            PreparedExec::Read(id) if try_burst => {
                                let replay = run_read_burst(
                                    session,
                                    req_ctx,
                                    &mut BurstRun {
                                        reader: &mut reader,
                                        writer: &mut writer,
                                        params: &mut params_scratch,
                                        charge: &mut burst_charge,
                                        metrics: &mut metrics,
                                    },
                                    frame_start,
                                    ReadReq::Prepared(id),
                                )
                                .await?;
                                skip_burst_remaining = skip_burst_remaining.saturating_add(replay);
                            }
                            PreparedExec::Read(id) => {
                                answer_sqlite_exec_read(
                                    session,
                                    req_ctx,
                                    &mut writer,
                                    id,
                                    &mut params_scratch,
                                    &mut metrics,
                                )
                                .await?;
                            }
                            PreparedExec::Write(id) => {
                                answer_sqlite_exec_write(
                                    session,
                                    req_ctx,
                                    &mut writer,
                                    id,
                                    &mut params_scratch,
                                    &mut metrics,
                                )
                                .await?;
                            }
                        }
                        continue;
                    }
                    let decoded = match postcard::from_bytes::<SqlRequest>(reader.payload(range)) {
                        Ok(request) => request,
                        Err(err) => {
                            let at = writer.len();
                            let refusal = amphora_api::invalid("SQL request", &err.to_string());
                            writer.push_refusal(refusal)?;
                            writer.answered(at, None);
                            continue;
                        }
                    };
                    if let SqlRequest::Hello { .. } = decoded {
                        let at = writer.len();
                        let refusal = amphora_api::invalid(
                            "SQL request",
                            "Hello asked twice: versions agreed",
                        );
                        writer.push_refusal(refusal)?;
                        writer.answered(at, None);
                        continue;
                    }
                    if version < decoded.version() {
                        let at = writer.len();
                        writer.push_refusal(crate::serve::unagreed(&decoded))?;
                        writer.answered(at, None);
                        continue;
                    }
                    if let Err(refusal) = burst_charge.cover_request(&decoded) {
                        let at = writer.len();
                        answer_or_refuse(&mut writer, Err(refusal), version, false)?;
                        writer.answered(at, None);
                        continue;
                    }
                    if let Err(refusal) = admit_request(ctx, &mut batch) {
                        let at = writer.len();
                        answer_or_refuse(&mut writer, Err(refusal), version, false)?;
                        writer.answered(at, None);
                        continue;
                    }
                    let req_ctx = BatchCtx {
                        version,
                        ..batch_ctx
                    };
                    if try_burst {
                        match decoded {
                            SqlRequest::ExecRead { id, params } => {
                                params_scratch = params;
                                let replay = run_read_burst(
                                    session,
                                    req_ctx,
                                    &mut BurstRun {
                                        reader: &mut reader,
                                        writer: &mut writer,
                                        params: &mut params_scratch,
                                        charge: &mut burst_charge,
                                        metrics: &mut metrics,
                                    },
                                    frame_start,
                                    ReadReq::Prepared(id),
                                )
                                .await?;
                                skip_burst_remaining = skip_burst_remaining.saturating_add(replay);
                                continue;
                            }
                            SqlRequest::Read(stmt) => {
                                let replay = run_read_burst(
                                    session,
                                    req_ctx,
                                    &mut BurstRun {
                                        reader: &mut reader,
                                        writer: &mut writer,
                                        params: &mut params_scratch,
                                        charge: &mut burst_charge,
                                        metrics: &mut metrics,
                                    },
                                    frame_start,
                                    ReadReq::Sql(stmt),
                                )
                                .await?;
                                skip_burst_remaining = skip_burst_remaining.saturating_add(replay);
                                continue;
                            }
                            other => {
                                answer_sqlite_non_burst(
                                    session,
                                    req_ctx,
                                    &mut writer,
                                    other,
                                    &mut metrics,
                                )
                                .await?;
                                continue;
                            }
                        }
                    }
                    answer_sqlite_non_burst(session, req_ctx, &mut writer, decoded, &mut metrics)
                        .await?;
                    continue;
                }
                let at = writer.len();
                let mark = engine.mark();
                answer_frame(
                    &mut engine,
                    ctx,
                    protocol,
                    &mut agreed,
                    &mut writer,
                    reader.payload(range),
                    &mut burst_charge,
                )
                .await?;
                let fence = engine.fence(mark);
                if fence.is_some_and(|ts| ts > engine.durable()) && writer.waiting_on().is_none() {
                    engine.first_held();
                }
                writer.answered(at, fence);
            }
        }
        metrics.flush(ctx, protocol, batch_started);
        let ready = writer.ready(engine.durable());
        if ready > 0 {
            send(stream, ctx, writer.bytes().get(..ready).unwrap_or_default()).await?;
            writer.sent(ready);
        }
        if let Some(ts) = writer.waiting_on() {
            let durable = with_deadline(ctx.deadline, engine.durable_through(ts))
                .await
                .unwrap_or(Err(Refusal::Timeout));
            if let Err(refusal) = durable {
                writer.refuse_held(&refusal)?;
                send(stream, ctx, writer.bytes()).await?;
                return Ok(());
            }
            continue;
        }
        if !drained {
            continue;
        }
        batch = None;
        if ended {
            return Ok(());
        }
        if reader.holds_partial() {
            frame_deadline.get_or_insert_with(|| {
                Instant::now()
                    .checked_add(ctx.deadline)
                    .unwrap_or_else(Instant::now)
            });
        } else {
            frame_deadline = None;
        }
        let room = match reader.room() {
            Ok(room) => room,
            Err(refusal) => {
                writer.push_refusal(refusal)?;
                return send(stream, ctx, writer.bytes()).await;
            }
        };
        let room_len = room.len();
        let read = match frame_deadline {
            Some(deadline) => {
                let left = deadline.saturating_duration_since(Instant::now());
                ensure!(
                    !left.is_zero(),
                    "reading a request: past the request deadline"
                );
                with_deadline(left, stream.read(room))
                    .await
                    .ok_or_else(|| anyhow!("reading a request: past the request deadline"))??
            }
            None => stream.read(room).await?,
        };
        reader.filled(room_len, read);
        if read == 0 {
            ensure!(!reader.holds_partial(), "connection ended inside frame");
            ended = true;
        }
    }
}

#[derive(Clone, Copy)]
struct BatchCtx<'a> {
    ctx: &'a Arc<DaemonContext>,
    version: u32,
    until: Instant,
}

struct BurstRun<'a, 'b> {
    reader: &'a mut FrameReader,
    writer: &'a mut FrameWriter,
    params: &'a mut Vec<Value>,
    charge: &'a mut BurstCharge<'b>,
    metrics: &'a mut BatchMetrics,
}

enum ReadReq {
    Prepared(u32),
    Sql(WireStatement),
}

enum PendingFallback {
    BoundPrepared(u32),
    BoundSql(String),
    TooLargePrepared(u32),
    TooLargeSql(String),
    Refused(Refusal),
}

/// High-water `Use::Queues` charge reused across one contiguous buffered drain so a pipelined
/// burst reads the platform memory limit once (`AC-MB.1.1`) instead of once per frame, grows only
/// by the exact positive delta when a later frame needs more, and returns every byte to 0 on drop
/// before the connection sends, waits on durability, or reads again (`AC-MB.1.2`).
struct BurstCharge<'a> {
    budget: &'a Budget,
    bytes: u64,
}

impl<'a> BurstCharge<'a> {
    fn new(budget: &'a Budget) -> Self {
        Self { budget, bytes: 0 }
    }

    fn cover(&mut self, bytes: u64) -> Result<(), Refusal> {
        if bytes <= self.bytes {
            return Ok(());
        }
        let delta = bytes.saturating_sub(self.bytes);
        self.budget.hold(Use::Queues, delta)?;
        self.bytes = bytes;
        Ok(())
    }

    fn cover_request(&mut self, request: &SqlRequest) -> Result<(), Refusal> {
        self.cover(crate::serve::request_bytes(request)?)
    }

    fn cover_exec_params(&mut self, params: &[Value], capacity: usize) -> Result<(), Refusal> {
        self.cover(exec_params_bytes(params, capacity)?)
    }
}

impl Drop for BurstCharge<'_> {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.budget.give(Use::Queues, self.bytes);
        }
    }
}

fn exec_params_bytes(params: &[Value], capacity: usize) -> Result<u64, Refusal> {
    let slots = capacity
        .max(params.len())
        .saturating_mul(std::mem::size_of::<Value>());
    let payloads = params.iter().fold(0usize, |sum, value| {
        let extra = match value {
            Value::Text(text) => text.capacity(),
            Value::Blob(bytes) => bytes.capacity(),
            Value::Null | Value::Integer(_) | Value::Real(_) => 0,
        };
        sum.saturating_add(extra)
    });
    let total = std::mem::size_of::<Vec<Value>>()
        .saturating_add(slots)
        .saturating_add(payloads);
    u64::try_from(total).map_err(|_| amphora_api::invalid("SQL bytes", "past u64"))
}

#[derive(Default)]
struct BatchMetrics {
    ok: usize,
    err: usize,
}

impl BatchMetrics {
    #[inline]
    fn record(&mut self, ok: bool) {
        if ok {
            self.ok = self.ok.saturating_add(1);
        } else {
            self.err = self.err.saturating_add(1);
        }
    }

    #[inline]
    fn record_ok_many(&mut self, count: usize) {
        self.ok = self.ok.saturating_add(count);
    }

    fn flush(self, ctx: &DaemonContext, protocol: Protocol, started: Instant) {
        if self.ok == 0 && self.err == 0 {
            return;
        }
        let elapsed = started.elapsed();
        let mut elapsed_used = false;
        if self.ok > 0 {
            ctx.metrics.query_finished(protocol, true, elapsed);
            elapsed_used = true;
            for _ in 1..self.ok {
                ctx.metrics.query_finished(protocol, true, Duration::ZERO);
            }
        }
        if self.err > 0 {
            let first = if elapsed_used {
                Duration::ZERO
            } else {
                elapsed
            };
            ctx.metrics.query_finished(protocol, false, first);
            for _ in 1..self.err {
                ctx.metrics.query_finished(protocol, false, Duration::ZERO);
            }
        }
    }
}

fn admit_request(ctx: &DaemonContext, batch: &mut Option<InFlightGuard>) -> Result<(), Refusal> {
    if batch.is_some() {
        ctx.lifecycle.check_admission().map_err(Refusal::from)
    } else {
        ctx.lifecycle
            .enter_in_flight()
            .map(|guard| {
                *batch = Some(guard);
            })
            .map_err(Refusal::from)
    }
}

fn record_fence(session: &Session, writer: &mut FrameWriter, at: usize, mark: DurableFence) {
    let fence = session.fence(mark);
    if fence.is_some_and(|target| target > session.durable()) && writer.waiting_on().is_none() {
        session.kick_flusher();
    }
    writer.answered(at, fence);
}

fn answer_write_reply(
    writer: &mut FrameWriter,
    res: Result<WriteReply, Refusal>,
    version: u32,
    committed: bool,
) -> anyhow::Result<()> {
    match res {
        Ok(WriteReply::Affected {
            affected,
            last_insert_rowid,
        }) => {
            if let Err(refusal) = writer.push_empty_table(affected, last_insert_rowid) {
                writer.push_refusal(if committed {
                    Refusal::UnknownOutcome
                } else {
                    refusal
                })?;
            }
            Ok(())
        }
        Ok(WriteReply::Tables(tables)) => answer_or_refuse(writer, Ok(tables), version, committed),
        Err(refusal) => answer_or_refuse(writer, Err(refusal), version, committed),
    }
}

/// Runs a scoped burst of adjacent buffered read-only lookups on one engine-chosen snapshot,
/// returning the number of frames to replay individually on the VDBE if SSI invalidates the burst.
async fn run_read_burst(
    session: &mut Session,
    batch: BatchCtx<'_>,
    run: &mut BurstRun<'_, '_>,
    burst_reader_pos: usize,
    first_req: ReadReq,
) -> anyhow::Result<usize> {
    let BatchCtx {
        ctx,
        version,
        until: batch_until,
    } = batch;
    let reader = &mut *run.reader;
    let writer = &mut *run.writer;
    let params_scratch = &mut *run.params;
    let burst_charge = &mut *run.charge;
    let metrics = &mut *run.metrics;
    enum BurstPhase {
        BeginErr(Refusal),
        NoBurst(ReadReq),
        Finished(Result<Option<DurableFence>, LimboError>),
    }
    let burst_writer_pos = writer.len();
    let mut burst_count = 0usize;
    let mut pending: Option<PendingFallback> = None;
    let burst_phase = match session.try_begin_read_burst(ctx.deadline) {
        Err(refusal) => {
            params_scratch.clear();
            BurstPhase::BeginErr(refusal)
        }
        Ok(None) => BurstPhase::NoBurst(first_req),
        Ok(Some(mut burst)) => {
            let mut current = first_req;
            loop {
                let step = match current {
                    ReadReq::Prepared(id) => {
                        match burst.try_stream_prepared(id, params_scratch, writer) {
                            Ok(BurstStep::Encoded) => Ok(()),
                            Ok(BurstStep::TooLargeFrame) => {
                                pending = Some(PendingFallback::TooLargePrepared(id));
                                Err(())
                            }
                            Ok(BurstStep::Fallback) => {
                                pending = Some(PendingFallback::BoundPrepared(id));
                                Err(())
                            }
                            Err(refusal) => {
                                pending = Some(PendingFallback::Refused(refusal));
                                Err(())
                            }
                        }
                    }
                    ReadReq::Sql(stmt) => {
                        let WireStatement { sql, params } = stmt;
                        match burst.try_stream_sql(&sql, params, writer) {
                            Ok(BurstStep::Encoded) => Ok(()),
                            Ok(BurstStep::TooLargeFrame) => {
                                pending = Some(PendingFallback::TooLargeSql(sql));
                                Err(())
                            }
                            Ok(BurstStep::Fallback) => {
                                pending = Some(PendingFallback::BoundSql(sql));
                                Err(())
                            }
                            Err(refusal) => {
                                pending = Some(PendingFallback::Refused(refusal));
                                Err(())
                            }
                        }
                    }
                };
                if step.is_err() {
                    break;
                }
                burst_count = burst_count.saturating_add(1);
                if writer.full() || ctx.lifecycle.check_admission().is_err() {
                    break;
                }
                let next_pos = reader.position();
                let next_range = match reader.next() {
                    Ok(Next::Frame(range)) => range,
                    Ok(Next::More) => break,
                    Err(_) => {
                        reader.rewind(next_pos);
                        break;
                    }
                };
                if version >= SQL_VERSION_PREPARED
                    && let Some(exec_res) =
                        decode_prepared_exec(reader.payload(next_range.clone()), params_scratch)
                {
                    match exec_res {
                        Ok(PreparedExec::Read(id)) => {
                            if burst_charge
                                .cover_exec_params(params_scratch, params_scratch.capacity())
                                .is_err()
                            {
                                *params_scratch = Vec::new();
                                reader.rewind(next_pos);
                                break;
                            }
                            current = ReadReq::Prepared(id);
                            continue;
                        }
                        Ok(PreparedExec::Write(_)) | Err(_) => {
                            params_scratch.clear();
                            reader.rewind(next_pos);
                            break;
                        }
                    }
                }
                let Ok(next_req) = postcard::from_bytes::<SqlRequest>(reader.payload(next_range))
                else {
                    reader.rewind(next_pos);
                    break;
                };
                if version < next_req.version() {
                    reader.rewind(next_pos);
                    break;
                }
                if !matches!(next_req, SqlRequest::ExecRead { .. } | SqlRequest::Read(_)) {
                    reader.rewind(next_pos);
                    break;
                }
                if burst_charge.cover_request(&next_req).is_err() {
                    reader.rewind(next_pos);
                    break;
                }
                current = match next_req {
                    SqlRequest::ExecRead { id, params } => {
                        *params_scratch = params;
                        ReadReq::Prepared(id)
                    }
                    SqlRequest::Read(stmt) => ReadReq::Sql(stmt),
                    _ => {
                        reader.rewind(next_pos);
                        break;
                    }
                };
            }
            BurstPhase::Finished(burst.finish())
        }
    };
    let finished = match burst_phase {
        BurstPhase::BeginErr(refusal) => {
            let mark = session.mark();
            metrics.record(false);
            answer_or_refuse(writer, Err(refusal), version, false)?;
            record_fence(session, writer, burst_writer_pos, mark);
            return Ok(0);
        }
        BurstPhase::NoBurst(first_req) => {
            match first_req {
                ReadReq::Prepared(id) => {
                    answer_sqlite_exec_read(session, batch, writer, id, params_scratch, metrics)
                        .await?;
                }
                ReadReq::Sql(stmt) => {
                    answer_sqlite_non_burst(
                        session,
                        batch,
                        writer,
                        SqlRequest::Read(stmt),
                        metrics,
                    )
                    .await?;
                }
            }
            return Ok(0);
        }
        BurstPhase::Finished(finished) => finished,
    };
    match finished {
        Ok(burst_fence) => {
            if burst_count > 0 {
                if burst_fence.is_some_and(|ts| ts > session.durable())
                    && writer.waiting_on().is_none()
                {
                    session.kick_flusher();
                }
                writer.answered_batch(burst_writer_pos, burst_fence, burst_count);
                metrics.record_ok_many(burst_count);
            }
            if let Some(fallback) = pending {
                let at = writer.len();
                let mark = session.mark();
                match fallback {
                    PendingFallback::BoundPrepared(id) => {
                        match session
                            .read_into_bound_prepared(id, writer, batch_until)
                            .await
                        {
                            Ok(true) => metrics.record(true),
                            Ok(false) => {
                                let res = session
                                    .read_bound_table_prepared(id, batch_until)
                                    .await
                                    .map(|t| vec![t]);
                                metrics.record(res.is_ok());
                                answer_or_refuse(writer, res, version, false)?;
                            }
                            Err(refusal) => {
                                metrics.record(false);
                                answer_or_refuse(writer, Err(refusal), version, false)?;
                            }
                        }
                    }
                    PendingFallback::BoundSql(sql) => {
                        match session.read_into_bound_sql(&sql, writer, batch_until).await {
                            Ok(true) => metrics.record(true),
                            Ok(false) => {
                                let res = session
                                    .read_bound_table_sql(&sql, batch_until)
                                    .await
                                    .map(|t| vec![t]);
                                metrics.record(res.is_ok());
                                answer_or_refuse(writer, res, version, false)?;
                            }
                            Err(refusal) => {
                                metrics.record(false);
                                answer_or_refuse(writer, Err(refusal), version, false)?;
                            }
                        }
                    }
                    PendingFallback::TooLargePrepared(id) => {
                        let res = session
                            .read_bound_table_prepared(id, batch_until)
                            .await
                            .map(|t| vec![t]);
                        metrics.record(res.is_ok());
                        answer_or_refuse(writer, res, version, false)?;
                    }
                    PendingFallback::TooLargeSql(sql) => {
                        let res = session
                            .read_bound_table_sql(&sql, batch_until)
                            .await
                            .map(|t| vec![t]);
                        metrics.record(res.is_ok());
                        answer_or_refuse(writer, res, version, false)?;
                    }
                    PendingFallback::Refused(refusal) => {
                        metrics.record(false);
                        answer_or_refuse(writer, Err(refusal), version, false)?;
                    }
                }
                record_fence(session, writer, at, mark);
            }
            Ok(0)
        }
        Err(_) => {
            writer.truncate(burst_writer_pos);
            reader.rewind(burst_reader_pos);
            params_scratch.clear();
            let total = burst_count
                .saturating_add(usize::from(pending.is_some()))
                .max(1);
            Ok(total)
        }
    }
}

/// Runs one non-burst prepared read draining `params` directly into the statement.
async fn answer_sqlite_exec_read(
    session: &mut Session,
    batch: BatchCtx<'_>,
    writer: &mut FrameWriter,
    id: u32,
    params: &mut Vec<Value>,
    metrics: &mut BatchMetrics,
) -> anyhow::Result<()> {
    let at = writer.len();
    let mark = session.mark();
    match session
        .read_into_owned(id, params, writer, batch.until)
        .await
    {
        Ok(true) => metrics.record(true),
        Ok(false) => {
            let res = session
                .read_bound_table_prepared(id, batch.until)
                .await
                .map(|t| vec![t]);
            metrics.record(res.is_ok());
            answer_or_refuse(writer, res, batch.version, false)?;
        }
        Err(refusal) => {
            metrics.record(false);
            answer_or_refuse(writer, Err(refusal), batch.version, false)?;
        }
    }
    record_fence(session, writer, at, mark);
    Ok(())
}

/// Runs one prepared write draining `params` directly and encoding non-`RETURNING` replies
/// straight into `writer` with zero `Vec<Table>` allocation.
async fn answer_sqlite_exec_write(
    session: &mut Session,
    batch: BatchCtx<'_>,
    writer: &mut FrameWriter,
    id: u32,
    params: &mut Vec<Value>,
    metrics: &mut BatchMetrics,
) -> anyhow::Result<()> {
    let at = writer.len();
    let mark = session.mark();
    let res = session.write_exec_owned(id, params, batch.until).await;
    metrics.record(res.is_ok());
    let committed = session.mark() > mark;
    answer_write_reply(writer, res, batch.version, committed)?;
    record_fence(session, writer, at, mark);
    Ok(())
}

/// Runs one non-burst SQLite session request with owned parameter binding and exact per-statement
/// engine durability fencing.
async fn answer_sqlite_non_burst(
    session: &mut Session,
    batch: BatchCtx<'_>,
    writer: &mut FrameWriter,
    request: SqlRequest,
    metrics: &mut BatchMetrics,
) -> anyhow::Result<()> {
    let BatchCtx {
        version,
        until: batch_until,
        ..
    } = batch;
    let at = writer.len();
    let mark = session.mark();
    match request {
        SqlRequest::Prepare { sql } => match session.prepare(&sql) {
            Ok((id, columns)) => {
                if let Err(refusal) = writer.push(&SqlAnswer::Prepared { id, columns }) {
                    writer.push_refusal(session.close(id).err().unwrap_or(refusal))?;
                }
            }
            Err(refusal) => writer.push_refusal(refusal)?,
        },
        SqlRequest::ClosePrepared { id } => match session.close(id) {
            Ok(()) => {
                if writer.push(&SqlAnswer::Closed).is_err() {
                    writer.push_refusal(Refusal::UnknownOutcome)?;
                }
            }
            Err(refusal) => writer.push_refusal(refusal)?,
        },
        SqlRequest::ExecRead { id, mut params } => {
            return answer_sqlite_exec_read(session, batch, writer, id, &mut params, metrics).await;
        }
        SqlRequest::Read(stmt) => {
            let WireStatement { sql, params } = stmt;
            match session
                .read_sql_into_owned(&sql, params, writer, batch_until)
                .await
            {
                Ok(true) => metrics.record(true),
                Ok(false) => {
                    let res = session
                        .read_bound_table_sql(&sql, batch_until)
                        .await
                        .map(|t| vec![t]);
                    metrics.record(res.is_ok());
                    answer_or_refuse(writer, res, version, false)?;
                }
                Err(refusal) => {
                    metrics.record(false);
                    answer_or_refuse(writer, Err(refusal), version, false)?;
                }
            }
        }
        SqlRequest::ExecWrite { id, mut params } => {
            return answer_sqlite_exec_write(session, batch, writer, id, &mut params, metrics)
                .await;
        }
        SqlRequest::Write(statements) => {
            let res = session.write_sql_owned(statements, batch_until).await;
            metrics.record(res.is_ok());
            let committed = session.mark() > mark;
            answer_write_reply(writer, res, version, committed)?;
        }
        SqlRequest::ExecWriteTx { ops } => {
            let res = session.write_tx_owned(ops, batch_until).await;
            metrics.record(res.is_ok());
            let committed = session.mark() > mark;
            answer_write_reply(writer, res, version, committed)?;
        }
        SqlRequest::Hello { .. } => {
            writer.push_refusal(amphora_api::invalid(
                "SQL request",
                "Hello asked twice: versions agreed",
            ))?;
        }
    }
    record_fence(session, writer, at, mark);
    Ok(())
}

/// A connection refused admission: answered with its refusal once the client's `Hello` (no more
/// than one takes) is read, or the request deadline passes, so the client reads the refusal rather
/// than a reset (RFC 1122 §4.2.2.13); then ended.
async fn refuse_admission(
    stream: &mut AsyncStream,
    ctx: &Arc<DaemonContext>,
    refused: Refused,
) -> anyhow::Result<()> {
    match with_deadline(ctx.deadline, drain_hello(stream)).await {
        Some(Ok(false)) => return Ok(()),
        Some(Err(error)) => return Err(error),
        Some(Ok(true)) | None => {}
    }
    let mut writer = FrameWriter::new(Arc::clone(&ctx.budget));
    writer.push_refusal(Refusal::from(refused))?;
    send(stream, ctx, writer.bytes()).await
}

async fn drain_hello(stream: &mut AsyncStream) -> anyhow::Result<bool> {
    let mut chunk = [0u8; 4];
    if !stream.read_exact(&mut chunk).await? {
        return Ok(false);
    }
    let mut left = usize::try_from(u32::from_le_bytes(chunk)).unwrap_or(usize::MAX);
    if left > hello_bound()? {
        return Ok(true);
    }
    let size = chunk.len();
    while let Some(room) = chunk
        .get_mut(..left.min(size))
        .filter(|room| !room.is_empty())
    {
        let read = stream.read(room).await?;
        if read == 0 {
            return Ok(false);
        }
        left = left.saturating_sub(read);
    }
    Ok(true)
}

fn hello_bound() -> anyhow::Result<usize> {
    Ok(postcard::serialize_with_flavor::<
        _,
        postcard::ser_flavors::Size,
        usize,
    >(
        &SqlRequest::Hello {
            oldest: u32::MAX,
            newest: u32::MAX,
        },
        postcard::ser_flavors::Size::default(),
    )?)
}

/// Writes `bytes` whole on `stream` within the request deadline, taking the non-blocking
/// `try_write_vectored` fast path first on TCP and local sockets to avoid timer registration when
/// kernel send buffers accept the coalesced batch immediately.
async fn send(stream: &mut AsyncStream, ctx: &DaemonContext, bytes: &[u8]) -> anyhow::Result<()> {
    let total = bytes.len();
    if total == 0 {
        return Ok(());
    }
    match stream {
        AsyncStream::Tcp(tcp) => {
            let slices = [IoSlice::new(bytes)];
            let written = match tcp
                .try_write_vectored(&slices)
                .map_err(|e| anyhow!("tcp write: {e}"))?
            {
                Some(n) if n == total => return Ok(()),
                Some(0) => bail!("tcp write: socket took zero bytes"),
                Some(n) => n,
                None => 0,
            };
            with_deadline(ctx.deadline, write_vectored_tcp(tcp, bytes, written))
                .await
                .unwrap_or_else(|| Err(anyhow!("writing answers: past the request deadline")))
        }
        AsyncStream::Local(local) => {
            let slices = [IoSlice::new(bytes)];
            let written = match local
                .try_write_vectored(&slices)
                .map_err(|e| anyhow!("local write: {e}"))?
            {
                Some(n) if n == total => return Ok(()),
                Some(0) => bail!("local write: socket took zero bytes"),
                Some(n) => n,
                None => 0,
            };
            with_deadline(ctx.deadline, write_vectored_local(local, bytes, written))
                .await
                .unwrap_or_else(|| Err(anyhow!("writing answers: past the request deadline")))
        }
        AsyncStream::Mtls(_) => with_deadline(ctx.deadline, stream.write_all(bytes))
            .await
            .unwrap_or_else(|| Err(anyhow!("writing answers: past the request deadline"))),
    }
}

async fn write_vectored_tcp(tcp: &TcpStream, bytes: &[u8], mut sent: usize) -> anyhow::Result<()> {
    while let Some(rest) = bytes.get(sent..).filter(|rest| !rest.is_empty()) {
        let slices = [IoSlice::new(rest)];
        let n = tcp
            .write_vectored(&slices)
            .await
            .map_err(|e| anyhow!("tcp write: {e}"))?;
        if n == 0 {
            bail!("tcp write: socket took zero bytes");
        }
        sent = sent.saturating_add(n);
    }
    Ok(())
}

async fn write_vectored_local(
    local: &LocalStream,
    bytes: &[u8],
    mut sent: usize,
) -> anyhow::Result<()> {
    while let Some(rest) = bytes.get(sent..).filter(|rest| !rest.is_empty()) {
        let slices = [IoSlice::new(rest)];
        let n = local
            .write_vectored(&slices)
            .await
            .map_err(|e| anyhow!("local write: {e}"))?;
        if n == 0 {
            bail!("local write: socket took zero bytes");
        }
        sent = sent.saturating_add(n);
    }
    Ok(())
}

/// One request's answer, encoded into `writer` (used for pre-Hello negotiation, store engine, and
/// failed-open SQLite sessions).
async fn answer_frame(
    engine: &mut SqlEngine,
    ctx: &Arc<DaemonContext>,
    protocol: Protocol,
    agreed: &mut Option<u32>,
    writer: &mut FrameWriter,
    payload: &[u8],
    burst_charge: &mut BurstCharge<'_>,
) -> anyhow::Result<()> {
    let request = match postcard::from_bytes::<SqlRequest>(payload) {
        Ok(request) => request,
        Err(err) => {
            let refusal = amphora_api::invalid("SQL request", &err.to_string());
            writer.push_refusal(refusal)?;
            return Ok(());
        }
    };
    let (request, version) = match (request, *agreed) {
        (SqlRequest::Hello { .. }, Some(_)) => {
            let refusal = amphora_api::invalid("SQL request", "Hello asked twice: versions agreed");
            writer.push_refusal(refusal)?;
            return Ok(());
        }
        (SqlRequest::Hello { oldest, newest }, None) => {
            let both = newest.min(SQL_VERSION);
            if both < oldest.max(SQL_VERSION_MIN) {
                let refusal = amphora_api::invalid(
                    "SQL versions",
                    &format!(
                        "client speaks {oldest}..={newest}, server speaks {SQL_VERSION_MIN}..={SQL_VERSION}"
                    ),
                );
                writer.push_refusal(refusal)?;
            } else {
                match writer.push(&SqlAnswer::Agreed(both)) {
                    Ok(_) => *agreed = Some(both),
                    Err(refusal) => writer.push_refusal(refusal)?,
                }
            }
            return Ok(());
        }
        (_, None) => {
            let refusal = amphora_api::invalid("SQL request", "asked before Hello");
            writer.push_refusal(refusal)?;
            return Ok(());
        }
        (request, Some(version)) if version < request.version() => {
            writer.push_refusal(crate::serve::unagreed(&request))?;
            return Ok(());
        }
        (request, Some(version)) => (request, version),
    };
    if let Err(refusal) = burst_charge.cover_request(&request) {
        return answer_or_refuse(writer, Err(refusal), version, false);
    }
    match request {
        SqlRequest::Prepare { sql } => {
            let prepared = match ctx.lifecycle.enter_in_flight() {
                Err(refused) => Err(Refusal::from(refused)),
                Ok(_guard) => engine.prepare(ctx, sql).await,
            };
            match prepared {
                Ok((id, columns)) => {
                    if let Err(refusal) = writer.push(&SqlAnswer::Prepared { id, columns }) {
                        writer.push_refusal(engine.close(id).err().unwrap_or(refusal))?;
                    }
                }
                Err(refusal) => writer.push_refusal(refusal)?,
            }
        }
        SqlRequest::ClosePrepared { id } => {
            let closed = match ctx.lifecycle.enter_in_flight() {
                Err(refused) => Err(Refusal::from(refused)),
                Ok(_guard) => engine.close(id),
            };
            match closed {
                Ok(()) => {
                    if writer.push(&SqlAnswer::Closed).is_err() {
                        writer.push_refusal(Refusal::UnknownOutcome)?;
                    }
                }
                Err(refusal) => writer.push_refusal(refusal)?,
            }
        }
        SqlRequest::ExecRead { id, params } => {
            let started = Instant::now();
            match engine.read_into(ctx, id, &params, writer).await {
                Ok(true) => ctx
                    .metrics
                    .query_finished(protocol, true, started.elapsed()),
                Ok(false) => {
                    let res = engine
                        .answer(ctx, SqlRequest::ExecRead { id, params })
                        .await;
                    ctx.metrics
                        .query_finished(protocol, res.is_ok(), started.elapsed());
                    answer_or_refuse(writer, res, version, false)?;
                }
                Err(refusal) => {
                    ctx.metrics
                        .query_finished(protocol, false, started.elapsed());
                    answer_or_refuse(writer, Err(refusal), version, false)?;
                }
            }
        }
        request => {
            let is_write = matches!(
                request,
                SqlRequest::Write(_)
                    | SqlRequest::ExecWrite { .. }
                    | SqlRequest::ExecWriteTx { .. }
            );
            let started = Instant::now();
            let mark = engine.mark();
            let res = engine.answer(ctx, request).await;
            ctx.metrics
                .query_finished(protocol, res.is_ok(), started.elapsed());
            let committed = match &*engine {
                SqlEngine::Records(_) => is_write && res.is_ok(),
                SqlEngine::Sqlite(_) => engine.mark() > mark,
            };
            answer_or_refuse(writer, res, version, committed)?;
        }
    }
    Ok(())
}

/// Binds the local owner socket at `path` across every shard of `runtime` via
/// [`hyper_rt::local::serve`] (least-loaded shard handoff, matching TCP), returning the live
/// [`hyper_rt::tcp::Serving`] handle that must stay alive until shutdown.
fn serve_local_with<H, F>(
    runtime: &Runtime,
    path: &Path,
    backlog: u32,
    handler: H,
) -> anyhow::Result<hyper_rt::tcp::Serving<std::path::PathBuf>>
where
    H: Fn(LocalStream) -> F + Clone + Send + 'static,
    F: std::future::Future<Output = ()> + 'static,
{
    let budget = ConnectionBudget::new(u64::from(backlog).max(1))
        .map_err(|e| anyhow!("local connection budget: {e}"))?;
    hyper_rt::local::serve(runtime, path, backlog, budget, handler)
        .map_err(|e| anyhow!("binding local owner socket {}: {e}", path.display()))
}

/// Serves the local owner socket at `path` across every shard of `runtime` via
/// [`hyper_rt::local::serve`] (least-loaded shard handoff, matching TCP), keeping the returned
/// [`hyper_rt::tcp::Serving`] alive until daemon shutdown.
pub(crate) fn spawn_local_listener(
    runtime: &Runtime,
    path: &Path,
    backlog: u32,
    ctx: &Arc<DaemonContext>,
) -> anyhow::Result<()> {
    let shard0 = *runtime
        .shard_ids()
        .first()
        .ok_or_else(|| anyhow!("runtime has no shards"))?;
    let handler_ctx = Arc::clone(ctx);
    let serving = serve_local_with(runtime, path, backlog, move |stream| {
        handle_local_connection(stream, Arc::clone(&handler_ctx))
    })?;
    // Keep `Serving<PathBuf>` alive until shutdown so shard connection-count cells stay valid for
    // least-loaded handoff across all shards, then release them before runtime teardown completes.
    let lifecycle = Arc::clone(&ctx.lifecycle);
    runtime
        .spawn_on(shard0, async move {
            let _serving = serving;
            lifecycle.shutdown_notified().await;
        })
        .map_err(|e| anyhow!("holding local listener state: {e}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use hyper_rt::local::LocalStream;
    use hyper_rt::runtime::{Runtime, RuntimeConfig};

    use super::serve_local_with;

    #[test]
    fn local_listener_distributes_connections_evenly_across_all_shards() {
        const SHARDS: u16 = 4;
        const CONNS: usize = 16;
        let cfg = RuntimeConfig {
            shards: SHARDS,
            tasks_per_shard: 64,
            timers_per_shard: 64,
            interests_per_shard: 64,
            ring_entries: 64,
            step_budget_ns: 1_000_000_000,
            timer_tick_ns: 100_000,
            batch: 64,
            pin: false,
            cores: Vec::new(),
            page_bytes: 4096,
            spin_ns: 0,
            wake_tracking: None,
            latency_objective_ns: None,
        };
        let rt = Runtime::start(&cfg).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("u.sock");

        let (seen_tx, seen_rx) = std::sync::mpsc::channel::<u16>();
        let serving = serve_local_with(&rt, &sock, 64, move |stream| {
            let seen_tx = seen_tx.clone();
            async move {
                let shard = hyper_rt::registry::current_shard().unwrap();
                let _ = seen_tx.send(shard);
                let mut byte = [0u8; 1];
                let _ = stream.read(&mut byte).await;
            }
        })
        .unwrap();

        let (hold_tx, hold_rx) = hyper_rt::sync::oneshot::<()>().unwrap();
        let path = sock.clone();
        let client_rt = Runtime::start(&RuntimeConfig { shards: 1, ..cfg }).unwrap();
        let client_shard = client_rt.shard_ids()[0];
        let (connected_tx, connected_rx) = std::sync::mpsc::channel::<()>();
        client_rt
            .spawn_on(client_shard, async move {
                let mut streams = Vec::with_capacity(CONNS);
                for _ in 0..CONNS {
                    streams.push(LocalStream::connect(&path).await.unwrap());
                }
                let _ = connected_tx.send(());
                let _ = hold_rx.await;
                drop(streams);
            })
            .unwrap();
        connected_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        let mut by_shard: BTreeMap<u16, usize> = BTreeMap::new();
        for _ in 0..CONNS {
            let shard = seen_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            *by_shard.entry(shard).or_default() += 1;
        }

        let open: Vec<u64> = serving.open().into_iter().map(|(_, n)| n).collect();
        assert_eq!(
            open,
            vec![4, 4, 4, 4],
            "hyper_rt::local::serve must balance 16 UDS connections evenly across all 4 shards"
        );
        assert_eq!(
            by_shard.len(),
            usize::from(SHARDS),
            "every shard must run accepted UDS handlers: {by_shard:?}"
        );
        assert!(
            by_shard.values().all(|&n| n == CONNS / usize::from(SHARDS)),
            "expected 4 handlers per shard, got {by_shard:?}"
        );

        let _ = hold_tx.send(());
        drop(serving);
        let _ = client_rt.shutdown();
        let _ = rt.shutdown();
    }
}
