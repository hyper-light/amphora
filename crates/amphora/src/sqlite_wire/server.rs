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
use anyhow::{anyhow, bail, ensure};
use hyper_rt::local::LocalStream;
use hyper_rt::runtime::Runtime;
use hyper_rt::tcp::{ConnectionBudget, TcpStream};

use crate::daemon::{
    AsyncStream, DaemonContext, SqlEngine, answer_or_refuse, handle_local_connection, with_deadline,
};
use crate::lifecycle::{InFlightGuard, Refused};
use crate::memory::{Charge, Use};
use crate::metrics_http::Protocol;
use crate::serve::{SQL_VERSION, SQL_VERSION_MIN, SqlAnswer, SqlRequest};
use crate::sqlite_wire::{BurstStep, FrameReader, FrameWriter, Next, Session};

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
            protocol,
            version: agreed.unwrap_or(0),
            started: batch_started,
            until: batch_until,
        };
        if let SqlEngine::Sqlite(Ok(session)) = &mut engine {
            session.set_burst_timeout(ctx.deadline);
        }
        let mut drained = false;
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
                    let refusal =
                        amphora_api::invalid("SQL request", "Hello asked twice: versions agreed");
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
                let decoded_charge = match charge_request(ctx, &decoded) {
                    Ok(charge) => charge,
                    Err(refusal) => {
                        let at = writer.len();
                        answer_or_refuse(&mut writer, Err(refusal), version, false)?;
                        writer.answered(at, None);
                        continue;
                    }
                };
                let admitted = if batch.is_some() {
                    ctx.lifecycle.check_admission().map_err(Refusal::from)
                } else {
                    ctx.lifecycle
                        .enter_in_flight()
                        .map(|guard| {
                            batch = Some(guard);
                        })
                        .map_err(Refusal::from)
                };
                if let Err(refusal) = admitted {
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
                            let replay = run_read_burst(
                                session,
                                req_ctx,
                                &mut reader,
                                &mut writer,
                                frame_start,
                                ReadReq::Prepared(id, params),
                                decoded_charge,
                            )
                            .await?;
                            skip_burst_remaining = skip_burst_remaining.saturating_add(replay);
                            continue;
                        }
                        SqlRequest::Read(stmt) => {
                            let replay = run_read_burst(
                                session,
                                req_ctx,
                                &mut reader,
                                &mut writer,
                                frame_start,
                                ReadReq::Sql(stmt),
                                decoded_charge,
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
                                decoded_charge,
                            )
                            .await?;
                            continue;
                        }
                    }
                }
                answer_sqlite_non_burst(session, req_ctx, &mut writer, decoded, decoded_charge)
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
            )
            .await?;
            let fence = engine.fence(mark);
            if fence.is_some_and(|ts| ts > engine.durable()) && writer.waiting_on().is_none() {
                engine.first_held();
            }
            writer.answered(at, fence);
        }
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
    protocol: Protocol,
    version: u32,
    started: Instant,
    until: Instant,
}

enum ReadReq {
    Prepared(u32, Vec<Value>),
    Sql(WireStatement),
}

enum PendingFallback {
    BoundPrepared(u32),
    BoundSql(String),
    TooLargePrepared(u32),
    TooLargeSql(String),
    Refused(Refusal),
}

fn charge_request(ctx: &DaemonContext, request: &SqlRequest) -> Result<Option<Charge>, Refusal> {
    match crate::serve::request_bytes(request)? {
        0 => Ok(None),
        bytes => ctx.budget.try_take(Use::Queues, bytes).map(Some),
    }
}

fn record_burst_metrics(ctx: &DaemonContext, protocol: Protocol, count: usize, elapsed: Duration) {
    if count == 0 {
        return;
    }
    ctx.metrics.query_finished(protocol, true, elapsed);
    for _ in 1..count {
        ctx.metrics.query_finished(protocol, true, Duration::ZERO);
    }
}

fn record_fence(session: &Session, writer: &mut FrameWriter, at: usize, mark: u64) {
    let fence = session.fence(mark);
    if fence.is_some_and(|ts| ts > session.durable()) && writer.waiting_on().is_none() {
        session.kick_flusher();
    }
    writer.answered(at, fence);
}

/// Runs a scoped burst of adjacent buffered read-only lookups on one engine-chosen snapshot,
/// returning the number of frames to replay individually on the VDBE if SSI invalidates the burst.
async fn run_read_burst(
    session: &mut Session,
    batch: BatchCtx<'_>,
    reader: &mut FrameReader,
    writer: &mut FrameWriter,
    burst_reader_pos: usize,
    first_req: ReadReq,
    first_charge: Option<Charge>,
) -> anyhow::Result<usize> {
    let BatchCtx {
        ctx,
        protocol,
        version,
        started: batch_started,
        until: batch_until,
    } = batch;
    enum BurstPhase {
        BeginErr(Refusal),
        NoBurst(ReadReq, Option<Charge>),
        Finished(Result<Option<u64>, LimboError>),
    }
    let burst_writer_pos = writer.len();
    let mut burst_count = 0usize;
    let mut pending: Option<PendingFallback> = None;
    let burst_phase = match session.try_begin_read_burst(ctx.deadline) {
        Err(refusal) => BurstPhase::BeginErr(refusal),
        Ok(None) => BurstPhase::NoBurst(first_req, first_charge),
        Ok(Some(mut burst)) => {
            let mut current = first_req;
            let mut current_charge = first_charge;
            loop {
                let step = match current {
                    ReadReq::Prepared(id, params) => {
                        match burst.try_stream_prepared(id, params, writer) {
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
                drop(current_charge);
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
                let Ok(next_req) = postcard::from_bytes::<SqlRequest>(reader.payload(next_range))
                else {
                    reader.rewind(next_pos);
                    break;
                };
                if version < next_req.version() {
                    reader.rewind(next_pos);
                    break;
                }
                match next_req {
                    SqlRequest::ExecRead { id, params } => {
                        let req_for_charge = SqlRequest::ExecRead { id, params };
                        let Ok(charge) = charge_request(ctx, &req_for_charge) else {
                            reader.rewind(next_pos);
                            break;
                        };
                        let SqlRequest::ExecRead { id, params } = req_for_charge else {
                            reader.rewind(next_pos);
                            break;
                        };
                        current = ReadReq::Prepared(id, params);
                        current_charge = charge;
                    }
                    SqlRequest::Read(stmt) => {
                        let req_for_charge = SqlRequest::Read(stmt);
                        let Ok(charge) = charge_request(ctx, &req_for_charge) else {
                            reader.rewind(next_pos);
                            break;
                        };
                        let SqlRequest::Read(stmt) = req_for_charge else {
                            reader.rewind(next_pos);
                            break;
                        };
                        current = ReadReq::Sql(stmt);
                        current_charge = charge;
                    }
                    _ => {
                        reader.rewind(next_pos);
                        break;
                    }
                }
            }
            BurstPhase::Finished(burst.finish())
        }
    };
    let finished = match burst_phase {
        BurstPhase::BeginErr(refusal) => {
            let mark = session.mark();
            ctx.metrics
                .query_finished(protocol, false, batch_started.elapsed());
            answer_or_refuse(writer, Err(refusal), version, false)?;
            record_fence(session, writer, burst_writer_pos, mark);
            return Ok(0);
        }
        BurstPhase::NoBurst(first_req, first_charge) => {
            match first_req {
                ReadReq::Prepared(id, params) => {
                    answer_sqlite_non_burst(
                        session,
                        batch,
                        writer,
                        SqlRequest::ExecRead { id, params },
                        first_charge,
                    )
                    .await?;
                }
                ReadReq::Sql(stmt) => {
                    answer_sqlite_non_burst(
                        session,
                        batch,
                        writer,
                        SqlRequest::Read(stmt),
                        first_charge,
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
                record_burst_metrics(ctx, protocol, burst_count, batch_started.elapsed());
            }
            if let Some(fallback) = pending {
                let at = writer.len();
                let mark = session.mark();
                let started = Instant::now();
                match fallback {
                    PendingFallback::BoundPrepared(id) => {
                        match session
                            .read_into_bound_prepared(id, writer, batch_until)
                            .await
                        {
                            Ok(true) => {
                                ctx.metrics
                                    .query_finished(protocol, true, started.elapsed());
                            }
                            Ok(false) => {
                                let res = session
                                    .read_bound_table_prepared(id, batch_until)
                                    .await
                                    .map(|t| vec![t]);
                                ctx.metrics.query_finished(
                                    protocol,
                                    res.is_ok(),
                                    started.elapsed(),
                                );
                                answer_or_refuse(writer, res, version, false)?;
                            }
                            Err(refusal) => {
                                ctx.metrics
                                    .query_finished(protocol, false, started.elapsed());
                                answer_or_refuse(writer, Err(refusal), version, false)?;
                            }
                        }
                    }
                    PendingFallback::BoundSql(sql) => {
                        match session.read_into_bound_sql(&sql, writer, batch_until).await {
                            Ok(true) => {
                                ctx.metrics
                                    .query_finished(protocol, true, started.elapsed());
                            }
                            Ok(false) => {
                                let res = session
                                    .read_bound_table_sql(&sql, batch_until)
                                    .await
                                    .map(|t| vec![t]);
                                ctx.metrics.query_finished(
                                    protocol,
                                    res.is_ok(),
                                    started.elapsed(),
                                );
                                answer_or_refuse(writer, res, version, false)?;
                            }
                            Err(refusal) => {
                                ctx.metrics
                                    .query_finished(protocol, false, started.elapsed());
                                answer_or_refuse(writer, Err(refusal), version, false)?;
                            }
                        }
                    }
                    PendingFallback::TooLargePrepared(id) => {
                        let res = session
                            .read_bound_table_prepared(id, batch_until)
                            .await
                            .map(|t| vec![t]);
                        ctx.metrics
                            .query_finished(protocol, res.is_ok(), started.elapsed());
                        answer_or_refuse(writer, res, version, false)?;
                    }
                    PendingFallback::TooLargeSql(sql) => {
                        let res = session
                            .read_bound_table_sql(&sql, batch_until)
                            .await
                            .map(|t| vec![t]);
                        ctx.metrics
                            .query_finished(protocol, res.is_ok(), started.elapsed());
                        answer_or_refuse(writer, res, version, false)?;
                    }
                    PendingFallback::Refused(refusal) => {
                        ctx.metrics
                            .query_finished(protocol, false, started.elapsed());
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
            let total = burst_count
                .saturating_add(usize::from(pending.is_some()))
                .max(1);
            Ok(total)
        }
    }
}

/// Runs one non-burst SQLite session request with owned parameter binding and exact per-statement
/// engine durability fencing.
async fn answer_sqlite_non_burst(
    session: &mut Session,
    batch: BatchCtx<'_>,
    writer: &mut FrameWriter,
    request: SqlRequest,
    _decoded: Option<Charge>,
) -> anyhow::Result<()> {
    let BatchCtx {
        ctx,
        protocol,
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
        SqlRequest::ExecRead { id, params } => {
            let started = Instant::now();
            match session
                .read_into_owned(id, params, writer, batch_until)
                .await
            {
                Ok(true) => ctx
                    .metrics
                    .query_finished(protocol, true, started.elapsed()),
                Ok(false) => {
                    let res = session
                        .read_bound_table_prepared(id, batch_until)
                        .await
                        .map(|t| vec![t]);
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
        SqlRequest::Read(stmt) => {
            let started = Instant::now();
            let sql_fallback = stmt.sql.clone();
            match session.read_sql_into_owned(stmt, writer, batch_until).await {
                Ok(true) => ctx
                    .metrics
                    .query_finished(protocol, true, started.elapsed()),
                Ok(false) => {
                    let res = session
                        .read_bound_table_sql(&sql_fallback, batch_until)
                        .await
                        .map(|t| vec![t]);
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
        SqlRequest::ExecWrite { id, params } => {
            let started = Instant::now();
            let res = session.write_exec_owned(id, params, batch_until).await;
            ctx.metrics
                .query_finished(protocol, res.is_ok(), started.elapsed());
            let committed = session.mark() > mark;
            answer_or_refuse(writer, res, version, committed)?;
        }
        SqlRequest::Write(statements) => {
            let started = Instant::now();
            let res = session.write_sql_owned(statements, batch_until).await;
            ctx.metrics
                .query_finished(protocol, res.is_ok(), started.elapsed());
            let committed = session.mark() > mark;
            answer_or_refuse(writer, res, version, committed)?;
        }
        SqlRequest::ExecWriteTx { ops } => {
            let started = Instant::now();
            let res = session.write_tx_owned(ops, batch_until).await;
            ctx.metrics
                .query_finished(protocol, res.is_ok(), started.elapsed());
            let committed = session.mark() > mark;
            answer_or_refuse(writer, res, version, committed)?;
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
    if bytes.is_empty() {
        return Ok(());
    }
    send_vectored(stream, ctx, &[IoSlice::new(bytes)]).await
}

async fn send_vectored(
    stream: &mut AsyncStream,
    ctx: &DaemonContext,
    slices: &[IoSlice<'_>],
) -> anyhow::Result<()> {
    let total = slices
        .iter()
        .fold(0usize, |sum, slice| sum.saturating_add(slice.len()));
    if total == 0 {
        return Ok(());
    }
    match stream {
        AsyncStream::Tcp(tcp) => {
            let written = match tcp
                .try_write_vectored(slices)
                .map_err(|e| anyhow!("tcp write: {e}"))?
            {
                Some(n) if n == total => return Ok(()),
                Some(0) => bail!("tcp write: socket took zero bytes"),
                Some(n) => n,
                None => 0,
            };
            with_deadline(
                ctx.deadline,
                write_vectored_tcp(tcp, slices, written, total),
            )
            .await
            .unwrap_or_else(|| Err(anyhow!("writing answers: past the request deadline")))
        }
        AsyncStream::Local(local) => {
            let written = match local
                .try_write_vectored(slices)
                .map_err(|e| anyhow!("local write: {e}"))?
            {
                Some(n) if n == total => return Ok(()),
                Some(0) => bail!("local write: socket took zero bytes"),
                Some(n) => n,
                None => 0,
            };
            with_deadline(
                ctx.deadline,
                write_vectored_local(local, slices, written, total),
            )
            .await
            .unwrap_or_else(|| Err(anyhow!("writing answers: past the request deadline")))
        }
        AsyncStream::Mtls(_) => {
            let write_all = async {
                for slice in slices {
                    if !slice.is_empty() {
                        stream.write_all(slice).await?;
                    }
                }
                Ok(())
            };
            with_deadline(ctx.deadline, write_all)
                .await
                .unwrap_or_else(|| Err(anyhow!("writing answers: past the request deadline")))
        }
    }
}

fn remaining_slices<'a>(slices: &'a [IoSlice<'a>], mut skip: usize) -> Vec<IoSlice<'a>> {
    let mut out = Vec::with_capacity(slices.len());
    for slice in slices {
        let len = slice.len();
        if skip >= len {
            skip = skip.saturating_sub(len);
            continue;
        }
        if let Some(rest) = slice.get(skip..)
            && !rest.is_empty()
        {
            out.push(IoSlice::new(rest));
        }
        skip = 0;
    }
    out
}

async fn write_vectored_tcp(
    tcp: &TcpStream,
    slices: &[IoSlice<'_>],
    mut sent: usize,
    total: usize,
) -> anyhow::Result<()> {
    while sent < total {
        let rem = remaining_slices(slices, sent);
        if rem.is_empty() {
            break;
        }
        let n = tcp
            .write_vectored(&rem)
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
    slices: &[IoSlice<'_>],
    mut sent: usize,
    total: usize,
) -> anyhow::Result<()> {
    while sent < total {
        let rem = remaining_slices(slices, sent);
        if rem.is_empty() {
            break;
        }
        let n = local
            .write_vectored(&rem)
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
    let _decoded = match charge_request(ctx, &request) {
        Ok(charge) => charge,
        Err(refusal) => return answer_or_refuse(writer, Err(refusal), version, false),
    };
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
