//! The SQLite wire's `Q` connections as the daemon serves them (SQLITE-W2 / W2-5, `T-T1.3.1`):
//! one connection's pipelined request loop over TCP, TLS, or multi-shard local sockets
//! (`hyper_rt::local::serve`), streaming adjacent buffered point lookups in engine-chosen read
//! bursts, coalescing outgoing frames via `try_write_vectored`, and holding fenced answers behind
//! exact commit durability (`Storage::register_durable_waker`).

use std::io::IoSlice;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use amphora_api::{Refusal, Statement as WireStatement, Value};
use amphora_engine::LimboError;
use amphora_engine::storage::versioned::switch::DurableFence;
use anyhow::{anyhow, bail, ensure};
use hyper_rt::local::LocalStream;
use hyper_rt::runtime::Runtime;
use hyper_rt::tcp::{ConnectionBudget, TcpStream};

use super::session::ReadBurst;
use crate::daemon::{
    AsyncStream, DaemonContext, SqlEngine, answer_or_refuse, handle_local_connection, with_deadline,
};
use crate::lifecycle::{InFlightGuard, Refused};
use crate::memory::{Budget, Use};
use crate::metrics_http::Protocol;
use crate::serve::{
    SQL_VERSION, SQL_VERSION_BATCH, SQL_VERSION_MIN, SQL_VERSION_PREPARED,
    SQL_VERSION_SERIALIZATION, SqlAnswer, SqlRequest,
};
use crate::sqlite_wire::{
    AmacScratch, BurstStep, DecodedBatch, EXEC_READ_BATCH_TAG, EXEC_WRITE_BATCH_TAG, FrameReader,
    FrameWriter, Next, PointBatchOutcome, PreparedExec, READ_TAG, Session, WriteReply,
    decode_prepared_batch, decode_prepared_exec, decode_request_tag, decode_single_i64_exec_read,
    decode_strict_request,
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
    let mut amac_scratch = AmacScratch::new(&ctx.budget);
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
            let mut fast_read_decline = FastReadDecline::None;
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
                    let req_tag = match decode_request_tag(reader.payload(range.clone())) {
                        Ok(tag) => tag,
                        Err(refusal) => {
                            let at = writer.len();
                            writer.push_refusal(refusal)?;
                            writer.answered(at, None);
                            continue;
                        }
                    };
                    if matches!(req_tag, EXEC_READ_BATCH_TAG | EXEC_WRITE_BATCH_TAG) {
                        if version < SQL_VERSION_BATCH {
                            let at = writer.len();
                            writer
                                .push_refusal(crate::serve::unagreed_version(SQL_VERSION_BATCH))?;
                            writer.answered(at, None);
                            continue;
                        }
                        let retained = params_floor(&params_scratch, params_scratch.capacity());
                        if let Some(batch_res) = decode_prepared_batch(
                            reader.payload(range.clone()),
                            Some(&mut amac_scratch),
                            |bytes| burst_charge.cover(retained.saturating_add(bytes)),
                        ) {
                            match batch_res {
                                Ok(decoded_batch) => {
                                    if let Err(refusal) = admit_request(ctx, &mut batch) {
                                        drop(decoded_batch);
                                        burst_charge.release_to(retained);
                                        amac_scratch.clear();
                                        let at = writer.len();
                                        let _ = answer_or_refuse(
                                            &mut writer,
                                            Err(refusal),
                                            version,
                                            false,
                                        )?;
                                        writer.answered(at, None);
                                        continue;
                                    }
                                    let req_ctx = BatchCtx {
                                        version,
                                        ..batch_ctx
                                    };
                                    answer_sqlite_prepared_batch(
                                        session,
                                        req_ctx,
                                        &mut writer,
                                        decoded_batch,
                                        &amac_scratch,
                                        &mut metrics,
                                    )
                                    .await?;
                                    burst_charge.release_to(retained);
                                    amac_scratch.clear();
                                    fast_read_decline = FastReadDecline::None;
                                }
                                Err(err) => {
                                    burst_charge.release_to(retained);
                                    amac_scratch.clear();
                                    let at = writer.len();
                                    let _ = answer_or_refuse(
                                        &mut writer,
                                        Err(err.into_refusal()),
                                        version,
                                        false,
                                    )?;
                                    writer.answered(at, None);
                                }
                            }
                        }
                        continue;
                    }
                    if version >= SQL_VERSION_PREPARED
                        && try_burst
                        && let Some((id, first_key)) =
                            decode_single_i64_exec_read(reader.payload(range.clone()))
                    {
                        if let Err(refusal) = admit_request(ctx, &mut batch) {
                            let at = writer.len();
                            let _ = answer_or_refuse(&mut writer, Err(refusal), version, false)?;
                            writer.answered(at, None);
                            continue;
                        }
                        let req_ctx = BatchCtx {
                            version,
                            ..batch_ctx
                        };
                        if fast_read_decline == FastReadDecline::Burst(id) {
                            let burst_writer_pos = writer.len();
                            answer_no_burst_read(
                                session,
                                req_ctx,
                                &mut BurstRun {
                                    reader: &mut reader,
                                    writer: &mut writer,
                                    params: &mut params_scratch,
                                    amac: &mut amac_scratch,
                                    charge: &mut burst_charge,
                                    metrics: &mut metrics,
                                    fast_read_decline: &mut fast_read_decline,
                                },
                                burst_writer_pos,
                                ReadReq::PreparedSingleI64(id, first_key),
                            )
                            .await?;
                            continue;
                        }
                        let replay = run_read_burst(
                            session,
                            req_ctx,
                            &mut BurstRun {
                                reader: &mut reader,
                                writer: &mut writer,
                                params: &mut params_scratch,
                                amac: &mut amac_scratch,
                                charge: &mut burst_charge,
                                metrics: &mut metrics,
                                fast_read_decline: &mut fast_read_decline,
                            },
                            frame_start,
                            ReadReq::PreparedSingleI64(id, first_key),
                        )
                        .await?;
                        skip_burst_remaining = skip_burst_remaining.saturating_add(replay);
                        continue;
                    }
                    if version >= SQL_VERSION_PREPARED
                        && let Some(exec_res) =
                            decode_prepared_exec(reader.payload(range.clone()), &mut params_scratch)
                    {
                        let exec = match exec_res {
                            Ok(exec) => exec,
                            Err(err) => {
                                burst_charge.release_to(0);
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
                            burst_charge.release_to(0);
                            let at = writer.len();
                            let _ = answer_or_refuse(&mut writer, Err(refusal), version, false)?;
                            writer.answered(at, None);
                            continue;
                        }
                        if let Err(refusal) = admit_request(ctx, &mut batch) {
                            params_scratch.clear();
                            burst_charge.release_to(params_floor(
                                &params_scratch,
                                params_scratch.capacity(),
                            ));
                            let at = writer.len();
                            let _ = answer_or_refuse(&mut writer, Err(refusal), version, false)?;
                            writer.answered(at, None);
                            continue;
                        }
                        let req_ctx = BatchCtx {
                            version,
                            ..batch_ctx
                        };
                        match exec {
                            PreparedExec::Read(id)
                                if try_burst && fast_read_decline != FastReadDecline::Burst(id) =>
                            {
                                let replay = run_read_burst(
                                    session,
                                    req_ctx,
                                    &mut BurstRun {
                                        reader: &mut reader,
                                        writer: &mut writer,
                                        params: &mut params_scratch,
                                        amac: &mut amac_scratch,
                                        charge: &mut burst_charge,
                                        metrics: &mut metrics,
                                        fast_read_decline: &mut fast_read_decline,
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
                                run_write_wave(
                                    session,
                                    req_ctx,
                                    &mut BurstRun {
                                        reader: &mut reader,
                                        writer: &mut writer,
                                        params: &mut params_scratch,
                                        amac: &mut amac_scratch,
                                        charge: &mut burst_charge,
                                        metrics: &mut metrics,
                                        fast_read_decline: &mut fast_read_decline,
                                    },
                                    id,
                                )
                                .await?;
                                fast_read_decline = FastReadDecline::None;
                            }
                        }
                        params_scratch.clear();
                        burst_charge
                            .release_to(params_floor(&params_scratch, params_scratch.capacity()));
                        continue;
                    }
                    let decoded = match decode_strict_request(reader.payload(range)) {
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
                    let retained = params_floor(&params_scratch, params_scratch.capacity());
                    if let Err(refusal) = burst_charge.cover_request_over(retained, &decoded) {
                        drop(decoded);
                        burst_charge.release_to(retained);
                        let at = writer.len();
                        let _ = answer_or_refuse(&mut writer, Err(refusal), version, false)?;
                        writer.answered(at, None);
                        continue;
                    }
                    if let Err(refusal) = admit_request(ctx, &mut batch) {
                        drop(decoded);
                        burst_charge.release_to(retained);
                        let at = writer.len();
                        let _ = answer_or_refuse(&mut writer, Err(refusal), version, false)?;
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
                                        amac: &mut amac_scratch,
                                        charge: &mut burst_charge,
                                        metrics: &mut metrics,
                                        fast_read_decline: &mut fast_read_decline,
                                    },
                                    frame_start,
                                    ReadReq::Prepared(id),
                                )
                                .await?;
                                params_scratch.clear();
                                burst_charge.release_to(params_floor(
                                    &params_scratch,
                                    params_scratch.capacity(),
                                ));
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
                                        amac: &mut amac_scratch,
                                        charge: &mut burst_charge,
                                        metrics: &mut metrics,
                                        fast_read_decline: &mut fast_read_decline,
                                    },
                                    frame_start,
                                    ReadReq::Sql(stmt),
                                )
                                .await?;
                                params_scratch.clear();
                                burst_charge.release_to(params_floor(
                                    &params_scratch,
                                    params_scratch.capacity(),
                                ));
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
                                burst_charge.release_to(retained);
                                fast_read_decline = FastReadDecline::None;
                                continue;
                            }
                        }
                    }
                    answer_sqlite_non_burst(session, req_ctx, &mut writer, decoded, &mut metrics)
                        .await?;
                    burst_charge.release_to(retained);
                    fast_read_decline = FastReadDecline::None;
                    continue;
                }
                let at = writer.len();
                let mark = engine.mark();
                answer_frame(
                    FrameTarget {
                        engine: &mut engine,
                        ctx,
                        protocol,
                        agreed: &mut agreed,
                        writer: &mut writer,
                        burst_charge: &mut burst_charge,
                        until: batch_until,
                    },
                    reader.payload(range),
                )
                .await?;
                fast_read_decline = FastReadDecline::None;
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
        amac_scratch.settle_idle();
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum FastReadDecline {
    None,
    Amac(u32),
    Burst(u32),
}

struct BurstRun<'a, 'b> {
    reader: &'a mut FrameReader,
    writer: &'a mut FrameWriter,
    params: &'a mut Vec<Value>,
    amac: &'a mut AmacScratch,
    charge: &'a mut BurstCharge<'b>,
    metrics: &'a mut BatchMetrics,
    fast_read_decline: &'a mut FastReadDecline,
}

enum ReadReq {
    PreparedSingleI64(u32, i64),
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

impl PendingFallback {
    fn sql_bytes(&self) -> u64 {
        match self {
            Self::BoundSql(sql) | Self::TooLargeSql(sql) => {
                u64::try_from(sql.len()).unwrap_or(u64::MAX)
            }
            Self::BoundPrepared(_) | Self::TooLargePrepared(_) | Self::Refused(_) => 0,
        }
    }
}

/// High-water `Use::Queues` charge over lock-free [`Budget::hold`] / [`Budget::give`] reused
/// across one contiguous buffered drain so a pipelined burst reads the platform memory limit at
/// most once (`AC-MB.1.1`) without sweeping sibling `Use::Caches` idle credits, releases dropped
/// batch/owned request bytes immediately via [`Self::release_to`], and returns every byte to `0`
/// on drop before sending, waiting on durability, or parking (`AC-MB.1.2`).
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

    fn release_to(&mut self, bytes: u64) {
        if bytes < self.bytes {
            self.budget
                .give(Use::Queues, self.bytes.saturating_sub(bytes));
            self.bytes = bytes;
        }
    }

    fn cover_request_over(&mut self, base: u64, request: &SqlRequest) -> Result<(), Refusal> {
        self.cover(base.saturating_add(crate::serve::request_bytes(request)?))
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

fn params_floor(params: &[Value], capacity: usize) -> u64 {
    if params.is_empty() && capacity == 0 {
        0
    } else {
        exec_params_bytes(params, capacity).unwrap_or(u64::MAX)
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

    #[inline]
    fn record_many(&mut self, ok: usize, err: usize) {
        self.ok = self.ok.saturating_add(ok);
        self.err = self.err.saturating_add(err);
    }

    fn flush(self, ctx: &DaemonContext, protocol: Protocol, started: Instant) {
        if self.ok == 0 && self.err == 0 {
            return;
        }
        let ok = u64::try_from(self.ok).unwrap_or(u64::MAX);
        let err = u64::try_from(self.err).unwrap_or(u64::MAX);
        ctx.metrics
            .queries_finished(protocol, ok, err, started.elapsed());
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

fn merge_fence(a: Option<DurableFence>, b: Option<DurableFence>) -> Option<DurableFence> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

fn record_optional_fence(
    session: &Session,
    writer: &mut FrameWriter,
    at: usize,
    fence: Option<DurableFence>,
) {
    if fence.is_some_and(|target| target > session.durable()) && writer.waiting_on().is_none() {
        session.kick_flusher();
    }
    writer.answered(at, fence);
}

fn record_fence(session: &Session, writer: &mut FrameWriter, at: usize, mark: DurableFence) {
    record_optional_fence(session, writer, at, session.fence(mark));
}

fn answer_write_reply(
    writer: &mut FrameWriter,
    res: Result<WriteReply, Refusal>,
    version: u32,
    committed: bool,
) -> anyhow::Result<bool> {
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
                return Ok(false);
            }
            Ok(true)
        }
        Ok(WriteReply::Tables(tables)) => answer_or_refuse(writer, Ok(tables), version, committed),
        Err(refusal) => answer_or_refuse(writer, Err(refusal), version, committed),
    }
}

enum BurstReadOutcome {
    Done(usize),
    WriterFull {
        emitted: usize,
    },
    Fallback {
        emitted: usize,
        fallback: PendingFallback,
    },
    SsiAbort {
        count: usize,
        err: LimboError,
    },
}

fn stream_prepared_in_burst(
    burst: &mut ReadBurst<'_>,
    id: u32,
    params: &mut Vec<Value>,
    writer: &mut FrameWriter,
) -> Result<usize, PendingFallback> {
    match burst.try_stream_prepared(id, params, writer) {
        Ok(BurstStep::Encoded) => Ok(1),
        Ok(BurstStep::TooLargeFrame) => Err(PendingFallback::TooLargePrepared(id)),
        Ok(BurstStep::Fallback) => Err(PendingFallback::BoundPrepared(id)),
        Err(refusal) => Err(PendingFallback::Refused(refusal)),
    }
}

fn stream_single_i64_prepared_fallback(
    burst: &mut ReadBurst<'_>,
    id: u32,
    key: i64,
    run: &mut BurstRun<'_, '_>,
) -> Result<usize, PendingFallback> {
    run.params.clear();
    run.params.push(Value::Integer(key));
    if let Err(refusal) = run
        .charge
        .cover_exec_params(run.params, run.params.capacity())
    {
        *run.params = Vec::new();
        run.charge.release_to(0);
        return Err(PendingFallback::Refused(refusal));
    }
    stream_prepared_in_burst(burst, id, run.params, run.writer)
}

fn collect_single_i64_wave(
    ctx: &DaemonContext,
    reader: &mut FrameReader,
    amac: &mut AmacScratch,
    id: u32,
    first_key: i64,
    first_frame_start: usize,
) {
    amac.clear();
    if ctx.lifecycle.check_admission().is_err() {
        return;
    }
    let next_pos = reader.position();
    let range = match reader.next() {
        Ok(Next::Frame(range)) => range,
        Ok(Next::More) => return,
        Err(_) => {
            reader.rewind(next_pos);
            return;
        }
    };
    let Some((next_id, next_key)) = decode_single_i64_exec_read(reader.payload(range)) else {
        reader.rewind(next_pos);
        return;
    };
    if next_id != id
        || amac.push_framed(first_key, first_frame_start).is_err()
        || amac.push_framed(next_key, next_pos).is_err()
    {
        reader.rewind(next_pos);
        return;
    }
    while ctx.lifecycle.check_admission().is_ok() {
        let pos = reader.position();
        match reader.next() {
            Ok(Next::Frame(r)) => {
                if let Some((nid, nkey)) = decode_single_i64_exec_read(reader.payload(r))
                    && nid == id
                    && amac.push_framed(nkey, pos).is_ok()
                {
                    continue;
                }
                reader.rewind(pos);
                break;
            }
            Ok(Next::More) => break,
            Err(_) => {
                reader.rewind(pos);
                break;
            }
        }
    }
}

fn step_burst_read(
    burst: &mut ReadBurst<'_>,
    batch: BatchCtx<'_>,
    run: &mut BurstRun<'_, '_>,
    frame_start: usize,
    req: ReadReq,
) -> BurstReadOutcome {
    match req {
        ReadReq::PreparedSingleI64(id, first_key) => {
            if matches!(
                *run.fast_read_decline,
                FastReadDecline::Amac(declined) | FastReadDecline::Burst(declined)
                    if declined == id
            ) {
                return match stream_single_i64_prepared_fallback(burst, id, first_key, run) {
                    Ok(done) => BurstReadOutcome::Done(done),
                    Err(fallback) => {
                        if let PendingFallback::BoundPrepared(bound_id) = fallback {
                            *run.fast_read_decline = FastReadDecline::Burst(bound_id);
                        }
                        BurstReadOutcome::Fallback {
                            emitted: 0,
                            fallback,
                        }
                    }
                };
            }
            match burst.is_prepared_point_batch_eligible(id) {
                Err(refusal) => BurstReadOutcome::Fallback {
                    emitted: 0,
                    fallback: PendingFallback::Refused(refusal),
                },
                Ok(false) => match stream_single_i64_prepared_fallback(burst, id, first_key, run) {
                    Ok(done) => BurstReadOutcome::Done(done),
                    Err(fallback) => {
                        if let PendingFallback::BoundPrepared(bound_id) = fallback {
                            *run.fast_read_decline = FastReadDecline::Burst(bound_id);
                        }
                        BurstReadOutcome::Fallback {
                            emitted: 0,
                            fallback,
                        }
                    }
                },
                Ok(true) => {
                    collect_single_i64_wave(
                        batch.ctx,
                        run.reader,
                        run.amac,
                        id,
                        first_key,
                        frame_start,
                    );
                    let Some(left) = batch
                        .until
                        .checked_duration_since(Instant::now())
                        .filter(|d| !d.is_zero())
                    else {
                        if let Some(&rewind_pos) = run.amac.frame_starts().get(1) {
                            run.reader.rewind(rewind_pos);
                        }
                        run.amac.clear();
                        return BurstReadOutcome::Fallback {
                            emitted: 0,
                            fallback: PendingFallback::Refused(Refusal::Timeout),
                        };
                    };
                    burst.set_timeout(left);
                    let stack_one = [first_key];
                    let batch_keys: &[i64] = if run.amac.len() == 0 {
                        &stack_one
                    } else {
                        run.amac.keys()
                    };
                    let wave_len = batch_keys.len();
                    match burst.try_stream_prepared_point_batch(id, batch_keys, run.writer) {
                        Ok(PointBatchOutcome::Completed) => {
                            run.amac.clear();
                            BurstReadOutcome::Done(wave_len)
                        }
                        Ok(PointBatchOutcome::WriterFull { emitted }) => {
                            let rewind_pos = run
                                .amac
                                .frame_starts()
                                .get(emitted)
                                .copied()
                                .unwrap_or(frame_start);
                            run.reader.rewind(rewind_pos);
                            run.amac.clear();
                            BurstReadOutcome::WriterFull { emitted }
                        }
                        Ok(PointBatchOutcome::TooLargeFrame { emitted }) => {
                            if let Some(&rewind_pos) =
                                run.amac.frame_starts().get(emitted.saturating_add(1))
                            {
                                run.reader.rewind(rewind_pos);
                            }
                            run.amac.clear();
                            BurstReadOutcome::Fallback {
                                emitted,
                                fallback: PendingFallback::TooLargePrepared(id),
                            }
                        }
                        Ok(PointBatchOutcome::Refused { emitted, refusal }) => {
                            if let Some(&rewind_pos) =
                                run.amac.frame_starts().get(emitted.saturating_add(1))
                            {
                                run.reader.rewind(rewind_pos);
                            }
                            run.amac.clear();
                            BurstReadOutcome::Fallback {
                                emitted,
                                fallback: PendingFallback::Refused(refusal),
                            }
                        }
                        Ok(PointBatchOutcome::Fallback { emitted }) => {
                            *run.fast_read_decline = FastReadDecline::Amac(id);
                            if emitted > 0 {
                                if let Some(&rewind_pos) = run.amac.frame_starts().get(emitted) {
                                    run.reader.rewind(rewind_pos);
                                }
                                run.amac.clear();
                                BurstReadOutcome::Done(emitted)
                            } else {
                                if let Some(&rewind_pos) = run.amac.frame_starts().get(1) {
                                    run.reader.rewind(rewind_pos);
                                }
                                run.amac.clear();
                                match stream_single_i64_prepared_fallback(burst, id, first_key, run)
                                {
                                    Ok(done) => BurstReadOutcome::Done(done),
                                    Err(fallback) => {
                                        if let PendingFallback::BoundPrepared(bound_id) = fallback {
                                            *run.fast_read_decline =
                                                FastReadDecline::Burst(bound_id);
                                        }
                                        BurstReadOutcome::Fallback {
                                            emitted: 0,
                                            fallback,
                                        }
                                    }
                                }
                            }
                        }
                        Err(err) => {
                            run.amac.clear();
                            BurstReadOutcome::SsiAbort {
                                count: wave_len,
                                err,
                            }
                        }
                    }
                }
            }
        }
        ReadReq::Prepared(id) => {
            match stream_prepared_in_burst(burst, id, run.params, run.writer) {
                Ok(done) => BurstReadOutcome::Done(done),
                Err(fallback) => {
                    if let PendingFallback::BoundPrepared(bound_id) = fallback {
                        *run.fast_read_decline = FastReadDecline::Burst(bound_id);
                    }
                    BurstReadOutcome::Fallback {
                        emitted: 0,
                        fallback,
                    }
                }
            }
        }
        ReadReq::Sql(stmt) => {
            let WireStatement { sql, params } = stmt;
            match burst.try_stream_sql(&sql, params, run.writer) {
                Ok(BurstStep::Encoded) => BurstReadOutcome::Done(1),
                Ok(BurstStep::TooLargeFrame) => BurstReadOutcome::Fallback {
                    emitted: 0,
                    fallback: PendingFallback::TooLargeSql(sql),
                },
                Ok(BurstStep::Fallback) => BurstReadOutcome::Fallback {
                    emitted: 0,
                    fallback: PendingFallback::BoundSql(sql),
                },
                Err(refusal) => BurstReadOutcome::Fallback {
                    emitted: 0,
                    fallback: PendingFallback::Refused(refusal),
                },
            }
        }
    }
}

fn next_burst_read(
    reader: &mut FrameReader,
    version: u32,
    params_scratch: &mut Vec<Value>,
    burst_charge: &mut BurstCharge<'_>,
) -> Option<(usize, ReadReq)> {
    let next_pos = reader.position();
    let next_range = match reader.next() {
        Ok(Next::Frame(range)) => range,
        Ok(Next::More) => return None,
        Err(_) => {
            reader.rewind(next_pos);
            return None;
        }
    };
    if version >= SQL_VERSION_PREPARED
        && let Some((id, key)) = decode_single_i64_exec_read(reader.payload(next_range.clone()))
    {
        return Some((next_pos, ReadReq::PreparedSingleI64(id, key)));
    }
    if version >= SQL_VERSION_PREPARED
        && let Some(exec_res) =
            decode_prepared_exec(reader.payload(next_range.clone()), params_scratch)
    {
        return match exec_res {
            Ok(PreparedExec::Read(id)) => {
                if burst_charge
                    .cover_exec_params(params_scratch, params_scratch.capacity())
                    .is_err()
                {
                    *params_scratch = Vec::new();
                    burst_charge.release_to(0);
                    reader.rewind(next_pos);
                    None
                } else {
                    Some((next_pos, ReadReq::Prepared(id)))
                }
            }
            Ok(PreparedExec::Write(_)) | Err(_) => {
                *params_scratch = Vec::new();
                burst_charge.release_to(0);
                reader.rewind(next_pos);
                None
            }
        };
    }
    if decode_request_tag(reader.payload(next_range.clone())) != Ok(READ_TAG) {
        reader.rewind(next_pos);
        return None;
    }
    let Ok(next_req) = decode_strict_request(reader.payload(next_range)) else {
        reader.rewind(next_pos);
        return None;
    };
    let base = params_floor(params_scratch, params_scratch.capacity());
    if version < next_req.version()
        || !matches!(next_req, SqlRequest::ExecRead { .. } | SqlRequest::Read(_))
        || burst_charge.cover_request_over(base, &next_req).is_err()
    {
        drop(next_req);
        burst_charge.release_to(base);
        reader.rewind(next_pos);
        return None;
    }
    match next_req {
        SqlRequest::ExecRead { id, params } => {
            *params_scratch = params;
            burst_charge.release_to(params_floor(params_scratch, params_scratch.capacity()));
            Some((next_pos, ReadReq::Prepared(id)))
        }
        SqlRequest::Read(stmt) => Some((next_pos, ReadReq::Sql(stmt))),
        _ => {
            drop(next_req);
            burst_charge.release_to(base);
            reader.rewind(next_pos);
            None
        }
    }
}

async fn answer_no_burst_read(
    session: &mut Session,
    batch: BatchCtx<'_>,
    run: &mut BurstRun<'_, '_>,
    burst_writer_pos: usize,
    first_req: ReadReq,
) -> anyhow::Result<()> {
    match first_req {
        ReadReq::PreparedSingleI64(id, key) => {
            run.params.clear();
            run.params.push(Value::Integer(key));
            if let Err(refusal) = run
                .charge
                .cover_exec_params(run.params, run.params.capacity())
            {
                *run.params = Vec::new();
                run.charge.release_to(0);
                let mark = session.mark();
                run.metrics.record(false);
                let _ = answer_or_refuse(run.writer, Err(refusal), batch.version, false)?;
                record_fence(session, run.writer, burst_writer_pos, mark);
            } else {
                answer_sqlite_exec_read(session, batch, run.writer, id, run.params, run.metrics)
                    .await?;
            }
        }
        ReadReq::Prepared(id) => {
            answer_sqlite_exec_read(session, batch, run.writer, id, run.params, run.metrics)
                .await?;
        }
        ReadReq::Sql(stmt) => {
            answer_sqlite_non_burst(
                session,
                batch,
                run.writer,
                SqlRequest::Read(stmt),
                run.metrics,
            )
            .await?;
        }
    }
    run.params.clear();
    run.charge
        .release_to(params_floor(run.params, run.params.capacity()));
    Ok(())
}

async fn finish_burst_fallback(
    session: &mut Session,
    batch: BatchCtx<'_>,
    writer: &mut FrameWriter,
    metrics: &mut BatchMetrics,
    fallback: PendingFallback,
) -> anyhow::Result<()> {
    let BatchCtx {
        version,
        until: batch_until,
        ..
    } = batch;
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
                    let ok = answer_or_refuse(writer, res, version, false)?;
                    metrics.record(ok);
                }
                Err(refusal) => {
                    metrics.record(false);
                    let _ = answer_or_refuse(writer, Err(refusal), version, false)?;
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
                    let ok = answer_or_refuse(writer, res, version, false)?;
                    metrics.record(ok);
                }
                Err(refusal) => {
                    metrics.record(false);
                    let _ = answer_or_refuse(writer, Err(refusal), version, false)?;
                }
            }
        }
        PendingFallback::TooLargePrepared(id) => {
            let res = session
                .read_bound_table_prepared(id, batch_until)
                .await
                .map(|t| vec![t]);
            let ok = answer_or_refuse(writer, res, version, false)?;
            metrics.record(ok);
        }
        PendingFallback::TooLargeSql(sql) => {
            let res = session
                .read_bound_table_sql(&sql, batch_until)
                .await
                .map(|t| vec![t]);
            let ok = answer_or_refuse(writer, res, version, false)?;
            metrics.record(ok);
        }
        PendingFallback::Refused(refusal) => {
            metrics.record(false);
            let _ = answer_or_refuse(writer, Err(refusal), version, false)?;
        }
    }
    record_fence(session, writer, at, mark);
    Ok(())
}

/// Runs a scoped burst of adjacent buffered read-only lookups on one engine-chosen snapshot,
/// coalescing consecutive homogeneous single-`i64` `ExecRead` frames through lock-free AMAC wave
/// batching (`Statement::try_stream_point_batch_fast_in_burst`) and returning the number of frames
/// to replay individually on the VDBE if SSI invalidates the burst.
async fn run_read_burst(
    session: &mut Session,
    batch: BatchCtx<'_>,
    run: &mut BurstRun<'_, '_>,
    burst_reader_pos: usize,
    first_req: ReadReq,
) -> anyhow::Result<usize> {
    enum BurstPhase {
        BeginErr(Refusal),
        NoBurst(ReadReq),
        Finished(Result<Option<DurableFence>, LimboError>),
    }
    let burst_writer_pos = run.writer.len();
    let mut burst_count = 0usize;
    let mut pending: Option<PendingFallback> = None;
    let burst_phase = match batch
        .until
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
    {
        None => {
            drop(first_req);
            run.params.clear();
            run.charge
                .release_to(params_floor(run.params, run.params.capacity()));
            BurstPhase::BeginErr(Refusal::Timeout)
        }
        Some(remaining) => match session.try_begin_read_burst(remaining) {
            Err(refusal) => {
                drop(first_req);
                run.params.clear();
                run.charge
                    .release_to(params_floor(run.params, run.params.capacity()));
                BurstPhase::BeginErr(refusal)
            }
            Ok(None) => BurstPhase::NoBurst(first_req),
            Ok(Some(mut burst)) => {
                let mut current = first_req;
                let mut current_frame_start = burst_reader_pos;
                let mut ssi_abort: Option<LimboError> = None;
                loop {
                    let outcome =
                        step_burst_read(&mut burst, batch, run, current_frame_start, current);
                    run.params.clear();
                    match outcome {
                        BurstReadOutcome::Done(done) => {
                            run.charge
                                .release_to(params_floor(run.params, run.params.capacity()));
                            burst_count = burst_count.saturating_add(done);
                        }
                        BurstReadOutcome::WriterFull { emitted } => {
                            run.charge
                                .release_to(params_floor(run.params, run.params.capacity()));
                            burst_count = burst_count.saturating_add(emitted);
                            break;
                        }
                        BurstReadOutcome::Fallback { emitted, fallback } => {
                            let keep = params_floor(run.params, run.params.capacity())
                                .saturating_add(fallback.sql_bytes());
                            run.charge.release_to(keep);
                            burst_count = burst_count.saturating_add(emitted);
                            pending = Some(fallback);
                            break;
                        }
                        BurstReadOutcome::SsiAbort { count, err } => {
                            run.charge
                                .release_to(params_floor(run.params, run.params.capacity()));
                            burst_count = burst_count.saturating_add(count);
                            ssi_abort = Some(err);
                            break;
                        }
                    }
                    if run.writer.full() || batch.ctx.lifecycle.check_admission().is_err() {
                        break;
                    }
                    let Some(left) = batch
                        .until
                        .checked_duration_since(Instant::now())
                        .filter(|d| !d.is_zero())
                    else {
                        break;
                    };
                    burst.set_timeout(left);
                    let Some((next_pos, next_req)) =
                        next_burst_read(run.reader, batch.version, run.params, run.charge)
                    else {
                        break;
                    };
                    current_frame_start = next_pos;
                    current = next_req;
                }
                if let Some(err) = ssi_abort {
                    let _ = burst.finish();
                    BurstPhase::Finished(Err(err))
                } else {
                    BurstPhase::Finished(burst.finish())
                }
            }
        },
    };
    let finished = match burst_phase {
        BurstPhase::BeginErr(refusal) => {
            let mark = session.mark();
            run.metrics.record(false);
            let _ = answer_or_refuse(run.writer, Err(refusal), batch.version, false)?;
            record_fence(session, run.writer, burst_writer_pos, mark);
            return Ok(0);
        }
        BurstPhase::NoBurst(first_req) => {
            answer_no_burst_read(session, batch, run, burst_writer_pos, first_req).await?;
            return Ok(0);
        }
        BurstPhase::Finished(finished) => finished,
    };
    match finished {
        Ok(burst_fence) => {
            if burst_count > 0 {
                if burst_fence.is_some_and(|ts| ts > session.durable())
                    && run.writer.waiting_on().is_none()
                {
                    session.kick_flusher();
                }
                run.writer
                    .answered_batch(burst_writer_pos, burst_fence, burst_count);
                run.metrics.record_ok_many(burst_count);
            }
            if let Some(fallback) = pending {
                finish_burst_fallback(session, batch, run.writer, run.metrics, fallback).await?;
            }
            run.charge
                .release_to(params_floor(run.params, run.params.capacity()));
            Ok(0)
        }
        Err(_) => {
            let had_pending = pending.is_some();
            drop(pending);
            run.writer.truncate(burst_writer_pos);
            run.reader.rewind(burst_reader_pos);
            run.params.clear();
            run.charge
                .release_to(params_floor(run.params, run.params.capacity()));
            let total = burst_count.saturating_add(usize::from(had_pending)).max(1);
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
    let read_res = session
        .read_into_owned(id, params, writer, batch.until)
        .await;
    params.clear();
    match read_res {
        Ok(true) => metrics.record(true),
        Ok(false) => {
            let res = session
                .read_bound_table_prepared(id, batch.until)
                .await
                .map(|t| vec![t]);
            let ok = answer_or_refuse(writer, res, batch.version, false)?;
            metrics.record(ok);
        }
        Err(refusal) => {
            metrics.record(false);
            let _ = answer_or_refuse(writer, Err(refusal), batch.version, false)?;
        }
    }
    record_fence(session, writer, at, mark);
    Ok(())
}

/// Executes consecutive buffered `ExecWrite` frames for the same prepared statement `id` as one
/// tight homogeneous wave, keeping the statement hot across the wave while preserving exact
/// per-statement autocommit durability fencing, transient-conflict retry, and per-item error
/// isolation.
async fn run_write_wave(
    session: &mut Session,
    batch: BatchCtx<'_>,
    run: &mut BurstRun<'_, '_>,
    id: u32,
) -> anyhow::Result<()> {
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
    let wave_writer_start = writer.len();
    if let Err(refusal) = session.begin_write_wave(id, batch_until).await {
        params_scratch.clear();
        burst_charge.release_to(params_floor(params_scratch, params_scratch.capacity()));
        let mark = session.mark();
        metrics.record(false);
        let _ = answer_or_refuse(writer, Err(refusal), version, false)?;
        record_fence(session, writer, wave_writer_start, mark);
        return Ok(());
    }
    let mut wave_count = 0usize;
    let mut wave_max_fence: Option<DurableFence> = None;
    loop {
        let item_mark = session.mark();
        let res = session
            .exec_write_wave_item(id, params_scratch, batch_until)
            .await;
        params_scratch.clear();
        burst_charge.release_to(params_floor(params_scratch, params_scratch.capacity()));
        let committed = session.committed_since(item_mark);
        wave_max_fence = merge_fence(wave_max_fence, session.fence(item_mark));
        let ok = answer_write_reply(writer, res, version, committed)?;
        metrics.record(ok);
        wave_count = wave_count.saturating_add(1);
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
            && let Some(Ok(PreparedExec::Write(next_id))) =
                decode_prepared_exec(reader.payload(next_range), params_scratch)
            && next_id == id
        {
            if burst_charge
                .cover_exec_params(params_scratch, params_scratch.capacity())
                .is_err()
            {
                *params_scratch = Vec::new();
                burst_charge.release_to(0);
                reader.rewind(next_pos);
                break;
            }
            continue;
        }
        *params_scratch = Vec::new();
        burst_charge.release_to(0);
        reader.rewind(next_pos);
        break;
    }
    session.finish_write_wave();
    if wave_max_fence.is_some_and(|ts| ts > session.durable()) && writer.waiting_on().is_none() {
        session.kick_flusher();
    }
    writer.answered_batch(wave_writer_start, wave_max_fence, wave_count);
    Ok(())
}

/// Runs a native `SqlRequest::ExecReadBatch` or `SqlRequest::ExecWriteBatch` decoded via
/// `decode_prepared_batch`, using AMAC point batching when eligible for read batches and
/// homogeneous write waves for write batches.
async fn answer_sqlite_prepared_batch(
    session: &mut Session,
    batch: BatchCtx<'_>,
    writer: &mut FrameWriter,
    decoded: DecodedBatch,
    amac: &AmacScratch,
    metrics: &mut BatchMetrics,
) -> anyhow::Result<()> {
    let at = writer.len();
    let mark = session.mark();
    match decoded {
        DecodedBatch::ReadPoints { id } => {
            let keys = amac.keys();
            match session
                .exec_read_batch_points_into(id, keys, writer, batch.until)
                .await
            {
                Ok(Some((count, fence))) => {
                    metrics.record_ok_many(count);
                    record_optional_fence(session, writer, at, fence);
                }
                Ok(None) => {
                    match session
                        .exec_read_batch_keys_fallback_into(
                            id,
                            keys,
                            writer,
                            batch.until,
                            batch.version,
                        )
                        .await
                    {
                        Ok(stats) => {
                            metrics.record_many(stats.ok, stats.err);
                            record_optional_fence(session, writer, at, stats.fence);
                        }
                        Err((refusal, stats)) => {
                            metrics.record_many(stats.ok, stats.err.saturating_add(1));
                            writer.truncate(at);
                            let _ = answer_or_refuse(writer, Err(refusal), batch.version, false)?;
                            record_optional_fence(
                                session,
                                writer,
                                at,
                                merge_fence(stats.fence, session.fence(mark)),
                            );
                        }
                    }
                }
                Err((refusal, err_fence)) => {
                    metrics.record(false);
                    writer.truncate(at);
                    let _ = answer_or_refuse(writer, Err(refusal), batch.version, false)?;
                    record_optional_fence(
                        session,
                        writer,
                        at,
                        merge_fence(err_fence, session.fence(mark)),
                    );
                }
            }
        }
        DecodedBatch::ReadGeneral {
            id,
            batch: mut items,
        } => {
            match session
                .exec_read_batch_general_into(id, &mut items, writer, batch.until, batch.version)
                .await
            {
                Ok(stats) => {
                    metrics.record_many(stats.ok, stats.err);
                    record_optional_fence(session, writer, at, stats.fence);
                }
                Err((refusal, stats)) => {
                    metrics.record_many(stats.ok, stats.err.saturating_add(1));
                    writer.truncate(at);
                    let _ = answer_or_refuse(writer, Err(refusal), batch.version, false)?;
                    record_optional_fence(
                        session,
                        writer,
                        at,
                        merge_fence(stats.fence, session.fence(mark)),
                    );
                }
            }
        }
        DecodedBatch::Write {
            id,
            batch: mut items,
        } => {
            match session
                .exec_write_batch_into(id, &mut items, writer, batch.until, batch.version)
                .await
            {
                Ok(stats) => {
                    metrics.record_many(stats.ok, stats.err);
                    record_optional_fence(session, writer, at, stats.fence);
                }
                Err((refusal, stats)) => {
                    metrics.record_many(stats.ok, stats.err.saturating_add(1));
                    writer.truncate(at);
                    let out_refusal = if stats.committed {
                        Refusal::UnknownOutcome
                    } else {
                        refusal
                    };
                    let _ =
                        answer_or_refuse(writer, Err(out_refusal), batch.version, stats.committed)?;
                    record_optional_fence(
                        session,
                        writer,
                        at,
                        merge_fence(stats.fence, session.fence(mark)),
                    );
                }
            }
        }
    }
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
    let committed = session.committed_since(mark);
    let ok = answer_write_reply(writer, res, batch.version, committed)?;
    metrics.record(ok);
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
                    let ok = answer_or_refuse(writer, res, version, false)?;
                    metrics.record(ok);
                }
                Err(refusal) => {
                    metrics.record(false);
                    let _ = answer_or_refuse(writer, Err(refusal), version, false)?;
                }
            }
        }
        SqlRequest::ExecWrite { id, mut params } => {
            return answer_sqlite_exec_write(session, batch, writer, id, &mut params, metrics)
                .await;
        }
        SqlRequest::Write(statements) => {
            let res = session.write_sql_owned(statements, batch_until).await;
            let committed = session.committed_since(mark);
            let ok = answer_write_reply(writer, res, version, committed)?;
            metrics.record(ok);
        }
        SqlRequest::ExecWriteTx { ops } => {
            let res = session.write_tx_owned(ops, batch_until).await;
            let committed = session.committed_since(mark);
            let ok = answer_write_reply(writer, res, version, committed)?;
            metrics.record(ok);
        }
        SqlRequest::ExecReadBatch {
            id,
            batch: mut items,
        } => {
            match session
                .exec_read_batch_general_into(id, &mut items, writer, batch_until, version)
                .await
            {
                Ok(stats) => {
                    metrics.record_many(stats.ok, stats.err);
                    record_optional_fence(session, writer, at, stats.fence);
                    return Ok(());
                }
                Err((refusal, stats)) => {
                    metrics.record_many(stats.ok, stats.err.saturating_add(1));
                    writer.truncate(at);
                    let _ = answer_or_refuse(writer, Err(refusal), version, false)?;
                    record_optional_fence(
                        session,
                        writer,
                        at,
                        merge_fence(stats.fence, session.fence(mark)),
                    );
                    return Ok(());
                }
            }
        }
        SqlRequest::ExecWriteBatch {
            id,
            batch: mut items,
        } => {
            match session
                .exec_write_batch_into(id, &mut items, writer, batch_until, version)
                .await
            {
                Ok(stats) => {
                    metrics.record_many(stats.ok, stats.err);
                    record_optional_fence(session, writer, at, stats.fence);
                    return Ok(());
                }
                Err((refusal, stats)) => {
                    metrics.record_many(stats.ok, stats.err.saturating_add(1));
                    writer.truncate(at);
                    let out_refusal = if stats.committed {
                        Refusal::UnknownOutcome
                    } else {
                        refusal
                    };
                    let _ = answer_or_refuse(writer, Err(out_refusal), version, stats.committed)?;
                    record_optional_fence(
                        session,
                        writer,
                        at,
                        merge_fence(stats.fence, session.fence(mark)),
                    );
                    return Ok(());
                }
            }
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

struct FrameTarget<'a, 'b> {
    engine: &'a mut SqlEngine,
    ctx: &'a Arc<DaemonContext>,
    protocol: Protocol,
    agreed: &'a mut Option<u32>,
    writer: &'a mut FrameWriter,
    burst_charge: &'a mut BurstCharge<'b>,
    until: Instant,
}

async fn answer_frame_batch_payload(
    target: FrameTarget<'_, '_>,
    payload: &[u8],
) -> anyhow::Result<()> {
    let FrameTarget {
        engine,
        ctx,
        protocol,
        agreed,
        writer,
        burst_charge,
        until,
    } = target;
    let Some(version) = *agreed else {
        writer.push_refusal(amphora_api::invalid("SQL request", "asked before Hello"))?;
        return Ok(());
    };
    if version < SQL_VERSION_BATCH {
        writer.push_refusal(crate::serve::unagreed_version(SQL_VERSION_BATCH))?;
        return Ok(());
    }
    let retained = burst_charge.bytes;
    if let Some(batch_res) = decode_prepared_batch(payload, None, |bytes| {
        burst_charge.cover(retained.saturating_add(bytes))
    }) {
        let batch_target = BatchFrameTarget {
            engine,
            ctx,
            protocol,
            version,
            writer,
            until,
        };
        match batch_res {
            Ok(DecodedBatch::ReadGeneral { id, batch }) => {
                answer_frame_batch(batch_target, id, batch, BatchKind::Read).await?;
                burst_charge.release_to(retained);
            }
            Ok(DecodedBatch::Write { id, batch }) => {
                answer_frame_batch(batch_target, id, batch, BatchKind::Write).await?;
                burst_charge.release_to(retained);
            }
            Ok(DecodedBatch::ReadPoints { .. }) => {
                burst_charge.release_to(retained);
                batch_target.writer.push_refusal(amphora_api::invalid(
                    "SQL request",
                    "unexpected point batch without scratch",
                ))?;
            }
            Err(err) => {
                burst_charge.release_to(retained);
                let _ =
                    answer_or_refuse(batch_target.writer, Err(err.into_refusal()), version, false)?;
            }
        }
    }
    Ok(())
}

/// One request's answer, encoded into `writer` (used for pre-Hello negotiation, store engine, and
/// failed-open SQLite sessions).
async fn answer_frame(target: FrameTarget<'_, '_>, payload: &[u8]) -> anyhow::Result<()> {
    let req_tag = match decode_request_tag(payload) {
        Ok(tag) => tag,
        Err(refusal) => {
            target.writer.push_refusal(refusal)?;
            return Ok(());
        }
    };
    if matches!(req_tag, EXEC_READ_BATCH_TAG | EXEC_WRITE_BATCH_TAG) {
        return answer_frame_batch_payload(target, payload).await;
    }
    let FrameTarget {
        engine,
        ctx,
        protocol,
        agreed,
        writer,
        burst_charge,
        until,
    } = target;
    let request = match decode_strict_request(payload) {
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
    let retained = burst_charge.bytes;
    if let Err(refusal) = burst_charge.cover_request_over(retained, &request) {
        drop(request);
        burst_charge.release_to(retained);
        let _ = answer_or_refuse(writer, Err(refusal), version, false)?;
        return Ok(());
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
            match engine.read_into(ctx, id, &params, writer, until).await {
                Ok(true) => ctx
                    .metrics
                    .query_finished(protocol, true, started.elapsed()),
                Ok(false) => {
                    let res = engine
                        .answer_until(ctx, SqlRequest::ExecRead { id, params }, until)
                        .await;
                    let ok = answer_or_refuse(writer, res, version, false)?;
                    ctx.metrics.query_finished(protocol, ok, started.elapsed());
                }
                Err(refusal) => {
                    ctx.metrics
                        .query_finished(protocol, false, started.elapsed());
                    let _ = answer_or_refuse(writer, Err(refusal), version, false)?;
                }
            }
        }
        SqlRequest::ExecReadBatch { id, batch } => {
            answer_frame_batch(
                BatchFrameTarget {
                    engine,
                    ctx,
                    protocol,
                    version,
                    writer,
                    until,
                },
                id,
                batch,
                BatchKind::Read,
            )
            .await?;
        }
        SqlRequest::ExecWriteBatch { id, batch } => {
            answer_frame_batch(
                BatchFrameTarget {
                    engine,
                    ctx,
                    protocol,
                    version,
                    writer,
                    until,
                },
                id,
                batch,
                BatchKind::Write,
            )
            .await?;
        }
        request @ (SqlRequest::Read(_)
        | SqlRequest::Write(_)
        | SqlRequest::ExecWrite { .. }
        | SqlRequest::ExecWriteTx { .. }
        | SqlRequest::Hello { .. }) => {
            let is_write = matches!(
                request,
                SqlRequest::Write(_)
                    | SqlRequest::ExecWrite { .. }
                    | SqlRequest::ExecWriteTx { .. }
            );
            let started = Instant::now();
            let mark = engine.mark();
            let res = engine.answer_until(ctx, request, until).await;
            let committed = match &*engine {
                SqlEngine::Records(_) => is_write && res.is_ok(),
                SqlEngine::Sqlite(_) => engine.committed_since(mark),
            };
            let ok = answer_or_refuse(writer, res, version, committed)?;
            ctx.metrics.query_finished(protocol, ok, started.elapsed());
        }
    }
    burst_charge.release_to(retained);
    Ok(())
}

struct BatchFrameTarget<'a> {
    engine: &'a mut SqlEngine,
    ctx: &'a Arc<DaemonContext>,
    protocol: Protocol,
    version: u32,
    writer: &'a mut FrameWriter,
    until: Instant,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BatchKind {
    Read,
    Write,
}

/// Runs `ExecReadBatch` / `ExecWriteBatch` on non-fast-loop engines (`SqlEngine::Records` or a
/// failed-open SQLite session), validating prepared id / read-only semantics up front and
/// streaming each item's reply into one `SqlAnswer::Batch` frame.
async fn answer_frame_batch(
    mut target: BatchFrameTarget<'_>,
    id: u32,
    batch: Vec<Vec<Value>>,
    kind: BatchKind,
) -> anyhow::Result<()> {
    let started = Instant::now();
    let at = target.writer.len();
    match target.engine {
        SqlEngine::Sqlite(Err(refusal)) => {
            target
                .ctx
                .metrics
                .queries_finished(target.protocol, 0, 1, started.elapsed());
            let _ = answer_or_refuse(target.writer, Err(refusal.clone()), target.version, false)?;
            return Ok(());
        }
        SqlEngine::Records(prepared) => {
            let sql = match prepared.sql(id) {
                Ok(sql) => sql,
                Err(refusal) => {
                    target
                        .ctx
                        .metrics
                        .queries_finished(target.protocol, 0, 1, started.elapsed());
                    let _ = answer_or_refuse(target.writer, Err(refusal), target.version, false)?;
                    return Ok(());
                }
            };
            if kind == BatchKind::Read {
                let selects = match crate::sql::selects(sql) {
                    Ok(selects) => selects,
                    Err(err) => {
                        target.ctx.metrics.queries_finished(
                            target.protocol,
                            0,
                            1,
                            started.elapsed(),
                        );
                        let _ = answer_or_refuse(
                            target.writer,
                            Err(crate::serve::sql_refusal(err)),
                            target.version,
                            false,
                        )?;
                        return Ok(());
                    }
                };
                if !selects {
                    target
                        .ctx
                        .metrics
                        .queries_finished(target.protocol, 0, 1, started.elapsed());
                    let _ = answer_or_refuse(
                        target.writer,
                        Err(amphora_api::invalid(
                            "SQL read",
                            "a read runs no statement that writes",
                        )),
                        target.version,
                        false,
                    )?;
                    return Ok(());
                }
            }
        }
        SqlEngine::Sqlite(Ok(_)) => {}
    }
    match encode_frame_batch(&mut target, id, batch, kind).await {
        Ok((ok, err)) => {
            if ok > 0 || err > 0 {
                target
                    .ctx
                    .metrics
                    .queries_finished(target.protocol, ok, err, started.elapsed());
            }
        }
        Err((refusal, ok, err, committed)) => {
            target.writer.truncate(at);
            target.ctx.metrics.queries_finished(
                target.protocol,
                ok,
                err.saturating_add(1),
                started.elapsed(),
            );
            let out_refusal = if committed {
                Refusal::UnknownOutcome
            } else {
                refusal
            };
            let _ = answer_or_refuse(target.writer, Err(out_refusal), target.version, committed)?;
        }
    }
    Ok(())
}

async fn encode_frame_batch(
    target: &mut BatchFrameTarget<'_>,
    id: u32,
    batch: Vec<Vec<Value>>,
    kind: BatchKind,
) -> Result<(u64, u64), (Refusal, u64, u64, bool)> {
    let mut frame = target
        .writer
        .begin_batch(batch.len())
        .map_err(|refusal| (refusal, 0, 0, false))?;
    let mut ok = 0u64;
    let mut err = 0u64;
    let mut committed = false;
    for params in batch {
        let req = match kind {
            BatchKind::Write => SqlRequest::ExecWrite { id, params },
            BatchKind::Read => SqlRequest::ExecRead { id, params },
        };
        let item_mark = target.engine.mark();
        let res = if Instant::now() >= target.until {
            Err(Refusal::Timeout)
        } else {
            target
                .engine
                .answer_until(target.ctx, req, target.until)
                .await
        };
        if kind == BatchKind::Write {
            let uncertain = matches!(res, Err(Refusal::Timeout | Refusal::UnknownOutcome));
            match &*target.engine {
                SqlEngine::Records(_) if res.is_ok() || uncertain => committed = true,
                SqlEngine::Sqlite(_) if target.engine.committed_since(item_mark) || uncertain => {
                    committed = true;
                }
                _ => {}
            }
        }
        let encoded = match res {
            Ok(mut tables) => {
                let pushed = match tables.pop() {
                    Some(table) => frame.push_table(&table),
                    None => frame.push_empty_table(0, 0),
                };
                if pushed.is_ok() {
                    ok = ok.saturating_add(1);
                }
                pushed
            }
            Err(refusal) => {
                let adapted = if target.version >= SQL_VERSION_SERIALIZATION {
                    refusal
                } else {
                    refusal.without_serialization()
                };
                let pushed = frame.push_refusal(&adapted);
                if pushed.is_ok() {
                    err = err.saturating_add(1);
                }
                pushed
            }
        };
        if let Err(refusal) = encoded {
            drop(frame);
            return Err((refusal, ok, err, committed));
        }
    }
    frame
        .finish()
        .map_err(|refusal| (refusal, ok, err, committed))?;
    Ok((ok, err))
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

    /// W4-B3 (`AC-MB.1.2`): `BurstCharge` backed by `Budget::hold`/`Budget::give` (`Use::Queues`)
    /// reads the shared budget once per burst, releases dropped batch spikes immediately via
    /// `release_to`, and refunds `Use::Queues` to exact 0 on drop, while `BatchMetrics` records
    /// batched ok/err counters via a single `DaemonMetrics::queries_finished` call.
    #[test]
    fn burst_charge_hold_reads_budget_once_and_refunds_zero_and_batch_metrics_flushes_once() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};

        struct CountingReadings {
            reads: Arc<AtomicU64>,
        }
        impl crate::memory::Readings for CountingReadings {
            fn read(&self) -> crate::memory::Reading {
                self.reads.fetch_add(1, Ordering::SeqCst);
                crate::memory::Reading {
                    limit: Some(4 << 30),
                    resident: Some(0),
                }
            }
        }

        let reads = Arc::new(AtomicU64::new(0));
        let budget = crate::memory::Budget::new(Box::new(CountingReadings {
            reads: Arc::clone(&reads),
        }));
        {
            let mut charge = super::BurstCharge::new(&budget);
            // First cover grows the charge; all 63 subsequent <= high-water frames read 0 times.
            charge.cover(256).unwrap();
            let after_first = reads.load(Ordering::SeqCst);
            assert_eq!(after_first, 1, "first burst cover must read budget once");
            for _ in 0..63 {
                charge.cover(256).unwrap();
            }
            assert_eq!(
                reads.load(Ordering::SeqCst),
                1,
                "subsequent same-size covers in burst must do 0 budget reads"
            );
            assert_eq!(budget.held(crate::memory::Use::Queues), 256);
            // Spike from a batch frame releases immediately back to retained baseline.
            charge.cover(4096).unwrap();
            assert_eq!(budget.held(crate::memory::Use::Queues), 4096);
            charge.release_to(256);
            assert_eq!(budget.held(crate::memory::Use::Queues), 256);
            // Releasing to a larger value is a no-op.
            charge.release_to(512);
            assert_eq!(budget.held(crate::memory::Use::Queues), 256);
        }
        assert_eq!(
            budget.held(crate::memory::Use::Queues),
            0,
            "BurstCharge drop must refund Use::Queues to exact 0"
        );

        let metrics = Arc::new(crate::metrics_http::DaemonMetrics::default());
        metrics.queries_finished(
            crate::metrics_http::Protocol::Native,
            63,
            1,
            Duration::from_micros(50),
        );
        let rendered = crate::metrics_http::render_metrics(&crate::metrics_http::MetricsContext {
            lifecycle: Arc::new(crate::lifecycle::Lifecycle::new()),
            metrics,
            budget: Arc::clone(&budget),
            replica: None,
        });
        assert!(
            rendered
                .contains("amphora_daemon_queries_total{protocol=\"native\",outcome=\"ok\"} 63\n"),
            "missing batched ok=63 counter in:\n{rendered}"
        );
        assert!(
            rendered.contains(
                "amphora_daemon_queries_total{protocol=\"native\",outcome=\"error\"} 1\n"
            ),
            "missing batched error=1 counter in:\n{rendered}"
        );
    }
}
