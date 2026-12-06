//! The SQLite wire's `Q` connections as the daemon serves them (SQLITE-W2, `T-T1.3.1`): one
//! connection's pipelined request loop, from its `Hello` to its last answer, over TCP, TLS or the
//! local socket, each answer held behind the commits it may show until they are durable.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use amphora_api::Refusal;
use anyhow::{anyhow, bail, ensure};
use hyper_rt::local::LocalListener;
use hyper_rt::runtime::Runtime;

use crate::daemon::{
    AsyncStream, DaemonContext, SqlEngine, TARGET, answer_or_refuse, handle_local_connection,
    with_deadline,
};
use crate::lifecycle::{InFlightGuard, Refused, race_shutdown};
use crate::memory::Use;
use crate::metrics_http::Protocol;
use crate::serve::{SQL_VERSION, SQL_VERSION_MIN, SqlAnswer, SqlRequest};
use crate::sqlite_wire::{FrameReader, FrameWriter, Next};

/// Serves one `Q` connection, its requests pipelined: every whole request buffered is run and
/// answered into one buffer before the connection writes, and those answers leave in one write.
/// A request runs behind a write whose commit is not yet durable, but its answer waits behind the
/// write's ([`FrameWriter`]'s fences), so no answer is sent before a commit it may show is durable
/// nor before an answer asked earlier. While answers wait and no request is buffered, the
/// connection waits on the commit's durability, then sends what it made sendable in one write;
/// past the request deadline, or once a flush fails, every held answer is refused (`Timeout`,
/// `UnknownOutcome`: its write may have committed) and the connection ends.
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
    // Held from a batch's first request until its last answer has left, so a graceful shutdown
    // waits for answers held on their commit's durability. Taken where it can be: once the
    // daemon stops admitting work, each request's own guard refuses it.
    let mut batch: Option<InFlightGuard> = None;
    // When the frame being read must be whole: the request deadline from the read that left it
    // part read, so a client can't hold a frame's buffer by sending it slowly.
    let mut frame_deadline: Option<Instant> = None;
    loop {
        let mut drained = false;
        while !writer.full() {
            if ended {
                drained = true;
                break;
            }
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
                    // Nothing past a frame refused can be read: it is answered behind every
                    // answer before it, and the connection ends once they have all left.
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
            if fence.is_some() && writer.waiting_on().is_none() {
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
            // The writer filled before every buffered request ran: run the rest before reading.
            continue;
        }
        batch = None;
        if ended {
            return Ok(());
        }
        // Between frames a connection may idle.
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

/// A connection refused admission: answered with its refusal once the client's `Hello` (no more
/// than one takes) is read, or the request deadline passes, so the client reads the refusal rather
/// than a reset (a TCP socket closed with bytes unread is reset, RFC 1122 §4.2.2.13); then ended.
/// It opens no session, and reading the `Hello` takes nothing from the memory budget, whatever
/// room it has left.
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

/// Reads one frame no longer than a `Hello` and drops it, through a buffer on the stack: `false`
/// if the client ended the connection first. Of a longer frame only its length is read.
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

/// The most bytes a `Hello` takes as a frame's payload: postcard's varints at their widest.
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

/// `bytes` written whole on `stream` within the request deadline: a client that stops reading its
/// answers ends its connection then, rather than hold its shard's task.
async fn send(stream: &mut AsyncStream, ctx: &DaemonContext, bytes: &[u8]) -> anyhow::Result<()> {
    with_deadline(ctx.deadline, stream.write_all(bytes))
        .await
        .unwrap_or_else(|| Err(anyhow!("writing answers: past the request deadline")))
}

/// One request's answer, encoded into `writer`.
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
    // The decoded request's memory, held until it is answered: taken without waiting, since a
    // shard's thread must not block.
    let _decoded = match crate::serve::request_bytes(&request) {
        Ok(0) => None,
        Ok(bytes) => match ctx.budget.try_take(Use::Queues, bytes) {
            Ok(charge) => Some(charge),
            Err(refusal) => return answer_or_refuse(writer, Err(refusal), version, false),
        },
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
                    // An id the client never learns of is closed, its memory given back.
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
                    // Closed, though the answer saying so can't be held.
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
            // The store answers a write once it is durable, so a write it answered committed.
            let committed = match &*engine {
                SqlEngine::Records(_) => is_write && res.is_ok(),
                SqlEngine::Sqlite(_) => engine.mark() > mark,
            };
            answer_or_refuse(writer, res, version, committed)?;
        }
    }
    Ok(())
}

/// Binds the local owner socket at `path` on `runtime`'s first shard and serves each connection
/// it accepts there until shutdown; returns once the socket is bound, or with why it wasn't.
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
    let sock_path = path.to_path_buf();
    let local_ctx = Arc::clone(ctx);
    let (bound_tx, bound_rx) = std::sync::mpsc::sync_channel::<Result<(), String>>(1);
    runtime
        .spawn_on(shard0, async move {
            let listener = match LocalListener::bind(&sock_path, backlog) {
                Ok(l) => {
                    let _ = bound_tx.send(Ok(()));
                    l
                }
                Err(err) => {
                    let _ = bound_tx.send(Err(format!("{err}")));
                    return;
                }
            };
            while let Some(accepted) = race_shutdown(&local_ctx.lifecycle, listener.accept()).await
            {
                match accepted {
                    Ok(stream) => {
                        let conn_ctx = Arc::clone(&local_ctx);
                        let _ = hyper_rt::futures::spawn_detached(async move {
                            handle_local_connection(stream, conn_ctx).await;
                        });
                    }
                    Err(err) => {
                        tracing::warn!(target: TARGET, event = "local_accept_err", %err);
                        break;
                    }
                }
            }
        })
        .map_err(|e| anyhow!("spawning local listener: {e}"))?;
    match bound_rx.recv() {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => bail!("binding local owner socket {}: {err}", path.display()),
        Err(_) => bail!("local owner listener exited before binding"),
    }
}
