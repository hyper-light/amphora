//! Lock-free built-in observability endpoint (`docs/CONCURRENCY_DESIGN_PT2.md` Item 11.2;
//! `CLAUDE.md §10`).
//!
//! Serves `/metrics` (Prometheus text exposition format version 0.0.4 in base units `_total`,
//! `_seconds`, `_bytes` with strictly bounded low-cardinality labels), `/healthz` (`200 OK` pure
//! process liveness), and `/readyz` (`200 OK` when accepting traffic, `503 Service Unavailable`
//! when starting, draining, fenced, or stopped).
//!
//! Every counter and gauge is read straight from `AtomicU64`s with zero locks on the commit path.

use std::fmt::Write as _;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

use hyper_rt::futures::sleep;
use hyper_rt::tcp::TcpStream;

use crate::lifecycle::{Lifecycle, Refused};
use crate::memory::{Budget, Use};
use crate::meter::ReplicaCounters;
use crate::replication::ReplicaHandle;

/// RFC 9112 §3 recommended minimum request-line + header limit (8 KiB).
pub const MAX_HTTP_HEADER_BYTES: usize = 8_192;

/// Closed protocol label set for daemon telemetry (`observable-by-default`: bounded cardinality).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    Pg,
    Native,
    Local,
    Metrics,
}

impl Protocol {
    pub const QUERY_PROTOCOLS: [Self; 3] = [Self::Pg, Self::Native, Self::Local];
    pub const ALL: [Self; 4] = [Self::Pg, Self::Native, Self::Local, Self::Metrics];

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Pg => "pg",
            Self::Native => "native",
            Self::Local => "local",
            Self::Metrics => "metrics",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Pg => 0,
            Self::Native => 1,
            Self::Local => 2,
            Self::Metrics => 3,
        }
    }
}

/// Closed refusal reason label set for `amphora_daemon_connections_refused_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalReason {
    Full,
    ShuttingDown,
    Fenced,
    Memory,
}

impl RefusalReason {
    pub const ALL: [Self; 4] = [Self::Full, Self::ShuttingDown, Self::Fenced, Self::Memory];

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::ShuttingDown => "shutting_down",
            Self::Fenced => "fenced",
            Self::Memory => "memory",
        }
    }

    #[must_use]
    pub const fn from_refused(refused: &Refused) -> Self {
        match refused {
            Refused::Full { .. } => Self::Full,
            Refused::Starting | Refused::ShuttingDown => Self::ShuttingDown,
            Refused::Fenced => Self::Fenced,
            Refused::MemoryBudget { .. } => Self::Memory,
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Full => 0,
            Self::ShuttingDown => 1,
            Self::Fenced => 2,
            Self::Memory => 3,
        }
    }
}

/// 128-byte cache-line-aligned per-shard counter bank eliminating cross-core false sharing
/// across `hyper-rt` shards (128B matches Apple Silicon L1/L2 cache lines and spans two 64B x86/ARM
/// cache lines).
#[repr(align(128))]
#[derive(Default)]
struct MetricShard {
    connections_accepted: [AtomicU64; 4],
    queries_ok: [AtomicU64; 3],
    queries_err: [AtomicU64; 3],
    query_duration_ns: [AtomicU64; 3],
}

fn shard_slot_count() -> usize {
    let cores = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1);
    cores.clamp(1, hyper_rt::registry::MAX_SHARDS.max(1))
}

fn current_metric_shard(len: usize) -> usize {
    if len <= 1 {
        return 0;
    }
    if let Some(shard) = hyper_rt::registry::current_shard() {
        return usize::from(shard).checked_rem(len).unwrap_or(0);
    }
    static NEXT_OFF_SHARD_SLOT: AtomicU64 = AtomicU64::new(0);
    thread_local! {
        static THREAD_SLOT: usize = usize::try_from(
            NEXT_OFF_SHARD_SLOT.fetch_add(1, Ordering::Relaxed)
        )
        .unwrap_or(0);
    }
    let slot = THREAD_SLOT.with(|&s| s);
    slot.checked_rem(len).unwrap_or(0)
}

/// Lock-free atomic daemon telemetry read directly by `/metrics` without taking any lock.
pub struct DaemonMetrics {
    shards: Box<[MetricShard]>,
    sessions_active: [AtomicU64; 3],
    sessions_limit: AtomicU64,
    connections_refused: [AtomicU64; 4],
    peer_records_shed: AtomicU64,
    scrapes: AtomicU64,
}

impl Default for DaemonMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl DaemonMetrics {
    #[must_use]
    pub fn new() -> Self {
        let count = shard_slot_count();
        let mut shards = Vec::with_capacity(count);
        for _ in 0..count {
            shards.push(MetricShard::default());
        }
        Self {
            shards: shards.into_boxed_slice(),
            sessions_active: std::array::from_fn(|_| AtomicU64::new(0)),
            sessions_limit: AtomicU64::new(0),
            connections_refused: std::array::from_fn(|_| AtomicU64::new(0)),
            peer_records_shed: AtomicU64::new(0),
            scrapes: AtomicU64::new(0),
        }
    }

    #[inline]
    fn local_shard(&self) -> Option<&MetricShard> {
        let idx = current_metric_shard(self.shards.len());
        self.shards.get(idx)
    }

    pub fn set_sessions_limit(&self, limit: u64) {
        self.sessions_limit.store(limit, Ordering::Relaxed);
    }

    pub fn session_opened(&self, protocol: Protocol) {
        if let Some(shard) = self.local_shard()
            && let Some(counter) = shard.connections_accepted.get(protocol.index())
        {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(gauge) = self.sessions_active.get(protocol.index()) {
            gauge.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn session_closed(&self, protocol: Protocol) {
        if let Some(gauge) = self.sessions_active.get(protocol.index()) {
            let _ = gauge.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some(cur.saturating_sub(1))
            });
        }
    }

    pub fn connection_accepted(&self, protocol: Protocol) {
        if let Some(shard) = self.local_shard()
            && let Some(counter) = shard.connections_accepted.get(protocol.index())
        {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn connection_refused(&self, reason: RefusalReason) {
        if let Some(counter) = self.connections_refused.get(reason.index()) {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn queries_finished(&self, protocol: Protocol, ok: u64, err: u64, elapsed: Duration) {
        let idx = protocol.index();
        let Some(shard) = self.local_shard() else {
            return;
        };
        if ok > 0
            && let Some(counter) = shard.queries_ok.get(idx)
        {
            counter.fetch_add(ok, Ordering::Relaxed);
        }
        if err > 0
            && let Some(counter) = shard.queries_err.get(idx)
        {
            counter.fetch_add(err, Ordering::Relaxed);
        }
        if (ok > 0 || err > 0)
            && let Some(ns_slot) = shard.query_duration_ns.get(idx)
        {
            let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
            if ns > 0 {
                ns_slot.fetch_add(ns, Ordering::Relaxed);
            }
        }
    }

    pub fn query_finished(&self, protocol: Protocol, ok: bool, elapsed: Duration) {
        if ok {
            self.queries_finished(protocol, 1, 0, elapsed);
        } else {
            self.queries_finished(protocol, 0, 1, elapsed);
        }
    }

    fn sum_connections_accepted(&self, idx: usize) -> u64 {
        self.shards.iter().fold(0u64, |acc, s| {
            acc.saturating_add(
                s.connections_accepted
                    .get(idx)
                    .map_or(0, |c| c.load(Ordering::Relaxed)),
            )
        })
    }

    fn sum_queries_ok(&self, idx: usize) -> u64 {
        self.shards.iter().fold(0u64, |acc, s| {
            acc.saturating_add(
                s.queries_ok
                    .get(idx)
                    .map_or(0, |c| c.load(Ordering::Relaxed)),
            )
        })
    }

    fn sum_queries_err(&self, idx: usize) -> u64 {
        self.shards.iter().fold(0u64, |acc, s| {
            acc.saturating_add(
                s.queries_err
                    .get(idx)
                    .map_or(0, |c| c.load(Ordering::Relaxed)),
            )
        })
    }

    fn sum_query_duration_ns(&self, idx: usize) -> u64 {
        self.shards.iter().fold(0u64, |acc, s| {
            acc.saturating_add(
                s.query_duration_ns
                    .get(idx)
                    .map_or(0, |c| c.load(Ordering::Relaxed)),
            )
        })
    }

    pub fn peer_record_shed(&self) {
        self.peer_records_shed.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_scrape(&self) {
        self.scrapes.fetch_add(1, Ordering::Relaxed);
    }
}

/// Shared read-only sources rendered by the observability HTTP endpoint.
pub struct MetricsContext {
    pub lifecycle: Arc<Lifecycle>,
    pub metrics: Arc<DaemonMetrics>,
    pub budget: Arc<Budget>,
    /// The replicated databases this process holds, each by the `db` its series carry
    /// (docs/design/replication.md, "Metrics"); none on a standalone node.
    pub replica: Option<Vec<(&'static str, ReplicaHandle)>>,
}

/// Parsed HTTP/1.1 request line (sans-IO core).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HttpParse {
    Incomplete,
    Request { method: String, path: String },
    BadRequest,
    HeadersTooLarge,
}

/// Parses an HTTP/1.x request head from `buf` without unbounded reads.
#[must_use]
pub fn parse_http_request(buf: &[u8]) -> HttpParse {
    if buf.len() > MAX_HTTP_HEADER_BYTES {
        return HttpParse::HeadersTooLarge;
    }
    let Some(header_end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
        if buf.len() == MAX_HTTP_HEADER_BYTES {
            return HttpParse::HeadersTooLarge;
        }
        // RFC 9112 §2.2 requires CRLF line endings; reject bare LF terminators immediately.
        if buf.windows(2).any(|w| w == b"\n\n") {
            return HttpParse::BadRequest;
        }
        return HttpParse::Incomplete;
    };
    let head = buf.get(..header_end).unwrap_or_default();
    let Ok(text) = std::str::from_utf8(head) else {
        return HttpParse::BadRequest;
    };
    let Some(first_line) = text.lines().next() else {
        return HttpParse::BadRequest;
    };
    let mut parts = first_line.split_whitespace();
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return HttpParse::BadRequest;
    };
    if !version.starts_with("HTTP/1.") {
        return HttpParse::BadRequest;
    }
    let path = target.split_once('?').map_or(target, |(p, _)| p);
    HttpParse::Request {
        method: method.to_owned(),
        path: path.to_owned(),
    }
}

/// Rendered HTTP/1.1 response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub reason: &'static str,
    pub content_type: &'static str,
    pub body: String,
    pub head_only: bool,
}

impl HttpResponse {
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let len = self.body.len();
        let mut out = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            self.status, self.reason, self.content_type, len
        )
        .into_bytes();
        if !self.head_only {
            out.extend_from_slice(self.body.as_bytes());
        }
        out
    }
}

/// Routes a parsed HTTP request against live atomic state (sans-IO core).
#[must_use]
pub fn handle_http_request(method: &str, path: &str, ctx: &MetricsContext) -> HttpResponse {
    let head_only = match method {
        "GET" => false,
        "HEAD" => true,
        _ => {
            return HttpResponse {
                status: 405,
                reason: "Method Not Allowed",
                content_type: "text/plain; charset=utf-8",
                body: "method not allowed\n".to_owned(),
                head_only: false,
            };
        }
    };
    match path {
        "/healthz" => HttpResponse {
            status: 200,
            reason: "OK",
            content_type: "text/plain; charset=utf-8",
            body: "ok\n".to_owned(),
            head_only,
        },
        "/readyz" => {
            let state = ctx.lifecycle.state();
            if state.is_ready() {
                HttpResponse {
                    status: 200,
                    reason: "OK",
                    content_type: "text/plain; charset=utf-8",
                    body: "ready\n".to_owned(),
                    head_only,
                }
            } else {
                HttpResponse {
                    status: 503,
                    reason: "Service Unavailable",
                    content_type: "text/plain; charset=utf-8",
                    body: format!("{}\n", state.as_str()),
                    head_only,
                }
            }
        }
        "/metrics" => {
            ctx.metrics.record_scrape();
            HttpResponse {
                status: 200,
                reason: "OK",
                content_type: "text/plain; version=0.0.4; charset=utf-8",
                body: render_metrics(ctx),
                head_only,
            }
        }
        _ => HttpResponse {
            status: 404,
            reason: "Not Found",
            content_type: "text/plain; charset=utf-8",
            body: "not found\n".to_owned(),
            head_only,
        },
    }
}

/// Renders Prometheus text exposition (version 0.0.4) directly from lock-free atomics.
#[must_use]
pub fn render_metrics(ctx: &MetricsContext) -> String {
    let mut out = String::with_capacity(2048);
    let m = &ctx.metrics;
    let lc = &ctx.lifecycle;

    let _ = writeln!(
        out,
        "# HELP amphora_daemon_up 1 while the amphora daemon process is alive."
    );
    let _ = writeln!(out, "# TYPE amphora_daemon_up gauge");
    let _ = writeln!(out, "amphora_daemon_up 1");

    let _ = writeln!(
        out,
        "# HELP amphora_daemon_ready 1 when the daemon is accepting new traffic, 0 when starting, draining, fenced, or stopped."
    );
    let _ = writeln!(out, "# TYPE amphora_daemon_ready gauge");
    let _ = writeln!(
        out,
        "amphora_daemon_ready {}",
        if lc.is_ready() { 1 } else { 0 }
    );

    let _ = writeln!(
        out,
        "# HELP amphora_daemon_sessions_active Active client sessions by protocol."
    );
    let _ = writeln!(out, "# TYPE amphora_daemon_sessions_active gauge");
    for proto in Protocol::QUERY_PROTOCOLS {
        let val = m
            .sessions_active
            .get(proto.index())
            .map_or(0, |g| g.load(Ordering::Relaxed));
        let _ = writeln!(
            out,
            "amphora_daemon_sessions_active{{protocol=\"{}\"}} {val}",
            proto.label()
        );
    }

    let _ = writeln!(
        out,
        "# HELP amphora_daemon_sessions_limit Current learned session admission limit."
    );
    let _ = writeln!(out, "# TYPE amphora_daemon_sessions_limit gauge");
    let _ = writeln!(
        out,
        "amphora_daemon_sessions_limit {}",
        m.sessions_limit.load(Ordering::Relaxed)
    );

    let _ = writeln!(
        out,
        "# HELP amphora_daemon_connections_accepted_total Total accepted connections by protocol."
    );
    let _ = writeln!(
        out,
        "# TYPE amphora_daemon_connections_accepted_total counter"
    );
    for proto in Protocol::ALL {
        let val = m.sum_connections_accepted(proto.index());
        let _ = writeln!(
            out,
            "amphora_daemon_connections_accepted_total{{protocol=\"{}\"}} {val}",
            proto.label()
        );
    }

    let _ = writeln!(
        out,
        "# HELP amphora_daemon_connections_refused_total Total refused connections by reason."
    );
    let _ = writeln!(
        out,
        "# TYPE amphora_daemon_connections_refused_total counter"
    );
    for reason in RefusalReason::ALL {
        let val = m
            .connections_refused
            .get(reason.index())
            .map_or(0, |c| c.load(Ordering::Relaxed));
        let _ = writeln!(
            out,
            "amphora_daemon_connections_refused_total{{reason=\"{}\"}} {val}",
            reason.label()
        );
    }

    let _ = writeln!(
        out,
        "# HELP amphora_daemon_queries_total Total queries executed by protocol and outcome."
    );
    let _ = writeln!(out, "# TYPE amphora_daemon_queries_total counter");
    for proto in Protocol::QUERY_PROTOCOLS {
        let ok = m.sum_queries_ok(proto.index());
        let err = m.sum_queries_err(proto.index());
        let _ = writeln!(
            out,
            "amphora_daemon_queries_total{{protocol=\"{}\",outcome=\"ok\"}} {ok}",
            proto.label()
        );
        let _ = writeln!(
            out,
            "amphora_daemon_queries_total{{protocol=\"{}\",outcome=\"error\"}} {err}",
            proto.label()
        );
    }

    let _ = writeln!(
        out,
        "# HELP amphora_daemon_query_duration_seconds_total Cumulative query execution time in seconds by protocol."
    );
    let _ = writeln!(
        out,
        "# TYPE amphora_daemon_query_duration_seconds_total counter"
    );
    for proto in Protocol::QUERY_PROTOCOLS {
        let ns = m.sum_query_duration_ns(proto.index());
        let secs = ns as f64 / 1_000_000_000.0;
        let _ = writeln!(
            out,
            "amphora_daemon_query_duration_seconds_total{{protocol=\"{}\"}} {secs:.9}",
            proto.label()
        );
    }

    let _ = writeln!(
        out,
        "# HELP amphora_daemon_inflight_requests Current in-flight operations tracked for graceful drain."
    );
    let _ = writeln!(out, "# TYPE amphora_daemon_inflight_requests gauge");
    let _ = writeln!(out, "amphora_daemon_inflight_requests {}", lc.in_flight());

    let _ = writeln!(
        out,
        "# HELP amphora_daemon_tls_reloads_total Live TLS reload attempts by outcome."
    );
    let _ = writeln!(out, "# TYPE amphora_daemon_tls_reloads_total counter");
    let _ = writeln!(
        out,
        "amphora_daemon_tls_reloads_total{{outcome=\"ok\"}} {}",
        lc.reloads_ok()
    );
    let _ = writeln!(
        out,
        "amphora_daemon_tls_reloads_total{{outcome=\"error\"}} {}",
        lc.reloads_err()
    );

    let _ = writeln!(
        out,
        "# HELP amphora_daemon_memory_held_bytes Bytes currently charged to the shared process memory budget by use."
    );
    let _ = writeln!(out, "# TYPE amphora_daemon_memory_held_bytes gauge");
    for (used, label) in [
        (Use::Queues, "queues"),
        (Use::Images, "images"),
        (Use::Caches, "caches"),
        (Use::Chunks, "chunks"),
        (Use::Sessions, "sessions"),
    ] {
        let _ = writeln!(
            out,
            "amphora_daemon_memory_held_bytes{{use=\"{label}\"}} {}",
            ctx.budget.held(used)
        );
    }

    if let Some(rss) = crate::memory::resident() {
        let _ = writeln!(
            out,
            "# HELP amphora_daemon_memory_resident_bytes Resident set size of this process in bytes."
        );
        let _ = writeln!(out, "# TYPE amphora_daemon_memory_resident_bytes gauge");
        let _ = writeln!(out, "amphora_daemon_memory_resident_bytes {rss}");
    }

    let _ = writeln!(
        out,
        "# HELP amphora_daemon_peer_records_shed_total Total outbound Raft peer records shed when a peer queue reached its learned bound."
    );
    let _ = writeln!(out, "# TYPE amphora_daemon_peer_records_shed_total counter");
    let _ = writeln!(
        out,
        "amphora_daemon_peer_records_shed_total {}",
        m.peer_records_shed.load(Ordering::Relaxed)
    );

    let _ = writeln!(
        out,
        "# HELP amphora_daemon_metrics_scrapes_total Total /metrics scrapes served."
    );
    let _ = writeln!(out, "# TYPE amphora_daemon_metrics_scrapes_total counter");
    let _ = writeln!(
        out,
        "amphora_daemon_metrics_scrapes_total {}",
        m.scrapes.load(Ordering::Relaxed)
    );

    if let Some(replicas) = &ctx.replica {
        let counted: Vec<(&str, ReplicaCounters)> = replicas
            .iter()
            .map(|(db, replica)| (*db, replica.counters()))
            .collect();
        let _ = writeln!(
            out,
            "# HELP amphora_replica_commits_total Entries committed as leader by quorum type."
        );
        let _ = writeln!(out, "# TYPE amphora_replica_commits_total counter");
        for (db, c) in &counted {
            for (quorum, commits) in [("held", c.commits_held), ("classic", c.commits_classic)] {
                let _ = writeln!(
                    out,
                    "amphora_replica_commits_total{{db=\"{db}\",quorum=\"{quorum}\"}} {commits}"
                );
            }
        }
        type Gauge = (&'static str, &'static str, fn(&ReplicaCounters) -> u64);
        let gauges: [Gauge; 3] = [
            (
                "amphora_replica_flush_backlog_entries",
                "Applied entries not yet flushed to the database log.",
                |c| c.flush_backlog,
            ),
            (
                "amphora_replica_database_log_bytes",
                "Database log length in bytes.",
                |c| c.database_log_bytes,
            ),
            (
                "amphora_replica_database_log_limit_bytes",
                "Learned database log byte limit.",
                |c| c.database_log_limit_bytes,
            ),
        ];
        for (name, help, value) in gauges {
            let _ = writeln!(out, "# HELP {name} {help}");
            let _ = writeln!(out, "# TYPE {name} gauge");
            for (db, c) in &counted {
                let _ = writeln!(out, "{name}{{db=\"{db}\"}} {}", value(c));
            }
        }
    }

    out
}

fn duration_nanos(span: Duration) -> u64 {
    u64::try_from(span.as_nanos()).unwrap_or(u64::MAX)
}

/// Serves one HTTP/1.1 observability connection directly on a `hyper-rt` shard with a bounded
/// total request-head read deadline (`read_deadline`) and process descriptor accounting.
pub async fn serve_http_connection(
    stream: TcpStream,
    ctx: Arc<MetricsContext>,
    read_deadline: Duration,
) {
    let Ok(_fd_charge) =
        crate::descriptors::process().and_then(|d| d.take("metrics connection", 1))
    else {
        ctx.metrics.connection_refused(RefusalReason::Full);
        return;
    };
    ctx.metrics.connection_accepted(Protocol::Metrics);
    let mut buf = Vec::new();
    let mut chunk = [0u8; 1024];
    let mut deadline = std::pin::pin!(sleep(duration_nanos(read_deadline)));
    let response = loop {
        match parse_http_request(&buf) {
            HttpParse::Incomplete => {
                let remaining = MAX_HTTP_HEADER_BYTES.saturating_sub(buf.len());
                if remaining == 0 {
                    break HttpResponse {
                        status: 431,
                        reason: "Request Header Fields Too Large",
                        content_type: "text/plain; charset=utf-8",
                        body: "request header fields too large\n".to_owned(),
                        head_only: false,
                    };
                }
                let take = remaining.min(chunk.len());
                let slice = chunk.get_mut(..take).unwrap_or_default();
                let read_result = {
                    let mut read_fut = std::pin::pin!(stream.read(slice));
                    std::future::poll_fn(|cx| {
                        if let Poll::Ready(res) = read_fut.as_mut().poll(cx) {
                            return Poll::Ready(Some(res));
                        }
                        if deadline.as_mut().poll(cx).is_ready() {
                            return Poll::Ready(None);
                        }
                        Poll::Pending
                    })
                    .await
                };
                match read_result {
                    Some(Ok(0)) | Some(Err(_)) | None => return,
                    Some(Ok(n)) => buf.extend_from_slice(chunk.get(..n).unwrap_or_default()),
                }
            }
            HttpParse::Request { method, path } => {
                break handle_http_request(&method, &path, &ctx);
            }
            HttpParse::BadRequest => {
                break HttpResponse {
                    status: 400,
                    reason: "Bad Request",
                    content_type: "text/plain; charset=utf-8",
                    body: "bad request\n".to_owned(),
                    head_only: false,
                };
            }
            HttpParse::HeadersTooLarge => {
                break HttpResponse {
                    status: 431,
                    reason: "Request Header Fields Too Large",
                    content_type: "text/plain; charset=utf-8",
                    body: "request header fields too large\n".to_owned(),
                    head_only: false,
                };
            }
        }
    };
    let encoded = response.encode();
    let mut write_fut = std::pin::pin!(stream.write_all(&encoded));
    let mut write_deadline = std::pin::pin!(sleep(duration_nanos(read_deadline)));
    let _ = std::future::poll_fn(|cx| {
        if let Poll::Ready(res) = write_fut.as_mut().poll(cx) {
            return Poll::Ready(Some(res));
        }
        if write_deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::{Reading, Readings};

    struct FixedMem(u64);
    impl Readings for FixedMem {
        fn read(&self) -> Reading {
            Reading {
                limit: Some(self.0),
                resident: None,
            }
        }
    }

    fn test_ctx() -> MetricsContext {
        MetricsContext {
            lifecycle: Arc::new(Lifecycle::new()),
            metrics: Arc::new(DaemonMetrics::new()),
            budget: Budget::new(Box::new(FixedMem(1 << 30))),
            replica: None,
        }
    }

    #[test]
    fn readyz_tracks_lifecycle_state_and_healthz_stays_200() {
        let ctx = test_ctx();
        assert_eq!(handle_http_request("GET", "/healthz", &ctx).status, 200);
        assert_eq!(handle_http_request("GET", "/readyz", &ctx).status, 503);

        ctx.lifecycle.mark_ready();
        assert_eq!(handle_http_request("GET", "/readyz", &ctx).status, 200);

        ctx.lifecycle.begin_shutdown();
        assert_eq!(handle_http_request("GET", "/healthz", &ctx).status, 200);
        let draining = handle_http_request("GET", "/readyz", &ctx);
        assert_eq!(draining.status, 503);
        assert_eq!(draining.body, "draining\n");
    }

    #[test]
    fn http_parser_rejects_oversized_and_malformed_requests() {
        assert_eq!(
            parse_http_request(b"GET /metrics HTTP/1.1\r\n"),
            HttpParse::Incomplete
        );
        assert_eq!(
            parse_http_request(b"GET /metrics?foo=1 HTTP/1.1\r\nHost: localhost\r\n\r\n"),
            HttpParse::Request {
                method: "GET".to_owned(),
                path: "/metrics".to_owned(),
            }
        );
        assert_eq!(parse_http_request(b"BROKEN\r\n\r\n"), HttpParse::BadRequest);
        assert_eq!(
            parse_http_request(b"GET /metrics HTTP/1.1\n\n"),
            HttpParse::BadRequest
        );
        let huge = vec![b'A'; MAX_HTTP_HEADER_BYTES + 1];
        assert_eq!(parse_http_request(&huge), HttpParse::HeadersTooLarge);
    }

    #[test]
    fn metrics_expose_peer_records_shed_counter() {
        let ctx = test_ctx();
        ctx.metrics.peer_record_shed();
        ctx.metrics.peer_record_shed();
        let body = render_metrics(&ctx);
        assert!(body.contains("amphora_daemon_peer_records_shed_total 2\n"));
    }
}
