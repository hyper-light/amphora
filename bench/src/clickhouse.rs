//! ClickHouse over its HTTP interface (servers/clickhouse.sh): kiln's events in one MergeTree table
//! ordered by `(session, seq)`, the columns of `crate::schema`'s, four explicit targets:
//! - **clickhouse**: shipped defaults — passes no extra per-insert query settings for single-row
//!   or multi-row writes. Since 26.2 ClickHouse gathers small inserts server-side
//!   (`async_insert = 1`, `wait_for_async_insert = 1`), acknowledged before fsync.
//! - **clickhouse-durable**: shipped `async_insert = 1, wait_for_async_insert = 1` asked for
//!   explicitly on every insert (single-row and multi-row alike), with table-level
//!   `fsync_after_insert = 1, fsync_part_directory = 1` so every acknowledged part and its
//!   directory are on disk.
//! - **clickhouse-tuned**: non-durable best-footing target — pins single-row adaptive
//!   `async_insert` timeouts to `1 ms` (`async_insert_use_adaptive_busy_timeout = 1`,
//!   `async_insert_busy_timeout_min_ms = 1`, `async_insert_busy_timeout_max_ms = 1`; `1 ms` is the
//!   minimum non-zero positive millisecond ceiling accepted for `max_ms`, as ClickHouse refuses
//!   `max_ms = 0` with Code 471 while `min_ms = 0` is accepted) and sends multi-row `--batch N`
//!   writes directly (`async_insert = 0`).
//! - **clickhouse-durable-tuned**: full `fsync_after_insert = 1, fsync_part_directory = 1` and
//!   `wait_for_async_insert = 1` durability combined with the same tuned insert settings (`1 ms`
//!   adaptive ceiling for single-row writes, direct `async_insert = 0` for multi-row batches).
//!
//! Every run starts from an empty table. Writes encode directly to ClickHouse's native binary HTTP
//! format (`RowBinary`, zero `serde_json` overhead per row); reads and searches return TSV.
//! Connections are kept alive in the agent's pool, as many as can be busy at once.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::Event;
use crate::pool::Blocking;

const TABLE: &str = "CREATE TABLE events (session String, id String, seq Int64, at Int64, parent Nullable(String), `by` Nullable(String), kind String, level Nullable(String), tool Nullable(String), status Nullable(String), text String, body String, rev Int64) ENGINE = MergeTree ORDER BY (session, seq)";

const EVENTS_LAST: &str = "SELECT session, id, seq, at, parent, `by`, kind, level, tool, status, text, body FROM events WHERE session = {s:String} ORDER BY seq DESC LIMIT {n:UInt64} FORMAT TSV";

const SEARCH: &str = "SELECT session, id FROM events WHERE text LIKE {w:String} ORDER BY at DESC LIMIT {n:UInt64} FORMAT TSV";

/// Durability and insert-batching posture for a ClickHouse K0 target.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Defaults,
    Durable,
    Tuned,
    DurableTuned,
}

impl Mode {
    fn is_durable(self) -> bool {
        matches!(self, Self::Durable | Self::DurableTuned)
    }
}

/// Per-insert HTTP query settings for `mode` and `batch_len`.
///
/// Stock targets stay faithful to ClickHouse's shipped insert posture for all batch sizes:
/// `Defaults` passes no extra query settings and `Durable` requests `async_insert = 1` with
/// `wait_for_async_insert = 1` (combined with table-level `fsync_after_insert = 1,
/// fsync_part_directory = 1`).
///
/// Tuned targets (`Tuned` and `DurableTuned`) bypass the small-insert buffer on multi-row batches
/// (`batch_len > 1`, `async_insert = 0`) and pin single-row adaptive `async_insert` timeouts to
/// `1 ms` — the minimum non-zero positive millisecond ceiling accepted for
/// `async_insert_busy_timeout_max_ms` (ClickHouse refuses `max_ms = 0` with Code 471, whereas
/// `min_ms = 0` is accepted) — while preserving `wait_for_async_insert = 1`.
fn insert_settings(mode: Mode, batch_len: usize) -> &'static [(&'static str, &'static str)] {
    match mode {
        Mode::Defaults => &[],
        Mode::Durable => &[("async_insert", "1"), ("wait_for_async_insert", "1")],
        Mode::Tuned | Mode::DurableTuned => {
            if batch_len > 1 {
                &[("async_insert", "0")]
            } else {
                &[
                    ("async_insert", "1"),
                    ("wait_for_async_insert", "1"),
                    ("async_insert_use_adaptive_busy_timeout", "1"),
                    ("async_insert_busy_timeout_min_ms", "1"),
                    ("async_insert_busy_timeout_max_ms", "1"),
                ]
            }
        }
    }
}

/// Encoded byte length of an unsigned LEB128 varint (ClickHouse `RowBinary` string length prefix).
fn varuint_len(mut v: u64) -> usize {
    let mut len = 1;
    while v >= 0x80 {
        v >>= 7;
        len += 1;
    }
    len
}

fn write_varuint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7f) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn write_string(out: &mut Vec<u8>, s: &str) -> anyhow::Result<()> {
    write_varuint(out, u64::try_from(s.len())?);
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

/// ClickHouse `RowBinary` `Nullable(String)`: `1u8` for NULL, `0u8` followed by `String` for non-NULL
/// (<https://clickhouse.com/docs/interfaces/formats/RowBinary>).
fn write_nullable_string(out: &mut Vec<u8>, value: Option<&str>) -> anyhow::Result<()> {
    match value {
        None => out.push(1),
        Some(s) => {
            out.push(0);
            write_string(out, s)?;
        }
    }
    Ok(())
}

fn write_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn row_encoded_len(e: &Event) -> anyhow::Result<usize> {
    // 3 Int64 columns (seq, at, rev = 24 bytes) + 5 NULL Nullable(String) flags (5 bytes).
    let mut len: usize = 3 * std::mem::size_of::<i64>() + 5;
    for s in [&e.session, &e.id, &e.text, &e.body] {
        let slen = s.len();
        len = len
            .checked_add(varuint_len(u64::try_from(slen)?))
            .and_then(|n| n.checked_add(slen))
            .ok_or_else(|| anyhow::anyhow!("RowBinary row size overflow"))?;
    }
    let klen = e.kind.len();
    len.checked_add(varuint_len(u64::try_from(klen)?))
        .and_then(|n| n.checked_add(klen))
        .ok_or_else(|| anyhow::anyhow!("RowBinary row size overflow"))
}

/// Encodes `events` into ClickHouse `RowBinary` matching [`TABLE`]'s 13-column schema, assigning
/// monotonically increasing `rev` values starting at `first_rev`.
pub(crate) fn encode_row_binary(events: &[Event], first_rev: u64) -> anyhow::Result<Vec<u8>> {
    let mut capacity = 0usize;
    for e in events {
        capacity = capacity
            .checked_add(row_encoded_len(e)?)
            .ok_or_else(|| anyhow::anyhow!("RowBinary batch size overflow"))?;
    }
    let mut out = Vec::with_capacity(capacity);
    for (idx, e) in events.iter().enumerate() {
        let rev_u64 = first_rev
            .checked_add(u64::try_from(idx)?)
            .ok_or_else(|| anyhow::anyhow!("ClickHouse rev overflow"))?;
        let seq = i64::try_from(e.seq)?;
        let rev = i64::try_from(rev_u64)?;
        write_string(&mut out, &e.session)?;
        write_string(&mut out, &e.id)?;
        write_i64(&mut out, seq);
        write_i64(&mut out, e.at);
        write_nullable_string(&mut out, None)?; // parent
        write_nullable_string(&mut out, None)?; // by
        write_string(&mut out, e.kind)?;
        write_nullable_string(&mut out, None)?; // level
        write_nullable_string(&mut out, None)?; // tool
        write_nullable_string(&mut out, None)?; // status
        write_string(&mut out, &e.text)?;
        write_string(&mut out, &e.body)?;
        write_i64(&mut out, rev);
    }
    Ok(out)
}

pub struct ClickHouse {
    agent: ureq::Agent,
    url: String,
    mode: Mode,
    rev: AtomicU64,
}

impl ClickHouse {
    /// `connections`: how many requests can be in flight at once, each kept alive for the next.
    pub fn connect(url: &str, mode: Mode, connections: usize) -> anyhow::Result<Self> {
        // Idle connections are let go well inside the server's keep-alive (keep_alive_timeout, 30 s
        // by default), so none is reused as the server closes it.
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .max_idle_connections(connections)
            .max_idle_connections_per_host(connections)
            .max_idle_age(Duration::from_secs(5))
            .no_delay(true)
            .http_status_as_error(false)
            .build()
            .into();
        let ch = Self {
            agent,
            url: format!("{}/", url.trim_end_matches('/')),
            mode,
            rev: AtomicU64::new(0),
        };
        ch.post(None, &[], b"DROP TABLE IF EXISTS events SYNC")?;
        let settings = if mode.is_durable() {
            " SETTINGS fsync_after_insert = 1, fsync_part_directory = 1"
        } else {
            ""
        };
        let create = format!("{TABLE}{settings}");
        ch.post(None, &[], create.as_bytes())?;
        Ok(ch)
    }

    /// Posts `body`, with `query` (none: the body is the query) and `params` in the URL; the
    /// response's body once it succeeded.
    fn post(
        &self,
        query: Option<&str>,
        params: &[(&str, &str)],
        body: &[u8],
    ) -> anyhow::Result<String> {
        let mut request = self.agent.post(&self.url);
        if let Some(q) = query {
            request = request.query("query", q);
        }
        for (k, v) in params {
            request = request.query(*k, *v);
        }
        let mut response = request.send(body)?;
        let status = response.status();
        let text = response.body_mut().read_to_string()?;
        if !status.is_success() {
            anyhow::bail!("ClickHouse said {status}: {}", text.trim());
        }
        Ok(text)
    }
}

impl Blocking for ClickHouse {
    fn write(&self, events: &[Event]) -> anyhow::Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        let count = u64::try_from(events.len())?;
        let first_rev = self
            .rev
            .fetch_add(count, Ordering::Relaxed)
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("ClickHouse rev overflow"))?;
        let body = encode_row_binary(events, first_rev)?;
        let settings = insert_settings(self.mode, events.len());
        self.post(Some("INSERT INTO events FORMAT RowBinary"), settings, &body)?;
        Ok(())
    }

    fn history(&self, session: &str, limit: usize) -> anyhow::Result<usize> {
        let out = self.post(
            None,
            &[("param_s", session), ("param_n", &limit.to_string())],
            EVENTS_LAST.as_bytes(),
        )?;
        // Every column taken, as a reader of the page would: each row split into its columns.
        let mut n = 0;
        for line in out.lines() {
            std::hint::black_box(line.split('\t').collect::<Vec<&str>>());
            n += 1;
        }
        Ok(n)
    }

    fn search(&self, word: &str, limit: usize) -> anyhow::Result<usize> {
        let out = self.post(
            None,
            &[
                ("param_w", &format!("%{word}%")),
                ("param_n", &limit.to_string()),
            ],
            SEARCH.as_bytes(),
        )?;
        Ok(out.lines().count())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_event(session: &str, id: &str, seq: u64, at: i64, text: &str, body: &str) -> Event {
        Event {
            session: session.to_owned(),
            id: id.to_owned(),
            seq,
            at,
            kind: "user",
            text: text.to_owned(),
            body: body.to_owned(),
        }
    }

    /// Independent byte oracle captured directly from ClickHouse 26.12.1.932 `FORMAT RowBinary`.
    #[test]
    fn encode_row_binary_matches_clickhouse_wire_oracle_and_varuint_boundaries() {
        let e = sample_event(
            "s-000001",
            "e-0",
            0,
            1_700_000_000_000,
            "hello",
            r#"{"a":1}"#,
        );
        let got = encode_row_binary(&[e], 1).unwrap();
        let expected: Vec<u8> = vec![
            0x08, b's', b'-', b'0', b'0', b'0', b'0', b'0', b'1', // session String
            0x03, b'e', b'-', b'0', // id String
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // seq Int64 LE
            0x00, 0x68, 0xe5, 0xcf, 0x8b, 0x01, 0x00, 0x00, // at Int64 LE (1_700_000_000_000)
            0x01, // parent Nullable(String) = NULL
            0x01, // by Nullable(String) = NULL
            0x04, b'u', b's', b'e', b'r', // kind String
            0x01, // level Nullable(String) = NULL
            0x01, // tool Nullable(String) = NULL
            0x01, // status Nullable(String) = NULL
            0x05, b'h', b'e', b'l', b'l', b'o', // text String
            0x07, b'{', b'"', b'a', b'"', b':', b'1', b'}', // body String
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // rev Int64 LE
        ];
        assert_eq!(got, expected);

        // Multi-byte LEB128 string length (128 -> 0x80 0x01, 300 -> 0xac 0x02), negative `at`,
        // empty string (0x00), and multi-row monotonic `rev`.
        let e1 = sample_event("s", "", 7, -1, &"x".repeat(128), &"y".repeat(300));
        let e2 = sample_event("s", "e-2", 8, 42, "ok", "{}");
        let buf = encode_row_binary(&[e1, e2], 10).unwrap();
        let mut expected_multi = Vec::new();
        expected_multi.extend_from_slice(&[1, b's', 0]);
        expected_multi.extend_from_slice(&7i64.to_le_bytes());
        expected_multi.extend_from_slice(&(-1i64).to_le_bytes());
        expected_multi.extend_from_slice(&[1, 1, 4, b'u', b's', b'e', b'r', 1, 1, 1]);
        expected_multi.extend_from_slice(&[0x80, 0x01]);
        expected_multi.extend(std::iter::repeat_n(b'x', 128));
        expected_multi.extend_from_slice(&[0xac, 0x02]);
        expected_multi.extend(std::iter::repeat_n(b'y', 300));
        expected_multi.extend_from_slice(&10i64.to_le_bytes());
        expected_multi.extend_from_slice(&[1, b's', 3, b'e', b'-', b'2']);
        expected_multi.extend_from_slice(&8i64.to_le_bytes());
        expected_multi.extend_from_slice(&42i64.to_le_bytes());
        expected_multi.extend_from_slice(&[1, 1, 4, b'u', b's', b'e', b'r', 1, 1, 1]);
        expected_multi.extend_from_slice(&[2, b'o', b'k', 2, b'{', b'}']);
        expected_multi.extend_from_slice(&11i64.to_le_bytes());
        assert_eq!(buf, expected_multi);
        assert_eq!(encode_row_binary(&[], 1).unwrap(), Vec::<u8>::new());
    }

    #[test]
    fn nullable_string_encoding_matches_clickhouse_rowbinary_prefix() {
        let mut out = Vec::new();
        write_nullable_string(&mut out, None).unwrap();
        write_nullable_string(&mut out, Some("hi")).unwrap();
        assert_eq!(out, vec![0x01, 0x00, 0x02, b'h', b'i']);
    }

    #[test]
    fn encode_row_binary_rejects_int64_overflows() {
        let bad_seq = sample_event("s", "e", u64::MAX, 0, "t", "{}");
        assert!(encode_row_binary(&[bad_seq], 1).is_err());
        let ok_ev = sample_event("s", "e", 0, 0, "t", "{}");
        assert!(encode_row_binary(&[ok_ev], u64::MAX).is_err());
    }

    #[test]
    fn insert_settings_distinguish_default_durable_tuned_and_batched_paths() {
        assert_eq!(insert_settings(Mode::Defaults, 1), &[]);
        assert_eq!(
            insert_settings(Mode::Durable, 1),
            &[("async_insert", "1"), ("wait_for_async_insert", "1")]
        );
        let expected_tuned = &[
            ("async_insert", "1"),
            ("wait_for_async_insert", "1"),
            ("async_insert_use_adaptive_busy_timeout", "1"),
            ("async_insert_busy_timeout_min_ms", "1"),
            ("async_insert_busy_timeout_max_ms", "1"),
        ];
        assert_eq!(insert_settings(Mode::Tuned, 1), expected_tuned);
        assert_eq!(insert_settings(Mode::DurableTuned, 1), expected_tuned);
        for batch_len in [2, 64] {
            assert_eq!(insert_settings(Mode::Defaults, batch_len), &[]);
            assert_eq!(
                insert_settings(Mode::Durable, batch_len),
                &[("async_insert", "1"), ("wait_for_async_insert", "1")]
            );
            for mode in [Mode::Tuned, Mode::DurableTuned] {
                assert_eq!(insert_settings(mode, batch_len), &[("async_insert", "0")]);
            }
        }
    }
}
