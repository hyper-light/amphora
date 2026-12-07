//! SQLite's official `kvtest` and `threadtest3` workloads, and `speedtest1`'s SQL, run over
//! Amphora's SQLite wire (SQLITE-W1) the way SQLite 3.54.1 runs them in-process: parameters bound
//! as binary values (never hex literals), every blob read back whole, one persistent connection a
//! thread, a transaction a `Write`. Its digests are defined byte for byte as
//! `external-bench/sqlite_official/workload_runner.py` computes them on SQLite, so the two compare:
//! - kvtest: `read_digest`, SHA-256 over every blob read, in read order; `final_digest`, SHA-256
//!   over each row by key, its key as 8 little-endian bytes, its blob's length as 8, then the blob.
//! - threadtest3: `post_count` and `post_sum`, `COUNT(*)` and `SUM(val)` once every thread ends,
//!   and `state_digest`, SHA-256 over each row by `id`, its `id` and `val` as 8 little-endian bytes
//!   each (each `val` is its start plus the writers' draws of its `id`, whatever their order).
//! - speedtest1: `failed_statements`, the index (from 0) of each statement that failed.
//!
//! Keys come from the same SplitMix64 streams on both sides (seed `--seed`, thread `t` seeded
//! `seed + t`). One JSON line on stdout.
//!
//! `--transport embedded` runs kvtest in-process on Amphora's engine itself (`amphora_engine`,
//! `SqliteDialect`, `Versioned` storage, every update its own durable commit), as SQLite runs it.
//!
//! `cargo run --release -p amphora --example sqlite_official_runner -- --amphora-bin <amphora>
//! --data <empty folder> --transport tcp|uds|embedded --suite kvtest|threadtest3|speedtest1
//! [--sqlite-engine versioned|store] [--seed 20261204]
//! [--kv-count N --kv-blob-bytes N --kv-ops N] [--threads N --thread-ops N --thread-rows N]
//! [--script <speedtest1 statements, NUL-separated>]`
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

#[path = "sqlite_wire_bench.rs"]
pub mod wire;

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::io::Write as _;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use amphora_api::{Refusal, Statement, Value};
use amphora_engine_parser::ast::{Cmd, Stmt};
use amphora_engine_parser::parser::Parser;
use anyhow::{Context as _, anyhow, bail, ensure};
use sha2::{Digest as _, Sha256};
use wire::{
    Client, Server, SplitMix64, SqliteEngine, Transport, json_string, keyset, rows_per_answer,
    statement,
};

/// kvtest's blob: this pattern repeated to its length (workload_runner.py's `payload_unit`).
const PAYLOAD_PATTERN: &[u8] = b"kv-payload-0123456789abcdef-";
/// threadtest3's groups: `grp = id % 32` (workload_runner.py's table and its aggregate reads).
const GROUPS: i64 = 32;
/// A postcard varint takes at most 10 bytes for a u64 (postcard's wire specification, "Varint
/// encoded integers"): one statement's encoding is at most its SQL, its values' payloads, and
/// that much for each length, tag and integer.
const VARINT_MAX: usize = 10;

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().saturating_mul(2));
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn ms(span: Duration) -> f64 {
    span.as_secs_f64() * 1_000.0
}

fn per_second(count: usize, span: Duration) -> f64 {
    let secs = span.as_secs_f64();
    if secs > 0.0 { count as f64 / secs } else { 0.0 }
}

/// The bytes `s` adds to a `Write` request at most, as postcard encodes it: its SQL with its
/// length, its parameters' count, and each parameter's tag and payload with its length (each
/// length, tag and integer a varint of at most `VARINT_MAX` bytes; a real 8).
fn encoded_bound(s: &Statement) -> usize {
    s.params.iter().fold(
        s.sql.len().saturating_add(VARINT_MAX.saturating_mul(2)),
        |bytes, value| {
            let payload = match value {
                Value::Text(text) => text.len(),
                Value::Blob(blob) => blob.len(),
                Value::Null | Value::Integer(_) | Value::Real(_) => 0,
            };
            bytes
                .saturating_add(payload)
                .saturating_add(VARINT_MAX.saturating_mul(2))
        },
    )
}

/// `items` cut in order into writes of at most `TX_MAX` statements whose request (its tag and
/// count, then each statement's [`encoded_bound`]) stays within `REQUEST_MAX` bytes. A statement
/// past that bound on its own goes alone, for the client to refuse.
fn chunks<T>(items: Vec<T>, statement_of: impl Fn(&T) -> &Statement) -> Vec<Vec<T>> {
    let envelope = VARINT_MAX.saturating_mul(2);
    let mut out = Vec::new();
    let mut chunk = Vec::new();
    let mut bytes = envelope;
    for item in items {
        let size = encoded_bound(statement_of(&item));
        if !chunk.is_empty()
            && (chunk.len() >= amphora_api::TX_MAX
                || bytes.saturating_add(size) > amphora_api::REQUEST_MAX)
        {
            out.push(std::mem::take(&mut chunk));
            bytes = envelope;
        }
        bytes = bytes.saturating_add(size);
        chunk.push(item);
    }
    if !chunk.is_empty() {
        out.push(chunk);
    }
    out
}

/// Runs `statements` in the writes [`chunks`] cuts, each write one transaction.
fn write_all(client: &mut Client, statements: Vec<Statement>) -> anyhow::Result<()> {
    for chunk in chunks(statements, |s| s) {
        client.write(chunk)?;
    }
    Ok(())
}

fn blob_at(table: &amphora::serve::Table, row: usize, column: usize) -> anyhow::Result<&[u8]> {
    match table.rows.get(row).and_then(|r| r.get(column)) {
        Some(Value::Blob(b)) => Ok(b),
        other => bail!("expected a blob at row {row} column {column}, got {other:?}"),
    }
}

fn int_at(table: &amphora::serve::Table, row: usize, column: usize) -> anyhow::Result<i64> {
    match table.rows.get(row).and_then(|r| r.get(column)) {
        Some(Value::Integer(v)) => Ok(*v),
        Some(Value::Null) => Ok(0),
        other => bail!("expected an integer at row {row} column {column}, got {other:?}"),
    }
}

struct Kv {
    count: i64,
    blob_bytes: usize,
    ops: usize,
    seed: u64,
}

/// kvtest's blob, its updated (reversed) form, and its read and update keys, in draw order.
struct KvPlan {
    payload: Vec<u8>,
    updated: Vec<u8>,
    read_keys: Vec<i64>,
    update_keys: Vec<i64>,
}

impl KvPlan {
    fn new(kv: &Kv) -> anyhow::Result<Self> {
        let payload: Vec<u8> = PAYLOAD_PATTERN
            .iter()
            .cycle()
            .take(kv.blob_bytes)
            .copied()
            .collect();
        let updated: Vec<u8> = payload.iter().rev().copied().collect();
        let mut rng = SplitMix64::new(kv.seed);
        let read_keys = (0..kv.ops)
            .map(|_| rng.one_to(kv.count))
            .collect::<anyhow::Result<Vec<i64>>>()?;
        let updates = kv.ops.checked_div(4).unwrap_or(0).max(1);
        let update_keys = (0..updates)
            .map(|_| rng.one_to(kv.count))
            .collect::<anyhow::Result<Vec<i64>>>()?;
        Ok(Self {
            payload,
            updated,
            read_keys,
            update_keys,
        })
    }
}

/// One kvtest result line: the phases' times and the two digests.
struct KvTimes {
    load: Duration,
    read: Duration,
    update: Duration,
}

fn kv_json(
    transport: &str,
    engine: &str,
    kv: &Kv,
    plan: &KvPlan,
    times: &KvTimes,
    reads: Sha256,
    state: Sha256,
) -> String {
    format!(
        "{{\"suite\":\"kvtest_equiv\",\"target\":\"amphora\",\"engine\":\"{engine}\",\"transport\":\"{transport}\",\
         \"count\":{},\"blob_bytes\":{},\"read_ops\":{},\"durable_update_ops\":{},\
         \"load_ms\":{:.3},\"rand_read_ms\":{:.3},\"rand_read_ops_per_sec\":{:.2},\
         \"durable_upd_ms\":{:.3},\"durable_upd_ops_per_sec\":{:.2},\"read_digest\":\"{}\",\
         \"final_digest\":\"{}\",\"errors\":0}}",
        kv.count,
        kv.blob_bytes,
        plan.read_keys.len(),
        plan.update_keys.len(),
        ms(times.load),
        ms(times.read),
        per_second(plan.read_keys.len(), times.read),
        ms(times.update),
        per_second(plan.update_keys.len(), times.update),
        hex(&reads.finalize()),
        hex(&state.finalize()),
    )
}

/// kvtest in-process on Amphora's own engine: `SqliteDialect` on `Versioned` storage, the load one
/// transaction, each update its own committed transaction, everything bound as binary values.
fn kvtest_embedded(data: &Path, kv: &Kv) -> anyhow::Result<String> {
    use amphora_engine::{
        ConnectOpts, Database, OpenOptions, PlatformIO, SqliteDialect, Value as Cell,
    };
    let plan = KvPlan::new(kv)?;
    std::fs::create_dir_all(data).with_context(|| format!("creating {}", data.display()))?;
    let path = data.join("kv.db");
    let name = path
        .to_str()
        .ok_or_else(|| anyhow!("a database path that isn't UTF-8"))?;
    let io = Arc::new(PlatformIO::new().map_err(|e| anyhow!("the engine's IO: {e}"))?);
    let db = Database::open(io, name, OpenOptions::new(Arc::new(SqliteDialect)))
        .map_err(|e| anyhow!("opening {name}: {e}"))?;
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .map_err(|e| anyhow!("connecting with versioned storage: {e}"))?;
    let first = NonZeroUsize::MIN;
    let second = first
        .checked_add(1)
        .ok_or_else(|| anyhow!("the second parameter's index"))?;
    let run = |sql: &str| conn.execute(sql).map_err(|e| anyhow!("{sql}: {e}"));
    run("CREATE TABLE kv (k INTEGER PRIMARY KEY, v BLOB NOT NULL)")?;

    let began = Instant::now();
    run("BEGIN")?;
    let mut insert = conn
        .prepare("INSERT INTO kv (k, v) VALUES (?1, ?2)")
        .map_err(|e| anyhow!("preparing the insert: {e}"))?;
    let mut k = 1i64;
    while k <= kv.count {
        insert
            .bind_at(first, Cell::from_i64(k))
            .and_then(|()| {
                Cell::from_slice(&plan.payload)
                    .map_err(|e| amphora_engine::LimboError::InternalError(e.to_string()))
            })
            .and_then(|blob| insert.bind_at(second, blob))
            .and_then(|()| insert.run_ignore_rows())
            .and_then(|()| insert.reset())
            .map_err(|e| anyhow!("inserting key {k}: {e}"))?;
        k = k.saturating_add(1);
    }
    drop(insert);
    run("COMMIT")?;
    let load = began.elapsed();

    let began = Instant::now();
    let mut reads = Sha256::new();
    let mut select = conn
        .prepare("SELECT v FROM kv WHERE k = ?1")
        .map_err(|e| anyhow!("preparing the read: {e}"))?;
    for &k in &plan.read_keys {
        select
            .bind_at(first, Cell::from_i64(k))
            .map_err(|e| anyhow!("binding key {k}: {e}"))?;
        let rows = select
            .run_collect_rows()
            .map_err(|e| anyhow!("reading key {k}: {e}"))?;
        select
            .reset()
            .map_err(|e| anyhow!("resetting the read: {e}"))?;
        let [row] = rows.as_slice() else {
            bail!("key {k}: {} rows", rows.len());
        };
        let blob = row
            .first()
            .and_then(Cell::to_blob)
            .ok_or_else(|| anyhow!("key {k}: not a blob"))?;
        ensure!(
            blob.len() == kv.blob_bytes,
            "key {k}: a {}-byte blob",
            blob.len()
        );
        reads.update(blob);
    }
    drop(select);
    let read = began.elapsed();

    let began = Instant::now();
    let mut update = conn
        .prepare("UPDATE kv SET v = ?1 WHERE k = ?2")
        .map_err(|e| anyhow!("preparing the update: {e}"))?;
    for &k in &plan.update_keys {
        run("BEGIN")?;
        Cell::from_slice(&plan.updated)
            .map_err(|e| amphora_engine::LimboError::InternalError(e.to_string()))
            .and_then(|blob| update.bind_at(first, blob))
            .and_then(|()| update.bind_at(second, Cell::from_i64(k)))
            .and_then(|()| update.run_ignore_rows())
            .map_err(|e| anyhow!("updating key {k}: {e}"))?;
        ensure!(
            update.n_change() == 1,
            "the update of key {k} changed {} rows",
            update.n_change()
        );
        update
            .reset()
            .map_err(|e| anyhow!("resetting the update: {e}"))?;
        run("COMMIT")?;
    }
    drop(update);
    let updated = began.elapsed();

    let mut state = Sha256::new();
    let mut seen = 0i64;
    let mut all = conn
        .prepare("SELECT k, v FROM kv ORDER BY k")
        .map_err(|e| anyhow!("preparing the final read: {e}"))?;
    let refuse = |why: String| amphora_engine::LimboError::InternalError(why);
    all.run_with_row_callback(|row| {
        let mut values = row.get_values();
        let key = values
            .next()
            .and_then(Cell::as_int)
            .ok_or_else(|| refuse("a final row without an integer key".to_owned()))?;
        let blob = values
            .next()
            .and_then(Cell::to_blob)
            .ok_or_else(|| refuse(format!("key {key}: not a blob")))?;
        let len = u64::try_from(blob.len()).map_err(|e| refuse(e.to_string()))?;
        state.update(key.to_le_bytes());
        state.update(len.to_le_bytes());
        state.update(blob);
        seen = seen
            .checked_add(1)
            .ok_or_else(|| refuse("rows past i64".to_owned()))?;
        Ok(())
    })
    .map_err(|e| anyhow!("reading the final state: {e}"))?;
    ensure!(
        seen == kv.count,
        "the final state holds {seen} rows of {}",
        kv.count
    );
    Ok(kv_json(
        "embedded",
        SqliteEngine::Versioned.name(),
        kv,
        &plan,
        &KvTimes {
            load,
            read,
            update: updated,
        },
        reads,
        state,
    ))
}

fn kvtest(server: &Server, transport: Transport, kv: &Kv) -> anyhow::Result<String> {
    let plan = KvPlan::new(kv)?;
    let mut client = server.connect(transport)?;
    client.write(vec![statement(
        "CREATE TABLE kv (k INTEGER PRIMARY KEY, v BLOB NOT NULL)",
        Vec::new(),
    )])?;
    let insert = "INSERT INTO kv (k, v) VALUES (?1, ?2)";
    let began = Instant::now();
    let mut rows = Vec::new();
    let mut k = 1i64;
    while k <= kv.count {
        rows.push(statement(
            insert,
            vec![Value::Integer(k), Value::Blob(plan.payload.clone())],
        ));
        k = k.saturating_add(1);
    }
    write_all(&mut client, rows)?;
    let load = began.elapsed();

    let began = Instant::now();
    let mut reads = Sha256::new();
    for &k in &plan.read_keys {
        let table = client.read(statement(
            "SELECT v FROM kv WHERE k = ?1",
            vec![Value::Integer(k)],
        ))?;
        ensure!(table.rows.len() == 1, "key {k}: {} rows", table.rows.len());
        let blob = blob_at(&table, 0, 0)?;
        ensure!(
            blob.len() == kv.blob_bytes,
            "key {k}: a {}-byte blob",
            blob.len()
        );
        reads.update(blob);
    }
    let read = began.elapsed();

    let began = Instant::now();
    for &k in &plan.update_keys {
        let tables = client.write(vec![statement(
            "UPDATE kv SET v = ?1 WHERE k = ?2",
            vec![Value::Blob(plan.updated.clone()), Value::Integer(k)],
        )])?;
        ensure!(
            tables.first().is_some_and(|t| t.affected == 1),
            "the update of key {k} changed no row"
        );
    }
    let update = began.elapsed();

    let mut state = Sha256::new();
    let seen = keyset(
        &mut client,
        "SELECT k, v FROM kv WHERE k > ?1 ORDER BY k LIMIT ?2",
        rows_per_answer(&["k", "v"], kv.blob_bytes)?,
        kv.count,
        |table, row| {
            let blob = blob_at(table, row, 1)?;
            state.update(int_at(table, row, 0)?.to_le_bytes());
            state.update(u64::try_from(blob.len())?.to_le_bytes());
            state.update(blob);
            Ok(())
        },
    )?;
    ensure!(
        seen == kv.count,
        "the final state holds {seen} rows of {}",
        kv.count
    );
    Ok(kv_json(
        transport.name(),
        server.engine().name(),
        kv,
        &plan,
        &KvTimes { load, read, update },
        reads,
        state,
    ))
}

struct Tt3 {
    threads: usize,
    ops: usize,
    rows: i64,
    seed: u64,
}

/// One thread's operations, and when its work loop ended (before its connection closes).
struct Tt3Thread {
    reads: u64,
    writes: u64,
    finished: Instant,
}

fn tt3_thread(mut client: Client, tid: usize, tt3: &Tt3) -> anyhow::Result<Tt3Thread> {
    let mut rng = SplitMix64::new(
        tt3.seed
            .wrapping_add(u64::try_from(tid).context("thread index")?),
    );
    let writer = tid.checked_rem(4) == Some(0);
    let mut done = Tt3Thread {
        reads: 0,
        writes: 0,
        finished: Instant::now(),
    };
    for op in 0..tt3.ops {
        let key = rng.one_to(tt3.rows)?;
        if writer {
            let tables = client.write(vec![statement(
                "UPDATE t_main SET val = val + 1, note = ?1 WHERE id = ?2",
                vec![Value::Text(format!("w-{tid}-{op}")), Value::Integer(key)],
            )])?;
            ensure!(
                tables.first().is_some_and(|t| t.affected == 1),
                "thread {tid}: the update of {key} changed no row"
            );
            done.writes = done.writes.saturating_add(1);
        } else {
            let row = client.read(statement(
                "SELECT val, note FROM t_main WHERE id = ?1",
                vec![Value::Integer(key)],
            ))?;
            ensure!(row.rows.len() == 1, "thread {tid}: row {key} missing");
            if op.checked_rem(10) == Some(0) {
                let grp = rng.one_to(GROUPS)?.saturating_sub(1);
                let agg = client.read(statement(
                    "SELECT COUNT(*), SUM(val) FROM t_main WHERE grp = ?1",
                    vec![Value::Integer(grp)],
                ))?;
                ensure!(agg.rows.len() == 1, "thread {tid}: no aggregate row");
            }
            done.reads = done.reads.saturating_add(1);
        }
    }
    done.finished = Instant::now();
    Ok(done)
}

fn threadtest3(server: &Server, transport: Transport, tt3: &Tt3) -> anyhow::Result<String> {
    let mut admin = server.connect(transport)?;
    admin.write(vec![
        statement(
            "CREATE TABLE t_main (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, val INTEGER NOT NULL, note TEXT NOT NULL)",
            Vec::new(),
        ),
        statement("CREATE INDEX idx_t_main_grp ON t_main(grp)", Vec::new()),
    ])?;
    let insert = "INSERT INTO t_main VALUES (?1, ?2, ?3, ?4)";
    let mut rows = Vec::new();
    let mut i = 1i64;
    while i <= tt3.rows {
        rows.push(statement(
            insert,
            vec![
                Value::Integer(i),
                Value::Integer(i.checked_rem(GROUPS).unwrap_or(0)),
                Value::Integer(i.saturating_mul(10)),
                Value::Text(format!("init-{i}")),
            ],
        ));
        i = i.saturating_add(1);
    }
    write_all(&mut admin, rows)?;

    let (began, outcomes) = wire::gated(server, transport, tt3.threads, |tid, client| {
        tt3_thread(client, tid, tt3)
    })?;
    let mut reads = 0u64;
    let mut writes = 0u64;
    let mut last = began;
    for outcome in outcomes {
        let done = outcome?;
        reads = reads.saturating_add(done.reads);
        writes = writes.saturating_add(done.writes);
        last = last.max(done.finished);
    }
    let elapsed = last.saturating_duration_since(began);
    let post = admin.read(statement(
        "SELECT COUNT(*), SUM(val) FROM t_main",
        Vec::new(),
    ))?;
    let post_count = int_at(&post, 0, 0)?;
    let mut state = Sha256::new();
    let seen = keyset(
        &mut admin,
        "SELECT id, val FROM t_main WHERE id > ?1 ORDER BY id LIMIT ?2",
        rows_per_answer(&["id", "val"], 0)?,
        post_count,
        |table, row| {
            state.update(int_at(table, row, 0)?.to_le_bytes());
            state.update(int_at(table, row, 1)?.to_le_bytes());
            Ok(())
        },
    )?;
    ensure!(
        seen == post_count,
        "the state digest read {seen} rows of the {post_count} counted"
    );
    let ops = usize::try_from(reads.saturating_add(writes)).context("op count")?;
    Ok(format!(
        "{{\"suite\":\"threadtest3_equiv\",\"target\":\"amphora\",\"engine\":\"{}\",\"transport\":\"{}\",\
         \"threads\":{},\"ops_per_thread\":{},\"initial_rows\":{},\"reads\":{reads},\
         \"writes\":{writes},\"retries\":0,\"elapsed_s\":{:.4},\"ops_per_sec\":{:.2},\
         \"post_count\":{},\"post_sum\":{},\"state_digest\":\"{}\",\"errors\":0}}",
        server.engine().name(),
        transport.name(),
        tt3.threads,
        tt3.ops,
        tt3.rows,
        elapsed.as_secs_f64(),
        per_second(ops, elapsed),
        post_count,
        int_at(&post, 0, 1)?,
        hex(&state.finalize()),
    ))
}

/// What a speedtest1 statement does, as Amphora's own SQL parser reads it (the parser the member
/// runs it with, sql.rs): open, commit or roll back the transaction (`ROLLBACK TO` names a
/// savepoint, not the transaction), only read (a `SELECT` or `VALUES`, under a `WITH` or not), or
/// write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Control {
    Begin,
    Commit,
    Rollback,
    Read,
    Write,
}

/// `sql`'s [`Control`]; refused unless it is one statement the parser reads, as SQLite refuses to
/// prepare it.
fn control(sql: &str) -> anyhow::Result<Control> {
    let mut parser = Parser::new(sql.as_bytes());
    let command = parser.next_cmd()?.ok_or_else(|| anyhow!("no statement"))?;
    ensure!(parser.next_cmd()?.is_none(), "more than one statement");
    Ok(match command {
        Cmd::Stmt(Stmt::Begin { .. }) => Control::Begin,
        Cmd::Stmt(Stmt::Commit { .. }) => Control::Commit,
        Cmd::Stmt(Stmt::Rollback {
            savepoint_name: None,
            ..
        }) => Control::Rollback,
        Cmd::Stmt(Stmt::Select(_)) => Control::Read,
        _ => Control::Write,
    })
}

/// What became of a speedtest1 replay's statements, each counted once: `ok`, `rolled_back` (run in
/// a transaction its script rolled back, so never sent), or failed beside its index and why.
#[derive(Default)]
struct Replay {
    ok: usize,
    rolled_back: usize,
    splits: usize,
    failed: Vec<(usize, String)>,
}

/// Whether `why` says the statement was refused, so it changed nothing: a refusal the member
/// answered (a write commits only once its answer is held, serve.rs) or the client made before
/// sending; not a `Timeout` or an `UnknownOutcome`, whose write may have committed (`SqlAnswer`,
/// serve.rs), nor a failed connection.
fn refused(why: &anyhow::Error) -> bool {
    why.downcast_ref::<Refusal>()
        .is_some_and(|r| !matches!(r, Refusal::Timeout | Refusal::UnknownOutcome))
}

/// The statement of a write's refusal, when the member refused one statement: `statement N`,
/// counted from 0 in the write (serve.rs, `tables`).
fn refused_statement(why: &anyhow::Error) -> Option<usize> {
    match why.downcast_ref::<Refusal>()? {
        Refusal::Invalid { what, .. } => what.strip_prefix("statement ")?.parse().ok(),
        _ => None,
    }
}

/// A transaction's statements (each beside its index in the script) run as SQLite runs them: in
/// order, a statement that fails leaving the others to commit. They go in the writes [`chunks`]
/// cuts, each one transaction; a write refused for one of its statements goes again without it,
/// that statement failed, and a lone statement refused is failed. Any other failure ends the
/// replay, the write's outcome unknown.
fn replay_writes(
    client: &mut Client,
    body: Vec<(usize, Statement)>,
    out: &mut Replay,
) -> anyhow::Result<()> {
    let parts = chunks(body, |(_, s)| s);
    out.splits = out.splits.saturating_add(parts.len().saturating_sub(1));
    for mut chunk in parts {
        // Each round commits the chunk or takes one statement out of it.
        for _ in 0..=chunk.len() {
            if chunk.is_empty() {
                break;
            }
            match client.write(chunk.iter().map(|(_, s)| s.clone()).collect()) {
                Ok(_) => {
                    out.ok = out.ok.saturating_add(chunk.len());
                    chunk.clear();
                }
                Err(why) => {
                    let at = if chunk.len() == 1 && refused(&why) {
                        Some(0)
                    } else {
                        refused_statement(&why)
                    };
                    let Some(at) = at.filter(|&at| at < chunk.len()) else {
                        return Err(why.context("a speedtest1 write whose outcome is unknown"));
                    };
                    let (index, _) = chunk.remove(at);
                    out.failed.push((index, format!("{why:#}")));
                }
            }
        }
    }
    Ok(())
}

/// speedtest1's statements replayed in order with SQLite's transaction rules: a `BEGIN` opens a
/// transaction its `COMMIT` (or `END`) runs ([`replay_writes`]) and its `ROLLBACK` drops unsent;
/// a `BEGIN` inside one, or a `COMMIT` or `ROLLBACK` outside one, fails with SQLite's own error;
/// a transaction the script never closes fails whole. Any other statement outside a transaction is
/// a `Read` or a one-statement `Write`. A refused statement is failed and the replay goes on, as
/// SQLite's shell does, one the parser can't read ([`control`]) where it stands, in a transaction
/// or not; a failure whose outcome is unknown ends it.
fn speedtest1(server: &Server, transport: Transport, script: &Path) -> anyhow::Result<String> {
    let text =
        std::fs::read_to_string(script).with_context(|| format!("reading {}", script.display()))?;
    let statements: Vec<&str> = text
        .split('\0')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    let mut client = server.connect(transport)?;
    let mut out = Replay::default();
    let mut group: Option<Vec<(usize, Statement)>> = None;
    let began = Instant::now();
    for (index, sql) in statements.iter().copied().enumerate() {
        let what = match control(sql) {
            Ok(what) => what,
            Err(why) => {
                out.failed.push((index, format!("{why:#}")));
                continue;
            }
        };
        match (what, group.as_mut()) {
            (Control::Begin, Some(_)) => out.failed.push((
                index,
                "cannot start a transaction within a transaction".to_owned(),
            )),
            (Control::Begin, None) => {
                group = Some(Vec::new());
                out.ok = out.ok.saturating_add(1);
            }
            (Control::Commit, Some(_)) => {
                replay_writes(&mut client, group.take().unwrap_or_default(), &mut out)?;
                out.ok = out.ok.saturating_add(1);
            }
            (Control::Rollback, Some(_)) => {
                let dropped = group.take().map_or(0, |body| body.len());
                out.rolled_back = out.rolled_back.saturating_add(dropped);
                out.ok = out.ok.saturating_add(1);
            }
            (Control::Commit, None) => out
                .failed
                .push((index, "cannot commit - no transaction is active".to_owned())),
            (Control::Rollback, None) => out.failed.push((
                index,
                "cannot rollback - no transaction is active".to_owned(),
            )),
            (Control::Read | Control::Write, Some(body)) => {
                body.push((index, statement(sql, Vec::new())));
            }
            (what @ (Control::Read | Control::Write), None) => {
                let outcome = if what == Control::Read {
                    client.read(statement(sql, Vec::new())).map(|_| ())
                } else {
                    client.write(vec![statement(sql, Vec::new())]).map(|_| ())
                };
                match outcome {
                    Ok(()) => out.ok = out.ok.saturating_add(1),
                    Err(why) if refused(&why) => out.failed.push((index, format!("{why:#}"))),
                    Err(why) => {
                        return Err(why.context(format!(
                            "speedtest1 statement {index}, whose outcome is unknown"
                        )));
                    }
                }
            }
        }
    }
    for (index, _) in group.take().unwrap_or_default() {
        out.failed.push((
            index,
            "the script ended inside a transaction it never committed".to_owned(),
        ));
    }
    let elapsed = began.elapsed();
    out.failed.sort_unstable_by_key(|(index, _)| *index);
    let mut errors: BTreeMap<&str, usize> = BTreeMap::new();
    for (_, why) in &out.failed {
        let count = errors.entry(why.as_str()).or_insert(0);
        *count = count.saturating_add(1);
    }
    let mut kinds = String::new();
    for (why, count) in &errors {
        let _ = write!(
            kinds,
            "{}{{\"count\":{count},\"error\":{}}}",
            if kinds.is_empty() { "" } else { "," },
            json_string(why)
        );
    }
    let mut failed = String::new();
    for (index, _) in &out.failed {
        let _ = write!(
            failed,
            "{}{index}",
            if failed.is_empty() { "" } else { "," }
        );
    }
    Ok(format!(
        "{{\"suite\":\"speedtest1_sql_replay\",\"target\":\"amphora\",\"engine\":\"{}\",\"transport\":\"{}\",\
         \"statements\":{},\"statements_ok\":{},\"statements_failed\":{},\
         \"statements_rolled_back\":{},\"split_transactions\":{},\"total_ms\":{:.3},\
         \"failed_statements\":[{failed}],\"errors\":[{kinds}]}}",
        server.engine().name(),
        transport.name(),
        statements.len(),
        out.ok,
        out.failed.len(),
        out.rolled_back,
        out.splits,
        ms(elapsed),
    ))
}

#[derive(Debug)]
enum Suite {
    Kvtest,
    Threadtest3,
    Speedtest1(PathBuf),
}

enum RunnerError {
    Usage(anyhow::Error),
    Runtime(anyhow::Error),
}

impl RunnerError {
    fn exit_code(&self) -> ExitCode {
        match self {
            Self::Usage(_) => ExitCode::from(2),
            Self::Runtime(_) => ExitCode::from(1),
        }
    }

    fn into_anyhow(self) -> anyhow::Error {
        match self {
            Self::Usage(err) | Self::Runtime(err) => err,
        }
    }
}

enum RunnerTarget {
    EmbeddedKv {
        data: PathBuf,
        kv: Kv,
    },
    Wire {
        amphora_bin: PathBuf,
        data: PathBuf,
        transport: Transport,
        engine: SqliteEngine,
        workload: WireWorkload,
    },
}

enum WireWorkload {
    Kvtest(Kv),
    Threadtest3(Tt3),
    Speedtest1(PathBuf),
}

fn parse_runner_args(args: &[String]) -> anyhow::Result<RunnerTarget> {
    let mut flags: HashMap<&str, &str> = HashMap::new();
    let mut rest = args.iter();
    while let Some(flag) = rest.next() {
        let name = flag.as_str();
        ensure!(
            matches!(
                name,
                "--amphora-bin"
                    | "--data"
                    | "--transport"
                    | "--suite"
                    | "--sqlite-engine"
                    | "--seed"
                    | "--kv-count"
                    | "--kv-blob-bytes"
                    | "--kv-ops"
                    | "--threads"
                    | "--thread-ops"
                    | "--thread-rows"
                    | "--script"
            ),
            "unknown argument {name:?}"
        );
        let value = rest.next().ok_or_else(|| anyhow!("{name} needs a value"))?;
        ensure!(
            flags.insert(name, value.as_str()).is_none(),
            "{name} given twice"
        );
    }
    let get = |name: &str| {
        flags
            .get(name)
            .copied()
            .ok_or_else(|| anyhow!("{name} is required"))
    };
    let engine = SqliteEngine::parse(
        flags
            .get("--sqlite-engine")
            .copied()
            .unwrap_or(SqliteEngine::Versioned.name()),
    )?;
    let seed: u64 = flags
        .get("--seed")
        .copied()
        .unwrap_or("20261204")
        .parse()
        .context("--seed")?;
    let suite = match get("--suite")? {
        "kvtest" => Suite::Kvtest,
        "threadtest3" => Suite::Threadtest3,
        "speedtest1" => Suite::Speedtest1(PathBuf::from(get("--script")?)),
        other => bail!("unknown suite {other:?}: expected kvtest, threadtest3 or speedtest1"),
    };
    let kv = || -> anyhow::Result<Kv> {
        Ok(Kv {
            count: get("--kv-count")?.parse().context("--kv-count")?,
            blob_bytes: get("--kv-blob-bytes")?.parse().context("--kv-blob-bytes")?,
            ops: get("--kv-ops")?.parse().context("--kv-ops")?,
            seed,
        })
    };
    if get("--transport")? == "embedded" {
        ensure!(
            engine == SqliteEngine::Versioned,
            "--transport embedded runs versioned storage only; --sqlite-engine {} is unsupported",
            engine.name()
        );
        return match suite {
            Suite::Kvtest => Ok(RunnerTarget::EmbeddedKv {
                data: PathBuf::from(get("--data")?),
                kv: kv()?,
            }),
            other => bail!("--transport embedded runs kvtest only; {other:?} runs over tcp or uds"),
        };
    }
    let transport = Transport::parse(get("--transport")?)?;
    let amphora_bin = PathBuf::from(get("--amphora-bin")?);
    let data = PathBuf::from(get("--data")?);
    let workload = match suite {
        Suite::Kvtest => WireWorkload::Kvtest(kv()?),
        Suite::Threadtest3 => WireWorkload::Threadtest3(Tt3 {
            threads: get("--threads")?.parse().context("--threads")?,
            ops: get("--thread-ops")?.parse().context("--thread-ops")?,
            rows: get("--thread-rows")?.parse().context("--thread-rows")?,
            seed,
        }),
        Suite::Speedtest1(script) => WireWorkload::Speedtest1(script),
    };
    Ok(RunnerTarget::Wire {
        amphora_bin,
        data,
        transport,
        engine,
        workload,
    })
}

fn execute_runner(args: &[String]) -> Result<String, RunnerError> {
    let target = parse_runner_args(args).map_err(RunnerError::Usage)?;
    match target {
        RunnerTarget::EmbeddedKv { data, kv } => {
            kvtest_embedded(&data, &kv).map_err(RunnerError::Runtime)
        }
        RunnerTarget::Wire {
            amphora_bin,
            data,
            transport,
            engine,
            workload,
        } => {
            let server =
                Server::start_with(&amphora_bin, &data, engine, transport == Transport::Uds)
                    .map_err(RunnerError::Runtime)?;
            let outcome = match workload {
                WireWorkload::Kvtest(kv) => kvtest(&server, transport, &kv),
                WireWorkload::Threadtest3(tt3) => threadtest3(&server, transport, &tt3),
                WireWorkload::Speedtest1(script) => speedtest1(&server, transport, &script),
            };
            outcome.map_err(RunnerError::Runtime)
        }
    }
}

#[cfg(test)]
fn run(args: &[String]) -> anyhow::Result<String> {
    execute_runner(args).map_err(RunnerError::into_anyhow)
}

pub fn main() -> ExitCode {
    let args: Option<Vec<String>> = std::env::args_os()
        .skip(1)
        .map(|a| a.into_string().ok())
        .collect();
    let outcome = args
        .ok_or_else(|| RunnerError::Usage(anyhow!("an argument that isn't Unicode")))
        .and_then(|args| execute_runner(&args));
    match outcome {
        Ok(line) => {
            let _ = writeln!(std::io::stdout().lock(), "{line}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            let code = err.exit_code();
            let why = err.into_anyhow();
            let _ = writeln!(std::io::stderr().lock(), "sqlite_official_runner: {why:#}");
            code
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SQLITE-W1's replay fails a statement only when its write rolled back: expect a refusal the
    /// member answered taken as refused, and neither `Timeout` nor `UnknownOutcome` (a write
    /// either may have committed, `Refusal::Timeout`'s own text), nor a failed connection.
    #[test]
    fn only_a_refusal_whose_write_rolled_back_is_refused() {
        let refusal = |r: Refusal| refused(&anyhow::Error::new(r));
        assert!(refusal(Refusal::Invalid {
            what: "statement 0".to_owned(),
            why: "no such table: t".to_owned(),
        }));
        assert!(refusal(Refusal::Unavailable("closed".to_owned())));
        assert!(!refusal(Refusal::Timeout));
        assert!(!refusal(Refusal::UnknownOutcome));
        assert!(!refused(&anyhow!("the connection closed")));
    }

    /// SQLITE-W1's replay reads each statement as Amphora's parser does, not by its words: expect
    /// keywords inside comments, strings and quoted names ignored, `ROLLBACK TO` a write while a
    /// commented `TO` leaves a rollback, a `WITH` over a `SELECT` a read even when a string says
    /// `DELETE`, and SQL the parser can't read, no statement and two statements refused.
    #[test]
    fn statements_are_classified_by_the_parser_not_their_words() {
        for (sql, expected) in [
            ("BEGIN;", Control::Begin),
            ("begin immediate transaction", Control::Begin),
            ("COMMIT", Control::Commit),
            ("END TRANSACTION;", Control::Commit),
            ("ROLLBACK;", Control::Rollback),
            ("ROLLBACK -- TO later\n;", Control::Rollback),
            ("ROLLBACK TO sp;", Control::Write),
            ("/* BEGIN */ SELECT 1;", Control::Read),
            ("-- COMMIT\nSELECT 1;", Control::Read),
            ("VALUES (1), (2);", Control::Read),
            (
                "WITH x AS (SELECT 1) SELECT 'DELETE' FROM x;",
                Control::Read,
            ),
            (
                "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x;",
                Control::Write,
            ),
            ("SELECT \"BEGIN\" FROM t;", Control::Read),
            ("CREATE TABLE \"select\"(a);", Control::Write),
            ("VACUUM;", Control::Write),
        ] {
            assert_eq!(control(sql).unwrap(), expected, "{sql:?}");
        }
        for sql in ["SELEC 1;", "-- only a comment", "SELECT 1; SELECT 2;"] {
            assert!(control(sql).is_err(), "{sql:?}");
        }
    }

    /// BUG-CP25-2a / REV-CP25-FIX-2-CLAUDE P4/P5: `parse_args` stores `--sqlite-engine` directly
    /// on `Config` (defaulting to `versioned`, preserving explicit `store`, and rejecting unknown
    /// values), and JSONL lines record the active `"engine"` for run provenance.
    #[test]
    fn sqlite_engine_defaults_to_versioned_and_validates_explicit_values() {
        let mk = |extra: &[&str]| {
            let mut a = vec!["--amphora-bin", "a", "--data", "d", "--ops", "1"];
            a.extend_from_slice(extra);
            a.into_iter().map(str::to_owned).collect::<Vec<_>>()
        };
        assert_eq!(
            wire::parse_args(&mk(&[])).unwrap().engine,
            SqliteEngine::Versioned
        );
        assert_eq!(
            wire::parse_args(&mk(&["--sqlite-engine", "versioned"]))
                .unwrap()
                .engine,
            SqliteEngine::Versioned
        );
        assert_eq!(
            wire::parse_args(&mk(&["--sqlite-engine", "store"]))
                .unwrap()
                .engine,
            SqliteEngine::Store
        );
        assert!(wire::parse_args(&mk(&["--sqlite-engine", "bogus"])).is_err());

        let ledger = wire::Ledger::default();
        assert!(
            wire::verify_json("live", SqliteEngine::Versioned, &ledger, &[])
                .contains("\"engine\":\"versioned\"")
        );
        assert!(
            wire::verify_json("live", SqliteEngine::Store, &ledger, &[])
                .contains("\"engine\":\"store\"")
        );
    }

    /// BUG-CP25-2b: OS `AF_UNIX` `sun_path` capacity is derived dynamically from `socket2` with
    /// zero hardcoded magic numbers, and `Server::start_with` refuses over-long UDS paths before
    /// spawning while naming both actual byte length and the OS limit.
    #[test]
    fn uds_sun_path_limit_is_derived_from_os_and_checked_before_spawn() {
        let limit = wire::max_local_socket_path_bytes();
        assert!(limit > 0);
        let fits = "a".repeat(limit);
        let too_long = "a".repeat(limit + 1);
        assert!(socket2::SockAddr::unix(Path::new(&fits)).is_ok());
        assert!(socket2::SockAddr::unix(Path::new(&too_long)).is_err());

        let dir = tempfile::tempdir().unwrap();
        let pad_len = limit.saturating_add(16);
        let deep = dir.path().join("x".repeat(pad_len));
        let err = Server::start_with(
            Path::new("nonexistent-amphora"),
            &deep,
            SqliteEngine::Versioned,
            true,
        )
        .err()
        .expect("over-long UDS path must be refused before spawn");
        let msg = format!("{err:#}");
        let expected_actual = deep
            .join("amphora.sock")
            .as_os_str()
            .as_encoded_bytes()
            .len();
        assert!(
            msg.contains(&expected_actual.to_string()) && msg.contains(&limit.to_string()),
            "error must report actual ({expected_actual}) and OS limit ({limit}): {msg}"
        );
    }

    /// BUG-CP25-2b / REV-CP25-FIX-2-CLAUDE P4: `read_log_tail` echoes startup logs in full when
    /// within one stdlib `BufReader` buffer, bounds oversized logs to `log_tail_byte_cap()` on a
    /// complete line boundary, and returns empty string if the file does not exist.
    #[test]
    fn read_log_tail_returns_bounded_trailing_lines() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(wire::read_log_tail(&dir.path().join("missing.log")), "");

        let small_log = dir.path().join("small.log");
        let small: String = (1..=5).map(|i| format!("line-{i:02}\n")).collect();
        std::fs::write(&small_log, &small).unwrap();
        assert_eq!(wire::read_log_tail(&small_log), small.trim_end());

        let cap = wire::log_tail_byte_cap();
        let big_log = dir.path().join("big.log");
        let mut big = String::new();
        let mut i = 1usize;
        while big.len() <= cap * 2 {
            let _ = writeln!(big, "startup-log-line-{i:05}");
            i += 1;
        }
        let last_line = format!("startup-log-line-{:05}", i - 1);
        std::fs::write(&big_log, &big).unwrap();
        let tail = wire::read_log_tail(&big_log);
        assert!(tail.len() <= cap, "tail {} > cap {cap}", tail.len());
        let lines: Vec<&str> = tail.lines().collect();
        assert!(
            lines
                .first()
                .is_some_and(|l| l.starts_with("startup-log-line-")),
            "truncated tail must align to a full line boundary: {:?}",
            lines.first()
        );
        assert_eq!(lines.last().copied(), Some(last_line.as_str()));
    }

    /// REV-CP25-FIX-2-R2-CODEX P4 (`embedded_engine.py`): `--transport embedded` validates
    /// `--sqlite-engine` before creating any files/dirs, rejecting unknown engines and `store`
    /// while accepting `versioned` (and default omitted flag).
    #[test]
    fn embedded_transport_validates_sqlite_engine_before_creating_files() {
        let dir = tempfile::tempdir().unwrap();
        for bad_engine in ["store", "bogus"] {
            let data = dir.path().join(bad_engine);
            let args: Vec<String> = [
                "--transport",
                "embedded",
                "--data",
                data.to_str().unwrap(),
                "--suite",
                "kvtest",
                "--sqlite-engine",
                bad_engine,
                "--kv-count",
                "4",
                "--kv-blob-bytes",
                "8",
                "--kv-ops",
                "2",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect();
            let err = execute_runner(&args).err().unwrap_or_else(|| {
                panic!("embedded transport must reject --sqlite-engine {bad_engine}")
            });
            assert_eq!(
                err.exit_code(),
                ExitCode::from(2),
                "rejected --sqlite-engine {bad_engine} must exit with code 2"
            );
            assert!(
                !data.exists(),
                "rejected --sqlite-engine {bad_engine} must not create {}",
                data.display()
            );
        }

        let ok_data = dir.path().join("versioned");
        let ok_args: Vec<String> = [
            "--transport",
            "embedded",
            "--data",
            ok_data.to_str().unwrap(),
            "--suite",
            "kvtest",
            "--sqlite-engine",
            "versioned",
            "--kv-count",
            "4",
            "--kv-blob-bytes",
            "8",
            "--kv-ops",
            "2",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        let line = run(&ok_args).unwrap();
        assert!(line.contains("\"engine\":\"versioned\""), "{line}");
    }

    /// REV-CP25-FIX-2-R2-CODEX P4 (`log_tail_boundary.py`): `read_log_tail` checks the byte
    /// immediately preceding the retained `cap` window so a complete line landing exactly at the
    /// `cap` boundary is preserved rather than discarded, while a genuinely partial first line is
    /// still trimmed to the next newline.
    #[test]
    fn read_log_tail_preserves_complete_line_on_exact_cap_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let cap = wire::log_tail_byte_cap();
        let detail = "startup: cannot open the selected database";
        let trailer = "driver context: ";
        let mut suffix = format!("{detail}\n{trailer}");
        let pad = cap - suffix.len() - 1;
        suffix.extend(std::iter::repeat_n('x', pad));
        suffix.push('\n');
        assert_eq!(suffix.len(), cap);

        for (name, prefix, expect_detail) in [
            ("fits", "", true),
            ("aligned-lf", "boot\n", true),
            ("aligned-crlf", "boot\r\n", true),
            ("mid-line-cut", "boot-partial-", false),
        ] {
            let log = dir.path().join(format!("{name}.log"));
            std::fs::write(&log, format!("{prefix}{suffix}")).unwrap();
            let tail = wire::read_log_tail(&log);
            assert!(tail.len() <= cap, "{name}: tail {} > cap {cap}", tail.len());
            assert_eq!(
                tail.contains(detail),
                expect_detail,
                "{name}: detail presence mismatch in tail={tail:?}"
            );
            assert!(
                tail.contains(trailer),
                "{name}: trailer line must always be preserved"
            );
        }
    }
}
