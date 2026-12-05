//! SQLite's official `kvtest` and `threadtest3` workloads, and `speedtest1`'s SQL, run over
//! Amphora's SQLite wire (SQLITE-W1) the way SQLite 3.54.1 runs them in-process: parameters bound
//! as binary values (never hex literals), every blob read back whole, one persistent connection a
//! thread, a transaction a `Write`. Its digests are defined byte for byte as
//! `external-bench/sqlite_official/workload_runner.py` computes them on SQLite, so the two compare:
//! - kvtest: `read_digest`, SHA-256 over every blob read, in read order; `final_digest`, SHA-256
//!   over each row by key, its key as 8 little-endian bytes, its blob's length as 8, then the blob.
//! - threadtest3: `post_count` and `post_sum`, `COUNT(*)` and `SUM(val)` once every thread ends.
//!
//! Keys come from the same SplitMix64 streams on both sides (seed `--seed`, thread `t` seeded
//! `seed + t`). One JSON line on stdout.
//!
//! `--transport embedded` runs kvtest in-process on Amphora's engine itself (`amphora_engine`,
//! `SqliteDialect`, `Versioned` storage, every update its own durable commit), as SQLite runs it.
//!
//! `cargo run --release -p amphora --example sqlite_official_runner -- --amphora-bin <amphora>
//! --data <empty folder> --transport tcp|uds|embedded --suite kvtest|threadtest3|speedtest1
//! [--seed 20261204]
//! [--kv-count N --kv-blob-bytes N --kv-ops N] [--threads N --thread-ops N --thread-rows N]
//! [--script <speedtest1 statements, NUL-separated>]`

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

use amphora_api::Value;
use anyhow::{Context as _, anyhow, bail, ensure};
use sha2::{Digest as _, Sha256};
use wire::{Client, Server, SplitMix64, Transport, statement};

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

/// The most statements of `statement_bound` encoded bytes one `Write` may carry: `TX_MAX`
/// statements, and no more bytes than the wire's request bound.
fn per_write(statement_bound: usize) -> usize {
    amphora_api::TX_MAX
        .min(
            amphora_api::REQUEST_MAX
                .checked_div(statement_bound.max(1))
                .unwrap_or(1),
        )
        .max(1)
}

/// Runs `statements` in writes of at most `per_write`, each write one transaction.
fn write_all(
    client: &mut Client,
    statements: Vec<amphora_api::Statement>,
    per_write: usize,
) -> anyhow::Result<()> {
    let mut rest = statements.into_iter().peekable();
    while rest.peek().is_some() {
        let chunk: Vec<_> = rest.by_ref().take(per_write).collect();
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
    kv: &Kv,
    plan: &KvPlan,
    times: &KvTimes,
    reads: Sha256,
    state: Sha256,
) -> String {
    format!(
        "{{\"suite\":\"kvtest_equiv\",\"target\":\"amphora\",\"transport\":\"{transport}\",\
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
    let mut all = conn
        .prepare("SELECT k, v FROM kv ORDER BY k")
        .map_err(|e| anyhow!("preparing the final read: {e}"))?;
    let rows = all
        .run_collect_rows()
        .map_err(|e| anyhow!("reading the final state: {e}"))?;
    ensure!(
        i64::try_from(rows.len()).ok() == Some(kv.count),
        "the final state holds {} rows of {}",
        rows.len(),
        kv.count
    );
    for row in &rows {
        let key = row
            .first()
            .and_then(Cell::as_int)
            .ok_or_else(|| anyhow!("a final row without an integer key"))?;
        let blob = row
            .get(1)
            .and_then(Cell::to_blob)
            .ok_or_else(|| anyhow!("key {key}: not a blob"))?;
        state.update(key.to_le_bytes());
        state.update(u64::try_from(blob.len())?.to_le_bytes());
        state.update(blob);
    }
    Ok(kv_json(
        "embedded",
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
    let bound = insert
        .len()
        .saturating_add(kv.blob_bytes)
        .saturating_add(VARINT_MAX.saturating_mul(6));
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
    write_all(&mut client, rows, per_write(bound))?;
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

    // The final state read back a page at a time, a page as many rows as fit an answer.
    let page = i64::try_from(
        amphora_api::RESULT_MAX
            .checked_div(kv.blob_bytes.saturating_add(VARINT_MAX.saturating_mul(4)))
            .unwrap_or(1)
            .max(1),
    )
    .context("a page's rows")?;
    let mut state = Sha256::new();
    let mut from = 1i64;
    let mut seen = 0i64;
    while from <= kv.count {
        let to = from.saturating_add(page.saturating_sub(1));
        let table = client.read(statement(
            "SELECT k, v FROM kv WHERE k BETWEEN ?1 AND ?2 ORDER BY k",
            vec![Value::Integer(from), Value::Integer(to)],
        ))?;
        for row in 0..table.rows.len() {
            let blob = blob_at(&table, row, 1)?;
            state.update(int_at(&table, row, 0)?.to_le_bytes());
            state.update(u64::try_from(blob.len())?.to_le_bytes());
            state.update(blob);
            seen = seen.saturating_add(1);
        }
        from = to.saturating_add(1);
    }
    ensure!(
        seen == kv.count,
        "the final state holds {seen} rows of {}",
        kv.count
    );
    Ok(kv_json(
        transport.name(),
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

#[derive(Default)]
struct Tt3Thread {
    reads: u64,
    writes: u64,
}

fn tt3_thread(mut client: Client, tid: usize, tt3: &Tt3) -> anyhow::Result<Tt3Thread> {
    let mut rng = SplitMix64::new(
        tt3.seed
            .wrapping_add(u64::try_from(tid).context("thread index")?),
    );
    let writer = tid.checked_rem(4) == Some(0);
    let mut done = Tt3Thread::default();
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
    let bound = insert.len().saturating_add(VARINT_MAX.saturating_mul(12));
    write_all(&mut admin, rows, per_write(bound))?;

    let (began, outcomes) = wire::gated(server, transport, tt3.threads, |tid, client| {
        tt3_thread(client, tid, tt3)
    })?;
    let elapsed = began.elapsed();
    let mut reads = 0u64;
    let mut writes = 0u64;
    for outcome in outcomes {
        let done = outcome?;
        reads = reads.saturating_add(done.reads);
        writes = writes.saturating_add(done.writes);
    }
    let post = admin.read(statement(
        "SELECT COUNT(*), SUM(val) FROM t_main",
        Vec::new(),
    ))?;
    let ops = usize::try_from(reads.saturating_add(writes)).context("op count")?;
    Ok(format!(
        "{{\"suite\":\"threadtest3_equiv\",\"target\":\"amphora\",\"transport\":\"{}\",\
         \"threads\":{},\"ops_per_thread\":{},\"initial_rows\":{},\"reads\":{reads},\
         \"writes\":{writes},\"retries\":0,\"elapsed_s\":{:.4},\"ops_per_sec\":{:.2},\
         \"post_count\":{},\"post_sum\":{},\"errors\":0}}",
        transport.name(),
        tt3.threads,
        tt3.ops,
        tt3.rows,
        elapsed.as_secs_f64(),
        per_second(ops, elapsed),
        int_at(&post, 0, 0)?,
        int_at(&post, 0, 1)?,
    ))
}

/// Whether `sql` only reads: a `SELECT` or `VALUES`, or a `WITH` that changes no table.
fn reads_only(sql: &str) -> bool {
    let upper = sql.trim_start().to_ascii_uppercase();
    let first = upper.split_whitespace().next().unwrap_or("");
    match first {
        "SELECT" | "VALUES" => true,
        "WITH" => !["INSERT", "UPDATE", "DELETE", "REPLACE"].iter().any(|w| {
            upper
                .split(|c: char| !c.is_ascii_alphanumeric())
                .any(|t| t == *w)
        }),
        _ => false,
    }
}

/// speedtest1's SQL replayed in order: a `BEGIN`..`COMMIT` group as one `Write` (split where it
/// passes `TX_MAX` statements, each split counted), any other statement a `Read` or a one-statement
/// `Write`. A statement or group refused is counted under its error; the replay goes on, as
/// SQLite's shell does.
fn speedtest1(server: &Server, transport: Transport, script: &Path) -> anyhow::Result<String> {
    let text =
        std::fs::read_to_string(script).with_context(|| format!("reading {}", script.display()))?;
    let statements: Vec<&str> = text
        .split('\0')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    let mut client = server.connect(transport)?;
    let mut ok = 0usize;
    let mut failed = 0usize;
    let mut splits = 0usize;
    let mut errors: BTreeMap<String, usize> = BTreeMap::new();
    let mut group: Option<Vec<amphora_api::Statement>> = None;
    let began = Instant::now();
    let mut note = |why: anyhow::Error, count: usize, failed: &mut usize| {
        *failed = failed.saturating_add(count);
        let entry = errors.entry(format!("{why:#}")).or_insert(0);
        *entry = entry.saturating_add(count);
    };
    for sql in statements {
        let keyword = sql
            .split(|c: char| !c.is_ascii_alphabetic())
            .find(|t| !t.is_empty())
            .unwrap_or("")
            .to_ascii_uppercase();
        match (keyword.as_str(), group.as_mut()) {
            ("BEGIN", None) => group = Some(Vec::new()),
            ("COMMIT" | "END", Some(_)) => {
                let body = group.take().unwrap_or_default();
                let count = body.len();
                if count > amphora_api::TX_MAX {
                    splits = splits.saturating_add(
                        count
                            .saturating_sub(1)
                            .checked_div(amphora_api::TX_MAX)
                            .unwrap_or(0),
                    );
                }
                match write_all(&mut client, body, amphora_api::TX_MAX) {
                    Ok(()) => ok = ok.saturating_add(count),
                    Err(why) => note(why, count, &mut failed),
                }
            }
            (_, Some(body)) => body.push(statement(sql, Vec::new())),
            (_, None) => {
                let outcome = if reads_only(sql) {
                    client.read(statement(sql, Vec::new())).map(|_| ())
                } else {
                    client.write(vec![statement(sql, Vec::new())]).map(|_| ())
                };
                match outcome {
                    Ok(()) => ok = ok.saturating_add(1),
                    Err(why) => note(why, 1, &mut failed),
                }
            }
        }
    }
    let elapsed = began.elapsed();
    let mut kinds = String::new();
    for (why, count) in &errors {
        let _ = write!(
            kinds,
            "{}{{\"count\":{count},\"error\":{:?}}}",
            if kinds.is_empty() { "" } else { "," },
            why.replace('"', "'")
        );
    }
    Ok(format!(
        "{{\"suite\":\"speedtest1_sql_replay\",\"target\":\"amphora\",\"transport\":\"{}\",\
         \"statements_ok\":{ok},\"statements_failed\":{failed},\"split_transactions\":{splits},\
         \"total_ms\":{:.3},\"errors\":[{kinds}]}}",
        transport.name(),
        ms(elapsed),
    ))
}

#[derive(Debug)]
enum Suite {
    Kvtest,
    Threadtest3,
    Speedtest1(PathBuf),
}

fn run(args: &[String]) -> anyhow::Result<String> {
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
        return match suite {
            Suite::Kvtest => kvtest_embedded(Path::new(get("--data")?), &kv()?),
            other => bail!("--transport embedded runs kvtest only; {other:?} runs over tcp or uds"),
        };
    }
    let transport = Transport::parse(get("--transport")?)?;
    let server = Server::start(Path::new(get("--amphora-bin")?), Path::new(get("--data")?))?;
    match suite {
        Suite::Kvtest => kvtest(&server, transport, &kv()?),
        Suite::Threadtest3 => threadtest3(
            &server,
            transport,
            &Tt3 {
                threads: get("--threads")?.parse().context("--threads")?,
                ops: get("--thread-ops")?.parse().context("--thread-ops")?,
                rows: get("--thread-rows")?.parse().context("--thread-rows")?,
                seed,
            },
        ),
        Suite::Speedtest1(script) => speedtest1(&server, transport, &script),
    }
}

pub fn main() -> ExitCode {
    let args: Option<Vec<String>> = std::env::args_os()
        .skip(1)
        .map(|a| a.into_string().ok())
        .collect();
    let outcome = args
        .ok_or_else(|| anyhow!("an argument that isn't Unicode"))
        .and_then(|args| run(&args));
    match outcome {
        Ok(line) => {
            let _ = writeln!(std::io::stdout().lock(), "{line}");
            ExitCode::SUCCESS
        }
        Err(why) => {
            let _ = writeln!(std::io::stderr().lock(), "sqlite_official_runner: {why:#}");
            ExitCode::from(1)
        }
    }
}
