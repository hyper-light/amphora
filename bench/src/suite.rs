//! The comprehensive suite (`--suite`): every kind of SQL statement a database is judged on, each
//! timed on its own, on the same typed data in every database, so what Amphora does badly shows as
//! plainly as what it does well.
//!
//! - **Data**: `items` (`--items` rows: integers, a real, a boolean, a timestamp in µs, short and
//!   long text, a blob, a JSON document, a text column NULL in half the rows), `owners` (one for 50
//!   items) and `regions` (20), every value a function of its row's id, the same in every database.
//!   Indexes are made after the load, then each database's planner statistics, then each
//!   database's checkpoint (`settle_s`: what the load left in its log goes into its files first).
//! - **Statements** ([`OPS`]): point lookups by primary key, secondary index and text; `IN`; ranges
//!   by key and by secondary index; filters on several columns, on NULL, by `LIKE` prefix and
//!   substring, and with no index (whole scans); sorts by index and by sorting, deep `OFFSET`;
//!   `COUNT`/`SUM`/`AVG`/`MIN`/`MAX`, `GROUP BY` with `HAVING`, `DISTINCT`, `COUNT(DISTINCT)`; joins of
//!   two and three tables, with grouping, `LEFT JOIN` anti-joins, `IN` and `EXISTS` subqueries; CTEs,
//!   `UNION ALL`, `CASE`, window functions, string, date and JSON functions; reads of a blob and of
//!   long text; whole-table aggregates. Writes: one row and a hundred, updates of a plain column, an
//!   indexed one, long text, JSON and a range, an upsert, deletes by key and by range (each row put
//!   back, so the table keeps its size), and a transaction that reads and writes.
//! - **Runs**: each statement for `--seconds` after `--warmup`, at each of `--clients` (closed loop:
//!   each client runs it again as soon as it is answered; writes answered once durable). A run
//!   counts in the window if it is answered within it, whenever it began. The window is one stretch
//!   of wall-clock time for every client, the CPU clock and perf's counting, so what they measure
//!   holds the runs counted and no other. It opens once perf counts ([`perf_ctl`]): until then the
//!   clients go on with the warmup, or wait where `--warmup` is 0. Drawing parameters is the suite's own work, not the
//!   database's: the window goes on, and `ops_per_s` is the runs over the time the clients left the
//!   database to work in it (`active_s`, a client's mean). A statement a database's dialect has no
//!   form for is recorded unsupported; one it refuses, failed, with the first error: both are
//!   findings.
//!
//! One JSON line: each statement's throughput, latency percentiles, rows and errors at each client
//! count, its longest run (`longest_ms`, warmup included: a statement that answers nothing within
//! the window says how long it took), the process's user and system CPU seconds in the window
//! (`cpu_user_s`, `cpu_sys_s`), and true OS total memory (`footprint.rs`: `total_footprint_peak_mb`
//! and `total_rss_max_mb` equal client peak for embedded targets, sum client + `--server-pids` for
//! external targets, and emit `null` when an external target omits `--server-pids`; `heap_peak_mb`
//! counts Rust's global allocator only, omitting C `malloc` and external server processes).
//!
//! Profiling: `--only name$` runs the one statement it names, `--reuse` runs on the database a run
//! left in `--dir` instead of loading again, new rows taking ids past those it holds, and
//! AMPHORA_PERF_CTL turns perf's counting on and off
//! around each measured window (`perf_ctl`), so a profile holds that window alone.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::Context as _;

use crate::suite_db::{self, Target};
use crate::{Hist, Rng, WORDS, summary};

/// A statement's parameter, whatever the database: each driver binds it in its own type.
#[derive(Clone, Debug)]
pub enum P {
    I(i64),
    F(f64),
    T(String),
    B(Vec<u8>),
    Z(bool),
    N,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Dialect {
    /// Amphora (SQLite dialect), Turso and SQLite.
    Sqlite,
    /// Amphora's in-process PostgreSQL dialect (`PostgresDialect`).
    AmphoraPostgres,
    /// PostgreSQL, OrioleDB and CedarDB.
    Postgres,
    MySql,
    ClickHouse,
    /// Bundled DuckDB 1.x.
    DuckDb,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Read,
    Write,
}

/// The items a run loads, unless `--items` says.
const ITEMS: i64 = 200_000;

/// The data's size, and the id the next inserted row takes.
pub struct Shape {
    pub items: i64,
    pub owners: i64,
    pub regions: i64,
    pub next: AtomicI64,
}

/// The number `target` answers `sql` with, none for no row or a null.
fn one_number(target: &dyn Target, sql: &str) -> anyhow::Result<Option<i64>> {
    let rows = target.session()?.answer(&[sql.to_owned()], &[vec![]])?;
    let number = rows.first().and_then(|row| row.first()?.as_deref());
    Ok(number.map(str::parse).transpose()?)
}

impl Shape {
    fn new(items: i64) -> Self {
        Self {
            items,
            owners: (items / 50).max(1),
            regions: 20,
            next: AtomicI64::new(items + 1),
        }
    }

    /// The shape of the database a run left `target`, as that run loaded it ([`load_all`]): reads draw
    /// the rows that load wrote, and no others. Refused where `asked` (`--items`) is another, or where
    /// the database doesn't say.
    fn left_in(target: &dyn Target, asked: Option<i64>) -> anyhow::Result<Self> {
        let items = one_number(target, "SELECT items FROM suite_shape")
            .context("--reuse: the database doesn't say how many items it was loaded with")?
            .context("--reuse: the database's load did not finish")?;
        if let Some(asked) = asked {
            anyhow::ensure!(
                asked == items,
                "--reuse: the database was loaded with --items {items}, not {asked}"
            );
        }
        let shape = Self::new(items);
        shape.take_ids_past(target)?;
        Ok(shape)
    }

    /// Gives the rows inserted from now on ids past the newest `target` holds: a run on the database
    /// another left writes beside that one's rows. Answers that newest id, 0 where there is no row.
    fn take_ids_past(&self, target: &dyn Target) -> anyhow::Result<i64> {
        let newest = one_number(target, "SELECT max(id) FROM items")
            .context("reading the newest id of the database to reuse")?
            .unwrap_or(0);
        let next = newest
            .checked_add(1)
            .with_context(|| format!("no id is left past the database's newest, {newest}"))?;
        self.next.fetch_max(next, Ordering::Relaxed);
        Ok(newest)
    }

    /// The first of the next `rows` ids, which are the caller's alone.
    fn take_ids(&self, rows: i64) -> anyhow::Result<i64> {
        self.next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(rows)
            })
            .map_err(|next| anyhow::anyhow!("no {rows} ids are left from {next}"))
    }

    /// An id the load wrote.
    fn id(&self, rng: &mut Rng) -> i64 {
        1 + (rng.next() % (self.items.max(1) as u64)) as i64
    }

    /// The first id of a range of `len` ids the load wrote.
    fn range(&self, rng: &mut Rng, len: i64) -> i64 {
        1 + (rng.next() % ((self.items - len).max(1) as u64)) as i64
    }

    /// The ids client `c` of `n` writes: a slice of its own, so no two clients write a row at once
    /// (contention is its own question, not this suite's).
    fn slice(&self, c: usize, n: usize) -> (i64, i64) {
        let n = n.max(1) as i64;
        let per = (self.items / n).max(1);
        let first = 1 + per * (c as i64 % n);
        (first, first + per - 1)
    }

    /// An id of client `c`'s slice, and the first of `len` there.
    fn own(&self, rng: &mut Rng, c: (usize, usize)) -> i64 {
        let (first, last) = self.slice(c.0, c.1);
        first + (rng.next() % ((last - first + 1).max(1) as u64)) as i64
    }

    fn own_range(&self, rng: &mut Rng, c: (usize, usize), len: i64) -> i64 {
        let (first, last) = self.slice(c.0, c.1);
        first + (rng.next() % ((last - first + 1 - len).max(1) as u64)) as i64
    }
}

/// splitmix64's finalizer: a row's values from its id, the same everywhere.
pub fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

const BASE_US: i64 = 1_700_000_000_000_000;

fn k_of(id: i64) -> i64 {
    (mix(id as u64) >> 1) as i64
}

fn name_of(id: i64) -> String {
    format!(
        "{}-{:06x}",
        WORDS[(mix(id as u64 ^ 0x6666) % WORDS.len() as u64) as usize],
        mix(id as u64 ^ 0x7777) & 0xff_ffff
    )
}

/// A row of `items`, its columns in `ITEM_COLUMNS`' order.
pub fn item_params(id: i64, owners: i64) -> Vec<P> {
    let m = |salt: u64| mix(id as u64 ^ salt);
    let mut body = String::with_capacity(420);
    let mut w = m(0xaaaa);
    // One row in a thousand says the rare word a substring search looks for.
    if m(0xbbbb) % 1000 == 0 {
        body.push_str("zephyr ");
    }
    while body.len() < 400 {
        w = mix(w);
        body.push_str(WORDS[(w % WORDS.len() as u64) as usize]);
        body.push(' ');
    }
    let mut data = Vec::with_capacity(64);
    let mut d = m(0xcccc);
    while data.len() < 64 {
        d = mix(d);
        data.extend_from_slice(&d.to_le_bytes());
    }
    let qty = (m(0x4444) % 100) as i64;
    let doc = format!(
        r#"{{"a":{},"b":"{}","c":[{},{},{}]}}"#,
        qty,
        WORDS[(m(0xdddd) % WORDS.len() as u64) as usize],
        m(1) % 10,
        m(2) % 10,
        m(3) % 10
    );
    vec![
        P::I(id),
        P::I(k_of(id)),
        P::I((m(0x1111) % 100) as i64),
        P::I((m(0x2222) % owners.max(1) as u64) as i64 + 1),
        P::F((m(0x3333) % 1_000_000) as f64 / 100.0),
        P::I(qty),
        P::Z(m(0x5555) & 1 == 1),
        P::I(BASE_US + id * 1_000_000),
        P::T(name_of(id)),
        P::T(body),
        P::B(data),
        P::T(doc),
        if m(0x8888) & 1 == 0 {
            P::N
        } else {
            P::T(WORDS[(m(0x9999) % WORDS.len() as u64) as usize].to_owned())
        },
    ]
}

const ITEM_COLUMNS: &str =
    "id, k, grp, owner, price, qty, flag, created, name, body, data, doc, note";

fn owner_params(id: i64, regions: i64) -> Vec<P> {
    vec![
        P::I(id),
        P::T(format!("owner-{id}")),
        P::I((mix(id as u64 ^ 0x1234) % regions as u64) as i64 + 1),
        P::F((mix(id as u64 ^ 0x4321) % 10_000) as f64 / 100.0),
    ]
}

fn region_params(id: i64) -> Vec<P> {
    vec![P::I(id), P::T(format!("region-{id}"))]
}

/// The tables, in `d`'s dialect.
pub fn tables(d: Dialect, cedar: bool) -> Vec<String> {
    let c = if cedar { "" } else { " COLLATE \"C\"" };
    match d {
        Dialect::Sqlite => vec![
            "CREATE TABLE regions (id INTEGER PRIMARY KEY, name TEXT NOT NULL)".into(),
            "CREATE TABLE owners (id INTEGER PRIMARY KEY, name TEXT NOT NULL, region INTEGER NOT NULL, score REAL NOT NULL)".into(),
            "CREATE TABLE items (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, grp INTEGER NOT NULL, owner INTEGER NOT NULL, price REAL NOT NULL, qty INTEGER NOT NULL, flag INTEGER NOT NULL, created INTEGER NOT NULL, name TEXT NOT NULL, body TEXT NOT NULL, data BLOB NOT NULL, doc TEXT NOT NULL, note TEXT)".into(),
        ],
        Dialect::AmphoraPostgres => vec![
            "CREATE TABLE regions (id BIGINT PRIMARY KEY, name TEXT NOT NULL)".into(),
            "CREATE TABLE owners (id BIGINT PRIMARY KEY, name TEXT NOT NULL, region BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL)".into(),
            "CREATE TABLE items (id BIGINT PRIMARY KEY, k BIGINT NOT NULL, grp BIGINT NOT NULL, owner BIGINT NOT NULL, price DOUBLE PRECISION NOT NULL, qty BIGINT NOT NULL, flag BOOLEAN NOT NULL, created BIGINT NOT NULL, name TEXT NOT NULL, body TEXT NOT NULL, data BYTEA NOT NULL, doc JSONB NOT NULL, note TEXT)".into(),
        ],
        Dialect::Postgres => vec![
            format!("CREATE TABLE regions (id BIGINT PRIMARY KEY, name TEXT{c} NOT NULL)"),
            format!("CREATE TABLE owners (id BIGINT PRIMARY KEY, name TEXT{c} NOT NULL, region BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL)"),
            format!("CREATE TABLE items (id BIGINT PRIMARY KEY, k BIGINT NOT NULL, grp BIGINT NOT NULL, owner BIGINT NOT NULL, price DOUBLE PRECISION NOT NULL, qty BIGINT NOT NULL, flag BOOLEAN NOT NULL, created BIGINT NOT NULL, name TEXT{c} NOT NULL, body TEXT{c} NOT NULL, data BYTEA NOT NULL, doc JSONB NOT NULL, note TEXT{c})"),
        ],
        Dialect::MySql => {
            let tail = " ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin";
            vec![
                format!("CREATE TABLE regions (id BIGINT PRIMARY KEY, name VARCHAR(64) NOT NULL){tail}"),
                format!("CREATE TABLE owners (id BIGINT PRIMARY KEY, name VARCHAR(64) NOT NULL, region BIGINT NOT NULL, score DOUBLE NOT NULL){tail}"),
                format!("CREATE TABLE items (id BIGINT PRIMARY KEY, k BIGINT NOT NULL, grp BIGINT NOT NULL, owner BIGINT NOT NULL, price DOUBLE NOT NULL, qty BIGINT NOT NULL, flag BOOLEAN NOT NULL, created BIGINT NOT NULL, name VARCHAR(64) NOT NULL, body TEXT NOT NULL, data VARBINARY(64) NOT NULL, doc JSON NOT NULL, note VARCHAR(64)){tail}"),
            ]
        }
        Dialect::ClickHouse => vec![
            "CREATE TABLE regions (id Int64, name String) ENGINE = MergeTree ORDER BY id".into(),
            "CREATE TABLE owners (id Int64, name String, region Int64, score Float64) ENGINE = MergeTree ORDER BY id".into(),
            "CREATE TABLE items (id Int64, k Int64, grp Int64, owner Int64, price Float64, qty Int64, flag Bool, created Int64, name String, body String, data String, doc String, note Nullable(String)) ENGINE = MergeTree ORDER BY id".into(),
        ],
        Dialect::DuckDb => vec![
            "CREATE TABLE regions (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL)".into(),
            "CREATE TABLE owners (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, region BIGINT NOT NULL, score DOUBLE NOT NULL)".into(),
            "CREATE TABLE items (id BIGINT PRIMARY KEY, k BIGINT NOT NULL, grp BIGINT NOT NULL, owner BIGINT NOT NULL, price DOUBLE NOT NULL, qty BIGINT NOT NULL, flag BOOLEAN NOT NULL, created BIGINT NOT NULL, name VARCHAR NOT NULL, body VARCHAR NOT NULL, data BLOB NOT NULL, doc VARCHAR NOT NULL, note VARCHAR)".into(),
        ],
    }
}

/// The secondary indexes, made after the load, then the planner's statistics. ClickHouse has no
/// secondary B-trees: its tables are ordered by id alone.
pub fn indexes(d: Dialect) -> Vec<String> {
    let mut s: Vec<String> = match d {
        Dialect::ClickHouse => return vec![],
        Dialect::MySql => vec![
            "ALTER TABLE items ADD INDEX items_k (k), ADD INDEX items_name (name), ADD INDEX items_grp_created (grp, created), ADD INDEX items_owner (owner)".into(),
            "ALTER TABLE owners ADD INDEX owners_region (region)".into(),
        ],
        _ => vec![
            "CREATE INDEX items_k ON items (k)".into(),
            "CREATE INDEX items_name ON items (name)".into(),
            "CREATE INDEX items_grp_created ON items (grp, created)".into(),
            "CREATE INDEX items_owner ON items (owner)".into(),
            "CREATE INDEX owners_region ON owners (region)".into(),
        ],
    };
    s.extend(match d {
        Dialect::Sqlite | Dialect::AmphoraPostgres | Dialect::DuckDb => vec!["ANALYZE".to_owned()],
        Dialect::Postgres => vec!["VACUUM ANALYZE".to_owned()],
        Dialect::MySql => vec!["ANALYZE TABLE items, owners, regions".to_owned()],
        Dialect::ClickHouse => vec![],
    });
    s
}

/// A row's placeholders in `items`' column order: PostgreSQL takes the document as text, cast.
fn item_values(d: Dialect) -> &'static str {
    match d {
        Dialect::Postgres => "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?::text::jsonb, ?)",
        _ => "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    }
}

fn insert_items(d: Dialect, rows: usize) -> String {
    format!(
        "INSERT INTO items ({ITEM_COLUMNS}) VALUES {}",
        vec![item_values(d); rows].join(", ")
    )
}

/// The load, a batch of rows a statement and many to a transaction, each transaction handed to
/// `each` as it is made (so the harness never holds the whole load): (statement, its parameters).
pub fn load(
    d: Dialect,
    shape: &Shape,
    batch: usize,
    mut each: impl FnMut(Vec<(String, Vec<P>)>) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let mut txn = Vec::new();
    let regions: Vec<P> = (1..=shape.regions).flat_map(region_params).collect();
    txn.push((
        format!(
            "INSERT INTO regions (id, name) VALUES {}",
            vec!["(?, ?)"; shape.regions as usize].join(", ")
        ),
        regions,
    ));
    let mut id = 1;
    while id <= shape.owners {
        let last = (id + batch as i64 - 1).min(shape.owners);
        let params: Vec<P> = (id..=last)
            .flat_map(|i| owner_params(i, shape.regions))
            .collect();
        txn.push((
            format!(
                "INSERT INTO owners (id, name, region, score) VALUES {}",
                vec!["(?, ?, ?, ?)"; (last - id + 1) as usize].join(", ")
            ),
            params,
        ));
        id = last + 1;
    }
    each(std::mem::take(&mut txn))?;
    let mut id = 1;
    while id <= shape.items {
        let last = (id + batch as i64 - 1).min(shape.items);
        let params: Vec<P> = (id..=last)
            .flat_map(|i| item_params(i, shape.owners))
            .collect();
        txn.push((insert_items(d, (last - id + 1) as usize), params));
        if txn.len() >= 50 {
            each(std::mem::take(&mut txn))?;
        }
        id = last + 1;
    }
    if !txn.is_empty() {
        each(txn)?;
    }
    Ok(())
}

/// Forgets the process's memory high-water marks (Linux's `clear_refs` 5 resets VmHWM; the heap's
/// peak starts again from what it holds now): what the runs hold, not the load the harness made.
fn forget_peaks() {
    let _ = std::fs::write("/proc/self/clear_refs", "5");
    crate::HEAP_PEAK.store(crate::HEAP.load(Ordering::Relaxed), Ordering::Relaxed);
}

/// A statement of the suite: its name, whether it writes, and what it exercises.
pub struct Op {
    pub name: &'static str,
    pub kind: Kind,
    pub what: &'static str,
}

const fn r(name: &'static str, what: &'static str) -> Op {
    Op {
        name,
        kind: Kind::Read,
        what,
    }
}

const fn w(name: &'static str, what: &'static str) -> Op {
    Op {
        name,
        kind: Kind::Write,
        what,
    }
}

/// Every statement of the suite, reads first.
pub const OPS: &[Op] = &[
    r("point_pk", "a row by primary key, every column"),
    r("point_pk_one_column", "one column of a row by primary key"),
    r("point_secondary", "rows by a secondary integer index"),
    r("point_text", "rows by an indexed text column"),
    r("in_list_10", "ten rows by primary key in an IN list"),
    r("range_pk_100", "a hundred rows by a primary-key range"),
    r(
        "range_secondary_100",
        "about a hundred rows by a secondary-index range",
    ),
    r(
        "filter_multi_column",
        "an indexed equality, a range and a boolean, LIMIT",
    ),
    r(
        "filter_no_index",
        "COUNT(*) of a filter no index serves: a whole scan",
    ),
    r("filter_is_null", "an indexed equality and IS NULL, LIMIT"),
    r(
        "like_prefix",
        "a case-sensitive prefix match on an indexed text column: LIKE, GLOB where LIKE ignores case",
    ),
    r("like_substring", "LIKE '%word%' on long text: a whole scan"),
    r(
        "order_by_index",
        "ORDER BY an index's second column, DESC, LIMIT 20",
    ),
    r(
        "order_by_sort",
        "ORDER BY an unindexed column, LIMIT 20: a sort",
    ),
    r("offset_deep", "LIMIT 20 OFFSET up to the table's size"),
    r(
        "count_range",
        "COUNT(*) over a range of a timestamp: 10,000 rows",
    ),
    r("aggregates_range", "SUM, AVG, MIN, MAX over 1,000 rows"),
    r("group_by_range", "GROUP BY over 10,000 rows"),
    r(
        "group_by_having",
        "GROUP BY, HAVING, ORDER BY the count, LIMIT",
    ),
    r("distinct_range", "DISTINCT over 10,000 rows"),
    r(
        "count_distinct",
        "COUNT(DISTINCT) within an indexed equality",
    ),
    r("join_pk", "20 rows joined to another table by its key"),
    r(
        "join_group",
        "a join filtered on the other table, grouped and ordered",
    ),
    r("join_three", "three tables joined over 1,000 rows, grouped"),
    r(
        "left_join_anti",
        "LEFT JOIN ... IS NULL: rows with no match",
    ),
    r("subquery_in", "IN (SELECT ...) beside an indexed equality"),
    r("exists_subquery", "EXISTS (SELECT ...) correlated"),
    r(
        "group_correlated",
        "a correlated subquery in a grouped query's output",
    ),
    r(
        "group_correlated_row",
        "a correlated subquery no join replaces, in a grouped query's output",
    ),
    r("cte", "WITH ... a grouped CTE joined and ordered"),
    r("union_all", "UNION ALL of two index lookups"),
    r("case_aggregate", "SUM(CASE ...) over 1,000 rows"),
    r(
        "window_row_number",
        "ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...) over 1,000 rows",
    ),
    r("string_functions", "UPPER, LENGTH, SUBSTR over 100 rows"),
    r(
        "date_bucket",
        "rows counted by month from a timestamp, 10,000 rows",
    ),
    r("json_field", "a JSON document's field, by primary key"),
    r("json_filter", "rows filtered on a JSON document's field"),
    r("blob_read", "a 64-byte blob by primary key"),
    r("text_read", "400 bytes of text by primary key"),
    r("table_group_by", "GROUP BY over the whole table"),
    r("table_count", "COUNT(*) of the whole table"),
    w("insert_one", "one row, every type"),
    w("insert_batch_100", "a hundred rows in one statement"),
    w("update_plain", "a real and an integer of a row by key"),
    w("update_indexed", "an indexed column of a row by key"),
    w("update_text", "400 bytes of text of a row by key"),
    w("update_json", "a JSON document of a row by key"),
    w("update_range", "a boolean of ten rows by a key range"),
    w(
        "upsert",
        "INSERT ... ON CONFLICT DO UPDATE on an existing key",
    ),
    w(
        "delete_insert",
        "a row deleted by key and put back, one transaction",
    ),
    w(
        "delete_range_insert",
        "ten rows deleted by range and put back, one transaction",
    ),
    w(
        "txn_read_write",
        "a transaction that reads two rows, updates them and inserts one",
    ),
];

/// `sql` (SQLite's `?` placeholders) in `d`'s: PostgreSQL's `$n`.
pub fn placeholders(d: Dialect, sql: &str) -> String {
    if d != Dialect::Postgres {
        return sql.to_owned();
    }
    let mut out = String::with_capacity(sql.len() + 16);
    let (mut n, mut quoted) = (0, false);
    for ch in sql.chars() {
        match ch {
            '\'' => {
                quoted = !quoted;
                out.push(ch);
            }
            '?' if !quoted => {
                n += 1;
                out.push_str(&format!("${n}"));
            }
            _ => out.push(ch),
        }
    }
    out
}

/// A JSON document's field as an integer and as text, in `d`'s dialect.
fn json_int(d: Dialect, field: &str) -> String {
    match d {
        Dialect::Sqlite => format!("json_extract(doc, '$.{field}')"),
        Dialect::AmphoraPostgres => format!("CAST(doc->>'{field}' AS BIGINT)"),
        Dialect::Postgres => format!("(doc->>'{field}')::bigint"),
        Dialect::MySql => format!("CAST(JSON_EXTRACT(doc, '$.{field}') AS SIGNED)"),
        Dialect::ClickHouse => format!("JSONExtractInt(doc, '{field}')"),
        Dialect::DuckDb => format!("CAST(json_extract(doc, '$.{field}') AS BIGINT)"),
    }
}

fn json_text(d: Dialect, field: &str) -> String {
    match d {
        Dialect::Sqlite => format!("json_extract(doc, '$.{field}')"),
        Dialect::AmphoraPostgres | Dialect::Postgres => format!("doc->>'{field}'"),
        Dialect::MySql => format!("JSON_UNQUOTE(JSON_EXTRACT(doc, '$.{field}'))"),
        Dialect::ClickHouse => format!("JSONExtractString(doc, '{field}')"),
        Dialect::DuckDb => format!("json_extract_string(doc, '$.{field}')"),
    }
}

/// The statements of `op`, in `d`'s dialect (None: the dialect has no form for it).
pub fn statements(op: &str, d: Dialect) -> Option<Vec<String>> {
    use Dialect::*;
    let ch = d == ClickHouse;
    let substr = if ch { "substring" } else { "SUBSTR" };
    let month = match d {
        Sqlite | AmphoraPostgres => "strftime('%Y-%m', created / 1000000, 'unixepoch')",
        Postgres => "to_char(to_timestamp(created / 1000000.0), 'YYYY-MM')",
        MySql => "DATE_FORMAT(FROM_UNIXTIME(created DIV 1000000), '%Y-%m')",
        ClickHouse => "formatDateTime(toDateTime(intDiv(created, 1000000)), '%Y-%m')",
        DuckDb => "strftime(make_timestamp(created), '%Y-%m')",
    };
    let one = |s: String| Some(vec![s]);
    let s = match op {
        "point_pk" => format!("SELECT {ITEM_COLUMNS} FROM items WHERE id = ?"),
        "point_pk_one_column" => "SELECT price FROM items WHERE id = ?".into(),
        "point_secondary" => "SELECT id, price, name FROM items WHERE k = ?".into(),
        "point_text" => "SELECT id, price FROM items WHERE name = ?".into(),
        "in_list_10" => "SELECT id, price FROM items WHERE id IN (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)".into(),
        "range_pk_100" => "SELECT id, price, qty FROM items WHERE id BETWEEN ? AND ?".into(),
        "range_secondary_100" => "SELECT id, k FROM items WHERE k BETWEEN ? AND ?".into(),
        "filter_multi_column" => "SELECT id, price FROM items WHERE grp = ? AND price > ? AND flag LIMIT 100".into(),
        "filter_no_index" => "SELECT COUNT(*) FROM items WHERE qty = ? AND price < ?".into(),
        "filter_is_null" => "SELECT id FROM items WHERE grp = ? AND note IS NULL LIMIT 100".into(),
        // LIKE ignores case in SQLite's dialect, the others' (binary collations) heed it: GLOB is
        // the same match there.
        "like_prefix" if matches!(d, Dialect::Sqlite | Dialect::AmphoraPostgres) => "SELECT id, name FROM items WHERE name GLOB ? LIMIT 50".into(),
        "like_prefix" => "SELECT id, name FROM items WHERE name LIKE ? LIMIT 50".into(),
        "like_substring" => "SELECT id FROM items WHERE body LIKE ? LIMIT 20".into(),
        "order_by_index" => "SELECT id, price, created FROM items WHERE grp = ? ORDER BY created DESC LIMIT 20".into(),
        "order_by_sort" => "SELECT id, price FROM items WHERE grp = ? ORDER BY price DESC LIMIT 20".into(),
        "offset_deep" => "SELECT id, name FROM items ORDER BY id LIMIT 20 OFFSET ?".into(),
        "count_range" => "SELECT COUNT(*) FROM items WHERE created BETWEEN ? AND ?".into(),
        "aggregates_range" => "SELECT SUM(price), AVG(qty), MIN(created), MAX(created) FROM items WHERE id BETWEEN ? AND ?".into(),
        "group_by_range" => "SELECT grp, COUNT(*), SUM(price) FROM items WHERE id BETWEEN ? AND ? GROUP BY grp".into(),
        "group_by_having" => "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > 1 ORDER BY COUNT(*) DESC LIMIT 10".into(),
        "distinct_range" => "SELECT DISTINCT grp FROM items WHERE id BETWEEN ? AND ? ORDER BY grp".into(),
        "count_distinct" => "SELECT COUNT(DISTINCT owner) FROM items WHERE grp = ?".into(),
        "join_pk" => "SELECT i.id, i.price, o.name FROM items i JOIN owners o ON o.id = i.owner WHERE i.id BETWEEN ? AND ?".into(),
        "join_group" => "SELECT o.name, COUNT(*), SUM(i.price) FROM owners o JOIN items i ON i.owner = o.id WHERE o.region = ? GROUP BY o.name ORDER BY COUNT(*) DESC LIMIT 10".into(),
        "join_three" => "SELECT r.name, COUNT(*), AVG(i.price) FROM items i JOIN owners o ON o.id = i.owner JOIN regions r ON r.id = o.region WHERE i.id BETWEEN ? AND ? GROUP BY r.name".into(),
        "left_join_anti" => "SELECT o.id FROM owners o LEFT JOIN items i ON i.owner = o.id AND i.grp = ? WHERE o.region = ? AND i.id IS NULL LIMIT 20".into(),
        "subquery_in" => "SELECT id, price FROM items WHERE grp = ? AND owner IN (SELECT id FROM owners WHERE region = ?) LIMIT 50".into(),
        "exists_subquery" => "SELECT o.id, o.name FROM owners o WHERE o.region = ? AND EXISTS (SELECT 1 FROM items i WHERE i.owner = o.id AND i.qty > ?) LIMIT 20".into(),
        "group_correlated" if !ch => "SELECT o.region, count(*), (SELECT count(*) FROM items i WHERE i.grp = o.region) FROM owners o WHERE o.region = ? GROUP BY o.region".into(),
        "group_correlated_row" if !ch => "SELECT o.region, count(*), (SELECT i.price FROM items i WHERE i.grp = o.region ORDER BY i.created DESC LIMIT 1) FROM owners o WHERE o.region = ? GROUP BY o.region".into(),
        "cte" => "WITH t AS (SELECT owner, SUM(price) AS s FROM items WHERE grp = ? GROUP BY owner) SELECT o.name, t.s FROM t JOIN owners o ON o.id = t.owner ORDER BY t.s DESC LIMIT 5".into(),
        "union_all" => "SELECT id FROM items WHERE k = ? UNION ALL SELECT id FROM items WHERE name = ?".into(),
        "case_aggregate" => "SELECT SUM(CASE WHEN flag THEN price ELSE 0 END), SUM(CASE WHEN qty > 50 THEN 1 ELSE 0 END) FROM items WHERE id BETWEEN ? AND ?".into(),
        "window_row_number" => "SELECT id, price, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY price DESC) FROM items WHERE id BETWEEN ? AND ?".into(),
        "string_functions" => format!("SELECT UPPER(name), LENGTH(body), {substr}(name, 1, 3) FROM items WHERE id BETWEEN ? AND ?"),
        "date_bucket" => format!("SELECT {month} AS m, COUNT(*) FROM items WHERE id BETWEEN ? AND ? GROUP BY m ORDER BY m"),
        "json_field" => format!("SELECT {} FROM items WHERE id = ?", json_text(d, "b")),
        "json_filter" => format!("SELECT id FROM items WHERE grp = ? AND {} = ? LIMIT 20", json_int(d, "a")),
        "blob_read" => "SELECT data FROM items WHERE id = ?".into(),
        "text_read" => "SELECT body FROM items WHERE id = ?".into(),
        "table_group_by" => "SELECT grp, COUNT(*), AVG(price), MAX(qty) FROM items GROUP BY grp".into(),
        "table_count" => "SELECT COUNT(*) FROM items".into(),
        "insert_one" => insert_items(d, 1),
        "insert_batch_100" => insert_items(d, 100),
        "update_plain" if !ch => "UPDATE items SET price = ?, qty = qty + 1 WHERE id = ?".into(),
        "update_indexed" if !ch => "UPDATE items SET k = ? WHERE id = ?".into(),
        "update_text" if !ch => "UPDATE items SET body = ? WHERE id = ?".into(),
        "update_json" if !ch => match d {
            Postgres => "UPDATE items SET doc = ?::text::jsonb WHERE id = ?".into(),
            _ => "UPDATE items SET doc = ? WHERE id = ?".into(),
        },
        "update_range" if !ch => "UPDATE items SET flag = NOT flag WHERE id BETWEEN ? AND ?".into(),
        "upsert" => match d {
            Sqlite | AmphoraPostgres | Postgres | DuckDb => format!("{} ON CONFLICT (id) DO UPDATE SET price = excluded.price, qty = excluded.qty", insert_items(d, 1)),
            MySql => format!("{} AS new ON DUPLICATE KEY UPDATE price = new.price, qty = new.qty", insert_items(d, 1)),
            ClickHouse => return None,
        },
        "delete_insert" if !ch => return Some(vec!["DELETE FROM items WHERE id = ?".into(), insert_items(d, 1)]),
        "delete_range_insert" if !ch => return Some(vec!["DELETE FROM items WHERE id BETWEEN ? AND ?".into(), insert_items(d, 10)]),
        "txn_read_write" if !ch => {
            return Some(vec![
                "SELECT qty FROM items WHERE id = ?".into(),
                "UPDATE items SET qty = qty + 1 WHERE id = ?".into(),
                "SELECT price FROM items WHERE id = ?".into(),
                "UPDATE items SET price = price + 0.01 WHERE id = ?".into(),
                insert_items(d, 1),
            ])
        }
        _ => return None,
    };
    one(s)
}

/// The parameters of each of `op`'s statements, drawn for one run of it by client `c.0` of `c.1`:
/// reads anywhere in the table, writes in the client's own slice of it. Refused for a row that no id
/// is left for.
pub fn params(
    op: &str,
    rng: &mut Rng,
    shape: &Shape,
    c: (usize, usize),
    d: Dialect,
) -> anyhow::Result<Vec<Vec<P>>> {
    let write = OPS.iter().any(|o| o.name == op && o.kind == Kind::Write);
    let id = if write {
        shape.own(rng, c)
    } else {
        shape.id(rng)
    };
    let grp = || P::I((mix(id as u64 ^ 0x1111) % 100) as i64);
    let region = (rng.next() % shape.regions as u64) as i64 + 1;
    let word = WORDS[(rng.next() % WORDS.len() as u64) as usize];
    // A secondary range wide enough for about a hundred of the table's keys.
    let k_span = (((i64::MAX as f64) / shape.items.max(1) as f64) * 100.0) as i64;
    let one = |p: Vec<P>| vec![p];
    Ok(match op {
        "point_pk" | "point_pk_one_column" | "json_field" | "blob_read" | "text_read" => {
            one(vec![P::I(id)])
        }
        "point_secondary" => one(vec![P::I(k_of(id))]),
        "point_text" => one(vec![P::T(name_of(id))]),
        "in_list_10" => one((0..10).map(|_| P::I(shape.id(rng))).collect()),
        "range_pk_100" => {
            let a = shape.range(rng, 100);
            one(vec![P::I(a), P::I(a + 99)])
        }
        "range_secondary_100" => {
            let a = k_of(id);
            one(vec![P::I(a), P::I(a.saturating_add(k_span))])
        }
        "filter_multi_column" => one(vec![grp(), P::F((rng.next() % 10_000) as f64)]),
        "filter_no_index" => one(vec![
            P::I((rng.next() % 100) as i64),
            P::F((rng.next() % 1000) as f64),
        ]),
        "filter_is_null" | "order_by_index" | "order_by_sort" | "count_distinct" | "cte"
        | "group_by_having" => one(vec![grp()]),
        "like_prefix" => {
            let wildcard = if matches!(d, Dialect::Sqlite | Dialect::AmphoraPostgres) {
                '*'
            } else {
                '%'
            };
            one(vec![P::T(format!(
                "{word}-{:x}{wildcard}",
                rng.next() % 16
            ))])
        }
        "like_substring" => one(vec![P::T("%zephyr%".into())]),
        "offset_deep" => one(vec![P::I(shape.range(rng, 20) - 1)]),
        "count_range" => {
            let a = shape.range(rng, 10_000);
            one(vec![
                P::I(BASE_US + a * 1_000_000),
                P::I(BASE_US + (a + 9_999) * 1_000_000),
            ])
        }
        "aggregates_range" | "join_three" | "case_aggregate" | "window_row_number" => {
            let a = shape.range(rng, 1000);
            one(vec![P::I(a), P::I(a + 999)])
        }
        "group_by_range" | "distinct_range" | "date_bucket" => {
            let a = shape.range(rng, 10_000);
            one(vec![P::I(a), P::I(a + 9_999)])
        }
        "join_pk" => {
            let a = shape.range(rng, 20);
            one(vec![P::I(a), P::I(a + 19)])
        }
        "string_functions" => {
            let a = shape.range(rng, 100);
            one(vec![P::I(a), P::I(a + 99)])
        }
        "join_group" => one(vec![P::I(region)]),
        "left_join_anti" | "subquery_in" => one(vec![grp(), P::I(region)]),
        "exists_subquery" => one(vec![P::I(region), P::I(90 + (rng.next() % 10) as i64)]),
        "group_correlated" | "group_correlated_row" => one(vec![P::I(region)]),
        "union_all" => one(vec![P::I(k_of(id)), P::T(name_of(shape.id(rng)))]),
        "json_filter" => one(vec![grp(), P::I((rng.next() % 100) as i64)]),
        "table_group_by" | "table_count" => one(vec![]),
        "insert_one" => one(item_params(shape.take_ids(1)?, shape.owners)),
        "insert_batch_100" => {
            let first = shape.take_ids(100)?;
            one((first..first + 100)
                .flat_map(|i| item_params(i, shape.owners))
                .collect())
        }
        "update_plain" => one(vec![
            P::F((rng.next() % 1_000_000) as f64 / 100.0),
            P::I(id),
        ]),
        "update_indexed" => one(vec![P::I((rng.next() >> 1) as i64), P::I(id)]),
        "update_text" => {
            let mut p = item_params(id, shape.owners);
            let body = std::mem::replace(&mut p[9], P::N);
            one(vec![
                match body {
                    P::T(mut b) => {
                        b.insert_str(0, word);
                        b.truncate(400);
                        P::T(b)
                    }
                    other => other,
                },
                P::I(id),
            ])
        }
        "update_json" => one(vec![
            P::T(format!(
                r#"{{"a":{},"b":"{word}","c":[{}]}}"#,
                rng.next() % 100,
                rng.next() % 10
            )),
            P::I(id),
        ]),
        "update_range" => {
            let a = shape.own_range(rng, c, 10);
            one(vec![P::I(a), P::I(a + 9)])
        }
        "upsert" => {
            let mut p = item_params(id, shape.owners);
            p[4] = P::F((rng.next() % 1_000_000) as f64 / 100.0);
            one(p)
        }
        "delete_insert" => vec![vec![P::I(id)], item_params(id, shape.owners)],
        "delete_range_insert" => {
            let a = shape.own_range(rng, c, 10);
            vec![
                vec![P::I(a), P::I(a + 9)],
                (a..a + 10)
                    .flat_map(|i| item_params(i, shape.owners))
                    .collect(),
            ]
        }
        "txn_read_write" => {
            let b = shape.own(rng, c);
            vec![
                vec![P::I(id)],
                vec![P::I(id)],
                vec![P::I(b)],
                vec![P::I(b)],
                item_params(shape.take_ids(1)?, shape.owners),
            ]
        }
        _ => vec![],
    })
}

struct Opts {
    target: String,
    dir: String,
    dsn: Option<String>,
    /// The rows to load, or with `--reuse` those the database must say it was loaded with.
    items: Option<i64>,
    clients: Vec<usize>,
    seconds: f64,
    warmup: f64,
    only: Option<String>,
    /// Each statement's plan (its database's EXPLAIN) instead of timing it.
    explain: bool,
    /// The database a run left in `dir`, as that run loaded, indexed and settled it, instead of a
    /// new one: a statement profiled again without loading ten million rows again. A diagnosis,
    /// never a record (its runs follow whatever the last run's writes left).
    reuse: bool,
    /// Amphora's tables declared `COLUMNAR`: on its versioned storage they keep column copies
    /// (docs/design/columnar.md, decision 1, item 1).
    columnar: bool,
    /// `--storage`: explicit Amphora storage check (`row` or `versioned`, validated against
    /// `AMPHORA_STORAGE`).
    storage: Option<suite_db::AmphoraStorage>,
    /// `--server-pids` or `--server-tree`: server process scope whose deduplicated OS memory the
    /// report adds (`server_memory`, `total_rss_max_mb`, `total_footprint_peak_mb`).
    server_scope: Option<crate::footprint::ServerScope>,
    /// `--help` / `-h`: print usage and exit 0.
    help: bool,
}

const SUITE_HELP: &str = "\
amphora-bench --suite — comprehensive SQL statement suite

Usage:
  amphora-bench --suite --target <target> [options]

Targets:
  amphora, amphora-pg, mvcc, turso, sqlite, sqlite-tuned, duckdb,
  postgres, orioledb, cedardb, mysql, clickhouse

Options:
  --target <name>          Database target (required)
  --dir <path>             Database directory for embedded targets
  --dsn <uri>              Connection URI for external server targets
  --items <n>              Number of rows in `items` (default: 200000, or with --reuse what it was loaded with)
  --clients <c1,c2,...>    Client counts (default: 1,32)
  --seconds <f>            Measured window per op in seconds (default: 5.0)
  --warmup <f>             Warmup per op in seconds (default: 1.0)
  --only <names>           Comma-separated op prefixes (trailing '$' for exact match)
  --explain                Print EXPLAIN plans instead of timing (AMPHORA_EQP_JSON=1 for JSON)
  --reuse                  Reuse an existing loaded database in --dir
  --columnar               Declare Amphora tables COLUMNAR (requires AMPHORA_STORAGE=versioned)
  --storage <row|versioned> Verify active Amphora storage backend (AMPHORA_STORAGE)
  --server-pids <p1,p2..>  Exact external server PIDs to sample (deduplicated)
  --server-tree <p1,...>   Root server PID(s) to expand into full process tree (e.g. PG 19)
  -h, --help               Print this help and exit

Documented Amphora environment variables:
  AMPHORA_STORAGE=versioned   Enable versioned storage backend (required for --columnar)
  AMPHORA_SHARED_PAGES=<mode> Shared page pool: process (default), 0, or <pages>
  AMPHORA_WRITER_PAGES=<n>    Writer private page cache cap
  AMPHORA_READER_PAGES=<n>    Reader private page cache cap
  AMPHORA_COMMIT_ROWS=<n>     Max statements per group commit
  AMPHORA_PACK_LOG=1          Enable packed WAL format
  AMPHORA_PAGE_LOG=1          Enable page-per-frame WAL format
  AMPHORA_EQP_JSON=1          Emit EXPLAIN QUERY PLAN FORMAT=JSON with --explain
  AMPHORA_PROFILE=<prefix>    Write pprof flamegraph/profile per statement
  AMPHORA_PERF_CTL=<c,a>      Control perf counting around measured windows
";

/// Validates `--columnar` and `--storage` against the target and active Amphora storage backend.
/// Fails closed before setup if versioned storage (`AMPHORA_STORAGE=versioned`) is missing or
/// conflicts with `--storage`.
fn validate_columnar(
    target: &str,
    columnar: bool,
    storage: suite_db::AmphoraStorage,
) -> anyhow::Result<()> {
    if !columnar {
        return Ok(());
    }
    if !matches!(target, "amphora" | "amphora-pg") {
        anyhow::bail!(
            "--columnar declares Amphora's tables COLUMNAR; target {target} has no such option"
        );
    }
    if storage != suite_db::AmphoraStorage::Versioned {
        let env = amphora_engine::storage::versioned::switch::ENV;
        anyhow::bail!(
            "--columnar on target {target} requires versioned storage ({env}=versioned), \
             but active storage is \"{}\"; set {env}=versioned or omit --columnar",
            storage.as_str()
        );
    }
    Ok(())
}

fn validate_storage(
    target: &str,
    requested: Option<suite_db::AmphoraStorage>,
    active: suite_db::AmphoraStorage,
) -> anyhow::Result<()> {
    let Some(requested) = requested else {
        return Ok(());
    };
    if !matches!(target, "amphora" | "amphora-pg") {
        anyhow::bail!("--storage applies only to amphora or amphora-pg, not {target}");
    }
    if requested != active {
        let env = amphora_engine::storage::versioned::switch::ENV;
        match requested {
            suite_db::AmphoraStorage::Versioned => anyhow::bail!(
                "--storage versioned on target {target} requires {env}=versioned in the environment (active storage is \"{}\")",
                active.as_str()
            ),
            suite_db::AmphoraStorage::Row => anyhow::bail!(
                "--storage row on target {target} conflicts with {env}=versioned in the environment"
            ),
        }
    }
    Ok(())
}

fn opts() -> anyhow::Result<Opts> {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let wants_help = raw.iter().any(|a| a == "-h" || a == "--help");
    let storage = if wants_help {
        suite_db::AmphoraStorage::Row
    } else {
        suite_db::AmphoraStorage::from_env()?
    };
    parse_opts(raw, storage)
}

fn parse_opts<I>(args: I, storage: suite_db::AmphoraStorage) -> anyhow::Result<Opts>
where
    I: IntoIterator<Item = String>,
{
    let mut o = Opts {
        target: String::new(),
        dir: "/tmp/amphora-suite".into(),
        dsn: None,
        items: None,
        clients: vec![1, 32],
        seconds: 5.0,
        warmup: 1.0,
        only: None,
        explain: false,
        reuse: false,
        columnar: false,
        storage: None,
        server_scope: None,
        help: false,
    };
    let mut server_pids: Option<crate::footprint::ServerPids> = None;
    let mut server_tree: Option<crate::footprint::ServerPids> = None;
    let mut args = args.into_iter();
    while let Some(a) = args.next() {
        let mut v = || {
            args.next()
                .ok_or_else(|| anyhow::anyhow!("{a} takes a value"))
        };
        match a.as_str() {
            "--suite" => {}
            "-h" | "--help" => {
                o.help = true;
                return Ok(o);
            }
            "--target" => o.target = v()?,
            "--dir" => o.dir = v()?,
            "--dsn" => o.dsn = Some(v()?),
            "--items" => o.items = Some(v()?.parse()?),
            "--clients" => o.clients = v()?.split(',').map(str::parse).collect::<Result<_, _>>()?,
            "--seconds" => o.seconds = v()?.parse()?,
            "--warmup" => o.warmup = v()?.parse()?,
            "--only" => o.only = Some(v()?),
            "--explain" => o.explain = true,
            "--reuse" => o.reuse = true,
            "--columnar" => o.columnar = true,
            "--storage" => o.storage = Some(suite_db::AmphoraStorage::parse(&v()?)?),
            "--server-pids" => {
                server_pids = Some(crate::footprint::ServerPids::parse_flag(
                    "--server-pids",
                    &v()?,
                )?);
            }
            "--server-tree" => {
                server_tree = Some(crate::footprint::ServerPids::parse_flag(
                    "--server-tree",
                    &v()?,
                )?);
            }
            other => anyhow::bail!(
                "unknown argument {other} (the suite takes --target, --dir, --dsn, --items, --clients, --seconds, --warmup, --only, --explain, --reuse, --columnar, --storage, --server-pids, --server-tree, --help)"
            ),
        }
    }
    o.server_scope = match (server_pids, server_tree) {
        (Some(_), Some(_)) => {
            anyhow::bail!("pass either --server-pids or --server-tree, not both")
        }
        (Some(p), None) => Some(crate::footprint::ServerScope::Exact(p)),
        (None, Some(t)) => Some(crate::footprint::ServerScope::Tree(t)),
        (None, None) => None,
    };
    validate_storage(&o.target, o.storage, storage)?;
    validate_columnar(&o.target, o.columnar, storage)?;
    Ok(o)
}

/// One statement at one client count: what it did.
struct Outcome {
    hist: Hist,
    /// The runs counted a second of the time its clients left the database to work, theirs summed.
    ops_per_s: f64,
    /// The seconds of the window its clients left the database to work, their mean: all of it but
    /// what each drew parameters in.
    active_s: f64,
    rows: u64,
    errors: u64,
    error: Option<String>,
    /// Runs a database asked to be tried again (a conflict, a deadlock, a busy database), tried
    /// again as an application would: their time counts in the run's latency.
    retries: u64,
    /// The longest run, in µs, whenever it began and ended (warmup included): a statement that
    /// answers nothing within the window says how long it took.
    longest_us: u64,
    /// This process's user and system CPU seconds in the measured window ([`cpu_times`]): an
    /// embedded database's work and its clients', a server's clients' alone.
    cpu: Option<(f64, f64)>,
}

/// Whether a database's refusal asks to be tried again (serialization failures, deadlocks, write
/// conflicts, a locked database).
fn retryable(e: &anyhow::Error) -> bool {
    let s = format!("{e:#}").to_lowercase();
    [
        "could not serialize",
        "deadlock",
        "conflict with concurrent",
        "lock wait timeout",
        "database is locked",
        "busy",
        "try restarting transaction",
        "concurrently modified",
    ]
    .iter()
    .any(|m| s.contains(m))
}

/// This process's user and system CPU seconds, every thread's, ended ones too: Linux's
/// /proc/self/stat (proc(5): fields 14 and 15, in clock ticks, 100 a second on every Linux). None
/// where there is no /proc.
fn cpu_times() -> Option<(f64, f64)> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    // The command's name (field 2) is in parentheses and may hold spaces: count from after it.
    let mut fields = stat.get(stat.rfind(')')? + 1..)?.split_whitespace();
    let user: f64 = fields.nth(11)?.parse().ok()?;
    let system: f64 = fields.next()?.parse().ok()?;
    Some((user / 100.0, system / 100.0))
}

/// AMPHORA_PERF_CTL=<control fifo>,<ack fifo>: perf (`perf stat|record --control
/// fifo:<control>,<ack> --delay=-1`, started first: perf opens both ends, so neither open here
/// blocks) counts each statement's measured window and nothing else: not the load, the warmup or
/// another statement. Each command waits for perf's ack before the window goes on, and a command
/// perf never acked fails the run: its profile would not hold the window.
fn perf_ctl(cmd: &str) -> anyhow::Result<()> {
    use std::io::{Read, Write};
    let Some(spec) = std::env::var("AMPHORA_PERF_CTL").ok() else {
        return Ok(());
    };
    let (ctl, ack) = spec
        .split_once(',')
        .context("AMPHORA_PERF_CTL takes <control fifo>,<ack fifo>")?;
    let fifo = |path: &str| {
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
    };
    fifo(ctl)
        .and_then(|mut f| f.write_all(format!("{cmd}\n").as_bytes()))
        .and_then(|()| fifo(ack))
        .and_then(|mut f| f.read_exact(&mut [0u8; 4]))
        .with_context(|| format!("perf never took \"{cmd}\" (AMPHORA_PERF_CTL={spec})"))
}

/// Client `c`'s stream of draws for statement `op`, the same at every client count. Each
/// statement's clients draw from streams of their own: mix is a bijection, so no two clients' seeds
/// are equal (adding the client's number and then XORing it in made clients 0, 2, 4, ... draw the
/// same parameters, and statements whose names were as long drew the same).
fn client_rng(op: &str, c: usize) -> Rng {
    let base = op
        .bytes()
        .fold(0x2545_f491_4f6c_dd1d_u64, |h, b| mix(h ^ u64::from(b)));
    Rng(mix(base ^ mix(c as u64 + 1)) | 1)
}

fn param_json(p: &P) -> serde_json::Value {
    match p {
        P::I(i) => serde_json::json!(i),
        P::F(f) => serde_json::json!(f),
        P::T(t) => serde_json::json!(t),
        P::B(b) => serde_json::json!(suite_db::Cell::Blob(b).text()),
        P::Z(z) => serde_json::json!(z),
        P::N => serde_json::Value::Null,
    }
}

/// The answer check's answers: each read's rows, every value, for the first parameters each client
/// of the largest client count draws in its timed runs (`client_rng`), a parameter list once.
/// Taken before any write runs, so every database answers over the same rows.
fn answers(
    target: &Arc<dyn Target>,
    only: Option<&str>,
    shape: &Shape,
    clients: usize,
) -> anyhow::Result<Vec<serde_json::Value>> {
    let d = target.dialect();
    let mut session = target.session()?;
    let mut out = Vec::new();
    for op in OPS
        .iter()
        .filter(|op| op.kind == Kind::Read && selected(only, op.name))
    {
        let Some(stmts) = statements(op.name, d) else {
            continue;
        };
        let stmts: Vec<String> = stmts.iter().map(|s| placeholders(d, s)).collect();
        let mut seen = std::collections::HashSet::new();
        for c in 0..clients {
            let p = params(op.name, &mut client_rng(op.name, c), shape, (c, clients), d)?;
            let shown: Vec<Vec<serde_json::Value>> = p
                .iter()
                .map(|ps| ps.iter().map(param_json).collect())
                .collect();
            if !seen.insert(serde_json::json!(shown).to_string()) {
                continue;
            }
            let answer = match session.answer(&stmts, &p) {
                Ok(rows) => serde_json::json!({ "rows": rows }),
                Err(e) => serde_json::json!({ "error": format!("{e:#}") }),
            };
            out.push(serde_json::json!({ "op": op.name, "client": c, "sql": stmts, "params": shown, "answer": answer }));
        }
    }
    Ok(out)
}

impl Outcome {
    /// One that did nothing, for the reason given.
    fn none(error: Option<String>) -> Self {
        Self {
            hist: Hist::new(),
            ops_per_s: 0.0,
            active_s: 0.0,
            rows: 0,
            errors: 0,
            error,
            retries: 0,
            longest_us: 0,
            cpu: None,
        }
    }
}

/// How many runs of a statement of `kind` a client draws parameters for at once. Its drawing is
/// left out of its time, so how many moves no result: a read's are a page of lists. A write's are
/// one, because a draw takes ids (`Shape::next`) that a run never made would leave unused.
const fn drawn_ahead(kind: Kind) -> usize {
    match kind {
        Kind::Read => 4096 / size_of::<Vec<Vec<P>>>(),
        Kind::Write => 1,
    }
}

/// The stretch of time a statement is measured over.
#[derive(Clone, Copy)]
struct Window {
    from: Instant,
    until: Instant,
}

/// What one of a statement's clients runs: client `c.0` of `c.1`, from now until the window closes,
/// counting the runs answered within it.
struct Client<'a> {
    op: &'a Op,
    stmts: &'a [String],
    shape: &'a Shape,
    dialect: Dialect,
    c: (usize, usize),
    /// Set as the window opens.
    window: &'a OnceLock<Window>,
}

impl Client<'_> {
    /// Runs the statement on `session`, closed loop, by the clock `now`, read once a run: a run
    /// begins where the last one ended. None begins once the window closed, but a write drawn as it
    /// did, whose ids are taken: it is made, and counts nowhere.
    fn run(&self, session: &mut dyn suite_db::Session, now: impl Fn() -> Instant) -> Outcome {
        let mut out = Outcome::none(None);
        let (kind, stmts) = (self.op.kind, self.stmts);
        let mut rng = client_rng(self.op.name, self.c.0);
        let ahead = drawn_ahead(kind);
        let mut draws = Vec::with_capacity(ahead);
        let mut drawing = Duration::ZERO;
        let mut failing = 0u32;
        let closed = |at: Instant| self.window.get().is_some_and(|w| at >= w.until);
        let mut ended = now();
        'window: while !closed(ended) {
            draws.clear();
            for _ in 0..ahead {
                match params(self.op.name, &mut rng, self.shape, self.c, self.dialect) {
                    Ok(draw) => draws.push(draw),
                    Err(e) => {
                        out.errors += 1;
                        out.error.get_or_insert(format!("{e:#}"));
                        break 'window;
                    }
                }
            }
            let mut t = now();
            if let Some(w) = self.window.get() {
                drawing += t.min(w.until).saturating_duration_since(ended.max(w.from));
            }
            for p in &draws {
                if closed(t) && kind == Kind::Read {
                    break 'window;
                }
                let mut got = session.run(t, kind, stmts, p);
                for _ in 0..20 {
                    match &got {
                        Err(e) if retryable(e) => {
                            out.retries += 1;
                            got = session.run(now(), kind, stmts, p);
                        }
                        _ => break,
                    }
                }
                ended = now();
                let us = u64::try_from(ended.duration_since(t).as_micros()).unwrap_or(u64::MAX);
                out.longest_us = out.longest_us.max(us);
                match got {
                    Ok(rows) => {
                        failing = 0;
                        // A run counts where it ended: answered within the window, whenever it
                        // began. Counting runs begun in the window instead dropped every run a slow
                        // one ahead of it pushed past the warmup, and counted runs answered long
                        // after the window closed.
                        if self
                            .window
                            .get()
                            .is_some_and(|w| ended >= w.from && ended <= w.until)
                        {
                            out.hist.record(us);
                            out.rows += rows as u64;
                        }
                    }
                    Err(e) => {
                        out.errors += 1;
                        if out.error.is_none() {
                            out.error = Some(format!("{e:#}").chars().take(300).collect());
                        }
                        // A statement refused again and again isn't run for the rest of its time:
                        // its first error is the finding.
                        failing += 1;
                        if failing >= 20 {
                            break 'window;
                        }
                    }
                }
                if closed(ended) {
                    break 'window;
                }
                t = ended;
            }
        }
        let window = self.window.wait();
        let window = window.until.saturating_duration_since(window.from);
        out.active_s = window.saturating_sub(drawing).as_secs_f64();
        if out.active_s > 0.0 {
            out.ops_per_s = out.hist.n as f64 / out.active_s;
        }
        out
    }
}

/// Runs `op` from `clients` clients for the warmup and then `seconds`, each client on a session of
/// its own ([`Client::run`]). `perf` turns its counting on and off ([`perf_ctl`]): the window opens
/// once "enable" returns, however long that took.
fn run_op(
    target: &Arc<dyn Target>,
    op: &Op,
    stmts: &Arc<Vec<String>>,
    shape: &Arc<Shape>,
    clients: usize,
    (warmup, seconds): (f64, f64),
    perf: impl Fn(&str) -> anyhow::Result<()> + Sync,
) -> anyhow::Result<Outcome> {
    let warmup = Duration::from_secs_f64(warmup);
    let measured = Duration::from_secs_f64(seconds);
    let warmed = Instant::now() + warmup;
    let total = Mutex::new(Outcome::none(None));
    let opened = OnceLock::new();
    let cpu = std::thread::scope(|s| {
        // The measured window's own thread: perf on and off around it, and the process's CPU time
        // in it.
        let window = s.spawn(|| {
            let never = crate::Stop::default();
            never.wait_until(warmed);
            // An empty window turns nothing on, so perf counts nothing for it.
            let counted = !measured.is_zero();
            let counting = if counted { perf("enable") } else { Ok(()) };
            let before = cpu_times();
            let from = Instant::now();
            // Where perf counts nothing, no run is measured: the clients that wait are let go.
            let until = counting.as_ref().map_or(from, |()| from + measured);
            opened.get_or_init(|| Window { from, until });
            counting?;
            never.wait_until(until);
            let after = cpu_times();
            if counted {
                perf("disable")?;
            }
            Ok(before
                .zip(after)
                .map(|((u0, s0), (u1, s1))| (u1 - u0, s1 - s0)))
        });
        for c in 0..clients {
            let (total, opened) = (&total, &opened);
            s.spawn(move || {
                let client = Client {
                    op,
                    stmts,
                    shape,
                    dialect: target.dialect(),
                    c: (c, clients),
                    window: opened,
                };
                let mine = match target.session() {
                    Ok(mut session) => {
                        if warmup.is_zero() {
                            opened.wait();
                        }
                        client.run(session.as_mut(), Instant::now)
                    }
                    Err(e) => Outcome {
                        errors: 1,
                        active_s: seconds,
                        ..Outcome::none(Some(format!("session: {e:#}")))
                    },
                };
                if let Ok(mut t) = total.lock() {
                    t.hist.merge(&mine.hist);
                    t.ops_per_s += mine.ops_per_s;
                    t.active_s += mine.active_s / clients as f64;
                    t.rows += mine.rows;
                    t.errors += mine.errors;
                    t.retries += mine.retries;
                    t.longest_us = t.longest_us.max(mine.longest_us);
                    if t.error.is_none() {
                        t.error = mine.error;
                    }
                }
            });
        }
        window
            .join()
            .unwrap_or_else(|_| Err(anyhow::anyhow!("the measured window's thread panicked")))
    })?;
    let mut out = total
        .into_inner()
        .unwrap_or_else(|_| Outcome::none(Some("lost the run's outcome".into())));
    out.cpu = cpu;
    Ok(out)
}

/// Whether `--only` takes statement `name`: every statement without it; with it, those its
/// comma-separated names begin, or with a trailing `$` the one it names (`point_pk$`, not
/// `point_pk_one_column`).
fn selected(only: Option<&str>, name: &str) -> bool {
    only.is_none_or(|only| {
        only.split(',').any(|n| {
            n.strip_suffix('$')
                .map_or(name.starts_with(n), |exact| name == exact)
        })
    })
}

/// Makes the suite's tables, loads them, builds their indexes and settles the database: each
/// step's seconds.
fn load_all(
    target: &Arc<dyn Target>,
    d: Dialect,
    shape: &Shape,
    cedardb: bool,
    columnar: bool,
) -> anyhow::Result<(f64, f64, f64)> {
    let began = Instant::now();
    let declare = |s: String| if columnar { format!("{s} COLUMNAR") } else { s };
    target.setup(
        &tables(d, cedardb)
            .into_iter()
            .map(|s| (declare(s), vec![]))
            .collect::<Vec<_>>(),
    )?;
    // A hundred rows a statement keeps every placeholder-bound engine under its parameter limit
    // (SQLite 32,766, PostgreSQL's and MySQL's 65,535). ClickHouse makes each INSERT a part it then
    // merges, and asks for bulk inserts of at least 1,000 rows, better 10,000 to 100,000 (its
    // documentation, "Bulk inserts"): at ten million rows, a hundred a statement is 100,000 parts.
    let batch = if d == Dialect::ClickHouse {
        20_000
    } else {
        100
    };
    load(d, shape, batch, |txn| target.setup(&txn))?;
    let loaded_s = began.elapsed().as_secs_f64();
    for s in indexes(d) {
        // A statement a database refuses here (its statistics, say) is said, not fatal.
        if let Err(e) = target.setup(&[(s.clone(), vec![])]) {
            eprintln!("setup: {s}: {e:#}");
        }
    }
    let indexed_s = began.elapsed().as_secs_f64() - loaded_s;
    // Last, so that a load cut short says no shape. A server's is never reused (`suite_db::open`),
    // and its next run drops the three tables alone.
    if matches!(
        d,
        Dialect::Sqlite | Dialect::AmphoraPostgres | Dialect::DuckDb
    ) {
        target.setup(&[
            (
                "CREATE TABLE suite_shape (items BIGINT NOT NULL)".into(),
                vec![],
            ),
            (
                "INSERT INTO suite_shape (items) VALUES (?)".into(),
                vec![P::I(shape.items)],
            ),
        ])?;
    }
    let settling = Instant::now();
    target.settle()?;
    Ok((loaded_s, indexed_s, settling.elapsed().as_secs_f64()))
}

pub fn main() -> anyhow::Result<()> {
    let o = opts()?;
    if o.help {
        print!("{SUITE_HELP}");
        return Ok(());
    }
    let mut servers = o
        .server_scope
        .as_ref()
        .map(crate::footprint::Servers::start_scope)
        .transpose()?;
    let readers = o.clients.iter().copied().max().unwrap_or(1);
    let target: Arc<dyn Target> =
        suite_db::open(&o.target, &o.dir, o.dsn.as_deref(), readers, o.reuse)?;
    let d = target.dialect();
    let shape = Arc::new(if o.reuse {
        Shape::left_in(target.as_ref(), o.items)?
    } else {
        Shape::new(o.items.unwrap_or(ITEMS))
    });

    // --reuse: the database a run left, as that run loaded, indexed and settled it.
    let (loaded_s, indexed_s, settle_s) = if o.reuse {
        (0.0, 0.0, 0.0)
    } else {
        load_all(&target, d, &shape, o.target == "cedardb", o.columnar)?
    };
    target.ready()?;
    if let Some(s) = servers.as_mut() {
        s.sample();
    }
    let rss_after_load_mb = crate::footprint::rss_now_mb();
    forget_peaks();

    if o.explain {
        let mut session = target.session()?;
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let mut plans = serde_json::Map::new();
        for op in OPS {
            if !selected(o.only.as_deref(), op.name) {
                continue;
            }
            let Some(stmts) = statements(op.name, d) else {
                continue;
            };
            let p = params(op.name, &mut rng, &shape, (0, 1), d)?;
            let (Some(sql), Some(first)) = (stmts.first(), p.first()) else {
                continue;
            };
            let plan = match session.explain(&placeholders(d, sql), first) {
                Ok(lines) => serde_json::json!(lines),
                Err(e) => serde_json::json!(format!("error: {e:#}")),
            };
            plans.insert(op.name.to_owned(), plan);
        }
        println!(
            "{}",
            serde_json::json!({
                "suite": 1,
                "explain": true,
                "target": o.target,
                "storage": target.storage(),
                "columnar": o.columnar,
                "items": shape.items,
                "plans": plans,
            })
        );
        return Ok(());
    }

    let answers = answers(&target, o.only.as_deref(), &shape, readers)?;
    let mut results = Vec::new();
    for op in OPS {
        if !selected(o.only.as_deref(), op.name) {
            continue;
        }
        let Some(stmts) = statements(op.name, d) else {
            for &clients in &o.clients {
                results.push(serde_json::json!({ "op": op.name, "kind": format!("{:?}", op.kind), "what": op.what, "clients": clients, "unsupported": true }));
            }
            continue;
        };
        let stmts = Arc::new(stmts.iter().map(|s| placeholders(d, s)).collect::<Vec<_>>());
        for &clients in &o.clients {
            eprintln!("== {} {} clients={clients}", o.target, op.name);
            // AMPHORA_PROFILE=<prefix>: each statement's run sampled 997 times a second, written as
            // <prefix>-<target>-<statement>-<clients>.{svg,txt,folded} (main.rs, write_profile).
            let profile = std::env::var("AMPHORA_PROFILE").ok();
            let profiler = match &profile {
                Some(_) => Some(crate::profile_start()?),
                None => None,
            };
            let times = (o.warmup, o.seconds);
            let out = run_op(&target, op, &stmts, &shape, clients, times, perf_ctl)?;
            if let (Some(prefix), Some(guard)) = (&profile, profiler) {
                crate::write_profile(
                    &format!("{prefix}-{}-{}-{clients}", o.target, op.name),
                    &guard,
                )?;
            }
            let n = out.hist.n;
            results.push(serde_json::json!({
                "op": op.name,
                "kind": format!("{:?}", op.kind),
                "what": op.what,
                "clients": clients,
                "ops_per_s": out.ops_per_s,
                "active_s": out.active_s,
                "rows_per_op": if n == 0 { 0.0 } else { out.rows as f64 / n as f64 },
                "ms": summary(out.hist),
                "errors": out.errors,
                "retries": out.retries,
                "error": out.error,
                "longest_ms": out.longest_us as f64 / 1000.0,
                "cpu_user_s": out.cpu.map(|c| c.0),
                "cpu_sys_s": out.cpu.map(|c| c.1),
            }));
        }
    }
    let client_memory = crate::footprint::ProcessMemory::own();
    let server_memory = servers.map(crate::footprint::Servers::finish_summary);
    let total_memory = crate::footprint::totals(
        client_memory,
        crate::footprint::ServerSide::for_target(&o.target, server_memory.as_ref()),
    );
    let report = serde_json::json!({
        "suite": 1,
        "target": o.target,
        "storage": target.storage(),
        "columnar": o.columnar,
        "items": shape.items,
        "owners": shape.owners,
        "regions": shape.regions,
        "clients": o.clients,
        "seconds": o.seconds,
        "warmup": o.warmup,
        "load_s": loaded_s,
        "index_s": indexed_s,
        "settle_s": settle_s,
        "reused": o.reuse,
        "results": results,
        "answers": answers,
        "rss_after_load_mb": rss_after_load_mb,
        // Cross-engine apples-to-apples OS memory: `total_footprint_peak_mb` and
        // `total_rss_max_mb` equal client peak for embedded targets, sum client + `--server-pids`
        // for external targets, and emit `null` when an external target omits `--server-pids`.
        // `heap_peak_mb` tracks Rust's global allocator only (omitting C `malloc` and servers).
        "rss_max_mb": client_memory.rss_max_mb,
        "footprint_peak_mb": client_memory.footprint_peak_mb,
        "server_memory": server_memory.as_ref().map(crate::footprint::ServerMemory::to_json),
        "total_rss_max_mb": total_memory.rss_max_mb,
        "total_footprint_peak_mb": total_memory.footprint_peak_mb,
        "heap_peak_mb": crate::heap_mb(&crate::HEAP_PEAK),
        "heap_end_mb": crate::heap_mb(&crate::HEAP),
        "stats": target.stats(),
    });
    println!("{report}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::suite_db::AmphoraStorage;

    fn args(xs: &[&str]) -> Vec<String> {
        xs.iter().map(|s| (*s).to_owned()).collect()
    }

    /// A database that answers everything with one row, keeping what each client was given to run.
    #[derive(Default)]
    struct Asked(Arc<Mutex<Vec<Vec<String>>>>);

    struct AskedSession(Arc<Mutex<Vec<Vec<String>>>>, Vec<String>);

    impl Target for Asked {
        fn dialect(&self) -> Dialect {
            Dialect::Sqlite
        }
        fn setup(&self, _: &[(String, Vec<P>)]) -> anyhow::Result<()> {
            Ok(())
        }
        fn session(&self) -> anyhow::Result<Box<dyn suite_db::Session>> {
            Ok(Box::new(AskedSession(self.0.clone(), Vec::new())))
        }
    }

    impl suite_db::Session for AskedSession {
        fn run(
            &mut self,
            _: Instant,
            _: Kind,
            _: &[String],
            params: &[Vec<P>],
        ) -> anyhow::Result<usize> {
            self.1.push(format!("{params:?}"));
            Ok(1)
        }
    }

    impl Drop for AskedSession {
        fn drop(&mut self) {
            self.0.lock().unwrap().push(std::mem::take(&mut self.1));
        }
    }

    /// A clock that moves a millisecond each time it is read, from `start`. [`Client::run`] reads it
    /// once as it begins, once after each list of draws and once after each run, so drawing a list
    /// takes a millisecond and so does each run.
    fn ticking(start: Instant) -> impl Fn() -> Instant {
        let read = std::cell::Cell::new(0);
        move || {
            let at = start + Duration::from_millis(read.get());
            read.set(read.get() + 1);
            at
        }
    }

    /// What client `c` of two did running `op` by [`ticking`], its window from `from` to `until`
    /// milliseconds (halves let it close between two readings), and what it was given to run.
    fn ticked(
        op: &str,
        shape: &Shape,
        c: usize,
        (from, until): (f64, f64),
    ) -> (Outcome, Vec<String>) {
        let start = Instant::now();
        let at = |ms: f64| start + Duration::from_secs_f64(ms / 1000.0);
        let window = OnceLock::from(Window {
            from: at(from),
            until: at(until),
        });
        let client = Client {
            op: OPS.iter().find(|o| o.name == op).unwrap(),
            stmts: &statements(op, Dialect::Sqlite).unwrap(),
            shape,
            dialect: Dialect::Sqlite,
            c: (c, 2),
            window: &window,
        };
        let asked = Arc::default();
        let out = client.run(
            &mut AskedSession(Arc::clone(&asked), Vec::new()),
            ticking(start),
        );
        let ran = asked.lock().unwrap().pop().unwrap();
        (out, ran)
    }

    /// Each client runs its own stream of draws (`client_rng`) in order, none skipped or run twice,
    /// however many it draws at once, and every one answered within the window is counted once. Do:
    /// run two lists of draws, a millisecond to draw each and one a run. Expect: exactly those runs,
    /// all counted, at one a millisecond of the time left to the database.
    #[test]
    fn a_client_runs_its_stream_of_draws_in_order_and_counts_each_once() {
        let shape = Shape::new(1000);
        let runs = 2 * drawn_ahead(Kind::Read);
        for c in 0..2 {
            let (out, ran) = ticked("point_text", &shape, c, (0.0, runs as f64 + 2.0));
            let mut rng = client_rng("point_text", c);
            let stream: Vec<String> = (0..runs)
                .map(|_| params("point_text", &mut rng, &shape, (c, 2), Dialect::Sqlite).unwrap())
                .map(|p| format!("{p:?}"))
                .collect();
            assert_eq!(ran, stream);
            assert_eq!(
                (out.hist.n, out.rows, out.errors),
                (runs as u64, runs as u64, 0)
            );
            assert!(
                (out.active_s - runs as f64 / 1000.0).abs() < 1e-6,
                "{}",
                out.active_s
            );
            assert!((out.ops_per_s - 1000.0).abs() < 1e-3, "{}", out.ops_per_s);
        }
    }

    /// REV-MAIN-L140-L142 P2: perf and the CPU clock stop where a client's window closes. Do: close
    /// the window after a run, within a run, and while a list is drawn, with and without a warmup.
    /// Expect: no read begins once it closed, and only runs that ended within it are counted; a write
    /// drawn as it closed is made, its id taken, and is not counted.
    #[test]
    fn no_run_is_counted_past_the_window_perf_and_the_cpu_clock_measure() {
        let shape = Shape::new(1000);
        let list = drawn_ahead(Kind::Read) as f64;
        // A list is drawn by 1 ms; runs end at 2 ms, 3 ms and on; the next list is drawn from
        // `list + 1` to `list + 2`.
        for (window, runs, counted, active_ms) in [
            ((0.0, 10.0), 9, 9, 9.0),
            ((5.0, 10.0), 9, 6, 5.0),
            ((5.0, 10.5), 10, 6, 5.5),
            ((0.0, list + 1.5), list as usize, list as u64, list),
        ] {
            let (out, ran) = ticked("point_text", &shape, 0, window);
            assert_eq!((ran.len(), out.hist.n), (runs, counted), "{window:?}");
            assert!(
                (out.active_s - active_ms / 1000.0).abs() < 1e-6,
                "{window:?}: {}",
                out.active_s
            );
        }
        // A write's draws are one at a time: drawn by 1 ms, run by 2 ms, drawn by 3 ms, run by 4 ms.
        let next = shape.next.load(Ordering::Relaxed);
        let (out, ran) = ticked("insert_one", &shape, 0, (0.0, 2.5));
        assert_eq!((ran.len(), out.hist.n), (2, 1));
        assert_eq!(shape.next.load(Ordering::Relaxed), next + 2);
    }

    /// A write takes the table's next ids only for the runs it makes.
    #[test]
    fn a_write_takes_no_id_it_does_not_run() {
        let target = Asked::default();
        let asked = target.0.clone();
        let target: Arc<dyn Target> = Arc::new(target);
        let shape = Arc::new(Shape::new(1000));
        let op = OPS.iter().find(|op| op.name == "insert_one").unwrap();
        let stmts = Arc::new(statements(op.name, Dialect::Sqlite).unwrap());
        run_op(&target, op, &stmts, &shape, 2, (0.0, 0.02), |_| Ok(())).unwrap();
        let runs = asked.lock().unwrap().iter().map(Vec::len).sum::<usize>() as i64;
        assert_eq!(shape.next.load(Ordering::Relaxed), 1001 + runs);
    }

    /// A target that counts the sessions opened and the runs made as they are.
    #[derive(Clone, Default)]
    struct Counted(Arc<(AtomicI64, AtomicI64)>);

    impl Target for Counted {
        fn dialect(&self) -> Dialect {
            Dialect::Sqlite
        }
        fn setup(&self, _: &[(String, Vec<P>)]) -> anyhow::Result<()> {
            Ok(())
        }
        fn session(&self) -> anyhow::Result<Box<dyn suite_db::Session>> {
            self.0.0.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(self.clone()))
        }
    }

    impl suite_db::Session for Counted {
        fn run(
            &mut self,
            _: Instant,
            _: Kind,
            _: &[String],
            _: &[Vec<P>],
        ) -> anyhow::Result<usize> {
            self.0.1.fetch_add(1, Ordering::SeqCst);
            Ok(1)
        }
    }

    /// REV-MAIN-L143-L145 P2: no run answered before perf counts is counted. Do: two clients write,
    /// and perf takes its "enable" only once `held` more runs were made, or with no warmup once both
    /// clients have their sessions. Expect: every run made by then left out, and none made at all
    /// with no warmup.
    #[test]
    fn no_run_counts_until_perf_says_it_is_counting() {
        let op = OPS.iter().find(|op| op.name == "insert_one").unwrap();
        let stmts = Arc::new(statements(op.name, Dialect::Sqlite).unwrap());
        for (warmup, held) in [(0.001, 1000), (0.0, 0)] {
            let counted = Counted::default();
            let target: Arc<dyn Target> = Arc::new(counted.clone());
            let shape = Arc::new(Shape::new(1000));
            let (sessions, runs) = (&counted.0.0, &counted.0.1);
            let before = AtomicI64::new(-1);
            let out = run_op(&target, op, &stmts, &shape, 2, (warmup, 0.02), |cmd| {
                if cmd == "enable" {
                    let most = runs.load(Ordering::SeqCst) + held;
                    while sessions.load(Ordering::SeqCst) < 2 || runs.load(Ordering::SeqCst) < most
                    {
                        std::thread::yield_now();
                    }
                    before.store(runs.load(Ordering::SeqCst), Ordering::SeqCst);
                }
                Ok(())
            })
            .unwrap();
            let (before, made) = (before.into_inner(), runs.load(Ordering::SeqCst));
            let answered = i64::try_from(out.hist.n).unwrap();
            assert!(answered > 0, "warmup {warmup}");
            assert!(
                answered <= made - before,
                "warmup {warmup}: {answered} counted of {made}, {before} of them made too soon"
            );
            assert_eq!(before > 0, held > 0, "warmup {warmup}: {before} too soon");
        }
    }

    /// REV-MAIN-L143-L145 P3: a run on the database another left writes rows of its own. Do: load
    /// SQLite, insert, then reopen it as `--reuse` does and insert again. Expect: no error, and the
    /// second run's rows beside the first's.
    #[test]
    fn a_reused_database_takes_new_ids_past_its_newest() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let op = OPS.iter().find(|op| op.name == "insert_one").unwrap();
        let stmts = Arc::new(statements(op.name, Dialect::Sqlite).unwrap());
        let insert = |target: &Arc<dyn Target>, shape: &Arc<Shape>| {
            let out = run_op(target, op, &stmts, shape, 1, (0.0, 0.05), |_| Ok(())).unwrap();
            assert_eq!((out.errors, out.error), (0, None));
            assert!(out.hist.n > 0);
        };
        let target = suite_db::open("sqlite", path, None, 1, false).unwrap();
        let shape = Arc::new(Shape::new(100));
        load_all(&target, Dialect::Sqlite, &shape, false, false).unwrap();
        assert_eq!(shape.take_ids_past(target.as_ref()).unwrap(), 100);
        insert(&target, &shape);
        drop(target);

        let target = suite_db::open("sqlite", path, None, 1, true).unwrap();
        let shape = Arc::new(Shape::new(100));
        let left = shape.take_ids_past(target.as_ref()).unwrap();
        assert!(left > 100);
        insert(&target, &shape);
        assert!(shape.take_ids_past(target.as_ref()).unwrap() > left);
    }

    /// REV-MAIN-L146-L148 P3 and P4: a reused database is measured as it was loaded, or not at all.
    /// Do: load 100 items; open them again asking for nothing, for 100 and for 200,000; then give the
    /// newest row the greatest id there is and open them once more. Expect: 100 items, and every
    /// lookup its row; the same; refused; refused. And ids are taken up to the last, never past it.
    #[test]
    fn w47c_a_reused_database_is_measured_as_it_was_loaded_or_not_at_all() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let target = suite_db::open("sqlite", path, None, 1, false).unwrap();
        load_all(&target, Dialect::Sqlite, &Shape::new(100), false, false).unwrap();
        drop(target);
        let target = suite_db::open("sqlite", path, None, 1, true).unwrap();
        for asked in [None, Some(100)] {
            let shape = Arc::new(Shape::left_in(target.as_ref(), asked).unwrap());
            assert_eq!((shape.items, shape.owners), (100, 2));
            let op = OPS.iter().find(|op| op.name == "point_pk").unwrap();
            let stmts = Arc::new(statements(op.name, Dialect::Sqlite).unwrap());
            let out = run_op(&target, op, &stmts, &shape, 1, (0.0, 0.02), |_| Ok(())).unwrap();
            assert!(out.hist.n > 0);
            assert_eq!((out.rows, out.errors), (out.hist.n, 0));
        }
        assert!(Shape::left_in(target.as_ref(), Some(ITEMS)).is_err());
        let last = "UPDATE items SET id = 9223372036854775807 WHERE id = 100";
        target.setup(&[(last.to_owned(), vec![])]).unwrap();
        assert!(Shape::left_in(target.as_ref(), None).is_err());

        let shape = Shape::new(1);
        shape.next.store(i64::MAX - 2, Ordering::Relaxed);
        assert!(shape.take_ids(3).is_err());
        assert_eq!(shape.take_ids(2).unwrap(), i64::MAX - 2);
        assert!(shape.take_ids(1).is_err());
        let mut rng = Rng(1);
        assert!(params("insert_one", &mut rng, &shape, (0, 1), Dialect::Sqlite).is_err());
    }

    /// REV-MAIN-L146-L148 P3: a window perf never counted is no measurement. Do: run where perf
    /// refuses to start, its clients waiting for the window with no warmup or running ahead of it;
    /// then where it refuses to stop. Expect: each an error, and every client let go.
    #[test]
    fn w47c_a_window_perf_never_took_fails_the_run() {
        let op = OPS.iter().find(|op| op.name == "point_pk").unwrap();
        let stmts = Arc::new(statements(op.name, Dialect::Sqlite).unwrap());
        let target: Arc<dyn Target> = Arc::new(Counted::default());
        let shape = Arc::new(Shape::new(1000));
        for (refuses, times) in [
            ("enable", (0.0, 3600.0)),
            ("enable", (0.001, 3600.0)),
            ("disable", (0.0, 0.01)),
        ] {
            let out = run_op(&target, op, &stmts, &shape, 2, times, |cmd| {
                anyhow::ensure!(cmd != refuses, "perf is gone");
                Ok(())
            });
            assert!(out.is_err(), "{refuses} {times:?}");
        }
    }

    #[test]
    fn columnar_validation_fails_closed_without_versioned_storage_for_both_amphora_targets() {
        for target in ["amphora", "amphora-pg"] {
            let err = validate_columnar(target, true, AmphoraStorage::Row)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("AMPHORA_STORAGE=versioned"),
                "target={target} error must name AMPHORA_STORAGE=versioned: {err}"
            );
            assert!(
                err.contains(target),
                "error must name target {target}: {err}"
            );

            assert!(validate_columnar(target, true, AmphoraStorage::Versioned).is_ok());
            assert!(validate_columnar(target, false, AmphoraStorage::Row).is_ok());
            assert!(validate_columnar(target, false, AmphoraStorage::Versioned).is_ok());
        }

        for other in ["sqlite", "sqlite-tuned", "turso", "postgres", ""] {
            let err = validate_columnar(other, true, AmphoraStorage::Versioned)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("no such option"),
                "non-Amphora target={other:?} must be refused for --columnar: {err}"
            );
        }
    }

    #[test]
    fn parse_opts_enforces_columnar_storage_guard_at_cli_boundary() {
        for target in ["amphora", "amphora-pg"] {
            let err = parse_opts(
                args(&["--suite", "--target", target, "--columnar"]),
                AmphoraStorage::Row,
            )
            .err()
            .unwrap()
            .to_string();
            assert!(err.contains("AMPHORA_STORAGE=versioned"));

            let ok = parse_opts(
                args(&["--suite", "--target", target, "--columnar", "--reuse"]),
                AmphoraStorage::Versioned,
            )
            .unwrap();
            assert_eq!(ok.target, target);
            assert!(ok.columnar);
            assert!(ok.reuse);
        }
    }

    #[test]
    fn amphora_pg_dialect_uses_pg_types_and_supports_every_suite_op() {
        let ddl = tables(Dialect::AmphoraPostgres, false);
        assert_eq!(ddl.len(), 3);
        assert!(ddl[2].contains("BIGINT PRIMARY KEY"));
        assert!(ddl[2].contains("DOUBLE PRECISION"));
        assert!(ddl[2].contains("BOOLEAN"));
        assert!(ddl[2].contains("BYTEA"));
        assert!(ddl[2].contains("JSONB"));
        assert!(!ddl[2].contains("COLLATE \"C\""));

        let idxs = indexes(Dialect::AmphoraPostgres);
        assert_eq!(idxs.last().map(String::as_str), Some("ANALYZE"));

        for op in OPS {
            let stmts = statements(op.name, Dialect::AmphoraPostgres)
                .unwrap_or_else(|| panic!("missing statement for amphora-pg op {}", op.name));
            assert!(!stmts.is_empty());
            for sql in &stmts {
                assert_eq!(placeholders(Dialect::AmphoraPostgres, sql), *sql);
                assert!(
                    !sql.contains("::"),
                    "amphora-pg SQL must not use :: cast syntax: {sql}"
                );
            }
        }

        let json_field = statements("json_field", Dialect::AmphoraPostgres).unwrap();
        assert!(json_field[0].contains("doc->>'b'"));
        let json_filter = statements("json_filter", Dialect::AmphoraPostgres).unwrap();
        assert!(json_filter[0].contains("CAST(doc->>'a' AS BIGINT)"));
    }

    #[test]
    fn load_all_propagates_settle_refusal_instead_of_swallowing_it() {
        use super::{Shape, load_all};
        use crate::suite_db::{Session, Target};
        use std::sync::Arc;

        struct RefusingSettle;
        impl Target for RefusingSettle {
            fn dialect(&self) -> Dialect {
                Dialect::Sqlite
            }
            fn setup(&self, _stmts: &[(String, Vec<super::P>)]) -> anyhow::Result<()> {
                Ok(())
            }
            fn settle(&self) -> anyhow::Result<()> {
                anyhow::bail!(
                    "PRAGMA wal_checkpoint(TRUNCATE) was blocked (busy=1, storage=versioned)"
                )
            }
            fn session(&self) -> anyhow::Result<Box<dyn Session>> {
                anyhow::bail!("unused")
            }
        }

        let target: Arc<dyn Target> = Arc::new(RefusingSettle);
        let shape = Shape::new(10);
        let err = load_all(&target, Dialect::Sqlite, &shape, false, false)
            .unwrap_err()
            .to_string();
        assert!(err.contains("busy=1"), "expected settle refusal: {err}");
    }

    #[test]
    fn duckdb_dialect_supports_every_suite_op() {
        let ddl = tables(Dialect::DuckDb, false);
        assert_eq!(ddl.len(), 3);
        assert!(ddl[2].contains("BIGINT PRIMARY KEY"));
        assert!(ddl[2].contains("DOUBLE"));
        assert!(ddl[2].contains("BOOLEAN"));
        assert!(ddl[2].contains("BLOB"));

        for op in OPS {
            let stmts = statements(op.name, Dialect::DuckDb)
                .unwrap_or_else(|| panic!("missing DuckDB SQL for suite op {}", op.name));
            assert!(!stmts.is_empty());
        }
    }
}
