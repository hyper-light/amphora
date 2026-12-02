//! Guarded `IdxInsertFlags::USE_SEEK` after `NoConflict` during `INSERT` / `UPSERT`
//! (`W4-A1`, `T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`).
//!
//! Verifies both:
//! 1. Eligible unique-index inserts emit `IdxInsertFlags::USE_SEEK` (cutting per-row
//!    `btree_index_seeks` in half on non-NULL inserts while preserving `NULL` seek fallback),
//!    produce exact results matching an independent pure-Rust oracle across index scans and
//!    full table scans, enforce duplicate rejection, and pass `PRAGMA integrity_check` across
//!    SQLite, PostgreSQL, MVCC, and versioned storage.
//! 2. Ineligible cases (`OR REPLACE`, DDL `ON CONFLICT REPLACE`, triggers, mutating FK actions,
//!    partial unique indexes, expression unique indexes, `WITHOUT ROWID`, non-unique indexes)
//!    fail closed without `USE_SEEK` and preserve exact SQLite/PostgreSQL semantics and B-tree
//!    integrity.

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, MemoryIO, Numeric, OpenOptions,
    PlatformIO, PostgresDialect, SqliteDialect, Value, IO,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

// Flag bit masks defined in `crates/engine/vdbe/insn.rs` (`IdxInsertFlags`).
const IDX_INSERT_NCHANGE: i64 = 0x02;
const IDX_INSERT_USE_SEEK: i64 = 0x04;

fn open_sqlite_mem() -> (Arc<Database>, Arc<Connection>) {
    static N: AtomicUsize = AtomicUsize::new(0);
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let name = format!(
        "write_use_seek_sqlite_{}.db",
        N.fetch_add(1, Ordering::Relaxed)
    );
    let db = Database::open_file(io, &name, Arc::new(SqliteDialect)).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn open_sqlite_mem_without_rowid() -> (Arc<Database>, Arc<Connection>) {
    static N: AtomicUsize = AtomicUsize::new(0);
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let name = format!(
        "write_use_seek_sqlite_wr_{}.db",
        N.fetch_add(1, Ordering::Relaxed)
    );
    let opts = OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(DatabaseOpts::new().with_without_rowid(true));
    let db = Database::open(io, &name, opts).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn open_sqlite_mem_generated_columns() -> (Arc<Database>, Arc<Connection>) {
    static N: AtomicUsize = AtomicUsize::new(0);
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let name = format!(
        "write_use_seek_sqlite_gen_{}.db",
        N.fetch_add(1, Ordering::Relaxed)
    );
    let opts = OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(DatabaseOpts::new().with_generated_columns(true));
    let db = Database::open(io, &name, opts).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn open_pg_mem() -> (Arc<Database>, Arc<Connection>) {
    static N: AtomicUsize = AtomicUsize::new(0);
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let name = format!("write_use_seek_pg_{}.db", N.fetch_add(1, Ordering::Relaxed));
    let db = Database::open_file(io, &name, Arc::new(PostgresDialect::new())).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn open_sqlite_file(path: &str) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open_file(io, path, Arc::new(SqliteDialect)).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn open_sqlite_versioned(path: &str) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open_file(io, path, Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    (db, conn)
}

fn query(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

fn rows_pipe(conn: &Arc<Connection>, sql: &str) -> Vec<String> {
    query(conn, sql)
        .into_iter()
        .map(|row| {
            row.iter()
                .map(|v| match v {
                    Value::Null => "NULL".to_string(),
                    other => other.to_string(),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

fn assert_integrity_ok(conn: &Arc<Connection>, context: &str) {
    assert_eq!(
        rows_pipe(conn, "PRAGMA integrity_check"),
        vec!["ok".to_string()],
        "PRAGMA integrity_check failed ({context})"
    );
}

fn assert_unique_constraint_err(err: LimboError, expected_substr: &str) {
    match err {
        LimboError::Constraint(msg) => {
            assert!(
                msg.contains("UNIQUE constraint failed"),
                "expected UNIQUE constraint failed, got: {msg}"
            );
            assert!(
                msg.contains(expected_substr),
                "expected constraint message containing `{expected_substr}`, got: {msg}"
            );
        }
        other => panic!("expected LimboError::Constraint(UNIQUE ...), got: {other:?}"),
    }
}

/// Inspect `EXPLAIN <sql>` and return `(cursor_id, p5_flags)` for every `IdxInsert` instruction.
fn explain_idx_insert_flags(conn: &Arc<Connection>, sql: &str) -> Vec<(i64, i64)> {
    query(conn, &format!("EXPLAIN {sql}"))
        .into_iter()
        .filter_map(|row| {
            let opcode = match row.get(1) {
                Some(Value::Text(t)) => t.as_str(),
                _ => return None,
            };
            if opcode != "IdxInsert" {
                return None;
            }
            let p1 = match row.get(2) {
                Some(Value::Numeric(Numeric::Integer(v))) => *v,
                other => panic!("expected integer p1 in EXPLAIN IdxInsert, got {other:?}"),
            };
            let p5 = match row.get(6) {
                Some(Value::Numeric(Numeric::Integer(v))) => *v,
                other => panic!("expected integer p5 in EXPLAIN IdxInsert, got {other:?}"),
            };
            Some((p1, p5))
        })
        .collect()
}

fn has_use_seek(p5: i64) -> bool {
    (p5 & IDX_INSERT_USE_SEEK) != 0
}

/// Execute a DML statement once and return its `btree_index_seeks` counter.
fn exec_counting_index_seeks(conn: &Arc<Connection>, sql: &str) -> u64 {
    let mut stmt = conn.prepare(sql).unwrap();
    stmt.run_ignore_rows().unwrap();
    stmt.metrics().btree_index_seeks
}

/// Deterministic SplitMix64 PRNG so shuffle/interleave sequences replay identically.
struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn shuffle<T>(&mut self, slice: &mut [T]) {
        for i in (1..slice.len()).rev() {
            let j = (self.next_u64() as usize) % (i + 1);
            slice.swap(i, j);
        }
    }
}

/// Do: insert monotonic, reverse-monotonic, and shuffled rows into SQLite tables with single-column
/// UNIQUE, composite UNIQUE(a DESC, b COLLATE NOCASE), composite UNIQUE(id, u), STRICT REAL/TEXT
/// UNIQUE, self-referencing `INSERT ... SELECT`, delete-all + re-insert on empty index, and mixed
/// unique + non-unique indexes.
/// Expect: `EXPLAIN` shows `USE_SEEK` on unique `IdxInsert`s only, `btree_index_seeks == 1` per
/// non-NULL row per unique index, duplicates fail with `UNIQUE constraint failed`, index scans and
/// full table scans match the independent oracle 100%, and `PRAGMA integrity_check = ok` (`T-T1.7.1`).
#[test]
fn sqlite_eligible_single_and_composite_unique_use_seek_and_oracle() {
    let (_db, conn) = open_sqlite_mem();

    // 1. Single-column UNIQUE + non-unique index on same table
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, u TEXT UNIQUE, tag TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX idx_t_tag ON t(tag)").unwrap();

    let explain_flags = explain_idx_insert_flags(&conn, "INSERT INTO t VALUES (1, 'k0', 'g0')");
    assert_eq!(explain_flags.len(), 2, "expected 2 IdxInsert instructions");
    assert_eq!(
        explain_flags
            .iter()
            .filter(|(_, p5)| has_use_seek(*p5))
            .count(),
        1,
        "only the unique index must emit USE_SEEK: {explain_flags:?}"
    );
    assert_eq!(
        explain_flags
            .iter()
            .filter(|(_, p5)| !has_use_seek(*p5))
            .count(),
        1,
        "the non-unique index must NOT emit USE_SEEK: {explain_flags:?}"
    );

    // 2. Pure single-unique table: verify btree_index_seeks == 1 per row (NoConflict only)
    conn.execute("CREATE TABLE s(id INTEGER PRIMARY KEY, u TEXT UNIQUE)")
        .unwrap();
    let s_flags = explain_idx_insert_flags(&conn, "INSERT INTO s VALUES (1, 'a')");
    assert_eq!(s_flags.len(), 1);
    assert_eq!(
        s_flags[0].1,
        IDX_INSERT_NCHANGE | IDX_INSERT_USE_SEEK,
        "expected NCHANGE | USE_SEEK on single unique index: {s_flags:?}"
    );

    let mut oracle_by_id: BTreeMap<i64, String> = BTreeMap::new();
    let mut oracle_by_u: BTreeMap<String, i64> = BTreeMap::new();

    // Monotonic ascending (0..200)
    for i in 0..200i64 {
        let u = format!("mono_{i:04}");
        let seeks =
            exec_counting_index_seeks(&conn, &format!("INSERT INTO s VALUES ({}, '{u}')", i + 1));
        assert_eq!(
            seeks, 1,
            "USE_SEEK must perform exactly 1 index seek (NoConflict) on non-NULL insert {i}"
        );
        oracle_by_id.insert(i + 1, u.clone());
        oracle_by_u.insert(u, i + 1);
    }

    // Reverse monotonic (200..400)
    for j in (0..200i64).rev() {
        let id = 201 + (199 - j);
        let u = format!("rev_{j:04}");
        let seeks =
            exec_counting_index_seeks(&conn, &format!("INSERT INTO s VALUES ({id}, '{u}')"));
        assert_eq!(seeks, 1);
        oracle_by_id.insert(id, u.clone());
        oracle_by_u.insert(u, id);
    }

    // Deterministic shuffled & interleaved keys (400..800), forcing page splits across tree levels
    let mut keys: Vec<i64> = (0..400).collect();
    let mut rng = SplitMix64::new(0x5eed_a101_2026);
    rng.shuffle(&mut keys);
    for (idx, k) in keys.into_iter().enumerate() {
        let id = 401 + idx as i64;
        let u = format!("mix_{k:04}_payload_{:032}", k * 7);
        let seeks =
            exec_counting_index_seeks(&conn, &format!("INSERT INTO s VALUES ({id}, '{u}')"));
        assert_eq!(seeks, 1);
        oracle_by_id.insert(id, u.clone());
        oracle_by_u.insert(u, id);
    }

    // Duplicate rejection must fail and preserve oracle state
    let dup_err = conn
        .execute("INSERT INTO s VALUES (99999, 'mono_0042')")
        .unwrap_err();
    assert_unique_constraint_err(dup_err, "s.u");

    // Full table scan vs oracle
    let got_by_id: BTreeMap<i64, String> = query(&conn, "SELECT id, u FROM s ORDER BY id")
        .into_iter()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Numeric(Numeric::Integer(id)), Value::Text(u)) => (*id, u.as_str().to_string()),
            other => panic!("unexpected row: {other:?}"),
        })
        .collect();
    assert_eq!(got_by_id, oracle_by_id);

    // Index scan (ORDER BY u) and point lookups via index vs oracle
    let got_by_u: Vec<(String, i64)> = query(&conn, "SELECT u, id FROM s ORDER BY u")
        .into_iter()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Text(u), Value::Numeric(Numeric::Integer(id))) => (u.as_str().to_string(), *id),
            other => panic!("unexpected row: {other:?}"),
        })
        .collect();
    let expected_by_u: Vec<(String, i64)> =
        oracle_by_u.iter().map(|(u, id)| (u.clone(), *id)).collect();
    assert_eq!(got_by_u, expected_by_u);

    for (u, expected_id) in oracle_by_u.iter().step_by(17) {
        let found = rows_pipe(&conn, &format!("SELECT id FROM s WHERE u = '{u}'"));
        assert_eq!(found, vec![expected_id.to_string()]);
    }

    // Self-referencing INSERT ... SELECT with USE_SEEK
    let self_sel_flags = explain_idx_insert_flags(
        &conn,
        "INSERT INTO s(u) SELECT u || '_copy' FROM s WHERE id <= 10",
    );
    assert_eq!(self_sel_flags.len(), 1);
    assert!(has_use_seek(self_sel_flags[0].1));
    conn.execute("INSERT INTO s(u) SELECT u || '_copy' FROM s WHERE id <= 10")
        .unwrap();
    assert_eq!(rows_pipe(&conn, "SELECT COUNT(*) FROM s"), vec!["810"]);
    assert_integrity_ok(&conn, "sqlite single-col unique + self INSERT..SELECT");

    // Delete all rows and re-insert into emptied index (exercises empty-root path with USE_SEEK)
    conn.execute("DELETE FROM s").unwrap();
    let empty_seeks = exec_counting_index_seeks(&conn, "INSERT INTO s VALUES (1, 'reborn')");
    assert_eq!(empty_seeks, 1);
    assert_eq!(rows_pipe(&conn, "SELECT id, u FROM s"), vec!["1|reborn"]);
    assert_integrity_ok(&conn, "sqlite delete-all and reinsert");

    // 3. Composite UNIQUE(a DESC, b COLLATE NOCASE)
    conn.execute(
        "CREATE TABLE comp(id INTEGER PRIMARY KEY, a INT, b TEXT, UNIQUE(a DESC, b COLLATE NOCASE))",
    )
    .unwrap();
    let comp_flags = explain_idx_insert_flags(&conn, "INSERT INTO comp VALUES (1, 10, 'Abc')");
    assert_eq!(comp_flags.len(), 1);
    assert!(has_use_seek(comp_flags[0].1));

    let mut pairs: Vec<(i64, String)> = Vec::new();
    for a in 0..30i64 {
        for b in 0..10i64 {
            pairs.push((a, format!("Val_{b:02}")));
        }
    }
    rng.shuffle(&mut pairs);
    let mut comp_oracle: BTreeSet<(i64, String)> = BTreeSet::new();
    for (i, (a, b)) in pairs.into_iter().enumerate() {
        let id = (i + 1) as i64;
        let seeks = exec_counting_index_seeks(
            &conn,
            &format!("INSERT INTO comp VALUES ({id}, {a}, '{b}')"),
        );
        assert_eq!(seeks, 1);
        comp_oracle.insert((a, b));
    }

    let nocase_err = conn
        .execute("INSERT INTO comp VALUES (9999, 5, 'val_03')")
        .unwrap_err();
    assert_unique_constraint_err(nocase_err, "comp.a, comp.b");

    let comp_got: BTreeSet<(i64, String)> =
        query(&conn, "SELECT a, b FROM comp ORDER BY a DESC, b")
            .into_iter()
            .map(|r| match (&r[0], &r[1]) {
                (Value::Numeric(Numeric::Integer(a)), Value::Text(b)) => {
                    (*a, b.as_str().to_string())
                }
                other => panic!("unexpected row: {other:?}"),
            })
            .collect();
    assert_eq!(comp_got, comp_oracle);
    assert_integrity_ok(&conn, "sqlite composite unique");

    // 4. Composite UNIQUE including INTEGER PRIMARY KEY (rowid alias)
    conn.execute("CREATE TABLE ipk_u(id INTEGER PRIMARY KEY, u TEXT, UNIQUE(id, u))")
        .unwrap();
    let ipk_u_flags = explain_idx_insert_flags(&conn, "INSERT INTO ipk_u VALUES (1, 'a')");
    assert_eq!(ipk_u_flags.len(), 1);
    assert!(has_use_seek(ipk_u_flags[0].1));
    assert_eq!(
        exec_counting_index_seeks(&conn, "INSERT INTO ipk_u VALUES (1, 'a')"),
        1
    );
    assert_eq!(
        exec_counting_index_seeks(&conn, "INSERT INTO ipk_u(u) VALUES ('b')"),
        1
    );
    assert_eq!(
        rows_pipe(&conn, "SELECT id, u FROM ipk_u ORDER BY id"),
        vec!["1|a", "2|b"]
    );
    assert_integrity_ok(&conn, "sqlite composite unique with IPK");

    // 5. STRICT table with REAL + TEXT UNIQUE (verifies affinity/TypeCheck parity between preflight and commit)
    conn.execute("CREATE TABLE st(id INTEGER PRIMARY KEY, r REAL UNIQUE, t TEXT UNIQUE) STRICT")
        .unwrap();
    let st_flags = explain_idx_insert_flags(&conn, "INSERT INTO st VALUES (1, 5, 'x')");
    assert_eq!(st_flags.len(), 2);
    assert!(st_flags.iter().all(|(_, p5)| has_use_seek(*p5)));
    assert_eq!(
        exec_counting_index_seeks(&conn, "INSERT INTO st VALUES (1, 5, 'x')"),
        2
    );
    assert_unique_constraint_err(
        conn.execute("INSERT INTO st VALUES (2, 5.0, 'y')")
            .unwrap_err(),
        "st.r",
    );
    assert_eq!(
        rows_pipe(&conn, "SELECT id, r, t FROM st WHERE r = 5.0"),
        vec!["1|5.0|x"]
    );
    assert_integrity_ok(&conn, "sqlite STRICT table");

    // 6. Overflow-page large unique keys (> 2 KiB each) + duplicate unique indexes on same column
    conn.execute("CREATE TABLE big_u(id INTEGER PRIMARY KEY, u TEXT UNIQUE)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX idx_big_u_dup ON big_u(u)")
        .unwrap();
    let big_flags = explain_idx_insert_flags(&conn, "INSERT INTO big_u VALUES (1, 'a')");
    assert_eq!(big_flags.len(), 2);
    assert!(big_flags.iter().all(|(_, p5)| has_use_seek(*p5)));
    let mut big_order: Vec<usize> = (0..40).collect();
    rng.shuffle(&mut big_order);
    let mut big_oracle: BTreeMap<i64, String> = BTreeMap::new();
    for (idx, k) in big_order.into_iter().enumerate() {
        let id = (idx + 1) as i64;
        let payload = format!("ovf_{k:04}_{}", "x".repeat(2200));
        let seeks = exec_counting_index_seeks(
            &conn,
            &format!("INSERT INTO big_u VALUES ({id}, '{payload}')"),
        );
        assert_eq!(
            seeks, 2,
            "2 unique indexes on overflow keys must do 2 seeks total"
        );
        big_oracle.insert(id, payload);
    }
    let dup_payload = format!("ovf_{:04}_{}", 7, "x".repeat(2200));
    assert_unique_constraint_err(
        conn.execute(format!("INSERT INTO big_u VALUES (9999, '{dup_payload}')"))
            .unwrap_err(),
        "big_u.u",
    );
    assert_eq!(
        rows_pipe(
            &conn,
            &format!("SELECT id FROM big_u WHERE u = '{dup_payload}'")
        ),
        vec![big_oracle
            .iter()
            .find(|(_, v)| **v == dup_payload)
            .unwrap()
            .0
            .to_string()]
    );
    assert_integrity_ok(&conn, "overflow-page large unique keys");

    // 7. CHECK + DEFAULT + AUTOINCREMENT + RETURNING with USE_SEEK
    conn.execute(
        "CREATE TABLE chk_t( \
            id INTEGER PRIMARY KEY AUTOINCREMENT, \
            u TEXT UNIQUE DEFAULT 'def', \
            v INT CHECK(v > 0) \
         )",
    )
    .unwrap();
    let chk_flags = explain_idx_insert_flags(
        &conn,
        "INSERT INTO chk_t(u, v) VALUES ('ok', 1) RETURNING id, u, v",
    );
    assert_eq!(chk_flags.len(), 1);
    assert!(has_use_seek(chk_flags[0].1));
    assert_eq!(
        rows_pipe(&conn, "INSERT INTO chk_t(v) VALUES (10) RETURNING id, u, v"),
        vec!["1|def|10"]
    );
    assert!(matches!(
        conn.execute("INSERT INTO chk_t(u, v) VALUES ('bad', -1)"),
        Err(LimboError::Constraint(_))
    ));
    assert_eq!(
        rows_pipe(
            &conn,
            "INSERT INTO chk_t(u, v) VALUES ('bad', 2) RETURNING id, u, v"
        ),
        vec!["2|bad|2"]
    );
    assert_integrity_ok(&conn, "CHECK + DEFAULT + AUTOINCREMENT + RETURNING");
}

/// Do: run eligible unique-index inserts under PostgreSQL dialect for BIGINT PK + TEXT UNIQUE,
/// composite UNIQUE(a, b), TEXT PRIMARY KEY + TEXT UNIQUE, and NUMERIC UNIQUE.
/// Expect: `EXPLAIN` emits `USE_SEEK`, `btree_index_seeks` equals 1 per unique index per row,
/// duplicate inserts fail with `UNIQUE constraint failed`, index scans match full scans and oracle,
/// and `PRAGMA integrity_check = ok` (`T-PG.9.3`, `T-T1.7.1`).
#[test]
fn postgres_eligible_unique_use_seek_and_oracle() {
    let (_db, conn) = open_pg_mem();

    conn.execute("CREATE TABLE t(id BIGINT PRIMARY KEY, u TEXT UNIQUE)")
        .unwrap();
    let flags = explain_idx_insert_flags(&conn, "INSERT INTO t VALUES (1, 'pg_0')");
    assert_eq!(flags.len(), 1);
    assert!(
        has_use_seek(flags[0].1),
        "PG unique index must emit USE_SEEK: {flags:?}"
    );

    let mut order: Vec<i64> = (0..300).collect();
    SplitMix64::new(0x000a_b123_4567).shuffle(&mut order);
    let mut oracle: BTreeMap<i64, String> = BTreeMap::new();
    for k in order {
        let id = k + 1;
        let u = format!("pg_key_{k:04}");
        let seeks =
            exec_counting_index_seeks(&conn, &format!("INSERT INTO t VALUES ({id}, '{u}')"));
        assert_eq!(seeks, 1, "PG single unique insert must do 1 index seek");
        oracle.insert(id, u);
    }

    let dup = conn
        .execute("INSERT INTO t VALUES (9999, 'pg_key_0010')")
        .unwrap_err();
    assert_unique_constraint_err(dup, "t.u");

    let got_scan: BTreeMap<i64, String> = query(&conn, "SELECT id, u FROM t ORDER BY id")
        .into_iter()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Numeric(Numeric::Integer(id)), Value::Text(u)) => (*id, u.as_str().to_string()),
            other => panic!("unexpected row: {other:?}"),
        })
        .collect();
    assert_eq!(got_scan, oracle);

    for (id, u) in oracle.iter().step_by(19) {
        let got = rows_pipe(&conn, &format!("SELECT id FROM t WHERE u = '{u}'"));
        assert_eq!(got, vec![id.to_string()]);
    }

    // Non-rowid TEXT PRIMARY KEY + secondary TEXT UNIQUE (both unique B-tree indexes)
    conn.execute("CREATE TABLE txt_pk(k TEXT PRIMARY KEY, u TEXT UNIQUE)")
        .unwrap();
    let txt_flags = explain_idx_insert_flags(&conn, "INSERT INTO txt_pk VALUES ('pk1', 'u1')");
    assert_eq!(txt_flags.len(), 2);
    assert!(
        txt_flags.iter().all(|(_, p5)| has_use_seek(*p5)),
        "both PK and UNIQUE B-tree indexes on PG rowid table must emit USE_SEEK: {txt_flags:?}"
    );
    assert_eq!(
        exec_counting_index_seeks(&conn, "INSERT INTO txt_pk VALUES ('pk1', 'u1')"),
        2
    );
    assert_eq!(
        exec_counting_index_seeks(&conn, "INSERT INTO txt_pk VALUES ('pk2', 'u2')"),
        2
    );
    assert_unique_constraint_err(
        conn.execute("INSERT INTO txt_pk VALUES ('pk1', 'u3')")
            .unwrap_err(),
        "txt_pk.k",
    );
    assert_unique_constraint_err(
        conn.execute("INSERT INTO txt_pk VALUES ('pk3', 'u2')")
            .unwrap_err(),
        "txt_pk.u",
    );
    assert_eq!(
        rows_pipe(&conn, "SELECT k, u FROM txt_pk ORDER BY k"),
        vec!["pk1|u1", "pk2|u2"]
    );

    // Composite UNIQUE(a, b) and NUMERIC UNIQUE
    conn.execute("CREATE TABLE comp(id BIGINT PRIMARY KEY, a INT, b TEXT, UNIQUE(a, b))")
        .unwrap();
    let comp_flags = explain_idx_insert_flags(&conn, "INSERT INTO comp VALUES (1, 1, 'x')");
    assert_eq!(comp_flags.len(), 1);
    assert!(has_use_seek(comp_flags[0].1));
    conn.execute("INSERT INTO comp VALUES (1, 1, 'x'), (2, 1, 'y'), (3, 2, 'x')")
        .unwrap();
    assert_unique_constraint_err(
        conn.execute("INSERT INTO comp VALUES (4, 1, 'y')")
            .unwrap_err(),
        "comp.a, comp.b",
    );

    conn.execute("CREATE TABLE num_u(id BIGINT PRIMARY KEY, n NUMERIC UNIQUE)")
        .unwrap();
    let num_flags = explain_idx_insert_flags(&conn, "INSERT INTO num_u VALUES (1, 12.34)");
    assert_eq!(num_flags.len(), 1);
    assert!(has_use_seek(num_flags[0].1));
    conn.execute("INSERT INTO num_u VALUES (1, 12.34), (2, -0.50), (3, 100.00)")
        .unwrap();
    assert_unique_constraint_err(
        conn.execute("INSERT INTO num_u VALUES (4, 12.340)")
            .unwrap_err(),
        "num_u.n",
    );
    assert_eq!(
        rows_pipe(&conn, "SELECT id FROM num_u WHERE n = 12.34"),
        vec!["1"]
    );

    assert_integrity_ok(&conn, "postgres eligible unique");
}

fn verify_null_keys_scenario(conn: &Arc<Connection>, pk_type: &str, label: &str) {
    conn.execute(format!(
        "CREATE TABLE u_single(id {pk_type} PRIMARY KEY, a INT UNIQUE)"
    ))
    .unwrap();
    let single_flags = explain_idx_insert_flags(conn, "INSERT INTO u_single VALUES (1, NULL)");
    assert_eq!(single_flags.len(), 1);
    assert!(
        has_use_seek(single_flags[0].1),
        "{label}: single unique must emit USE_SEEK (execute.rs falls back on NULL)"
    );

    // Insert NULLs first (cursor unpositioned on row 1!), interleaved with non-NULLs,
    // repeated NULLs, and enough rows to split index pages.
    let seeks_null = exec_counting_index_seeks(conn, "INSERT INTO u_single VALUES (1, NULL)");
    assert_eq!(
        seeks_null, 1,
        "{label}: NULL insert skips NoConflict seek and falls back to IdxInsert seek (1 seek)"
    );
    conn.execute("INSERT INTO u_single VALUES (2, NULL), (3, 10), (4, NULL), (5, 20)")
        .unwrap();
    assert_unique_constraint_err(
        conn.execute("INSERT INTO u_single VALUES (6, 10)")
            .unwrap_err(),
        "u_single.a",
    );
    for i in 0..80i64 {
        let id = 10 + i;
        if i % 3 == 0 {
            conn.execute(format!("INSERT INTO u_single VALUES ({id}, NULL)"))
                .unwrap();
        } else {
            conn.execute(format!(
                "INSERT INTO u_single VALUES ({id}, {})",
                100 + i * 5
            ))
            .unwrap();
        }
    }
    let expected_null_count = 3 + (0..80).filter(|i| i % 3 == 0).count();
    let expected_non_null_count = 2 + (0..80).filter(|i| i % 3 != 0).count();
    assert_eq!(
        rows_pipe(conn, "SELECT COUNT(*) FROM u_single WHERE a IS NULL"),
        vec![expected_null_count.to_string()]
    );
    assert_eq!(
        rows_pipe(conn, "SELECT COUNT(*) FROM u_single WHERE a IS NOT NULL"),
        vec![expected_non_null_count.to_string()]
    );
    assert_eq!(
        rows_pipe(conn, "SELECT COUNT(*) FROM u_single"),
        vec![(expected_null_count + expected_non_null_count).to_string()]
    );

    // Composite UNIQUE(a, b): (NULL, 1), (1, NULL), (NULL, NULL), duplicates of each,
    // interleaved with non-NULL colliding & non-colliding rows.
    conn.execute(format!(
        "CREATE TABLE u_comp(id {pk_type} PRIMARY KEY, a INT, b INT, UNIQUE(a, b))"
    ))
    .unwrap();
    let comp_flags = explain_idx_insert_flags(conn, "INSERT INTO u_comp VALUES (1, NULL, 1)");
    assert_eq!(comp_flags.len(), 1);
    assert!(has_use_seek(comp_flags[0].1));

    conn.execute(
        "INSERT INTO u_comp VALUES \
         (1, NULL, 1), (2, 1, NULL), (3, NULL, NULL), \
         (4, NULL, 1), (5, 1, NULL), (6, NULL, NULL), \
         (7, 1, 1), (8, 2, 2), (9, NULL, 1), (10, 1, NULL), (11, NULL, NULL)",
    )
    .unwrap();

    assert_unique_constraint_err(
        conn.execute("INSERT INTO u_comp VALUES (12, 1, 1)")
            .unwrap_err(),
        "u_comp.a, u_comp.b",
    );
    let seeks = exec_counting_index_seeks(conn, "INSERT INTO u_comp VALUES (13, 3, 3)");
    assert_eq!(seeks, 1);

    assert_eq!(rows_pipe(conn, "SELECT COUNT(*) FROM u_comp"), vec!["12"]);
    assert_eq!(
        rows_pipe(
            conn,
            "SELECT COUNT(*) FROM u_comp WHERE a IS NULL AND b = 1"
        ),
        vec!["3"]
    );
    assert_eq!(
        rows_pipe(
            conn,
            "SELECT COUNT(*) FROM u_comp WHERE a = 1 AND b IS NULL"
        ),
        vec!["3"]
    );
    assert_eq!(
        rows_pipe(
            conn,
            "SELECT COUNT(*) FROM u_comp WHERE a IS NULL AND b IS NULL"
        ),
        vec!["3"]
    );
    assert_eq!(
        rows_pipe(
            conn,
            "SELECT id, a, b FROM u_comp WHERE a IS NOT NULL AND b IS NOT NULL ORDER BY a, b"
        ),
        vec!["7|1|1", "8|2|2", "13|3|3"]
    );
    assert_integrity_ok(conn, label);
}

/// Do: insert multiple NULLs and mixed `(NULL, 1)`, `(1, NULL)`, `(NULL, NULL)` alongside non-NULL
/// colliding and non-colliding keys in both SQLite and PostgreSQL dialects.
/// Expect: `USE_SEEK` is emitted, `execute.rs` falls back cleanly on NULL keys, exact row counts
/// hold, non-NULL duplicates are rejected, and `PRAGMA integrity_check = ok` (`T-T1.7.1`, `T-PG.9.3`).
#[test]
fn null_keys_single_and_composite_sqlite_and_postgres() {
    let (_db_sq, conn_sq) = open_sqlite_mem();
    verify_null_keys_scenario(&conn_sq, "INTEGER", "sqlite null keys");
    assert_eq!(rows_pipe(&conn_sq, "PRAGMA integrity_check"), vec!["ok"]);

    let (_db_pg, conn_pg) = open_pg_mem();
    verify_null_keys_scenario(&conn_pg, "BIGINT", "postgres null keys");
    assert_eq!(rows_pipe(&conn_pg, "PRAGMA integrity_check"), vec!["ok"]);
}

fn verify_multi_unique_upsert(conn: &Arc<Connection>, pk_type: &str, label: &str) {
    conn.execute(format!(
        "CREATE TABLE m(id {pk_type} PRIMARY KEY, u1 TEXT UNIQUE, u2 INT UNIQUE, payload TEXT)"
    ))
    .unwrap();

    let upsert_u1 = "INSERT INTO m VALUES (1, 'a', 10, 'v1') \
                     ON CONFLICT(u1) DO UPDATE SET payload = excluded.payload";
    let flags = explain_idx_insert_flags(conn, upsert_u1);
    let use_seek_in_commit = flags.iter().filter(|(_, p5)| has_use_seek(*p5)).count();
    assert_eq!(
        use_seek_in_commit, 2,
        "{label}: both unique commit-phase IdxInserts must emit USE_SEEK: {flags:?}"
    );

    let seeks = exec_counting_index_seeks(conn, upsert_u1);
    assert_eq!(
        seeks, 2,
        "{label}: expected 2 index seeks on non-conflict upsert"
    );

    // Seed row 2 before the multi-row upsert so `(5, 'b', 50, 'should_skip')` collides with a
    // pre-existing row and is skipped by `WHERE m.u2 < 20` on both SQLite and PostgreSQL 19.
    conn.execute("INSERT INTO m VALUES (2, 'b', 20, 'v2')")
        .unwrap();

    // Multi-row interleaved: conflict on u1, NULL u1 + non-NULL u2,
    // conflict on pre-existing row with WHERE false (skipped), then fresh non-conflict.
    conn.execute(
        "INSERT INTO m VALUES \
         (3, 'a', 30, 'v1_upd'), \
         (4, NULL, 40, 'v4'), \
         (5, 'b', 50, 'should_skip'), \
         (6, 'c', 60, 'v6') \
         ON CONFLICT(u1) DO UPDATE SET payload = excluded.payload WHERE m.u2 < 20",
    )
    .unwrap();

    // Conflict on 2nd unique index (u2) when ON CONFLICT targets u1 must fail cleanly
    assert_unique_constraint_err(
        conn.execute(
            "INSERT INTO m VALUES (7, 'd', 20, 'boom') \
             ON CONFLICT(u1) DO UPDATE SET payload = 'nope'",
        )
        .unwrap_err(),
        "m.u2",
    );

    // Conflict on 2nd unique index (u2) handled by ON CONFLICT(u2) DO UPDATE updating u1
    conn.execute(
        "INSERT INTO m VALUES (8, 'e', 20, 'v2_upd'), (9, 'f', 90, 'v9') \
         ON CONFLICT(u2) DO UPDATE SET u1 = excluded.u1, payload = excluded.payload",
    )
    .unwrap();

    // ON CONFLICT DO NOTHING hitting both u1 and u2 and inserting non-conflicts
    conn.execute(
        "INSERT INTO m VALUES \
         (10, 'a', 100, 'skip_u1'), \
         (11, 'z', 60, 'skip_u2'), \
         (12, 'g', 120, 'v12') \
         ON CONFLICT DO NOTHING",
    )
    .unwrap();

    let expected = vec![
        "1|a|10|v1_upd",
        "2|e|20|v2_upd",
        "4|NULL|40|v4",
        "6|c|60|v6",
        "9|f|90|v9",
        "12|g|120|v12",
    ];
    assert_eq!(
        rows_pipe(conn, "SELECT id, u1, u2, payload FROM m ORDER BY id"),
        expected
    );
    assert_eq!(
        rows_pipe(
            conn,
            "SELECT u1, id FROM m WHERE u1 IS NOT NULL ORDER BY u1"
        ),
        vec!["a|1", "c|6", "e|2", "f|9", "g|12"]
    );
    assert_eq!(
        rows_pipe(conn, "SELECT u2, id FROM m ORDER BY u2"),
        vec!["10|1", "20|2", "40|4", "60|6", "90|9", "120|12"]
    );
    assert_integrity_ok(conn, label);

    // Inserting and re-hitting a key in the SAME `ON CONFLICT(u1) DO UPDATE ... WHERE <false>`
    // statement skips cleanly on SQLite, while PostgreSQL 19 checks `TM_SelfModified` before
    // `WHERE`, raising SQLSTATE `21000` and rolling back atomically.
    let same_stmt_sql = "INSERT INTO m VALUES \
                         (20, 'dup', 200, 'first'), \
                         (21, 'dup', 210, 'second') \
                         ON CONFLICT(u1) DO UPDATE SET payload = excluded.payload WHERE m.u2 < 200";
    if conn.dialect().name() == "postgres" {
        let err = conn.execute(same_stmt_sql).unwrap_err();
        match err {
            LimboError::Postgres { sqlstate, message } => {
                assert_eq!(
                    sqlstate, "21000",
                    "{label}: expected SQLSTATE 21000, got {sqlstate} ({message})"
                );
                assert!(
                    message.contains("cannot affect row a second time"),
                    "{label}: unexpected 21000 message: {message}"
                );
            }
            other => panic!("{label}: expected LimboError::Postgres(21000), got {other:?}"),
        }
        assert_eq!(
            rows_pipe(conn, "SELECT id, u1, u2, payload FROM m ORDER BY id"),
            expected,
            "{label}: PG 21000 must roll back atomically"
        );
    } else {
        conn.execute(same_stmt_sql).unwrap();
        let mut expected_sq = expected;
        expected_sq.push("20|dup|200|first");
        assert_eq!(
            rows_pipe(conn, "SELECT id, u1, u2, payload FROM m ORDER BY id"),
            expected_sq,
            "{label}: SQLite skips intra-statement WHERE-false conflict"
        );
    }
    assert_integrity_ok(conn, label);
}

/// Do: execute multi-unique `ON CONFLICT DO UPDATE` and `ON CONFLICT DO NOTHING` (conflicts on 1st
/// and 2nd unique indexes interleaved with non-conflicts and NULLs) on SQLite and PostgreSQL.
/// Expect: no stale cursor corruption, exact rows across full scan and both unique indexes, and
/// `PRAGMA integrity_check = ok` (`T-T1.7.1`, `T-PG.9.3`).
#[test]
fn multi_unique_upsert_do_update_and_do_nothing_sqlite_and_postgres() {
    let (_db_sq, conn_sq) = open_sqlite_mem();
    verify_multi_unique_upsert(&conn_sq, "INTEGER", "sqlite multi-unique upsert");
    assert_eq!(rows_pipe(&conn_sq, "PRAGMA integrity_check"), vec!["ok"]);

    let (_db_pg, conn_pg) = open_pg_mem();
    verify_multi_unique_upsert(&conn_pg, "BIGINT", "postgres multi-unique upsert");
    assert_eq!(rows_pipe(&conn_pg, "PRAGMA integrity_check"), vec!["ok"]);
}

/// Do: inspect `EXPLAIN` and run inserts under statement `OR REPLACE`, DDL `UNIQUE ON CONFLICT REPLACE`
/// (mixed ABORT + REPLACE, both plain and combined with `ON CONFLICT DO UPDATE`), DDL `INTEGER
/// PRIMARY KEY ON CONFLICT REPLACE`, DDL `NOT NULL ON CONFLICT REPLACE`, combined `OR REPLACE ...
/// ON CONFLICT DO UPDATE`, and non-REPLACE `OR IGNORE/ABORT/ROLLBACK/FAIL`.
/// Expect: ZERO `USE_SEEK` on any REPLACE table/statement, `USE_SEEK` present on non-REPLACE `OR`
/// modes, exact SQLite conflict semantics, and `PRAGMA integrity_check = ok` (`T-T1.7.1`).
#[test]
fn statement_or_replace_and_ddl_replace_exclude_use_seek() {
    let (_db, conn) = open_sqlite_mem();

    // 1. Statement-level INSERT OR REPLACE
    conn.execute("CREATE TABLE r_stmt(id INTEGER PRIMARY KEY, u1 TEXT UNIQUE, u2 TEXT UNIQUE)")
        .unwrap();
    let flags =
        explain_idx_insert_flags(&conn, "INSERT OR REPLACE INTO r_stmt VALUES (1, 'a', 'x')");
    assert_eq!(flags.len(), 2);
    assert!(
        flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "INSERT OR REPLACE must NOT emit USE_SEEK: {flags:?}"
    );
    conn.execute("INSERT INTO r_stmt VALUES (1, 'a', 'x'), (2, 'b', 'y')")
        .unwrap();
    conn.execute("INSERT OR REPLACE INTO r_stmt VALUES (3, 'c', 'x')")
        .unwrap();
    assert_eq!(
        rows_pipe(&conn, "SELECT id, u1, u2 FROM r_stmt ORDER BY id"),
        vec!["2|b|y", "3|c|x"]
    );
    assert_integrity_ok(&conn, "statement OR REPLACE");

    // 2. Mixed DDL: u1 is ABORT, u2 is ON CONFLICT REPLACE.
    // A conflict on u2 deletes the earlier row (moving u1's cursor via IdxDelete) BEFORE u1 commits.
    conn.execute(
        "CREATE TABLE r_ddl(id INTEGER PRIMARY KEY, u1 TEXT UNIQUE, u2 TEXT UNIQUE ON CONFLICT REPLACE)",
    )
    .unwrap();
    let ddl_flags = explain_idx_insert_flags(&conn, "INSERT INTO r_ddl VALUES (1, 'a', 'x')");
    assert_eq!(ddl_flags.len(), 2);
    assert!(
        ddl_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "DDL UNIQUE ON CONFLICT REPLACE must exclude USE_SEEK on ALL indexes: {ddl_flags:?}"
    );
    // Even with ON CONFLICT(u1) DO UPDATE, u2's DDL REPLACE still executes IdxDelete before commit!
    let ddl_upsert_flags = explain_idx_insert_flags(
        &conn,
        "INSERT INTO r_ddl VALUES (1, 'a', 'x') ON CONFLICT(u1) DO UPDATE SET u2 = excluded.u2",
    );
    assert!(
        ddl_upsert_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "DDL REPLACE + UPSERT must exclude USE_SEEK on ALL indexes: {ddl_upsert_flags:?}"
    );
    conn.execute("INSERT INTO r_ddl VALUES (1, 'a', 'x'), (2, 'b', 'y')")
        .unwrap();
    conn.execute("INSERT INTO r_ddl VALUES (3, 'z', 'x')")
        .unwrap();
    assert_unique_constraint_err(
        conn.execute("INSERT INTO r_ddl VALUES (4, 'b', 'w')")
            .unwrap_err(),
        "r_ddl.u1",
    );
    // Conflict on u2 (DDL REPLACE) during ON CONFLICT(u1) DO UPDATE replaces row 3 and commits u1='q'
    conn.execute(
        "INSERT INTO r_ddl VALUES (5, 'q', 'x') ON CONFLICT(u1) DO UPDATE SET u2 = excluded.u2",
    )
    .unwrap();
    assert_eq!(
        rows_pipe(&conn, "SELECT id, u1, u2 FROM r_ddl ORDER BY id"),
        vec!["2|b|y", "5|q|x"]
    );
    assert_eq!(
        rows_pipe(&conn, "SELECT u1, id FROM r_ddl ORDER BY u1"),
        vec!["b|2", "q|5"]
    );
    assert_integrity_ok(&conn, "DDL UNIQUE ON CONFLICT REPLACE");

    // 3. DDL INTEGER PRIMARY KEY ON CONFLICT REPLACE beside a plain UNIQUE column
    conn.execute("CREATE TABLE r_ipk(id INTEGER PRIMARY KEY ON CONFLICT REPLACE, u TEXT UNIQUE)")
        .unwrap();
    let ipk_flags = explain_idx_insert_flags(&conn, "INSERT INTO r_ipk VALUES (1, 'a')");
    assert!(
        ipk_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "DDL IPK ON CONFLICT REPLACE must exclude USE_SEEK: {ipk_flags:?}"
    );
    conn.execute("INSERT INTO r_ipk VALUES (1, 'a'), (2, 'b')")
        .unwrap();
    conn.execute("INSERT INTO r_ipk VALUES (1, 'c')").unwrap();
    assert_eq!(
        rows_pipe(&conn, "SELECT id, u FROM r_ipk ORDER BY id"),
        vec!["1|c", "2|b"]
    );
    assert_integrity_ok(&conn, "DDL IPK ON CONFLICT REPLACE");

    // 4. DDL NOT NULL ON CONFLICT REPLACE beside UNIQUE
    conn.execute(
        "CREATE TABLE r_nn(id INTEGER PRIMARY KEY, a INT NOT NULL ON CONFLICT REPLACE DEFAULT 7, u TEXT UNIQUE)",
    )
    .unwrap();
    let nn_flags = explain_idx_insert_flags(&conn, "INSERT INTO r_nn VALUES (1, NULL, 'k1')");
    assert!(
        nn_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "DDL NOT NULL ON CONFLICT REPLACE must exclude USE_SEEK: {nn_flags:?}"
    );
    conn.execute("INSERT INTO r_nn VALUES (1, NULL, 'k1')")
        .unwrap();
    assert_eq!(
        rows_pipe(&conn, "SELECT id, a, u FROM r_nn"),
        vec!["1|7|k1"]
    );
    assert_integrity_ok(&conn, "DDL NOT NULL ON CONFLICT REPLACE");

    // 4b. Table-level composite PRIMARY KEY(a, b) ON CONFLICT REPLACE beside plain UNIQUE
    conn.execute(
        "CREATE TABLE r_cpk(a INT, b INT, u TEXT UNIQUE, PRIMARY KEY(a, b) ON CONFLICT REPLACE)",
    )
    .unwrap();
    let cpk_flags = explain_idx_insert_flags(&conn, "INSERT INTO r_cpk VALUES (1, 1, 'u1')");
    assert_eq!(cpk_flags.len(), 2);
    assert!(
        cpk_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "table-level PK ON CONFLICT REPLACE must exclude USE_SEEK: {cpk_flags:?}"
    );
    conn.execute("INSERT INTO r_cpk VALUES (1, 1, 'u1'), (2, 2, 'u2')")
        .unwrap();
    conn.execute("INSERT INTO r_cpk VALUES (1, 1, 'u3')")
        .unwrap();
    assert_eq!(
        rows_pipe(&conn, "SELECT a, b, u FROM r_cpk ORDER BY a, b"),
        vec!["1|1|u3", "2|2|u2"]
    );
    assert_integrity_ok(&conn, "table-level PK ON CONFLICT REPLACE");

    // 5. Combined INSERT OR REPLACE ... ON CONFLICT(u1) DO UPDATE
    let combo_flags = explain_idx_insert_flags(
        &conn,
        "INSERT OR REPLACE INTO r_stmt VALUES (10, 'm', 'n') ON CONFLICT(u1) DO UPDATE SET u2 = excluded.u2",
    );
    assert!(
        combo_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "INSERT OR REPLACE + UPSERT must exclude USE_SEEK: {combo_flags:?}"
    );

    // 6. Non-REPLACE OR clauses (IGNORE, ABORT, ROLLBACK, FAIL) DO emit USE_SEEK and preserve semantics
    conn.execute("CREATE TABLE r_other(id INTEGER PRIMARY KEY, u TEXT UNIQUE)")
        .unwrap();
    for mode in ["IGNORE", "ABORT", "ROLLBACK", "FAIL"] {
        let sql = format!("INSERT OR {mode} INTO r_other VALUES (1, 'k1')");
        let mode_flags = explain_idx_insert_flags(&conn, &sql);
        assert_eq!(mode_flags.len(), 1);
        assert!(
            has_use_seek(mode_flags[0].1),
            "INSERT OR {mode} must emit USE_SEEK: {mode_flags:?}"
        );
    }
    conn.execute("INSERT OR IGNORE INTO r_other VALUES (1, 'k1'), (2, 'k1'), (3, 'k3')")
        .unwrap();
    assert_eq!(
        rows_pipe(&conn, "SELECT id, u FROM r_other ORDER BY id"),
        vec!["1|k1", "3|k3"]
    );
    assert_unique_constraint_err(
        conn.execute("INSERT OR FAIL INTO r_other VALUES (4, 'k4'), (5, 'k1'), (6, 'k6')")
            .unwrap_err(),
        "r_other.u",
    );
    assert_eq!(
        rows_pipe(&conn, "SELECT id, u FROM r_other ORDER BY id"),
        vec!["1|k1", "3|k3", "4|k4"]
    );
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO r_other VALUES (7, 'k7')")
        .unwrap();
    assert_unique_constraint_err(
        conn.execute("INSERT OR ROLLBACK INTO r_other VALUES (8, 'k1')")
            .unwrap_err(),
        "r_other.u",
    );
    assert_eq!(
        rows_pipe(&conn, "SELECT id, u FROM r_other ORDER BY id"),
        vec!["1|k1", "3|k3", "4|k4"]
    );
    assert_integrity_ok(&conn, "OR IGNORE/ABORT/ROLLBACK/FAIL");
}

/// Do: create BEFORE INSERT, AFTER INSERT (including recursive self-mutating), DELETE/UPDATE,
/// cross-table trigger subprogram, and TEMP triggers on unique-indexed tables, then inspect
/// `EXPLAIN` and run inserts.
/// Expect: ZERO `USE_SEEK` on every triggered table (and inside trigger subprograms), exact
/// triggered rows, and `PRAGMA integrity_check = ok` (`T-T1.7.1`).
#[test]
fn triggers_exclude_use_seek_and_preserve_integrity() {
    let (_db, conn) = open_sqlite_mem();
    conn.execute("PRAGMA recursive_triggers = ON").unwrap();

    // 1. BEFORE INSERT trigger mutating the same table (insert + delete)
    conn.execute("CREATE TABLE tb(id INTEGER PRIMARY KEY, u TEXT UNIQUE, gen INT)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER tr_before BEFORE INSERT ON tb WHEN NEW.gen = 0 BEGIN \
            INSERT INTO tb(u, gen) VALUES (NEW.u || '_pre', 1); \
            DELETE FROM tb WHERE u = NEW.u || '_stale'; \
         END",
    )
    .unwrap();
    let tb_flags = explain_idx_insert_flags(&conn, "INSERT INTO tb(u, gen) VALUES ('a', 0)");
    assert!(
        tb_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "BEFORE INSERT trigger must exclude USE_SEEK: {tb_flags:?}"
    );
    conn.execute("INSERT INTO tb(u, gen) VALUES ('a_stale', 1)")
        .unwrap();
    conn.execute("INSERT INTO tb(u, gen) VALUES ('a', 0), ('b', 0)")
        .unwrap();
    assert_eq!(
        rows_pipe(&conn, "SELECT u, gen FROM tb ORDER BY u"),
        vec!["a|0", "a_pre|1", "b|0", "b_pre|1"]
    );
    assert_integrity_ok(&conn, "BEFORE INSERT mutating trigger");

    // 2. Recursive AFTER INSERT trigger inserting & updating rows in the same table
    conn.execute("CREATE TABLE ta(id INTEGER PRIMARY KEY, u TEXT UNIQUE, depth INT)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER tr_after AFTER INSERT ON ta WHEN NEW.depth > 0 BEGIN \
            INSERT INTO ta(u, depth) VALUES (NEW.u || '_c', NEW.depth - 1); \
            UPDATE ta SET u = NEW.u || '_u' WHERE id = NEW.id AND NEW.depth = 1; \
         END",
    )
    .unwrap();
    let ta_flags = explain_idx_insert_flags(&conn, "INSERT INTO ta(u, depth) VALUES ('r', 2)");
    assert!(
        ta_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "AFTER INSERT trigger must exclude USE_SEEK: {ta_flags:?}"
    );
    conn.execute("INSERT INTO ta(u, depth) VALUES ('r', 2)")
        .unwrap();
    assert_eq!(
        rows_pipe(&conn, "SELECT u, depth FROM ta ORDER BY id"),
        vec!["r|2", "r_c_u|1", "r_c_c|0"]
    );
    assert_integrity_ok(&conn, "AFTER INSERT recursive trigger");

    // 3. DELETE/UPDATE-only trigger on table must also exclude USE_SEEK
    conn.execute("CREATE TABLE td(id INTEGER PRIMARY KEY, u TEXT UNIQUE)")
        .unwrap();
    conn.execute("CREATE TABLE td_log(x TEXT)").unwrap();
    conn.execute(
        "CREATE TRIGGER tr_del AFTER DELETE ON td BEGIN INSERT INTO td_log VALUES (OLD.u); END",
    )
    .unwrap();
    let td_flags = explain_idx_insert_flags(&conn, "INSERT INTO td VALUES (1, 'k1')");
    assert!(
        td_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "DELETE trigger on table must exclude USE_SEEK: {td_flags:?}"
    );

    // 3b. BEFORE UPDATE trigger + ON CONFLICT DO UPDATE must exclude USE_SEEK
    conn.execute("CREATE TABLE tu(id INTEGER PRIMARY KEY, u TEXT UNIQUE, v INT)")
        .unwrap();
    conn.execute("CREATE TABLE tu_log(old_v INT, new_v INT)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER tr_upd BEFORE UPDATE ON tu BEGIN \
            INSERT INTO tu_log VALUES (OLD.v, NEW.v); \
         END",
    )
    .unwrap();
    let tu_flags = explain_idx_insert_flags(
        &conn,
        "INSERT INTO tu VALUES (1, 'a', 10) ON CONFLICT(u) DO UPDATE SET v = excluded.v",
    );
    assert!(
        tu_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "BEFORE UPDATE trigger must exclude USE_SEEK: {tu_flags:?}"
    );
    conn.execute("INSERT INTO tu VALUES (1, 'a', 10)").unwrap();
    conn.execute(
        "INSERT INTO tu VALUES (2, 'a', 20), (3, 'b', 30) \
         ON CONFLICT(u) DO UPDATE SET v = excluded.v",
    )
    .unwrap();
    assert_eq!(
        rows_pipe(&conn, "SELECT id, u, v FROM tu ORDER BY id"),
        vec!["1|a|20", "3|b|30"]
    );
    assert_eq!(
        rows_pipe(&conn, "SELECT old_v, new_v FROM tu_log"),
        vec!["10|20"]
    );
    assert_integrity_ok(&conn, "BEFORE UPDATE trigger + UPSERT");

    // 4. Cross-table trigger subprogram inserting into another unique-indexed table must fail closed
    conn.execute("CREATE TABLE trig_src(id INTEGER PRIMARY KEY, u TEXT UNIQUE)")
        .unwrap();
    conn.execute("CREATE TABLE trig_dst(id INTEGER PRIMARY KEY, u TEXT UNIQUE)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER tr_copy AFTER INSERT ON trig_src BEGIN \
            INSERT INTO trig_dst(u) VALUES (NEW.u || '_dst'); \
         END",
    )
    .unwrap();
    let cross_flags = explain_idx_insert_flags(&conn, "INSERT INTO trig_src VALUES (1, 'x')");
    assert!(
        cross_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "outer and trigger-subprogram IdxInserts must exclude USE_SEEK: {cross_flags:?}"
    );
    conn.execute("INSERT INTO trig_src VALUES (1, 'x'), (2, 'y')")
        .unwrap();
    assert_eq!(
        rows_pipe(&conn, "SELECT u FROM trig_dst ORDER BY u"),
        vec!["x_dst", "y_dst"]
    );
    assert_integrity_ok(&conn, "cross-table trigger subprogram");

    // 5. TEMP trigger targeting a main table must also exclude USE_SEEK
    conn.execute("CREATE TABLE t_main(id INTEGER PRIMARY KEY, u TEXT UNIQUE)")
        .unwrap();
    let before_temp = explain_idx_insert_flags(&conn, "INSERT INTO t_main VALUES (1, 'k1')");
    assert!(has_use_seek(before_temp[0].1));

    conn.execute("CREATE TEMP TRIGGER tr_temp AFTER INSERT ON t_main BEGIN SELECT 1; END")
        .unwrap();
    let after_temp = explain_idx_insert_flags(&conn, "INSERT INTO t_main VALUES (1, 'k1')");
    assert!(
        after_temp.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "TEMP trigger targeting main table must exclude USE_SEEK: {after_temp:?}"
    );
    conn.execute("INSERT INTO t_main VALUES (1, 'k1'), (2, 'k2')")
        .unwrap();
    assert_integrity_ok(&conn, "TEMP trigger on main table");
}

/// Do: test self-referencing `ON DELETE CASCADE`, `ON UPDATE CASCADE`, `SET NULL`, `SET DEFAULT`,
/// parent-child `ON DELETE CASCADE`, dangling FK with `foreign_keys = OFF`, and plain `NO ACTION` FK.
/// Expect: ZERO `USE_SEEK` on any table participating in `CASCADE`/`SET NULL`/`SET DEFAULT`,
/// cascading updates/deletes preserve exact rows and `PRAGMA integrity_check = ok`, and dangling FK
/// with `foreign_keys = OFF` still inserts without error (`T-T1.7.1`).
#[test]
fn foreign_key_cascade_set_null_set_default_exclude_use_seek() {
    let (_db, conn) = open_sqlite_mem();
    conn.execute("PRAGMA foreign_keys = ON").unwrap();

    // 1. Self-referencing FK ON DELETE CASCADE + ON UPDATE CASCADE
    conn.execute(
        "CREATE TABLE tree( \
            id INTEGER PRIMARY KEY, \
            code TEXT UNIQUE, \
            parent_code TEXT REFERENCES tree(code) ON DELETE CASCADE ON UPDATE CASCADE \
         )",
    )
    .unwrap();
    let tree_flags = explain_idx_insert_flags(&conn, "INSERT INTO tree VALUES (1, 'root', NULL)");
    assert!(
        tree_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "self-FK CASCADE must exclude USE_SEEK: {tree_flags:?}"
    );
    conn.execute(
        "INSERT INTO tree VALUES (1, 'root', NULL), (2, 'child', 'root'), (3, 'leaf', 'child')",
    )
    .unwrap();
    // Upsert updating parent's code triggers ON UPDATE CASCADE onto child
    conn.execute(
        "INSERT INTO tree VALUES (1, 'root', NULL) \
         ON CONFLICT(id) DO UPDATE SET code = 'root_v2'",
    )
    .unwrap();
    assert_eq!(
        rows_pipe(&conn, "SELECT id, code, parent_code FROM tree ORDER BY id"),
        vec!["1|root_v2|NULL", "2|child|root_v2", "3|leaf|child"]
    );
    // INSERT OR REPLACE triggers ON DELETE CASCADE on children
    conn.execute("INSERT OR REPLACE INTO tree VALUES (1, 'root_v3', NULL)")
        .unwrap();
    assert_eq!(
        rows_pipe(&conn, "SELECT id, code, parent_code FROM tree ORDER BY id"),
        vec!["1|root_v3|NULL"]
    );
    assert_integrity_ok(&conn, "self-FK CASCADE");

    // 2. Self-FK ON DELETE SET NULL & ON DELETE SET DEFAULT
    conn.execute(
        "CREATE TABLE fk_sn(id INTEGER PRIMARY KEY, u TEXT UNIQUE, p INT REFERENCES fk_sn(id) ON DELETE SET NULL)",
    )
    .unwrap();
    let sn_flags = explain_idx_insert_flags(&conn, "INSERT INTO fk_sn VALUES (1, 'a', NULL)");
    assert!(
        sn_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "FK ON DELETE SET NULL must exclude USE_SEEK: {sn_flags:?}"
    );

    conn.execute(
        "CREATE TABLE fk_sd(id INTEGER PRIMARY KEY, u TEXT UNIQUE, p INT DEFAULT 0 REFERENCES fk_sd(id) ON DELETE SET DEFAULT)",
    )
    .unwrap();
    let sd_flags = explain_idx_insert_flags(&conn, "INSERT INTO fk_sd VALUES (0, 'z', NULL)");
    assert!(
        sd_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "FK ON DELETE SET DEFAULT must exclude USE_SEEK: {sd_flags:?}"
    );

    // 3. Parent-child ON DELETE CASCADE: BOTH parent and child exclude USE_SEEK
    conn.execute("CREATE TABLE fk_parent(id INTEGER PRIMARY KEY, u TEXT UNIQUE)")
        .unwrap();
    conn.execute(
        "CREATE TABLE fk_child(id INTEGER PRIMARY KEY, u TEXT UNIQUE, pid INT REFERENCES fk_parent(id) ON DELETE CASCADE)",
    )
    .unwrap();
    let parent_flags = explain_idx_insert_flags(&conn, "INSERT INTO fk_parent VALUES (1, 'p1')");
    let child_flags = explain_idx_insert_flags(&conn, "INSERT INTO fk_child VALUES (1, 'c1', 1)");
    assert!(
        parent_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "parent referenced by CASCADE FK must exclude USE_SEEK: {parent_flags:?}"
    );
    assert!(
        child_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "child declaring CASCADE FK must exclude USE_SEEK: {child_flags:?}"
    );

    // 4. Non-cascading FK (NO ACTION): read-only parent check, safe & enforces FK constraint
    conn.execute("CREATE TABLE p_noact(id INTEGER PRIMARY KEY, u TEXT UNIQUE)")
        .unwrap();
    conn.execute(
        "CREATE TABLE c_noact(id INTEGER PRIMARY KEY, u TEXT UNIQUE, pid INT REFERENCES p_noact(id))",
    )
    .unwrap();
    let noact_flags = explain_idx_insert_flags(&conn, "INSERT INTO c_noact VALUES (1, 'c1', 1)");
    assert_eq!(noact_flags.len(), 1);
    assert!(has_use_seek(noact_flags[0].1));
    conn.execute("INSERT INTO p_noact VALUES (1, 'p1')")
        .unwrap();
    conn.execute("INSERT INTO c_noact VALUES (1, 'c1', 1)")
        .unwrap();
    assert!(
        matches!(
            conn.execute("INSERT INTO c_noact VALUES (2, 'c2', 999)"),
            Err(LimboError::ForeignKeyConstraint(_))
        ),
        "NO ACTION FK violation must still be rejected"
    );
    assert_integrity_ok(&conn, "FK NO ACTION");

    // 5. Dangling FK with PRAGMA foreign_keys = OFF must NOT fail translation and still excludes USE_SEEK
    let (_db2, conn2) = open_sqlite_mem();
    conn2.execute("PRAGMA foreign_keys = OFF").unwrap();
    conn2
        .execute(
            "CREATE TABLE dangling(id INTEGER PRIMARY KEY, u TEXT UNIQUE, pid INT REFERENCES missing_tbl(id) ON DELETE CASCADE)",
        )
        .unwrap();
    let dangling_flags =
        explain_idx_insert_flags(&conn2, "INSERT INTO dangling VALUES (1, 'k1', 42)");
    assert!(
        dangling_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "dangling CASCADE FK must fail closed without USE_SEEK: {dangling_flags:?}"
    );
    conn2
        .execute("INSERT INTO dangling VALUES (1, 'k1', 42)")
        .unwrap();
    assert_integrity_ok(&conn2, "dangling FK with foreign_keys=OFF");
}

/// Do: test partial unique indexes (`WHERE flag = 1`) in both SQLite and PostgreSQL, a table mixing
/// one full unique index + one partial unique index, an expression unique index, and a `WITHOUT ROWID`
/// table.
/// Expect: ZERO `USE_SEEK` on partial unique, expression unique, and `WITHOUT ROWID`; `USE_SEEK`
/// emitted ONLY on the full unique index beside a partial one; exact uniqueness & predicate behavior
/// and `PRAGMA integrity_check = ok` (`T-T1.7.1`, `T-PG.9.3`).
#[test]
fn partial_unique_index_and_expression_index_and_without_rowid_exclude_use_seek() {
    // 1. SQLite partial unique index
    let (_db, conn) = open_sqlite_mem();
    conn.execute("CREATE TABLE p(id INTEGER PRIMARY KEY, u TEXT, flag INT)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX u_part ON p(u) WHERE flag = 1")
        .unwrap();
    let p_flags = explain_idx_insert_flags(&conn, "INSERT INTO p VALUES (1, 'x', 1)");
    assert_eq!(p_flags.len(), 1);
    assert!(
        !has_use_seek(p_flags[0].1),
        "partial unique index must NOT emit USE_SEEK: {p_flags:?}"
    );
    conn.execute(
        "INSERT INTO p VALUES \
         (1, 'dup', 0), (2, 'dup', 0), (3, 'dup', NULL), \
         (4, 'dup', 1), (5, 'other', 1), (6, 'other', 0)",
    )
    .unwrap();
    assert_unique_constraint_err(
        conn.execute("INSERT INTO p VALUES (7, 'dup', 1)")
            .unwrap_err(),
        "p.u",
    );
    assert_eq!(
        rows_pipe(&conn, "SELECT id, u FROM p WHERE flag = 1 ORDER BY u"),
        vec!["4|dup", "5|other"]
    );
    assert_eq!(rows_pipe(&conn, "SELECT COUNT(*) FROM p"), vec!["6"]);
    assert_integrity_ok(&conn, "sqlite partial unique");

    // 2. PostgreSQL partial unique index
    let (_db_pg, conn_pg) = open_pg_mem();
    conn_pg
        .execute("CREATE TABLE p(id BIGINT PRIMARY KEY, u TEXT, flag INT)")
        .unwrap();
    conn_pg
        .execute("CREATE UNIQUE INDEX u_part ON p(u) WHERE flag = 1")
        .unwrap();
    let pg_p_flags = explain_idx_insert_flags(&conn_pg, "INSERT INTO p VALUES (1, 'x', 1)");
    assert_eq!(pg_p_flags.len(), 1);
    assert!(
        !has_use_seek(pg_p_flags[0].1),
        "PG partial unique index must NOT emit USE_SEEK: {pg_p_flags:?}"
    );
    conn_pg
        .execute("INSERT INTO p VALUES (1, 'dup', 0), (2, 'dup', 0), (3, 'dup', 1)")
        .unwrap();
    assert_unique_constraint_err(
        conn_pg
            .execute("INSERT INTO p VALUES (4, 'dup', 1)")
            .unwrap_err(),
        "p.u",
    );
    assert_integrity_ok(&conn_pg, "postgres partial unique");

    // 3. Mixed table: one full unique index (eligible) + one partial unique index (ineligible)
    conn.execute(
        "CREATE TABLE mixed(id INTEGER PRIMARY KEY, full_u TEXT UNIQUE, part_u TEXT, flag INT)",
    )
    .unwrap();
    conn.execute("CREATE UNIQUE INDEX idx_mixed_part ON mixed(part_u) WHERE flag = 1")
        .unwrap();
    let mixed_flags =
        explain_idx_insert_flags(&conn, "INSERT INTO mixed VALUES (1, 'f1', 'p1', 1)");
    assert_eq!(mixed_flags.len(), 2);
    assert_eq!(
        mixed_flags
            .iter()
            .filter(|(_, p5)| has_use_seek(*p5))
            .count(),
        1,
        "only full_u (not partial idx_mixed_part) must emit USE_SEEK: {mixed_flags:?}"
    );
    conn.execute(
        "INSERT INTO mixed VALUES (1, 'f1', 'p1', 0), (2, 'f2', 'p1', 1), (3, 'f3', 'p1', 0)",
    )
    .unwrap();
    assert_unique_constraint_err(
        conn.execute("INSERT INTO mixed VALUES (4, 'f4', 'p1', 1)")
            .unwrap_err(),
        "mixed.part_u",
    );
    assert_unique_constraint_err(
        conn.execute("INSERT INTO mixed VALUES (5, 'f2', 'p9', 0)")
            .unwrap_err(),
        "mixed.full_u",
    );
    assert_integrity_ok(&conn, "mixed full + partial unique");

    // 4. Expression unique index must fail closed (no USE_SEEK)
    conn.execute("CREATE TABLE expr_t(id INTEGER PRIMARY KEY, u TEXT)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX u_expr ON expr_t(lower(u))")
        .unwrap();
    let expr_flags = explain_idx_insert_flags(&conn, "INSERT INTO expr_t VALUES (1, 'Hello')");
    assert_eq!(expr_flags.len(), 1);
    assert!(
        !has_use_seek(expr_flags[0].1),
        "expression unique index must NOT emit USE_SEEK: {expr_flags:?}"
    );
    conn.execute("INSERT INTO expr_t VALUES (1, 'Hello')")
        .unwrap();
    assert_unique_constraint_err(
        conn.execute("INSERT INTO expr_t VALUES (2, 'HELLO')")
            .unwrap_err(),
        "expr_t",
    );
    assert_integrity_ok(&conn, "expression unique index");

    // 4b. Virtual generated column unique index must fail closed (no USE_SEEK)
    let (_db_gen, conn_gen) = open_sqlite_mem_generated_columns();
    conn_gen
        .execute("CREATE TABLE gencol_t(id INTEGER PRIMARY KEY, a INT, v INT GENERATED ALWAYS AS (a * 2) VIRTUAL)")
        .unwrap();
    conn_gen
        .execute("CREATE UNIQUE INDEX u_gencol ON gencol_t(v)")
        .unwrap();
    let gen_flags =
        explain_idx_insert_flags(&conn_gen, "INSERT INTO gencol_t(id, a) VALUES (1, 5)");
    assert_eq!(gen_flags.len(), 1);
    assert!(
        !has_use_seek(gen_flags[0].1),
        "virtual generated column unique index must NOT emit USE_SEEK: {gen_flags:?}"
    );
    conn_gen
        .execute("INSERT INTO gencol_t(id, a) VALUES (1, 5), (2, 6)")
        .unwrap();
    assert_unique_constraint_err(
        conn_gen
            .execute("INSERT INTO gencol_t(id, a) VALUES (3, 5)")
            .unwrap_err(),
        "gencol_t",
    );
    assert_integrity_ok(&conn_gen, "virtual generated column unique index");

    // 5. WITHOUT ROWID table must fail closed (no USE_SEEK)
    let (_db_wr, conn_wr) = open_sqlite_mem_without_rowid();
    conn_wr
        .execute("CREATE TABLE wr(k TEXT PRIMARY KEY, u TEXT UNIQUE) WITHOUT ROWID")
        .unwrap();
    let wr_flags = explain_idx_insert_flags(&conn_wr, "INSERT INTO wr VALUES ('k1', 'u1')");
    assert!(
        wr_flags.iter().all(|(_, p5)| !has_use_seek(*p5)),
        "WITHOUT ROWID must NOT emit USE_SEEK: {wr_flags:?}"
    );
    conn_wr
        .execute("INSERT INTO wr VALUES ('k1', 'u1'), ('k2', 'u2')")
        .unwrap();
    assert_unique_constraint_err(
        conn_wr
            .execute("INSERT INTO wr VALUES ('k3', 'u1')")
            .unwrap_err(),
        "wr.u",
    );
    assert_eq!(
        rows_pipe(&conn_wr, "SELECT k, u FROM wr ORDER BY k"),
        vec!["k1|u1", "k2|u2"]
    );
    assert_integrity_ok(&conn_wr, "WITHOUT ROWID");
}

/// Do: exercise `USE_SEEK` on MVCC (`PRAGMA journal_mode = mvcc`) including checkpoint, delete +
/// reinsert of the exact same `(id, u)`, NULL keys, duplicate rejection, and reopen; and on
/// versioned storage (`ConnectOpts::with_versioned_storage()`).
/// Expect: `USE_SEEK` emitted, exact rows survive checkpoint/reopen, duplicate rejected, and
/// `PRAGMA integrity_check = ok` (`T-T1.7.1`).
#[test]
fn mvcc_and_versioned_storage_unique_use_seek_integrity() {
    // 1. MVCC mode on file DB
    let dir = tempfile::TempDir::new().unwrap();
    let db_path = dir.path().join("mvcc_use_seek.db");
    let db_path_str = db_path.to_str().unwrap();
    {
        let (_db, conn) = open_sqlite_file(db_path_str);
        conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, u TEXT UNIQUE)")
            .unwrap();
        let flags = explain_idx_insert_flags(&conn, "INSERT INTO t VALUES (1, 'alpha')");
        assert_eq!(flags.len(), 1);
        assert!(has_use_seek(flags[0].1));

        conn.execute("INSERT INTO t VALUES (1, 'alpha'), (2, 'beta'), (3, NULL)")
            .unwrap();
        // Checkpoint into B-tree, then delete and re-insert exact same (id=1, u='alpha') before next checkpoint
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.execute("DELETE FROM t WHERE id = 1").unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'alpha'), (4, NULL), (5, 'gamma')")
            .unwrap();
        assert_unique_constraint_err(
            conn.execute("INSERT INTO t VALUES (6, 'alpha')")
                .unwrap_err(),
            "t.u",
        );
        assert_eq!(
            rows_pipe(&conn, "SELECT id, u FROM t ORDER BY id"),
            vec!["1|alpha", "2|beta", "3|NULL", "4|NULL", "5|gamma"]
        );
        assert_integrity_ok(&conn, "mvcc before reopen");
    }
    {
        let (_db, conn) = open_sqlite_file(db_path_str);
        assert_eq!(
            rows_pipe(&conn, "SELECT id, u FROM t ORDER BY id"),
            vec!["1|alpha", "2|beta", "3|NULL", "4|NULL", "5|gamma"]
        );
        assert_eq!(
            rows_pipe(&conn, "SELECT id FROM t WHERE u = 'alpha'"),
            vec!["1"]
        );
        assert_integrity_ok(&conn, "mvcc after reopen");
    }

    // 2. Versioned storage backend
    let v_dir = tempfile::TempDir::new().unwrap();
    let v_path = v_dir.path().join("versioned_use_seek.db");
    let v_path_str = v_path.to_str().unwrap();
    {
        let (_db, conn) = open_sqlite_versioned(v_path_str);
        conn.execute("CREATE TABLE v(id INTEGER PRIMARY KEY, u TEXT UNIQUE)")
            .unwrap();
        let flags = explain_idx_insert_flags(&conn, "INSERT INTO v VALUES (1, 'v1')");
        assert_eq!(flags.len(), 1);
        assert!(has_use_seek(flags[0].1));

        conn.execute("INSERT INTO v VALUES (1, 'v1'), (2, 'v2'), (3, NULL), (4, NULL)")
            .unwrap();
        assert_unique_constraint_err(
            conn.execute("INSERT INTO v VALUES (5, 'v2')").unwrap_err(),
            "v.u",
        );
        assert_eq!(
            rows_pipe(&conn, "SELECT id, u FROM v ORDER BY id"),
            vec!["1|v1", "2|v2", "3|NULL", "4|NULL"]
        );
        assert_eq!(
            rows_pipe(&conn, "SELECT id FROM v WHERE u = 'v2'"),
            vec!["2"]
        );
    }
}
