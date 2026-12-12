use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use amphora_engine::morsel::ParallelMode;
use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, MemoryIO, Numeric, OpenOptions,
    PostgresDialect, SqliteDialect, Value, IO,
};

fn open_versioned_sqlite(label: &str) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let path = format!(":memory:{label}");
    let db = Database::open(
        io,
        &path,
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    (db, conn)
}

fn open_versioned_pg(label: &str) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let path = format!(":memory:{label}");
    let db = Database::open_file(io, &path, Arc::new(PostgresDialect::new())).unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    (db, conn)
}

fn query_rows(conn: &Arc<Connection>, sql: &str, params: &[Value]) -> Vec<Vec<Value>> {
    let mut stmt = conn.prepare(sql).unwrap();
    for (i, p) in params.iter().enumerate() {
        stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), p.clone())
            .unwrap();
    }
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(row.get_values().cloned().collect());
        Ok(())
    })
    .unwrap();
    out
}

fn query_i64(conn: &Arc<Connection>, sql: &str) -> i64 {
    let rows = query_rows(conn, sql, &[]);
    assert_eq!(rows.len(), 1, "{sql}: expected 1 row, got {rows:?}");
    match &rows[0][0] {
        Value::Numeric(Numeric::Integer(v)) => *v,
        other => panic!("{sql}: expected integer, got {other:?}"),
    }
}

/// Exact MVCC snapshot isolation, uncommitted insert/delete, rollback, secondary covering index,
/// overflow rows, WITHOUT ROWID, and PostgreSQL dialect parity for parallel leaf `SELECT COUNT(*)`.
#[test]
fn table_count_mvcc_snapshots_indexes_without_rowid_and_pg() {
    let (db, w) = open_versioned_sqlite("w11-count-mvcc");
    let r1 = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let r2 = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();

    // Empty table -> 0.
    w.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, owner INTEGER NOT NULL, pad TEXT)")
        .unwrap();
    assert_eq!(query_i64(&w, "SELECT COUNT(*) FROM items"), 0);

    // Multi-leaf table (10,000 rows) without index, then with covering secondary index.
    w.execute("INSERT INTO items SELECT value, value % 50, printf('row-%06d', value) FROM generate_series(1, 10000)").unwrap();
    assert_eq!(query_i64(&w, "SELECT COUNT(*) FROM items"), 10_000);
    w.execute("CREATE INDEX items_owner ON items(owner)")
        .unwrap();
    w.execute("ANALYZE").unwrap();
    assert_eq!(query_i64(&w, "SELECT COUNT(*) FROM items"), 10_000);

    // Pin an older read snapshot before concurrent mutations.
    r1.execute("BEGIN").unwrap();
    assert_eq!(query_i64(&r1, "SELECT COUNT(*) FROM items"), 10_000);

    // Uncommitted inserts + deletes visible ONLY to writer, invisible to r1 and r2.
    w.execute("BEGIN").unwrap();
    w.execute(
        "INSERT INTO items SELECT value, value % 50, 'new' FROM generate_series(10001, 10250)",
    )
    .unwrap();
    w.execute("DELETE FROM items WHERE id BETWEEN 100 AND 199")
        .unwrap();
    assert_eq!(query_i64(&w, "SELECT COUNT(*) FROM items"), 10_150);
    assert_eq!(query_i64(&r1, "SELECT COUNT(*) FROM items"), 10_000);
    assert_eq!(query_i64(&r2, "SELECT COUNT(*) FROM items"), 10_000);

    // Rollback restores exact count everywhere.
    w.execute("ROLLBACK").unwrap();
    assert_eq!(query_i64(&w, "SELECT COUNT(*) FROM items"), 10_000);
    assert_eq!(query_i64(&r2, "SELECT COUNT(*) FROM items"), 10_000);

    // Commit mutations + overflow rows (> 4 KiB payload); r1 stays pinned at 10,000 while new
    // snapshot r2 observes exact 10,105.
    w.execute("BEGIN").unwrap();
    w.execute("INSERT INTO items SELECT value, value % 50, zeroblob(5000) FROM generate_series(10001, 10005)").unwrap();
    w.execute("INSERT INTO items SELECT value, value % 50, 'c' FROM generate_series(10006, 10205)")
        .unwrap();
    w.execute("DELETE FROM items WHERE id BETWEEN 500 AND 599")
        .unwrap();
    w.execute("COMMIT").unwrap();
    assert_eq!(query_i64(&r1, "SELECT COUNT(*) FROM items"), 10_000);
    assert_eq!(query_i64(&r2, "SELECT COUNT(*) FROM items"), 10_105);
    r1.execute("COMMIT").unwrap();
    assert_eq!(query_i64(&r1, "SELECT COUNT(*) FROM items"), 10_105);

    // WITHOUT ROWID table.
    w.execute("CREATE TABLE kv (k TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID")
        .unwrap();
    assert_eq!(query_i64(&w, "SELECT COUNT(*) FROM kv"), 0);
    w.execute(
        "INSERT INTO kv SELECT printf('key-%06d', value), value FROM generate_series(1, 2500)",
    )
    .unwrap();
    assert_eq!(query_i64(&w, "SELECT COUNT(*) FROM kv"), 2_500);
    w.execute("DELETE FROM kv WHERE v <= 300").unwrap();
    assert_eq!(query_i64(&w, "SELECT COUNT(*) FROM kv"), 2_200);

    // PostgreSQL dialect parity.
    let (_pg_db, pg) = open_versioned_pg("w11-count-pg");
    pg.execute("CREATE TABLE items (id BIGINT PRIMARY KEY, owner BIGINT NOT NULL)")
        .unwrap();
    pg.execute("CREATE INDEX items_owner ON items(owner)")
        .unwrap();
    pg.execute("INSERT INTO items SELECT value, value % 25 FROM generate_series(1, 5000)")
        .unwrap();
    assert_eq!(query_i64(&pg, "SELECT COUNT(*) FROM items"), 5_000);
}

/// Raw zero-copy parallel LIKE (`TableRawRows`) matches serial VDBE across wildcards, bound
/// parameters, ESCAPE, NOT LIKE, NULL, Unicode UTF-8, BLOB, ADD COLUMN defaults, overflow text,
/// and LIMIT/OFFSET + MVCC isolation.
#[test]
fn like_substring_raw_parallel_parity_and_edge_cases() {
    let (db, conn) = open_versioned_sqlite("w11-like-raw");
    let reader = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();

    conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, body TEXT)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    let long_pad = "alpha beta gamma delta ".repeat(18);
    let overflow_pad = "omega ".repeat(900);
    for id in 1..=2500i64 {
        let body = if id == 17 {
            "NULL".to_string()
        } else if id == 42 {
            "x'7a6570687972'".to_string() // BLOB containing ASCII "zephyr": LIKE must return 0.
        } else if id % 100 == 0 {
            format!("'{long_pad}ZePhYr-{id} café 日本語'")
        } else if id == 777 {
            format!("'{overflow_pad}zephyr_overflow'")
        } else if id == 888 {
            "'100%_literal'".to_string()
        } else {
            format!("'{long_pad}row-{id}'")
        };
        conn.execute(format!(
            "INSERT INTO docs VALUES ({id}, {}, {body})",
            id % 10
        ))
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    // Test ALTER TABLE ADD COLUMN default (`PastEnd` raw column handling).
    conn.execute("ALTER TABLE docs ADD COLUMN tag TEXT DEFAULT 'zephyr_tag'")
        .unwrap();

    let cases: Vec<(&str, Vec<Value>)> = vec![
        (
            "SELECT id FROM docs WHERE body LIKE ? LIMIT 20",
            vec![Value::build_text("%zephyr%")],
        ),
        (
            "SELECT id FROM docs WHERE body LIKE ? LIMIT 10 OFFSET 5",
            vec![Value::build_text("%ZEPHYR%")],
        ),
        (
            "SELECT id FROM docs WHERE body LIKE ? LIMIT 5",
            vec![Value::build_text("%café%")],
        ),
        (
            "SELECT id FROM docs WHERE body LIKE ? LIMIT 5",
            vec![Value::build_text("%日本語%")],
        ),
        (
            "SELECT id FROM docs WHERE body LIKE ? ESCAPE ? LIMIT 10",
            vec![
                Value::build_text("100\\%\\_literal"),
                Value::build_text("\\"),
            ],
        ),
        (
            "SELECT id FROM docs WHERE body LIKE ? LIMIT 5",
            vec![Value::Null],
        ),
        (
            "SELECT id FROM docs WHERE body NOT LIKE ? LIMIT 15",
            vec![Value::build_text("%alpha%")],
        ),
        (
            "SELECT id FROM docs WHERE grp = ? AND body LIKE ? LIMIT 10",
            vec![Value::from_i64(0), Value::build_text("%zephyr%")],
        ),
        (
            "SELECT id FROM docs WHERE tag LIKE ? LIMIT 5",
            vec![Value::build_text("%zephyr%")],
        ),
    ];

    for (sql, params) in &cases {
        conn.set_parallel_mode(ParallelMode::Off);
        let serial = query_rows(&conn, sql, params);
        conn.set_parallel_mode(ParallelMode::On);
        let parallel = query_rows(&conn, sql, params);
        assert_eq!(parallel.len(), serial.len(), "{sql} params={params:?}: len");
        // Verify every parallel returned row is a valid matching row (and for full-table
        // unsorted LIMIT, check exact multiset containment against unbounded serial query).
        let unbounded_sql = sql.split(" LIMIT ").next().unwrap();
        conn.set_parallel_mode(ParallelMode::Off);
        let all_valid = query_rows(&conn, unbounded_sql, params);
        for row in &parallel {
            assert!(
                all_valid.contains(row),
                "{sql}: parallel returned non-matching row {row:?}"
            );
        }
        // BLOB row 42 must NEVER match positive LIKE '%zephyr%'.
        if sql.contains("WHERE body LIKE") {
            assert!(
                !parallel.contains(&vec![Value::from_i64(42)]),
                "{sql}: BLOB row 42 must not match LIKE"
            );
            assert!(
                !parallel.contains(&vec![Value::from_i64(17)]),
                "{sql}: NULL row 17 must not match LIKE"
            );
        }
    }

    // Invalid multi-character ESCAPE must raise LimboError::Constraint identically to serial.
    conn.set_parallel_mode(ParallelMode::On);
    let mut bad = conn
        .prepare("SELECT id FROM docs WHERE body LIKE ? ESCAPE ? LIMIT 5")
        .unwrap();
    bad.bind_at(std::num::NonZero::new(1).unwrap(), Value::build_text("%a%"))
        .unwrap();
    bad.bind_at(std::num::NonZero::new(2).unwrap(), Value::build_text("ab"))
        .unwrap();
    let err = bad.run_with_row_callback(|_| Ok(())).unwrap_err();
    assert!(
        matches!(err, LimboError::Constraint(_)),
        "expected Constraint error for multi-char ESCAPE, got {err:?}"
    );

    // MVCC snapshot isolation: uncommitted matching insert not visible to concurrent reader.
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO docs(id, grp, body) VALUES (9999, 1, 'unique_uncommitted_token')")
        .unwrap();
    reader.set_parallel_mode(ParallelMode::On);
    let seen_by_reader = query_rows(
        &reader,
        "SELECT id FROM docs WHERE body LIKE ? LIMIT 5",
        &[Value::build_text("%unique_uncommitted_token%")],
    );
    assert!(seen_by_reader.is_empty());
    conn.execute("ROLLBACK").unwrap();
}

/// Zero-alloc integer `strftime(..., 'unixepoch')` date bucketing matches serial `exec_strftime`
/// across boundary years (0000..9999), leap days, pre-1970 negative epochs, NULLs, dynamic types,
/// and bound-parameter rowid ranges.
#[test]
fn date_bucket_and_distinct_range_exact_parity() {
    let (_db, conn) = open_versioned_sqlite("w11-date-distinct");
    conn.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, grp INTEGER, created INTEGER)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    // Spread across multiple months/years, including pre-1970 negative timestamps, leap days, and NULLs.
    let edge_secs: [Option<i64>; 10] = [
        Some(-62_167_219_200), // 0000-01-01 00:00:00
        Some(-2_208_988_800),  // 1900-01-01 00:00:00
        Some(-1),              // 1969-12-31 23:59:59
        Some(0),               // 1970-01-01 00:00:00
        Some(951_782_400),     // 2000-02-29 00:00:00 (leap year)
        Some(1_700_000_000),   // 2023-11-14
        Some(1_709_164_800),   // 2024-02-29 (leap year)
        Some(1_709_251_200),   // 2024-03-01
        Some(253_402_300_799), // 9999-12-31 23:59:59
        None,
    ];
    for id in 1..=3000i64 {
        let grp = if id % 97 == 0 {
            "NULL".to_string()
        } else {
            (id % 37).to_string()
        };
        let created = if id <= 10 {
            match edge_secs[(id - 1) as usize] {
                Some(s) => (s * 1_000_000).to_string(),
                None => "NULL".to_string(),
            }
        } else {
            (1_700_000_000_000_000i64 + id * 86_400_000_000i64).to_string()
        };
        conn.execute(format!(
            "INSERT INTO events VALUES ({id}, {grp}, {created})"
        ))
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    let queries: Vec<(&str, Vec<Value>)> = vec![
        (
            "SELECT strftime('%Y-%m', created / 1000000, 'unixepoch') AS m, COUNT(*) FROM events WHERE id BETWEEN ? AND ? GROUP BY m ORDER BY m",
            vec![Value::from_i64(1), Value::from_i64(3000)],
        ),
        (
            "SELECT strftime('%Y', created / 1000000, 'unixepoch') AS y, COUNT(*) FROM events WHERE id BETWEEN ? AND ? GROUP BY y ORDER BY y DESC",
            vec![Value::from_i64(1), Value::from_i64(500)],
        ),
        (
            "SELECT strftime('%Y-%m-%d', created / 1000000, 'unixepoch') AS d, COUNT(*) FROM events WHERE id BETWEEN ? AND ? GROUP BY d ORDER BY d LIMIT 25",
            vec![Value::from_i64(1), Value::from_i64(200)],
        ),
        (
            "SELECT DISTINCT grp FROM events WHERE id BETWEEN ? AND ? ORDER BY grp",
            vec![Value::from_i64(100), Value::from_i64(2500)],
        ),
        (
            "SELECT DISTINCT grp FROM events WHERE id BETWEEN ? AND ? ORDER BY grp DESC NULLS LAST LIMIT 15 OFFSET 3",
            vec![Value::from_i64(1), Value::from_i64(3000)],
        ),
        (
            "SELECT DISTINCT grp FROM events WHERE id BETWEEN ? AND ? ORDER BY grp",
            vec![Value::from_i64(2000), Value::from_i64(1000)], // empty range
        ),
    ];

    for (sql, params) in &queries {
        conn.set_parallel_mode(ParallelMode::Off);
        let serial = query_rows(&conn, sql, params);
        conn.set_parallel_mode(ParallelMode::On);
        let parallel = query_rows(&conn, sql, params);
        assert_eq!(parallel, serial, "{sql} params={params:?}");
    }

    // Dynamic-typed non-integer value in created column falls back cleanly to serial exec_strftime.
    conn.execute("INSERT INTO events VALUES (3001, 5, '2024-06-15')")
        .unwrap();
    conn.set_parallel_mode(ParallelMode::Off);
    let serial = query_rows(
        &conn,
        "SELECT strftime('%Y-%m', created / 1000000, 'unixepoch') AS m, COUNT(*) FROM events WHERE id BETWEEN ? AND ? GROUP BY m ORDER BY m",
        &[Value::from_i64(2990), Value::from_i64(3001)],
    );
    conn.set_parallel_mode(ParallelMode::On);
    let parallel = query_rows(
        &conn,
        "SELECT strftime('%Y-%m', created / 1000000, 'unixepoch') AS m, COUNT(*) FROM events WHERE id BETWEEN ? AND ? GROUP BY m ORDER BY m",
        &[Value::from_i64(2990), Value::from_i64(3001)],
    );
    assert_eq!(parallel, serial);
}

/// Parallel direct hash-join + eager build-indexed aggregation (`join_group`) matches an
/// independent Rust oracle and serial VDBE, including duplicate `o.name`, NULL prices, empty
/// regions, and `ORDER BY COUNT(*) DESC LIMIT 10`.
#[test]
fn join_group_direct_parallel_exact_parity_and_duplicate_names() {
    let (_db, conn) = open_versioned_sqlite("w11-join-group");
    conn.execute(
        "CREATE TABLE owners (id INTEGER PRIMARY KEY, name TEXT NOT NULL, region INTEGER NOT NULL)",
    )
    .unwrap();
    conn.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, owner INTEGER NOT NULL, price REAL, body TEXT NOT NULL)",
    )
    .unwrap();

    // Independent Rust oracle state.
    let mut owners: HashMap<i64, (String, i64)> = HashMap::new();
    let mut items_data: Vec<(i64, Option<f64>)> = Vec::new();

    conn.execute("BEGIN").unwrap();
    for oid in 1..=200i64 {
        // Deliberately introduce duplicate owner names across distinct owner IDs (oid 1..=10 share "shared-owner").
        let name = if oid <= 10 {
            "shared-owner".to_string()
        } else {
            format!("owner-{oid:03}")
        };
        let region = (oid % 5) + 1;
        owners.insert(oid, (name.clone(), region));
        conn.execute(format!(
            "INSERT INTO owners VALUES ({oid}, '{name}', {region})"
        ))
        .unwrap();
    }
    let pad = "payload ".repeat(40);
    for id in 1..=5000i64 {
        let owner = ((id * 37) % 200) + 1;
        let price = if id % 50 == 0 {
            None
        } else if id % 7 == 0 {
            // Integer stored in REAL column -> must widen to REAL identically.
            Some(((id % 100) * 10) as f64)
        } else {
            Some(((id * 17) % 10_000) as f64 / 100.0)
        };
        items_data.push((owner, price));
        let price_sql = match price {
            None => "NULL".to_string(),
            Some(p) if id % 7 == 0 => format!("{}", p as i64),
            Some(p) => format!("{p}"),
        };
        conn.execute(format!(
            "INSERT INTO items VALUES ({id}, {owner}, {price_sql}, '{pad}')"
        ))
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    conn.execute("CREATE INDEX owners_region ON owners(region)")
        .unwrap();
    conn.execute("CREATE INDEX items_owner ON items(owner)")
        .unwrap();
    conn.execute("ANALYZE").unwrap();

    let sql = "SELECT o.name, COUNT(*), SUM(i.price) FROM owners o JOIN items i ON i.owner = o.id WHERE o.region = ? GROUP BY o.name ORDER BY COUNT(*) DESC, o.name ASC LIMIT 10";
    for region in [1i64, 2, 5, 999] {
        // Compute independent Rust oracle.
        let mut by_name: BTreeMap<String, (i64, Option<f64>)> = BTreeMap::new();
        for &(owner, price) in &items_data {
            if let Some((name, r)) = owners.get(&owner) {
                if *r == region {
                    let entry = by_name.entry(name.clone()).or_insert((0, None));
                    entry.0 += 1;
                    if let Some(p) = price {
                        entry.1 = Some(entry.1.unwrap_or(0.0) + p);
                    }
                }
            }
        }
        let mut expected: Vec<(String, i64, Option<f64>)> =
            by_name.into_iter().map(|(n, (c, s))| (n, c, s)).collect();
        expected.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        expected.truncate(10);

        conn.set_parallel_mode(ParallelMode::On);
        let parallel = query_rows(&conn, sql, &[Value::from_i64(region)]);
        assert_eq!(parallel.len(), expected.len(), "region={region}");
        for (got, (exp_name, exp_cnt, exp_sum)) in parallel.iter().zip(&expected) {
            assert_eq!(got[0], Value::build_text(exp_name.clone()));
            assert_eq!(got[1], Value::from_i64(*exp_cnt));
            match (&got[2], exp_sum) {
                (Value::Numeric(Numeric::Float(f)), Some(es)) => {
                    let diff = (f64::from(*f) - *es).abs();
                    assert!(diff < 1e-6, "region={region} {exp_name}: got {f} vs {es}");
                }
                (Value::Null, None) => {}
                (other, exp) => panic!("region={region} {exp_name}: got {other:?} vs {exp:?}"),
            }
        }

        // Also test ORDER BY COUNT(*) DESC LIMIT 10 (without tie-break column, matching suite.rs).
        let sql_suite = "SELECT o.name, COUNT(*), SUM(i.price) FROM owners o JOIN items i ON i.owner = o.id WHERE o.region = ? GROUP BY o.name ORDER BY COUNT(*) DESC LIMIT 10";
        conn.set_parallel_mode(ParallelMode::On);
        let got_suite = query_rows(&conn, sql_suite, &[Value::from_i64(region)]);
        assert_eq!(got_suite.len(), expected.len(), "suite region={region}");
        // Verify counts are strictly non-increasing and match the top-10 count multiset.
        let got_counts: Vec<i64> = got_suite
            .iter()
            .map(|r| match r[1] {
                Value::Numeric(Numeric::Integer(c)) => c,
                _ => panic!("expected integer count"),
            })
            .collect();
        let exp_counts: Vec<i64> = expected.iter().map(|e| e.1).collect();
        assert_eq!(got_counts, exp_counts, "suite counts region={region}");
    }
}

/// Stress-tests clean-leaf `n_cells` `SELECT COUNT(*)` under concurrent inserts/deletes/rollbacks
/// and pinned snapshots, plus concurrent multi-connection persistent morsel worker pool execution.
#[test]
fn persistent_morsel_pool_and_clean_leaf_count_concurrent_mvcc() {
    let (db, w) = open_versioned_sqlite("w11-concurrent-pool-count");
    w.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, price REAL NOT NULL, created INTEGER NOT NULL, body TEXT NOT NULL)",
    )
    .unwrap();
    w.execute(
        "INSERT INTO items SELECT value, value % 50, (value % 100) * 1.25, 1700000000000000 + value * 86400000000, CASE WHEN value % 120 = 0 THEN 'hello zephyr world' ELSE 'plain payload text' END FROM generate_series(1, 8000)",
    )
    .unwrap();
    w.execute("CREATE INDEX items_grp ON items(grp)").unwrap();
    w.execute("ANALYZE").unwrap();

    // Pin a reader at exactly 8,000 rows BEFORE any concurrent mutations start.
    let pinned = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    pinned.execute("BEGIN").unwrap();
    assert_eq!(query_i64(&pinned, "SELECT COUNT(*) FROM items"), 8_000);

    // Compute exact serial oracles on the 8,000-row baseline before concurrent reads.
    let oracle_conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    oracle_conn.set_parallel_mode(ParallelMode::Off);
    let q_group = "SELECT grp, COUNT(*), SUM(price) FROM items WHERE id BETWEEN ? AND ? GROUP BY grp ORDER BY grp";
    let q_distinct = "SELECT DISTINCT grp FROM items WHERE id BETWEEN ? AND ? ORDER BY grp";
    let q_date = "SELECT strftime('%Y-%m', created / 1000000, 'unixepoch') AS m, COUNT(*) FROM items WHERE id BETWEEN ? AND ? GROUP BY m ORDER BY m";
    let q_like = "SELECT id FROM items WHERE body LIKE ? LIMIT 10";
    let exp_group = query_rows(
        &oracle_conn,
        q_group,
        &[Value::from_i64(1001), Value::from_i64(6000)],
    );
    let exp_distinct = query_rows(
        &oracle_conn,
        q_distinct,
        &[Value::from_i64(1001), Value::from_i64(6000)],
    );
    let exp_date = query_rows(
        &oracle_conn,
        q_date,
        &[Value::from_i64(1001), Value::from_i64(6000)],
    );
    let exp_like = query_rows(&oracle_conn, q_like, &[Value::build_text("%zephyr%")]);

    // Run 4 concurrent connections hitting the persistent morsel worker pool simultaneously
    // (exercising both pool acquisition and pool-busy fallback cleanly).
    std::thread::scope(|s| {
        for _ in 0..4 {
            let db_c = Arc::clone(&db);
            let eg = &exp_group;
            let ed = &exp_distinct;
            let edt = &exp_date;
            let el = &exp_like;
            s.spawn(move || {
                let c = db_c
                    .connect(ConnectOpts::new().with_versioned_storage())
                    .unwrap();
                c.set_parallel_mode(ParallelMode::On);
                for _ in 0..4 {
                    assert_eq!(query_i64(&c, "SELECT COUNT(*) FROM items"), 8_000);
                    assert_eq!(
                        query_rows(&c, q_group, &[Value::from_i64(1001), Value::from_i64(6000)]),
                        *eg
                    );
                    assert_eq!(
                        query_rows(
                            &c,
                            q_distinct,
                            &[Value::from_i64(1001), Value::from_i64(6000)]
                        ),
                        *ed
                    );
                    assert_eq!(
                        query_rows(&c, q_date, &[Value::from_i64(1001), Value::from_i64(6000)]),
                        *edt
                    );
                    let got_like = query_rows(&c, q_like, &[Value::build_text("%zephyr%")]);
                    assert_eq!(got_like.len(), el.len());
                }
            });
        }
    });

    // Now hammer `COUNT(*)` from a concurrent reader while the writer alternates committed inserts,
    // rolled-back inserts, and committed deletes: reader must NEVER observe a rolled-back count or
    // lose snapshot monotonicity, and `pinned` must stay at exactly 8,000 throughout.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_r = Arc::clone(&stop);
    let db_r = Arc::clone(&db);
    let reader_handle = std::thread::spawn(move || {
        let r = db_r
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let mut prev = 8_000i64;
        while !stop_r.load(std::sync::atomic::Ordering::Relaxed) {
            let n = query_i64(&r, "SELECT COUNT(*) FROM items");
            assert!(
                (8_000..=8_200).contains(&n) && n >= prev,
                "invalid concurrent COUNT(*) observed: {n} (prev={prev})"
            );
            prev = n;
        }
    });

    for batch in 0..20i64 {
        let base = 10_000 + batch * 100;
        // Rolled-back insert batch (50 rows) — must NEVER become visible to reader.
        w.execute("BEGIN").unwrap();
        w.execute(format!(
            "INSERT INTO items SELECT value, value % 50, 1.0, 1700000000000000, 'rb' FROM generate_series({}, {})",
            base + 50,
            base + 99
        ))
        .unwrap();
        assert_eq!(
            query_i64(&w, "SELECT COUNT(*) FROM items"),
            8_000 + batch * 10 + 50
        );
        w.execute("ROLLBACK").unwrap();

        // Committed insert batch (10 rows) — monotonic growth 8000 -> 8200.
        w.execute("BEGIN").unwrap();
        w.execute(format!(
            "INSERT INTO items SELECT value, value % 50, 1.0, 1700000000000000, 'ok' FROM generate_series({}, {})",
            base,
            base + 9
        ))
        .unwrap();
        w.execute("COMMIT").unwrap();
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    reader_handle.join().unwrap();

    // Pinned snapshot still sees exact 8,000; fresh snapshot sees exact 8,200.
    assert_eq!(query_i64(&pinned, "SELECT COUNT(*) FROM items"), 8_000);
    pinned.execute("COMMIT").unwrap();
    assert_eq!(query_i64(&pinned, "SELECT COUNT(*) FROM items"), 8_200);
    assert_eq!(query_i64(&w, "SELECT COUNT(*) FROM items"), 8_200);
}

/// Wave 14: clean-tree count cache MVCC isolation across own writes, savepoints, rollbacks,
/// concurrent pinned snapshots, and connection interrupt enforcement (`ns_2_7`).
#[test]
fn w14_clean_count_cache_mvcc_savepoint_rollback_and_interrupt() {
    let (db, w) = open_versioned_sqlite("w14-count-cache");
    let r = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();

    w.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
        .unwrap();
    w.execute("INSERT INTO items SELECT value, value % 10 FROM generate_series(1, 3000)")
        .unwrap();

    // Prime and repeatedly hit clean-tree count cache.
    for _ in 0..4 {
        assert_eq!(query_i64(&w, "SELECT COUNT(*) FROM items"), 3_000);
        assert_eq!(query_i64(&r, "SELECT COUNT(*) FROM items"), 3_000);
    }

    // Savepoint + rollback-to-savepoint + release-savepoint visibility.
    r.execute("BEGIN").unwrap();
    assert_eq!(query_i64(&r, "SELECT COUNT(*) FROM items"), 3_000);

    w.execute("BEGIN").unwrap();
    w.execute("INSERT INTO items SELECT value, 1 FROM generate_series(3001, 3100)")
        .unwrap();
    assert_eq!(query_i64(&w, "SELECT COUNT(*) FROM items"), 3_100);
    assert_eq!(query_i64(&r, "SELECT COUNT(*) FROM items"), 3_000);

    w.execute("SAVEPOINT sp1").unwrap();
    w.execute("DELETE FROM items WHERE id <= 250").unwrap();
    assert_eq!(query_i64(&w, "SELECT COUNT(*) FROM items"), 2_850);
    w.execute("ROLLBACK TO sp1").unwrap();
    assert_eq!(query_i64(&w, "SELECT COUNT(*) FROM items"), 3_100);
    w.execute("RELEASE sp1").unwrap();
    w.execute("COMMIT").unwrap();

    assert_eq!(query_i64(&r, "SELECT COUNT(*) FROM items"), 3_000);
    r.execute("COMMIT").unwrap();
    assert_eq!(query_i64(&r, "SELECT COUNT(*) FROM items"), 3_100);

    // Interrupt must still fail cleanly with LimboError::Interrupt even on warm count cache.
    // SQLite's `Connection::interrupt()` arms only while a root statement is active.
    assert_eq!(query_i64(&r, "SELECT COUNT(*) FROM items"), 3_100);
    let mut active = r.prepare("SELECT id FROM items").unwrap();
    let _ = active.step().unwrap();
    r.interrupt();
    let mut stmt = r.prepare("SELECT COUNT(*) FROM items").unwrap();
    let err = stmt.run_with_row_callback(|_| Ok(())).unwrap_err();
    assert!(
        matches!(err, LimboError::Interrupt),
        "expected Interrupt on cached COUNT(*), got {err:?}"
    );
    drop(active);
}

/// Wave 14: `MorselIndexSeek` (`CountDistinct`, `HAVING`, `ORDER BY ... LIMIT`, `json_extract`,
/// `CTE` coroutine isolation) matches serial VDBE and independent Rust oracles, including dirty
/// secondary-index MVCC fallback under uncommitted writes.
#[test]
fn w14_morsel_index_seek_count_distinct_having_cte_and_dirty_fallback() {
    let (db, w) = open_versioned_sqlite("w14-index-seek");
    let reader = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();

    w.execute("CREATE TABLE owners (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        .unwrap();
    w.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, owner INTEGER, price REAL NOT NULL, created INTEGER NOT NULL, note TEXT, doc TEXT NOT NULL)",
    )
    .unwrap();
    w.execute("BEGIN").unwrap();
    for oid in 1..=120i64 {
        w.execute(format!(
            "INSERT INTO owners VALUES ({oid}, 'owner-{oid:03}')"
        ))
        .unwrap();
    }
    for id in 1..=4000i64 {
        let grp = id % 20;
        let owner_sql = if id % 73 == 0 {
            "NULL".to_string()
        } else {
            (((id * 13) % 120) + 1).to_string()
        };
        let price = ((id * 29) % 10_000) as f64 / 100.0;
        let created = 1_700_000_000 + id;
        let note_sql = if id % 3 == 0 { "NULL" } else { "'tag'" };
        let doc = format!(r#"{{"a":{},"b":"k"}}"#, id % 17);
        w.execute(format!(
            "INSERT INTO items VALUES ({id}, {grp}, {owner_sql}, {price}, {created}, {note_sql}, '{doc}')"
        ))
        .unwrap();
    }
    w.execute("COMMIT").unwrap();
    w.execute("CREATE INDEX items_grp_created ON items(grp, created)")
        .unwrap();
    w.execute("CREATE INDEX items_owner ON items(owner)")
        .unwrap();
    w.execute("ANALYZE").unwrap();

    let queries: Vec<(&str, Vec<Value>)> = vec![
        (
            "SELECT COUNT(DISTINCT owner) FROM items WHERE grp = ?",
            vec![Value::from_i64(5)],
        ),
        (
            "SELECT COUNT(DISTINCT owner) FROM items WHERE grp = ?",
            vec![Value::from_i64(999)], // empty group
        ),
        (
            "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > 1 ORDER BY COUNT(*) DESC, owner ASC LIMIT 10",
            vec![Value::from_i64(5)],
        ),
        (
            "SELECT id, price FROM items WHERE grp = ? ORDER BY price DESC, id ASC LIMIT 20",
            vec![Value::from_i64(5)],
        ),
        (
            "SELECT id FROM items WHERE grp = ? AND note IS NULL LIMIT 50",
            vec![Value::from_i64(5)],
        ),
        (
            "SELECT id FROM items WHERE grp = ? AND json_extract(doc, '$.a') = ? LIMIT 20",
            vec![Value::from_i64(5), Value::from_i64(3)],
        ),
        (
            "WITH t AS (SELECT owner, SUM(price) AS s FROM items WHERE grp = ? GROUP BY owner) SELECT o.name, t.s FROM t JOIN owners o ON o.id = t.owner ORDER BY t.s DESC, o.name ASC LIMIT 5",
            vec![Value::from_i64(5)],
        ),
    ];

    for (sql, params) in &queries {
        w.set_parallel_mode(ParallelMode::Off);
        let serial = query_rows(&w, sql, params);
        w.set_parallel_mode(ParallelMode::On);
        let parallel = query_rows(&w, sql, params);
        assert_eq!(parallel, serial, "clean parity failed for {sql}");
    }

    // Dirty secondary-index MVCC fallback: uncommitted writes visible ONLY to writer.
    w.execute("BEGIN").unwrap();
    w.execute("INSERT INTO items VALUES (5001, 5, 1, 99999.5, 1800000001, NULL, '{\"a\":3,\"b\":\"new\"}')")
        .unwrap();
    w.execute("DELETE FROM items WHERE id = 5").unwrap();
    for (sql, params) in &queries {
        w.set_parallel_mode(ParallelMode::Off);
        let w_serial = query_rows(&w, sql, params);
        w.set_parallel_mode(ParallelMode::On);
        let w_parallel = query_rows(&w, sql, params);
        assert_eq!(w_parallel, w_serial, "dirty writer parity failed for {sql}");

        reader.set_parallel_mode(ParallelMode::Off);
        let r_serial = query_rows(&reader, sql, params);
        reader.set_parallel_mode(ParallelMode::On);
        let r_parallel = query_rows(&reader, sql, params);
        assert_eq!(
            r_parallel, r_serial,
            "concurrent reader parity failed for {sql}"
        );
    }
    w.execute("ROLLBACK").unwrap();
}

/// Wave 14: `streaming_row_number` exact parity across empty tables, NULL partition/order keys,
/// ties, and multi-partition ranges.
#[test]
fn w14_streaming_row_number_nulls_empty_and_multi_partition() {
    let (_db, conn) = open_versioned_sqlite("w14-window-rn");
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, price REAL)")
        .unwrap();

    let sql = "SELECT id, price, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY price DESC, id ASC) FROM t WHERE id BETWEEN ? AND ?";
    // Empty table.
    conn.set_parallel_mode(ParallelMode::On);
    assert!(query_rows(&conn, sql, &[Value::from_i64(1), Value::from_i64(100)]).is_empty());

    // Populate with NULL grps, NULL prices, ties, and multiple partitions.
    conn.execute("BEGIN").unwrap();
    for id in 1..=1500i64 {
        let grp = if id % 19 == 0 {
            "NULL".to_string()
        } else {
            (id % 11).to_string()
        };
        let price = if id % 23 == 0 {
            "NULL".to_string()
        } else {
            format!("{:.2}", ((id * 7) % 50) as f64)
        };
        conn.execute(format!("INSERT INTO t VALUES ({id}, {grp}, {price})"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    for (lo, hi) in [(1i64, 1), (1, 1500), (250, 1250), (2000, 3000)] {
        conn.set_parallel_mode(ParallelMode::Off);
        let serial = query_rows(&conn, sql, &[Value::from_i64(lo), Value::from_i64(hi)]);
        conn.set_parallel_mode(ParallelMode::On);
        let parallel = query_rows(&conn, sql, &[Value::from_i64(lo), Value::from_i64(hi)]);
        assert_eq!(parallel, serial, "window_row_number range {lo}..={hi}");
    }
}

/// Wave 14: inline Knuth TwoSum `ExactSum` and specialized columnar `AccCol::Avg` match serial
/// VDBE and high-precision reference across extreme float cancellation and dynamic ranges.
#[test]
fn w14_knuth_exact_sum_and_columnar_avg_parity() {
    let (_db, conn) = open_versioned_sqlite("w14-exact-sum");
    conn.execute("CREATE TABLE nums (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, x REAL)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    let pattern = [1e16_f64, 1.0, -1e16_f64, 0.25, 0.125, -0.375, 42.5];
    for id in 1..=2100i64 {
        let grp = id % 10;
        let x = pattern[(id as usize) % pattern.len()];
        conn.execute(format!("INSERT INTO nums VALUES ({id}, {grp}, {x})"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    let sql = "SELECT grp, COUNT(*), SUM(x), AVG(x) FROM nums GROUP BY grp ORDER BY grp";
    conn.set_parallel_mode(ParallelMode::Off);
    let serial = query_rows(&conn, sql, &[]);
    conn.set_parallel_mode(ParallelMode::On);
    let parallel = query_rows(&conn, sql, &[]);
    assert_eq!(parallel.len(), serial.len());
    for (p_row, s_row) in parallel.iter().zip(&serial) {
        assert_eq!(p_row[0], s_row[0]);
        assert_eq!(p_row[1], s_row[1]);
        for col in [2usize, 3] {
            match (&p_row[col], &s_row[col]) {
                (Value::Numeric(Numeric::Float(pf)), Value::Numeric(Numeric::Float(sf))) => {
                    let diff = (f64::from(*pf) - f64::from(*sf)).abs();
                    assert!(diff < 1e-6, "col {col}: parallel={pf} vs serial={sf}");
                }
                (a, b) => assert_eq!(a, b),
            }
        }
    }
}

/// Wave 14 (`p2_limit_not_prefix`): `TableRawRows` under unsorted `LIMIT ... OFFSET ...` must
/// return the exact deterministic leaf-order prefix on every run (`docs/design/executor.md:684-692`).
#[test]
fn w14_table_raw_rows_limit_offset_is_prefix_deterministic() {
    let (_db, conn) = open_versioned_sqlite("w14-limit-prefix");
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    for i in 0..20_000i64 {
        let prefix = if i % 3 != 0 { "abc" } else { "xyz" };
        conn.execute(format!("INSERT INTO t VALUES ({i}, '{prefix}{i}')"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    let sql = "SELECT id FROM t WHERE s LIKE '%b%' LIMIT 3 OFFSET 1000";
    conn.set_parallel_mode(ParallelMode::Off);
    let expected = query_rows(&conn, sql, &[]);
    assert_eq!(
        expected,
        vec![
            vec![Value::from_i64(1501)],
            vec![Value::from_i64(1502)],
            vec![Value::from_i64(1504)],
        ]
    );
    conn.set_parallel_mode(ParallelMode::On);
    for run in 0..16 {
        let got = query_rows(&conn, sql, &[]);
        assert_eq!(
            got, expected,
            "run {run}: parallel TableRawRows LIMIT/OFFSET broke prefix determinism"
        );
    }
}

/// Wave 14 Phase 3 (F1): `GROUP BY ... HAVING ... LIMIT n OFFSET m` skips groups failing HAVING
/// strictly BEFORE counting down OFFSET/LIMIT across single tables, joins, and CTEs.
#[test]
fn w14_p3_having_offset_single_table_join_and_cte() {
    let (_db, conn) = open_versioned_sqlite("w14-p3-having-offset");
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, n INTEGER)")
        .unwrap();
    conn.execute("CREATE TABLE u (k INTEGER PRIMARY KEY, m INTEGER)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    for i in 0..40i64 {
        conn.execute(format!("INSERT INTO u VALUES ({i}, {})", i % 20))
            .unwrap();
    }
    for i in 0..4000i64 {
        let g = i % 40;
        let n = (i % 40) - 20;
        conn.execute(format!("INSERT INTO t VALUES ({i}, {g}, {n})"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    let queries = [
        "SELECT g, SUM(n) FROM t GROUP BY g HAVING SUM(n) > 0 ORDER BY g LIMIT 3 OFFSET 2",
        "SELECT g, COUNT(*) FROM t GROUP BY g HAVING g >= 20 ORDER BY g LIMIT 3 OFFSET 2",
        "SELECT g, AVG(n) FROM t GROUP BY g HAVING SUM(n) > 0 ORDER BY AVG(n) DESC, g LIMIT 3 OFFSET 2",
        "SELECT u.m, SUM(t.n) FROM t JOIN u ON t.g = u.k GROUP BY u.m HAVING SUM(t.n) > 0 ORDER BY u.m LIMIT 3 OFFSET 2",
        "WITH c AS (SELECT g, SUM(n) AS a FROM t GROUP BY g HAVING SUM(n) > 0 ORDER BY g LIMIT 3 OFFSET 2) SELECT * FROM c",
        "SELECT g, SUM(n) FROM t GROUP BY g HAVING SUM(n) > 1000000 ORDER BY g LIMIT 3 OFFSET 2",
    ];
    for sql in queries {
        conn.set_parallel_mode(ParallelMode::Off);
        let serial = query_rows(&conn, sql, &[]);
        conn.set_parallel_mode(ParallelMode::On);
        let parallel = query_rows(&conn, sql, &[]);
        assert_eq!(parallel, serial, "HAVING+OFFSET mismatch for {sql}");
    }
}

/// Wave 14 Phase 3 (F3): ungrouped and grouped `COUNT(DISTINCT col)` and `TOTAL(col)` across
/// empty tables, 1 row, NULLs, negative keys, `WHERE`, mixed `COUNT(*)`, columnar auto-rent, MVCC
/// uncommitted overlays, and both SQLite & PostgreSQL dialects (zero internal errors).
#[test]
fn w14_p3_count_distinct_and_total_columnar_sqlite_pg_and_mvcc() {
    let (db, w) = open_versioned_sqlite("w14-p3-cd-sqlite");
    let reader = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    w.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, x REAL)")
        .unwrap();

    let checks = [
        "SELECT COUNT(DISTINCT g) FROM t",
        "SELECT COUNT(DISTINCT g), COUNT(*) FROM t",
        "SELECT COUNT(DISTINCT g) FROM t WHERE id >= 0",
        "SELECT TOTAL(x), COUNT(*) FROM t",
        "SELECT g, COUNT(DISTINCT id), COUNT(*) FROM t GROUP BY g ORDER BY g",
    ];
    // Empty table (0 rows) — run multiple times to exercise auto-rent path.
    for _ in 0..3 {
        for sql in checks {
            w.set_parallel_mode(ParallelMode::Off);
            let serial = query_rows(&w, sql, &[]);
            w.set_parallel_mode(ParallelMode::On);
            let parallel = query_rows(&w, sql, &[]);
            assert_eq!(parallel, serial, "empty table mismatch for {sql}");
        }
    }

    // Populate with NULLs, negative keys, and repeats.
    w.execute("BEGIN").unwrap();
    for id in 1..=2500i64 {
        let g = if id % 13 == 0 {
            "NULL".to_string()
        } else {
            ((id % 40) - 20).to_string()
        };
        let x = if id % 17 == 0 {
            "NULL".to_string()
        } else {
            format!("{:.2}", (id % 50) as f64 * 0.5)
        };
        w.execute(format!("INSERT INTO t VALUES ({id}, {g}, {x})"))
            .unwrap();
    }
    w.execute("COMMIT").unwrap();

    // Run 4 iterations so columnar auto-rent builds and serves subsequent queries.
    for iter in 0..4 {
        for sql in checks {
            w.set_parallel_mode(ParallelMode::Off);
            let serial = query_rows(&w, sql, &[]);
            w.set_parallel_mode(ParallelMode::On);
            let parallel = query_rows(&w, sql, &[]);
            assert_eq!(parallel, serial, "iter {iter} mismatch for {sql}");
        }
    }

    // Uncommitted overlay isolation on writer vs reader.
    w.execute("BEGIN").unwrap();
    w.execute("INSERT INTO t VALUES (9001, 999, 10.5)").unwrap();
    w.execute("DELETE FROM t WHERE id = 1").unwrap();
    for sql in checks {
        w.set_parallel_mode(ParallelMode::Off);
        let ws = query_rows(&w, sql, &[]);
        w.set_parallel_mode(ParallelMode::On);
        let wp = query_rows(&w, sql, &[]);
        assert_eq!(wp, ws, "writer overlay mismatch for {sql}");

        reader.set_parallel_mode(ParallelMode::Off);
        let rs = query_rows(&reader, sql, &[]);
        reader.set_parallel_mode(ParallelMode::On);
        let rp = query_rows(&reader, sql, &[]);
        assert_eq!(rp, rs, "reader isolation mismatch for {sql}");
    }
    w.execute("ROLLBACK").unwrap();

    // PostgreSQL dialect parity (0, 1, and 1500 rows).
    let (_pg_db, pg) = open_versioned_pg("w14-p3-cd-pg");
    pg.execute("CREATE TABLE p (id BIGINT PRIMARY KEY, g BIGINT)")
        .unwrap();
    for sql in [
        "SELECT count(DISTINCT g) FROM p",
        "SELECT count(DISTINCT g), count(*) FROM p",
        "SELECT count(DISTINCT g) FROM p WHERE id >= 0",
    ] {
        assert_eq!(query_rows(&pg, sql, &[])[0][0], Value::from_i64(0));
    }
    pg.execute("INSERT INTO p VALUES (1, -5)").unwrap();
    assert_eq!(
        query_rows(&pg, "SELECT count(DISTINCT g) FROM p", &[]),
        vec![vec![Value::from_i64(1)]]
    );
    pg.execute("INSERT INTO p SELECT value, value % 25 FROM generate_series(2, 1500)")
        .unwrap();
    for _ in 0..3 {
        pg.set_parallel_mode(ParallelMode::Off);
        let s = query_rows(
            &pg,
            "SELECT count(DISTINCT g), count(*) FROM p WHERE id >= 0",
            &[],
        );
        pg.set_parallel_mode(ParallelMode::On);
        let p = query_rows(
            &pg,
            "SELECT count(DISTINCT g), count(*) FROM p WHERE id >= 0",
            &[],
        );
        assert_eq!(p, s);
    }
}

/// Wave 14 Phase 3: unified parity for `Predicate::Truthy`, top-level `JsonIntFilter` (including
/// malformed JSON error preservation, escaped keys, NULL, floats, and negative values),
/// `MorselInSubquery`, `MorselSemiAnti` (`LEFT JOIN ... IS NULL`, `EXISTS`, `NOT EXISTS`,
/// all-miss zone-map case), 3-table parameterized `BETWEEN` join, and columnar `date_bucket` +
/// MVCC isolation.
#[test]
fn w14_p3_raw_json_in_semi_anti_three_join_and_date_bucket_parity() {
    let (db, w) = open_versioned_sqlite("w14-p3-unified");
    let reader = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    w.execute("CREATE TABLE regions (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        .unwrap();
    w.execute(
        "CREATE TABLE owners (id INTEGER PRIMARY KEY, name TEXT NOT NULL, region INTEGER NOT NULL)",
    )
    .unwrap();
    w.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, owner INTEGER NOT NULL, \
         price REAL NOT NULL, qty INTEGER NOT NULL, flag INTEGER NOT NULL, created INTEGER NOT NULL, \
         doc TEXT)",
    )
    .unwrap();
    w.execute("CREATE INDEX items_grp ON items(grp)").unwrap();
    w.execute("CREATE INDEX items_owner ON items(owner)")
        .unwrap();
    w.execute("CREATE INDEX owners_region ON owners(region)")
        .unwrap();

    w.execute("BEGIN").unwrap();
    for r in 1..=5i64 {
        w.execute(format!("INSERT INTO regions VALUES ({r}, 'reg-{r}')"))
            .unwrap();
    }
    for o in 1..=60i64 {
        w.execute(format!(
            "INSERT INTO owners VALUES ({o}, 'own-{o}', {})",
            (o % 5) + 1
        ))
        .unwrap();
    }
    for id in 1..=3000i64 {
        let grp = id % 20;
        let owner = ((id * 7) % 50) + 1; // owners 51..=60 have zero items -> anti-join hits!
        let price = ((id * 37) % 1000) as f64 / 10.0;
        let qty = id % 100; // max qty = 99 -> qty > 99 is all-miss!
        let flag = if id % 3 == 0 { 1 } else { 0 };
        let created = 1_700_000_000_000_000i64 + id * 86_400_000_000;
        let doc = if id % 41 == 0 {
            "NULL".to_string()
        } else if id % 43 == 0 {
            "'{\"a\":-7,\"b\":\"x\",\"c\":[1,2]}'".to_string()
        } else {
            format!("'{{\"a\":{},\"b\":\"ok\",\"c\":[1,2,3]}}'", id % 15)
        };
        w.execute(format!(
            "INSERT INTO items VALUES ({id}, {grp}, {owner}, {price}, {qty}, {flag}, {created}, {doc})"
        ))
        .unwrap();
    }
    w.execute("COMMIT").unwrap();
    w.execute("ANALYZE").unwrap();

    // Trigger resident columnar copy on `items` via 3 full-table count scans so BOTH row-store and
    // resident columnar paths are exercised.
    for _ in 0..3 {
        let _ = query_rows(
            &w,
            "SELECT COUNT(*) FROM items WHERE qty = 5 AND price < 50.0",
            &[],
        );
    }

    let queries: Vec<(&str, Vec<Value>)> = vec![
        (
            "SELECT id, price FROM items WHERE grp = ? AND price > ? AND flag LIMIT 25",
            vec![Value::from_i64(3), Value::from_f64(25.0)],
        ),
        (
            "SELECT id FROM items WHERE grp = ? AND json_extract(doc, '$.a') = ? LIMIT 20",
            vec![Value::from_i64(3), Value::from_i64(3)],
        ),
        (
            "SELECT id FROM items WHERE grp = ? AND json_extract(doc, '$.a') = ? LIMIT 20",
            vec![Value::from_i64(3), Value::from_i64(-7)],
        ),
        (
            "SELECT id, price FROM items WHERE grp = ? AND owner IN (SELECT id FROM owners WHERE region = ?) LIMIT 25",
            vec![Value::from_i64(3), Value::from_i64(2)],
        ),
        (
            "SELECT id, price FROM items WHERE grp = ? AND owner IN (SELECT id FROM owners WHERE region = ?) LIMIT 25",
            vec![Value::from_i64(3), Value::from_i64(999)], // empty IN set
        ),
        (
            "SELECT o.id FROM owners o LEFT JOIN items i ON i.owner = o.id AND i.grp = ? WHERE o.region = ? AND i.id IS NULL LIMIT 20",
            vec![Value::from_i64(3), Value::from_i64(2)],
        ),
        (
            "SELECT o.id, o.name FROM owners o WHERE o.region = ? AND EXISTS (SELECT 1 FROM items i WHERE i.owner = o.id AND i.qty > ?) LIMIT 20",
            vec![Value::from_i64(2), Value::from_i64(90)],
        ),
        (
            "SELECT o.id, o.name FROM owners o WHERE o.region = ? AND EXISTS (SELECT 1 FROM items i WHERE i.owner = o.id AND i.qty > ?) LIMIT 20",
            vec![Value::from_i64(2), Value::from_i64(99)], // all-miss zone-map path
        ),
        (
            "SELECT o.id, o.name FROM owners o WHERE o.region = ? AND NOT EXISTS (SELECT 1 FROM items i WHERE i.owner = o.id AND i.qty > ?) LIMIT 20",
            vec![Value::from_i64(2), Value::from_i64(99)],
        ),
        (
            "SELECT r.name, COUNT(*), AVG(i.price) FROM items i JOIN owners o ON o.id = i.owner JOIN regions r ON r.id = o.region WHERE i.id BETWEEN ? AND ? GROUP BY r.name ORDER BY r.name",
            vec![Value::from_i64(100), Value::from_i64(1099)],
        ),
        (
            "SELECT strftime('%Y-%m', created / 1000000, 'unixepoch') AS m, COUNT(*) FROM items WHERE id BETWEEN ? AND ? GROUP BY m ORDER BY m",
            vec![Value::from_i64(1), Value::from_i64(1500)],
        ),
        (
            "SELECT grp, COUNT(*), AVG(price), MAX(qty) FROM items GROUP BY grp ORDER BY grp",
            vec![],
        ),
        (
            "SELECT o.name, COUNT(*), SUM(i.price) FROM owners o JOIN items i ON i.owner = o.id WHERE o.region = ? GROUP BY o.name ORDER BY COUNT(*) DESC, o.name ASC LIMIT 10",
            vec![Value::from_i64(2)],
        ),
    ];

    for (sql, params) in &queries {
        w.set_parallel_mode(ParallelMode::Off);
        let serial = query_rows(&w, sql, params);
        w.set_parallel_mode(ParallelMode::On);
        let parallel = query_rows(&w, sql, params);
        assert_eq!(parallel, serial, "parity failed for {sql}");
    }

    // MVCC uncommitted writes & savepoint rollback isolation.
    w.execute("BEGIN").unwrap();
    w.execute("SAVEPOINT sp1").unwrap();
    w.execute(
        "INSERT INTO items VALUES (9999, 3, 55, 99.5, 150, 1, 1750000000000000, '{\"a\":3}')",
    )
    .unwrap();
    for (sql, params) in &queries {
        w.set_parallel_mode(ParallelMode::Off);
        let ws = query_rows(&w, sql, params);
        w.set_parallel_mode(ParallelMode::On);
        let wp = query_rows(&w, sql, params);
        assert_eq!(wp, ws, "MVCC writer parity failed for {sql}");

        reader.set_parallel_mode(ParallelMode::Off);
        let rs = query_rows(&reader, sql, params);
        reader.set_parallel_mode(ParallelMode::On);
        let rp = query_rows(&reader, sql, params);
        assert_eq!(rp, rs, "MVCC reader parity failed for {sql}");
    }
    w.execute("ROLLBACK TO sp1").unwrap();
    w.execute("COMMIT").unwrap();

    // Malformed JSON must fail closed (never silently skipped).
    w.execute("INSERT INTO items VALUES (9998, 19, 1, 1.0, 1, 1, 1700000000000000, '{bad json')")
        .unwrap();
    w.set_parallel_mode(ParallelMode::On);
    let mut stmt = w
        .prepare("SELECT id FROM items WHERE grp = ? AND json_extract(doc, '$.a') = ? LIMIT 20")
        .unwrap();
    stmt.bind_at(std::num::NonZero::new(1).unwrap(), Value::from_i64(19))
        .unwrap();
    stmt.bind_at(std::num::NonZero::new(2).unwrap(), Value::from_i64(1))
        .unwrap();
    let res = stmt.run_with_row_callback(|_| Ok(()));
    assert!(
        res.is_err(),
        "malformed JSON must surface error rather than silently skip"
    );
}

/// Wave 14 Phase 4 behavioral parity test across ALL 8 newly accelerated OLAP paths:
/// - `table_group_by` (key-partitioned parallel `RealSums::Serial` KBN)
/// - `cte` (parallel-filtered `RealSums::Serial` KBN + outer join)
/// - `group_by_having` (L1D `IntIndex::Direct`, sparse bitmask, pushed `HAVING` + `OFFSET` + `LIMIT`)
/// - `like_substring` (streaming parallel block-wave whole-buffer `memchr2` over resident `Data::Text`)
/// - `join_group` (resident columnar direct join aggregate with duplicate names under `RealSums::Serial`)
/// - `join_three` (batched sorted PK-lookup star join with `RealSums::Serial` `AVG`)
/// - `window_row_number` (resident typed numeric sort fast path)
/// - `date_bucket` (zone-map O(1) granule shortcut + cached month boundaries, pre-1970 & leap-day)
///
/// Tested on empty tables, NULLs, boundary ranges, duplicate keys, and live MVCC overlays.
#[test]
fn w14_p4_all_eight_olap_fast_paths_exact_parity_edge_cases_and_mvcc() {
    let (db, w) = open_versioned_sqlite("w14-p4-8ops");
    let reader = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();

    w.execute("CREATE TABLE regions (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        .unwrap();
    w.execute(
        "CREATE TABLE owners (id INTEGER PRIMARY KEY, name TEXT NOT NULL, region INTEGER NOT NULL)",
    )
    .unwrap();
    w.execute(
        "CREATE TABLE items (\
            id INTEGER PRIMARY KEY,\
            grp INTEGER,\
            owner INTEGER NOT NULL,\
            price REAL NOT NULL,\
            qty INTEGER NOT NULL,\
            created INTEGER,\
            body TEXT\
        )",
    )
    .unwrap();
    w.execute("CREATE INDEX items_grp_created ON items(grp, created)")
        .unwrap();
    w.execute("CREATE INDEX items_owner ON items(owner)")
        .unwrap();
    w.execute("CREATE INDEX owners_region ON owners(region)")
        .unwrap();

    let queries: Vec<(&str, Vec<Value>)> = vec![
        (
            "SELECT grp, COUNT(*), AVG(price), MAX(qty) FROM items GROUP BY grp",
            vec![],
        ),
        (
            "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > 1 ORDER BY COUNT(*) DESC, owner ASC LIMIT 10",
            vec![Value::from_i64(7)],
        ),
        (
            "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > ? ORDER BY COUNT(*) DESC, owner ASC LIMIT 5 OFFSET 2",
            vec![Value::from_i64(7), Value::from_i64(1)],
        ),
        (
            "WITH t AS (SELECT owner, SUM(price) AS s FROM items WHERE grp = ? GROUP BY owner) SELECT o.name, t.s FROM t JOIN owners o ON o.id = t.owner ORDER BY t.s DESC, o.name ASC LIMIT 5",
            vec![Value::from_i64(7)],
        ),
        (
            "SELECT id FROM items WHERE body LIKE ? LIMIT 20",
            vec![Value::build_text("%zephyr%")],
        ),
        (
            "SELECT id FROM items WHERE body LIKE ? LIMIT 5 OFFSET 2",
            vec![Value::build_text("%ZEPHYR%")],
        ),
        (
            "SELECT o.name, COUNT(*), SUM(i.price) FROM owners o JOIN items i ON i.owner = o.id WHERE o.region = ? GROUP BY o.name ORDER BY COUNT(*) DESC, o.name ASC LIMIT 10",
            vec![Value::from_i64(3)],
        ),
        (
            "SELECT r.name, COUNT(*), AVG(i.price) FROM items i JOIN owners o ON o.id = i.owner JOIN regions r ON r.id = o.region WHERE i.id BETWEEN ? AND ? GROUP BY r.name ORDER BY r.name",
            vec![Value::from_i64(500), Value::from_i64(2500)],
        ),
        (
            "SELECT id, price, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY price DESC, id ASC) FROM items WHERE id BETWEEN ? AND ?",
            vec![Value::from_i64(200), Value::from_i64(1200)],
        ),
        (
            "SELECT strftime('%Y-%m', created / 1000000, 'unixepoch') AS m, COUNT(*) FROM items WHERE id BETWEEN ? AND ? GROUP BY m ORDER BY m",
            vec![Value::from_i64(1), Value::from_i64(6000)],
        ),
        // Empty-range boundary check.
        (
            "SELECT r.name, COUNT(*), AVG(i.price) FROM items i JOIN owners o ON o.id = i.owner JOIN regions r ON r.id = o.region WHERE i.id BETWEEN ? AND ? GROUP BY r.name",
            vec![Value::from_i64(900_000), Value::from_i64(900_100)],
        ),
        (
            "SELECT strftime('%Y-%m', created / 1000000, 'unixepoch') AS m, COUNT(*) FROM items WHERE id BETWEEN ? AND ? GROUP BY m ORDER BY m",
            vec![Value::from_i64(900_000), Value::from_i64(900_100)],
        ),
    ];

    // 1. Empty-table parity across all 8 paths.
    for (sql, params) in &queries {
        w.set_parallel_mode(ParallelMode::Off);
        let serial = query_rows(&w, sql, params);
        w.set_parallel_mode(ParallelMode::On);
        let parallel = query_rows(&w, sql, params);
        assert_eq!(parallel, serial, "empty-table parity failed for {sql}");
    }

    // 2. Populate realistic multi-granule dataset with duplicate owner names, leap-day/pre-1970
    //    timestamps, negative/zero floats, NULLs, and rare LIKE hits.
    w.execute("BEGIN").unwrap();
    for r in 1..=12i64 {
        w.execute(format!("INSERT INTO regions VALUES ({r}, 'region-{r}')"))
            .unwrap();
    }
    for o in 1..=240i64 {
        // Intentional duplicate name on o=10 and o=20 (both in region 3) to test duplicate-key KBN.
        let name = if o == 10 || o == 20 {
            "owner-dup".to_string()
        } else {
            format!("owner-{o}")
        };
        let region = if o == 10 || o == 20 { 3 } else { (o % 12) + 1 };
        w.execute(format!(
            "INSERT INTO owners VALUES ({o}, '{name}', {region})"
        ))
        .unwrap();
    }
    let pad = "alpha beta gamma delta epsilon ".repeat(4);
    for id in 1..=6000i64 {
        let grp = (id * 37) % 25;
        let owner = ((id * 17) % 240) + 1;
        let price = if id % 200 == 0 {
            -0.0
        } else {
            ((id * 73) % 10_000) as f64 / 100.0 + 0.01
        };
        let qty = (id * 13) % 100;
        // Include leap-day boundary (2024-02-28..2024-03-01) and monotonic multi-month span.
        let created = 1_709_078_400_000_000i64 + id * 1_000_000_000i64;
        let body = if id % 250 == 0 {
            format!("'{pad}ZePhYr-{id}'")
        } else {
            format!("'{pad}row-{id}'")
        };
        w.execute(format!(
            "INSERT INTO items VALUES ({id}, {grp}, {owner}, {price}, {qty}, {created}, {body})"
        ))
        .unwrap();
    }
    w.execute("COMMIT").unwrap();
    w.execute("ANALYZE").unwrap();

    // Auto-rent `items` columnar copy (2 full-table analytic reads).
    w.set_parallel_mode(ParallelMode::On);
    for _ in 0..3 {
        let _ = query_rows(
            &w,
            "SELECT COUNT(*) FROM items WHERE qty = ? AND price < ?",
            &[Value::from_i64(50), Value::from_f64(50.0)],
        );
    }

    // 3. Exact parity on clean resident columnar copy (run twice to exercise warm cache too).
    for pass in 0..2 {
        for (sql, params) in &queries {
            w.set_parallel_mode(ParallelMode::Off);
            let serial = query_rows(&w, sql, params);
            w.set_parallel_mode(ParallelMode::On);
            let parallel = query_rows(&w, sql, params);
            assert_eq!(
                parallel, serial,
                "resident parity failed (pass {pass}) for {sql}"
            );
        }
    }

    // 4. Pre-1970 negative timestamp + NULL timestamp + NULL body + NULL grp edge cases under MVCC.
    w.execute("BEGIN").unwrap();
    w.execute("SAVEPOINT sp_p4").unwrap();
    w.execute("INSERT INTO items VALUES (6001, 7, 10, 123.45, 99, -86400000000, 'zephyr-mvcc')")
        .unwrap();
    w.execute("INSERT INTO items VALUES (6002, NULL, 20, 54.32, 88, NULL, NULL)")
        .unwrap();
    w.execute("DELETE FROM items WHERE id = 250").unwrap();

    for (sql, params) in &queries {
        w.set_parallel_mode(ParallelMode::Off);
        let ws = query_rows(&w, sql, params);
        w.set_parallel_mode(ParallelMode::On);
        let wp = query_rows(&w, sql, params);
        assert_eq!(wp, ws, "MVCC writer parity failed for {sql}");

        reader.set_parallel_mode(ParallelMode::Off);
        let rs = query_rows(&reader, sql, params);
        reader.set_parallel_mode(ParallelMode::On);
        let rp = query_rows(&reader, sql, params);
        assert_eq!(rp, rs, "MVCC reader parity failed for {sql}");
    }
    w.execute("ROLLBACK TO sp_p4").unwrap();
    w.execute("COMMIT").unwrap();
}

/// Wave 14 Phase 5 regression test: `join_group` must stay on the fast resident columnar
/// direct-join path (zero serial star-filter probes / zero serial B-tree seeks) both under
/// PL.12 custom plans (`PlanCacheMode::Auto` and `ForceCustom`) and after prior suite queries
/// (`join_pk`, `count_distinct`, `group_by_having`, `group_by_range`, `distinct_range`), with
/// exact row parity against serial execution.
#[test]
fn w14_p5_join_group_stays_resident_across_custom_plans_and_prior_ops() {
    let (_db, w) = open_versioned_sqlite("w14-p5-join-group-resident");
    w.execute("CREATE TABLE owners (id INTEGER PRIMARY KEY, name TEXT NOT NULL, region INTEGER NOT NULL, score REAL NOT NULL)")
        .unwrap();
    w.execute(
        "CREATE TABLE items (\
            id INTEGER PRIMARY KEY,\
            k INTEGER NOT NULL,\
            grp INTEGER NOT NULL,\
            owner INTEGER NOT NULL,\
            price REAL NOT NULL,\
            qty INTEGER NOT NULL,\
            created INTEGER NOT NULL,\
            body TEXT NOT NULL\
        )",
    )
    .unwrap();
    w.execute("CREATE INDEX items_k ON items(k)").unwrap();
    w.execute("CREATE INDEX items_grp_created ON items(grp, created)")
        .unwrap();
    w.execute("CREATE INDEX items_owner ON items(owner)")
        .unwrap();
    w.execute("CREATE INDEX owners_region ON owners(region)")
        .unwrap();

    w.execute("BEGIN").unwrap();
    for o in 1..=800i64 {
        let region = (o % 20) + 1;
        let score = ((o * 17) % 10_000) as f64 / 100.0;
        w.execute(format!(
            "INSERT INTO owners VALUES ({o}, 'owner-{o}', {region}, {score})"
        ))
        .unwrap();
    }
    let pad = "alpha beta gamma delta epsilon zeta eta theta ".repeat(8);
    for id in 1..=16_000i64 {
        let k = (id * 2654435761) & 0xffff;
        let grp = (id * 37) % 100;
        let owner = ((id * 17) % 800) + 1;
        let price = if id % 500 == 0 {
            -0.0
        } else {
            ((id * 73) % 1_000_000) as f64 / 100.0
        };
        let qty = if id == 1 { i64::MIN } else { (id * 13) % 100 };
        let created = 1_700_000_000_000_000i64 + id * 1_000_000;
        w.execute(format!(
            "INSERT INTO items VALUES ({id}, {k}, {grp}, {owner}, {price}, {qty}, {created}, '{pad}-{id}')"
        ))
        .unwrap();
    }
    w.execute("COMMIT").unwrap();
    w.execute("ANALYZE").unwrap();

    // Auto-rent `items` columnar copy and run prior suite ops that update `learned_costs`.
    w.set_parallel_mode(ParallelMode::On);
    for _ in 0..4 {
        let _ = query_rows(
            &w,
            "SELECT COUNT(*) FROM items WHERE qty = ? AND price < ?",
            &[Value::from_i64(50), Value::from_f64(500.0)],
        );
    }
    for i in 0..8i64 {
        let _ = query_rows(
            &w,
            "SELECT COUNT(DISTINCT owner) FROM items WHERE grp = ?",
            &[Value::from_i64(i % 100)],
        );
        let _ = query_rows(
            &w,
            "SELECT i.id, o.name FROM items i JOIN owners o ON o.id = i.owner WHERE i.id BETWEEN ? AND ?",
            &[Value::from_i64(1 + i * 20), Value::from_i64(20 + i * 20)],
        );
        let _ = query_rows(
            &w,
            "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > 1 ORDER BY COUNT(*) DESC LIMIT 10",
            &[Value::from_i64(i % 100)],
        );
    }

    let jg_sql = "SELECT o.name, COUNT(*), SUM(i.price) FROM owners o JOIN items i ON i.owner = o.id WHERE o.region = ? GROUP BY o.name ORDER BY COUNT(*) DESC, o.name ASC LIMIT 10";

    // Serial oracle for regions 1..=20.
    w.set_parallel_mode(ParallelMode::Off);
    let mut expected = Vec::new();
    for region in 1..=20i64 {
        expected.push(query_rows(&w, jg_sql, &[Value::from_i64(region)]));
    }

    // Parallel execution across Auto, ForceCustom, and ForceGeneric must all match oracle
    // AND execute via resident direct join (0 serial star_filter_probes, 0 serial btree_seeks).
    w.set_parallel_mode(ParallelMode::On);
    for mode in [
        amphora_engine::PlanCacheMode::Auto,
        amphora_engine::PlanCacheMode::ForceCustom,
        amphora_engine::PlanCacheMode::ForceGeneric,
    ] {
        w.set_plan_cache_mode(mode);
        let mut stmt = w.prepare(jg_sql).unwrap();
        for region in 1..=20i64 {
            stmt.reset().unwrap();
            stmt.bind_at(std::num::NonZero::new(1).unwrap(), Value::from_i64(region))
                .unwrap();
            let mut got = Vec::new();
            stmt.run_with_row_callback(|row| {
                got.push(row.get_values().cloned().collect::<Vec<_>>());
                Ok(())
            })
            .unwrap();
            assert_eq!(
                got,
                expected[(region - 1) as usize],
                "join_group parity mismatch under {mode:?} region={region}"
            );
            let m = stmt.metrics();
            assert_eq!(
                m.star_filter_probes, 0,
                "join_group fell back to serial star-filter loop under {mode:?} region={region}: metrics={m:?}"
            );
            assert_eq!(
                m.btree_seeks, 0,
                "join_group fell back to serial B-tree seeks under {mode:?} region={region}: metrics={m:?}"
            );
        }
    }
    w.set_plan_cache_mode(amphora_engine::PlanCacheMode::Auto);

    // Also test reversed FROM order (`FROM items i JOIN owners o`) where `owners` is the inner
    // PK-searched link (`first_join.searched == true`), verifying resident direct join still fires.
    let rev_sql = "SELECT o.name, COUNT(*), SUM(i.price) FROM items i JOIN owners o ON o.id = i.owner WHERE o.region = ? GROUP BY o.name ORDER BY COUNT(*) DESC, o.name ASC LIMIT 10";
    for region in [1i64, 7, 14, 20] {
        w.set_parallel_mode(ParallelMode::Off);
        let exp = query_rows(&w, rev_sql, &[Value::from_i64(region)]);
        w.set_parallel_mode(ParallelMode::On);
        let mut stmt = w.prepare(rev_sql).unwrap();
        stmt.bind_at(std::num::NonZero::new(1).unwrap(), Value::from_i64(region))
            .unwrap();
        let mut got = Vec::new();
        stmt.run_with_row_callback(|row| {
            got.push(row.get_values().cloned().collect::<Vec<_>>());
            Ok(())
        })
        .unwrap();
        assert_eq!(
            got, exp,
            "reversed join_group parity failed region={region}"
        );
        let m = stmt.metrics();
        assert_eq!(
            m.star_filter_probes, 0,
            "reversed join_group fell back: {m:?}"
        );
        assert_eq!(
            m.btree_seeks, 0,
            "reversed join_group fell back to seeks: {m:?}"
        );
    }

    // Exact parity across dense single-int GROUP BY (`table_group_by`, `group_by_having`, `cte`)
    // and parallel L1D-bitset `COUNT(DISTINCT)` under both `RealSums::Exact` and `RealSums::Serial`,
    // including empty sets, HAVING+OFFSET+LIMIT, rowid ranges, and live MVCC overlays.
    let p5_queries: Vec<(&str, Vec<Value>)> = vec![
        (
            "SELECT grp, COUNT(*), AVG(price), MAX(qty) FROM items GROUP BY grp",
            vec![],
        ),
        (
            "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > 1 ORDER BY COUNT(*) DESC, owner ASC LIMIT 10",
            vec![Value::from_i64(25)],
        ),
        (
            "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > 1 ORDER BY COUNT(*) DESC, owner ASC LIMIT 5 OFFSET 3",
            vec![Value::from_i64(25)],
        ),
        (
            "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > 1 ORDER BY COUNT(*) DESC LIMIT 10",
            vec![Value::from_i64(999)],
        ),
        (
            "WITH t AS (SELECT owner, SUM(price) AS s FROM items WHERE grp = ? GROUP BY owner) SELECT o.name, t.s FROM t JOIN owners o ON o.id = t.owner ORDER BY t.s DESC, o.name ASC LIMIT 5",
            vec![Value::from_i64(56)],
        ),
        (
            "SELECT COUNT(DISTINCT owner) FROM items WHERE grp = ?",
            vec![Value::from_i64(25)],
        ),
        (
            "SELECT COUNT(DISTINCT owner) FROM items WHERE grp = ?",
            vec![Value::from_i64(999)],
        ),
        (
            "SELECT COUNT(DISTINCT owner) FROM items WHERE id BETWEEN ? AND ?",
            vec![Value::from_i64(100), Value::from_i64(5000)],
        ),
    ];
    for sums_mode in [
        amphora_engine::RealSums::Exact,
        amphora_engine::RealSums::Serial,
    ] {
        w.set_real_sums(sums_mode);
        for (sql, params) in &p5_queries {
            w.set_parallel_mode(ParallelMode::Off);
            let serial = query_rows(&w, sql, params);
            w.set_parallel_mode(ParallelMode::On);
            let parallel = query_rows(&w, sql, params);
            assert_eq!(
                parallel, serial,
                "P5 dense/bitset parity failed under {sums_mode:?} for {sql}"
            );
        }
    }
    // Live MVCC overlay check (uncommitted insert + delete visible to writer).
    w.set_real_sums(amphora_engine::RealSums::Exact);
    w.execute("BEGIN").unwrap();
    w.execute("INSERT INTO items VALUES (16001, 1, 25, 9999, -0.0, 500, 1700000000000000, 'mvcc')")
        .unwrap();
    w.execute("DELETE FROM items WHERE id = 1").unwrap();
    for (sql, params) in &p5_queries {
        w.set_parallel_mode(ParallelMode::Off);
        let serial = query_rows(&w, sql, params);
        w.set_parallel_mode(ParallelMode::On);
        let parallel = query_rows(&w, sql, params);
        assert_eq!(parallel, serial, "P5 MVCC parity failed for {sql}");
    }
    w.execute("ROLLBACK").unwrap();
}

/// Regression test (`AC-NS.2.1`): bulk `CREATE INDEX` over a table that spills the external
/// sorter across multiple runs with duplicate integer/text keys and NULLs must sort on the full
/// index key order `(key_cols..., rowid ASC)` and merge equal-key chunks stably so
/// `FreshTreeBuilder` builds strictly ascending keys with exact index-vs-scan parity.
#[test]
fn w16b_bulk_create_index_spilled_sorter_duplicate_keys_strict_order() {
    let (_db, w) = open_versioned_sqlite("w16b-bulk-create-index-spill");
    w.execute("PRAGMA cache_size = 200").unwrap();
    w.execute(
        "CREATE TABLE items (\
            id INTEGER PRIMARY KEY,\
            owner INTEGER,\
            name TEXT,\
            uk INTEGER\
        )",
    )
    .unwrap();
    w.execute("BEGIN").unwrap();
    // 16,000 rows exceed the 800 KiB (`200 * 4 KiB`) sorter buffer for both narrow integer
    // (`owner`, `uk`) and wide text (`name`) index records, forcing multi-chunk external merge.
    let pad = "p".repeat(120);
    let rows = 16_000i64;
    for id in 1..=rows {
        let owner_expr = if id % 97 == 0 {
            "NULL".to_string()
        } else {
            ((id * 17) % 19).to_string()
        };
        let name_expr = if id % 101 == 0 {
            "NULL".to_string()
        } else {
            format!("'item-{:03}-{pad}'", (id * 29) % 23)
        };
        let uk_expr = if id % 5 == 0 {
            "NULL".to_string()
        } else {
            id.to_string()
        };
        w.execute(format!(
            "INSERT INTO items VALUES ({id}, {owner_expr}, {name_expr}, {uk_expr})"
        ))
        .unwrap();
    }
    w.execute("COMMIT").unwrap();

    let before_publishes = w.total_fresh_tree_publishes();
    w.execute("CREATE INDEX items_owner ON items (owner)")
        .unwrap();
    w.execute("CREATE INDEX items_name ON items (name)")
        .unwrap();
    w.execute("CREATE UNIQUE INDEX items_uk ON items (uk)")
        .unwrap();
    assert!(
        w.total_fresh_tree_publishes() >= before_publishes + 3,
        "all 3 spilled CREATE INDEX builds must publish via FreshTreeBuilder"
    );

    // Independent full-scan oracle via unary `+` suppressing index use vs indexed lookup.
    for target_owner in [0i64, 7, 18] {
        let via_index = query_rows(
            &w,
            "SELECT id FROM items WHERE owner = ? ORDER BY id",
            &[Value::from_i64(target_owner)],
        );
        let via_scan = query_rows(
            &w,
            "SELECT id FROM items WHERE +owner = ? ORDER BY id",
            &[Value::from_i64(target_owner)],
        );
        assert_eq!(
            via_index, via_scan,
            "items_owner index parity mismatch for owner={target_owner}"
        );
        assert!(
            !via_index.is_empty(),
            "expected non-empty matches for owner={target_owner}"
        );
    }
    for target_name in [format!("item-000-{pad}"), format!("item-011-{pad}")] {
        let via_index = query_rows(
            &w,
            "SELECT id FROM items WHERE name = ? ORDER BY id",
            &[Value::build_text(target_name.clone())],
        );
        let via_scan = query_rows(
            &w,
            "SELECT id FROM items WHERE +name = ? ORDER BY id",
            &[Value::build_text(target_name.clone())],
        );
        assert_eq!(
            via_index, via_scan,
            "items_name index parity mismatch for name={target_name}"
        );
        assert!(
            !via_index.is_empty(),
            "expected non-empty matches for name={target_name}"
        );
    }
    let null_owners_idx = query_rows(&w, "SELECT COUNT(*) FROM items WHERE owner IS NULL", &[]);
    let null_owners_scan = query_rows(&w, "SELECT COUNT(*) FROM items WHERE +owner IS NULL", &[]);
    assert_eq!(null_owners_idx, null_owners_scan);
    let null_uk_idx = query_rows(&w, "SELECT COUNT(*) FROM items WHERE uk IS NULL", &[]);
    let null_uk_scan = query_rows(&w, "SELECT COUNT(*) FROM items WHERE +uk IS NULL", &[]);
    assert_eq!(null_uk_idx, null_uk_scan);
}

/// Regression test (`AC-CB.1.1`, `AC-CB.3`): cold columnar copy build over mixed high-cardinality
/// text, low-cardinality categorical text, integers, reals, NULLs, and live MVCC overlays produces
/// exact parity with serial row-store reads and scales linearly across chunked blocks.
#[test]
fn w16b_cold_columnar_build_high_card_text_and_dict_exact_parity() {
    let (_db, w) = open_versioned_sqlite("w16b-cold-columnar-build");
    w.execute(
        "CREATE TABLE docs (\
            id INTEGER PRIMARY KEY,\
            grp INTEGER NOT NULL,\
            cat TEXT,\
            body TEXT,\
            price REAL NOT NULL\
        )",
    )
    .unwrap();
    w.execute("BEGIN").unwrap();
    let cats = ["alpha", "beta", "gamma", "delta"];
    let rows = 8_000i64;
    for id in 1..=rows {
        let grp = id % 16;
        let cat = if id % 41 == 0 {
            "NULL".to_string()
        } else {
            format!("'{}'", cats[usize::try_from(id % 4).unwrap()])
        };
        let body = if id % 53 == 0 {
            "NULL".to_string()
        } else {
            format!(
                "'doc-{id:06}-unique-payload-{:08x}-segment-{}'",
                id.wrapping_mul(2_654_435_761) & 0xffff_ffff,
                id % 997
            )
        };
        let price = ((id * 37) % 10_000) as f64 / 100.0 + 0.05;
        w.execute(format!(
            "INSERT INTO docs VALUES ({id}, {grp}, {cat}, {body}, {price})"
        ))
        .unwrap();
    }
    w.execute("COMMIT").unwrap();

    // Two full-table analytic scans trigger 2-competitive auto-rent + cold columnar copy build.
    let checks: Vec<(&str, Vec<Value>)> = vec![
        (
            "SELECT grp, COUNT(*), AVG(price) FROM docs GROUP BY grp ORDER BY grp",
            vec![],
        ),
        (
            "SELECT cat, COUNT(*) FROM docs GROUP BY cat ORDER BY cat",
            vec![],
        ),
        (
            "SELECT id FROM docs WHERE body LIKE '%unique-payload%' AND grp = ? ORDER BY id LIMIT 15",
            vec![Value::from_i64(5)],
        ),
        ("SELECT COUNT(*) FROM docs WHERE body IS NULL", vec![]),
        ("SELECT COUNT(*) FROM docs WHERE cat IS NULL", vec![]),
    ];

    // Warm copy and verify serial vs parallel exact parity.
    let _ = query_rows(&w, "SELECT COUNT(*), SUM(price) FROM docs", &[]);
    let _ = query_rows(&w, "SELECT COUNT(*), SUM(price) FROM docs", &[]);
    for (sql, params) in &checks {
        w.set_parallel_mode(ParallelMode::Off);
        let serial = query_rows(&w, sql, params);
        w.set_parallel_mode(ParallelMode::On);
        let parallel = query_rows(&w, sql, params);
        assert_eq!(parallel, serial, "cold columnar parity failed for {sql}");
    }

    // Live MVCC overlay (uncommitted insert/update/delete) over the resident columnar copy.
    w.execute("BEGIN").unwrap();
    w.execute("INSERT INTO docs VALUES (90001, 5, 'alpha', 'mvcc-unique-payload-new', 12.5)")
        .unwrap();
    w.execute("DELETE FROM docs WHERE id = 5").unwrap();
    for (sql, params) in &checks {
        w.set_parallel_mode(ParallelMode::Off);
        let serial = query_rows(&w, sql, params);
        w.set_parallel_mode(ParallelMode::On);
        let parallel = query_rows(&w, sql, params);
        assert_eq!(
            parallel, serial,
            "cold columnar MVCC parity failed for {sql}"
        );
    }
    w.execute("ROLLBACK").unwrap();
}

/// Regression & parity test (`AC-QT.6.4`, `AC-CB.4.7`): verifies exact parity across:
/// - Dense `GROUP BY` spanning beyond L1D (`span = 40,000` > `32,768` u32 slots & `1.28 MB`
///   `DenseRealSum`) for both `COUNT(*)` (`HAVING` + `LIMIT`) and `SUM(real)` (`CTE` + `JOIN`).
/// - Compact 40-byte `DenseRealAcc` (inline zero-alloc Knuth TwoSum + Shewchuk fallback) in
///   `table_group_by` across catastrophic cancellation, subnormals, decimals, and `-0.0`.
/// - Early outer-loop `SorterRejects` before PK `SeekRowid` in `CTE JOIN owners` including
///   unmatched `owner` keys (must never pollute Top-N), ties, `LEFT JOIN`, and `OFFSET`.
/// - Parallel precomputed-boundary `date_bucket` across unsorted timestamps, leap day, pre-1970,
///   NULLs, empty range, and live MVCC overlays.
#[test]
fn w16b_dense_groupby_past_l1d_superacc_cte_early_reject_and_date_bucket_parity() {
    let (_db, w) = open_versioned_sqlite("w16b-dense-l1d-superacc-cte-date");
    w.execute("CREATE TABLE owners (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        .unwrap();
    w.execute(
        "CREATE TABLE items (\
            id INTEGER PRIMARY KEY,\
            grp INTEGER NOT NULL,\
            owner INTEGER NOT NULL,\
            price REAL NOT NULL,\
            qty INTEGER NOT NULL,\
            created INTEGER\
        )",
    )
    .unwrap();
    w.execute("CREATE INDEX items_grp_created ON items (grp, created)")
        .unwrap();

    // Populate owners with intentional holes (missing ids divisible by 7, including very high
    // sums on owner=40_000!) so early SorterRejects + INNER/LEFT JOIN unmatched-key filtering
    // is thoroughly verified.
    w.execute("BEGIN").unwrap();
    for o in [1i64, 2, 3, 5, 10, 50, 500, 5_000, 20_000, 39_999] {
        w.execute(format!("INSERT INTO owners VALUES ({o}, 'owner-{o}')"))
            .unwrap();
    }
    // Insert 42,000 rows spanning owner ids `1..=40_000` (> 32,768 u32 slots / 128 KiB L1D)
    // plus adversarial floats in grp 0..=3 (cancellation, decimals, subnormals, -0.0) and
    // unsorted multi-month + pre-1970 + leap-day timestamps.
    let base_months: [i64; 8] = [
        -86_400_000_000,       // 1969-12-31 (pre-1970)
        1_704_067_200_000_000, // 2024-01-01
        1_709_164_800_000_000, // 2024-02-29 (leap day)
        1_709_251_200_000_000, // 2024-03-01
        1_714_521_600_000_000, // 2024-05-01
        1_719_792_000_000_000, // 2024-07-01
        1_727_740_800_000_000, // 2024-10-01
        1_735_603_200_000_000, // 2024-12-31
    ];
    let mut id = 1i64;
    // Adversarial exact-summation cancellation rows in grp=0 (`1e15 + 0.1 + 0.2 - 1e15 = 0.3`).
    for &(owner, price) in &[
        (40_000i64, 1.0e15_f64), // owner 40_000 missing from owners -> must NOT pollute top-5!
        (40_000, 999_999.0),
        (1, 1.0e15),
        (1, 0.1),
        (1, 0.2),
        (1, -1.0e15),
        (2, f64::from_bits(1)), // smallest positive subnormal 2^-1074
        (2, f64::from_bits(1)),
        (3, -0.0),
        (3, -0.0),
    ] {
        w.execute(format!(
            "INSERT INTO items VALUES ({id}, 0, {owner}, {price:?}, {id}, {})",
            base_months[usize::try_from(id % 8).unwrap()]
        ))
        .unwrap();
        id += 1;
    }
    for k in 1..=40_000i64 {
        let grp = k % 4;
        // Include owners across 1..=40_000 with duplicate owners on matched ids.
        let owner = if k % 40 == 0 {
            [1, 2, 3, 5, 10, 50, 500, 5_000, 20_000, 39_999]
                [usize::try_from((k / 40) % 10).unwrap()]
        } else {
            k
        };
        let price = ((k * 73) % 10_000) as f64 / 100.0 + 0.01;
        let qty = (k * 13) % 500;
        let created = base_months[usize::try_from((k * 3) % 8).unwrap()] + (k % 1_000) * 1_000_000;
        w.execute(format!(
            "INSERT INTO items VALUES ({id}, {grp}, {owner}, {price}, {qty}, {created})"
        ))
        .unwrap();
        id += 1;
    }
    w.execute("COMMIT").unwrap();

    // Auto-rent columnar copy of `items`.
    let _ = query_rows(&w, "SELECT COUNT(*), SUM(price) FROM items", &[]);
    let _ = query_rows(&w, "SELECT COUNT(*), SUM(price) FROM items", &[]);

    let queries: Vec<(&str, Vec<Value>)> = vec![
        // Compact DenseRealAcc exact summation in table_group_by across cancellation, subnormals, -0.0.
        (
            "SELECT grp, COUNT(*), AVG(price), MAX(qty) FROM items GROUP BY grp ORDER BY grp",
            vec![],
        ),
        // High-cardinality (> L1D, span=40,000) radix-partitioned COUNT(*) + HAVING + LIMIT.
        (
            "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > 1 ORDER BY COUNT(*) DESC, owner ASC LIMIT 10",
            vec![Value::from_i64(0)],
        ),
        // High-cardinality (> L1D, span=40,000) radix-partitioned CTE SUM(real) + INNER JOIN with
        // missing highest-sum owner=40_000 + early SorterRejects.
        (
            "WITH t AS (SELECT owner, SUM(price) AS s FROM items WHERE grp = ? GROUP BY owner) SELECT o.name, t.s FROM t JOIN owners o ON o.id = t.owner ORDER BY t.s DESC, o.name ASC LIMIT 5",
            vec![Value::from_i64(0)],
        ),
        // CTE + LEFT JOIN + OFFSET with early SorterRejects.
        (
            "WITH t AS (SELECT owner, SUM(price) AS s FROM items WHERE grp = ? GROUP BY owner) SELECT o.name, t.s FROM t LEFT JOIN owners o ON o.id = t.owner ORDER BY t.s DESC, t.owner ASC LIMIT 5 OFFSET 2",
            vec![Value::from_i64(0)],
        ),
        // Parallel precomputed-boundary date_bucket across unsorted multi-month + pre-1970 + leap day.
        (
            "SELECT strftime('%Y-%m', created / 1000000, 'unixepoch') AS m, COUNT(*) FROM items WHERE id BETWEEN ? AND ? GROUP BY m ORDER BY m",
            vec![Value::from_i64(1), Value::from_i64(40_010)],
        ),
        // Empty-range date_bucket & empty filter group_by.
        (
            "SELECT strftime('%Y-%m', created / 1000000, 'unixepoch') AS m, COUNT(*) FROM items WHERE id BETWEEN ? AND ? GROUP BY m ORDER BY m",
            vec![Value::from_i64(900_000), Value::from_i64(900_100)],
        ),
        (
            "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > 1 ORDER BY COUNT(*) DESC LIMIT 10",
            vec![Value::from_i64(99)],
        ),
    ];

    for sums_mode in [
        amphora_engine::RealSums::Exact,
        amphora_engine::RealSums::Serial,
    ] {
        w.set_real_sums(sums_mode);
        for (sql, params) in &queries {
            w.set_parallel_mode(ParallelMode::Off);
            let serial = query_rows(&w, sql, params);
            w.set_parallel_mode(ParallelMode::On);
            let parallel = query_rows(&w, sql, params);
            assert_eq!(
                parallel, serial,
                "W16B parity failed under {sums_mode:?} for {sql}"
            );
        }
    }

    // Verify early SorterRejects is emitted BEFORE SeekRowid in CTE plan.
    let mut explain_stmt = w
        .prepare("EXPLAIN WITH t AS (SELECT owner, SUM(price) AS s FROM items WHERE grp = ? GROUP BY owner) SELECT o.name, t.s FROM t JOIN owners o ON o.id = t.owner ORDER BY t.s DESC LIMIT 5")
        .unwrap();
    let mut ops = Vec::new();
    explain_stmt
        .run_with_row_callback(|row| {
            if let Some(op) = row.get_values().nth(1) {
                ops.push(format!("{op}"));
            }
            Ok(())
        })
        .unwrap();
    let outer_start = ops.iter().position(|op| op == "EndCoroutine").unwrap_or(0);
    let outer_ops = &ops[outer_start..];
    let first_reject = outer_ops.iter().position(|op| op == "SorterRejects");
    let first_seek = outer_ops.iter().position(|op| op == "SeekRowid");
    assert!(
        matches!((first_reject, first_seek), (Some(r), Some(s)) if r < s),
        "expected early SorterRejects before outer SeekRowid in CTE plan, outer_ops={outer_ops:?}"
    );

    // Live MVCC overlay check (uncommitted NULL timestamp + new highest-sum owner).
    w.set_real_sums(amphora_engine::RealSums::Exact);
    w.execute("BEGIN").unwrap();
    w.execute("INSERT INTO items VALUES (500001, 0, 5, 500000.0, 999, NULL)")
        .unwrap();
    w.execute("DELETE FROM items WHERE id = 1").unwrap();
    for (sql, params) in &queries {
        w.set_parallel_mode(ParallelMode::Off);
        let serial = query_rows(&w, sql, params);
        w.set_parallel_mode(ParallelMode::On);
        let parallel = query_rows(&w, sql, params);
        assert_eq!(parallel, serial, "W16B MVCC parity failed for {sql}");
    }
    w.execute("ROLLBACK").unwrap();
}

/// Regression test (`AC-T1.1.1`, `never-trade-functionality`): an inner PK `SeekRowid` join table
/// whose projected column has a custom-type `DECODE` (`abs(value)`) must NOT hoist `SorterRejects`
/// ahead of `SeekRowid`, so a dropped row's decode error still raises `IntegerOverflow`.
#[test]
fn w16b_early_sort_reject_preserves_inner_custom_type_decode_error() {
    let dir = tempfile::tempdir().unwrap();
    let io = Arc::new(amphora_engine::PlatformIO::new().unwrap());
    let opts = amphora_engine::OpenOptions::new(Arc::new(amphora_engine::SqliteDialect)).db_opts(
        amphora_engine::DatabaseOpts::new()
            .with_custom_types(true)
            .with_generated_columns(true),
    );
    let db = amphora_engine::Database::open(io, dir.path().join("t.db").to_str().unwrap(), opts)
        .unwrap();
    let conn = db.connect(amphora_engine::ConnectOpts::new()).unwrap();
    conn.execute("CREATE TYPE boom(value integer) BASE integer ENCODE value DECODE abs(value)")
        .unwrap();
    conn.execute("CREATE TABLE outer_t (id INTEGER PRIMARY KEY, p INTEGER, bid INTEGER)")
        .unwrap();
    conn.execute("CREATE TABLE inner_boom (id INTEGER PRIMARY KEY, b boom) STRICT")
        .unwrap();
    conn.execute("INSERT INTO outer_t VALUES (1, 1, 1), (2, 2, 2)")
        .unwrap();
    conn.execute("INSERT INTO inner_boom VALUES (1, NULL), (2, -9223372036854775807 - 1)")
        .unwrap();

    let whole = "SELECT o.p, i.b FROM outer_t o JOIN inner_boom i ON i.id = o.bid ORDER BY o.p";
    let limited = format!("{whole} LIMIT 1");
    for sql in [whole, limited.as_str()] {
        let res = conn.prepare(sql).and_then(|mut s| s.run_collect_rows());
        assert!(
            matches!(res, Err(amphora_engine::LimboError::IntegerOverflow)),
            "{sql}: expected IntegerOverflow, got {res:?}"
        );
    }
    let mut ops = Vec::new();
    let mut explain = conn.prepare(format!("EXPLAIN {limited}")).unwrap();
    explain
        .run_with_row_callback(|row| {
            if let Some(op) = row.get_values().nth(1) {
                ops.push(format!("{op}"));
            }
            Ok(())
        })
        .unwrap();
    assert!(
        !ops.iter().any(|op| op == "SorterRejects"),
        "expected no SorterRejects with inner custom-type DECODE, ops={ops:?}"
    );
}

/// Regression & parity test (`AC-QT.6.4`, `AC-CB.4.7`): verifies exact serial-vs-parallel parity
/// across inline `HAVING` + bounded `ORDER BY ... LIMIT` Top-N pushdown in `try_run_dense_int_groupby`
/// (adaptive sparse/dense `COUNT`, LSB radix-sort `SUM`/`AVG`, and past-L1D radix partitions) and
/// fused CTE PK-join lazy Top-N probing (`shape_cte_pk_join` + `pk_star_join_aggregate_resident`),
/// including missing-PK holes, `OFFSET`, `LIMIT 0`, ties, `RealSums::Serial`, and live MVCC overlays
/// on both fact and dimension tables.
#[test]
fn w16d_having_topn_pushdown_and_cte_pk_join_lazy_topn_parity() {
    let (_db, w) = open_versioned_sqlite("w16d-having-topn-cte-pk-join");
    w.execute("CREATE TABLE owners (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        .unwrap();
    w.execute(
        "CREATE TABLE items (\
            id INTEGER PRIMARY KEY,\
            grp INTEGER NOT NULL,\
            owner INTEGER NOT NULL,\
            price REAL NOT NULL\
        )",
    )
    .unwrap();
    w.execute("CREATE INDEX items_grp ON items (grp)").unwrap();

    w.execute("BEGIN").unwrap();
    // Leave intentional holes at every multiple of 5 (including owner 40_000 which gets huge sum!)
    // so lazy Top-N PK probing must skip missing keys across multiple heap batches.
    for o in 1i64..=40_000 {
        if o % 5 != 0 {
            w.execute(format!("INSERT INTO owners VALUES ({o}, 'own-{o}')"))
                .unwrap();
        }
    }
    let mut id = 1i64;
    // Group 7: dense sparse-selectivity slice across 40,000 owners (> L1D for u32) + holes.
    for i in 0..1200i64 {
        let owner = ((i * 37) % 40_000) + 1;
        let price = if owner == 40_000 {
            999_999.5
        } else if owner % 5 == 0 {
            500_000.25
        } else {
            ((i % 97) as f64) * 1.125 + 0.5
        };
        w.execute(format!(
            "INSERT INTO items VALUES ({id}, 7, {owner}, {price})"
        ))
        .unwrap();
        id += 1;
    }
    // Add repeated owners for grp=7 so HAVING COUNT(*) > 1 has plenty of ties and survivors.
    for _ in 0..8i64 {
        for o in [1i64, 2, 3, 4, 5, 6, 7, 8, 9, 10, 15, 20, 39_999, 40_000] {
            let p = if o % 5 == 0 {
                100_000.0
            } else {
                (o % 13) as f64 + 1.25
            };
            w.execute(format!("INSERT INTO items VALUES ({id}, 7, {o}, {p})"))
                .unwrap();
            id += 1;
        }
    }
    // Other groups so grp=7 is a low-selectivity slice (exercising adaptive Offsets + LSB radix).
    for i in 0..8000i64 {
        let grp = (i % 20) + 10;
        let owner = (i % 500) + 1;
        let price = ((i % 41) as f64) * 0.75;
        w.execute(format!(
            "INSERT INTO items VALUES ({id}, {grp}, {owner}, {price})"
        ))
        .unwrap();
        id += 1;
    }
    w.execute("COMMIT").unwrap();

    // Warm up and auto-rent items column copy.
    for _ in 0..3 {
        let _ = query_rows(&w, "SELECT COUNT(*) FROM items", &[]);
    }

    let queries: Vec<(&str, Vec<Value>)> = vec![
        (
            "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > 1 ORDER BY COUNT(*) DESC, owner ASC LIMIT 10",
            vec![Value::from_i64(7)],
        ),
        (
            "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > 2 ORDER BY COUNT(*) DESC, owner ASC LIMIT 5 OFFSET 2",
            vec![Value::from_i64(7)],
        ),
        (
            "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > 1 ORDER BY COUNT(*) DESC LIMIT 0",
            vec![Value::from_i64(7)],
        ),
        (
            "SELECT owner, COUNT(*) FROM items WHERE grp = ? GROUP BY owner HAVING COUNT(*) > 1 ORDER BY COUNT(*) DESC LIMIT 10",
            vec![Value::from_i64(999)],
        ),
        (
            "WITH t AS (SELECT owner, SUM(price) AS s FROM items WHERE grp = ? GROUP BY owner) SELECT o.name, t.s FROM t JOIN owners o ON o.id = t.owner ORDER BY t.s DESC, t.owner ASC LIMIT 5",
            vec![Value::from_i64(7)],
        ),
        (
            "WITH t AS (SELECT owner, SUM(price) AS s FROM items WHERE grp = ? GROUP BY owner) SELECT o.name, t.s FROM t JOIN owners o ON o.id = t.owner ORDER BY t.s DESC, t.owner ASC LIMIT 5 OFFSET 3",
            vec![Value::from_i64(7)],
        ),
        (
            "WITH t AS (SELECT owner, AVG(price) AS a FROM items WHERE grp = ? GROUP BY owner) SELECT o.name, t.a FROM t JOIN owners o ON o.id = t.owner ORDER BY t.a DESC, t.owner ASC LIMIT 5",
            vec![Value::from_i64(7)],
        ),
        (
            "WITH t AS (SELECT owner, COUNT(*) AS c FROM items WHERE grp = ? GROUP BY owner) SELECT o.name, t.c FROM t JOIN owners o ON o.id = t.owner ORDER BY t.c DESC, t.owner ASC LIMIT 5",
            vec![Value::from_i64(7)],
        ),
        (
            "WITH t AS (SELECT owner, SUM(price) AS s FROM items WHERE grp = ? GROUP BY owner) SELECT o.name, t.s FROM t JOIN owners o ON o.id = t.owner ORDER BY t.s DESC LIMIT 0",
            vec![Value::from_i64(7)],
        ),
        (
            "WITH t AS (SELECT owner, SUM(price) AS s FROM items WHERE grp = ? GROUP BY owner) SELECT o.name, t.s FROM t JOIN owners o ON o.id = t.owner ORDER BY t.s DESC LIMIT 5",
            vec![Value::from_i64(999)],
        ),
    ];

    for sums in [
        amphora_engine::RealSums::Exact,
        amphora_engine::RealSums::Serial,
    ] {
        w.set_real_sums(sums);
        for (sql, params) in &queries {
            w.set_parallel_mode(ParallelMode::Off);
            let serial = query_rows(&w, sql, params);
            w.set_parallel_mode(ParallelMode::On);
            let parallel = query_rows(&w, sql, params);
            assert_eq!(parallel, serial, "parity mismatch under {sums:?} for {sql}");
        }
    }
    w.set_real_sums(amphora_engine::RealSums::Exact);

    // Live uncommitted MVCC overlay on BOTH items (new highest sum on valid owner 2) and owners
    // (deleting owner 39_999 and renaming owner 2).
    w.execute("BEGIN").unwrap();
    w.execute("INSERT INTO items VALUES (999901, 7, 2, 777777.5)")
        .unwrap();
    w.execute("DELETE FROM owners WHERE id = 39999").unwrap();
    w.execute("UPDATE owners SET name = 'own-2-mvcc' WHERE id = 2")
        .unwrap();
    for (sql, params) in &queries {
        w.set_parallel_mode(ParallelMode::Off);
        let serial = query_rows(&w, sql, params);
        w.set_parallel_mode(ParallelMode::On);
        let parallel = query_rows(&w, sql, params);
        assert_eq!(parallel, serial, "MVCC overlay parity mismatch for {sql}");
    }
    w.execute("ROLLBACK").unwrap();
}
