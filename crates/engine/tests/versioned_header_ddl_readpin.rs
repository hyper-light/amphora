//! Comprehensive S1a integration suite (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.1–§1.4, §2 S1a):
//! - Pre-bootstrap versioned storage & budget selection via `OpenOptions` (fresh, attached, detached,
//!   custom `Disk`, 0 pager page-1 writes).
//! - Self-contained 11-cookie `HeaderMetadata` + `HeaderDelta` (`u16` bitmask) per-field merge and
//!   same-cookie conflict detection + lock-free `Storage::schema_cookie()`.
//! - Legacy pre-migration flat-root handling (complete open imports durably; detached open refuses
//!   with typed `LimboError::Corrupt`).
//! - Transactional DDL (`Made`/`Ordered`/`Dropped` inside `Txn` -> single compound redo record,
//!   0 leaked tree IDs and 0 eager `log_alone()` records on rollback / savepoint rollback).
//! - `Connection::write_schema_version` inside write txn followed by rollback (tracked regression
//!   `REV-CP25-FIX-1-S5` — zero pager rollback panic).
//! - Standalone wait-free sealed `ReadOnlySnap` (`Connection::with_read_only_snap` /
//!   `with_read_only_snap_at`) running general SQL while `publish_gate.write()` is held (0
//!   `publish_gate.write()` calls, `ReadOnly` on writes).
//! - Disk namespace ops on `Simulated` (with `power_cut` durability barriers) and OS `Files`, plus
//!   passive `subscribe_durable_advance()` and compaction-driven `kick_durable_flusher_through()`.

use amphora_engine::storage::versioned::disk::{Disk, File as VFile, Files, Simulated};
use amphora_engine::storage::versioned::memory::Capped;
use amphora_engine::storage::versioned::redo;
use amphora_engine::storage::versioned::txn_arena::{HeaderDelta, HeaderMetadata};
use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, MemoryIO, OpenOptions, PlatformIO,
    PostgresDialect, SqliteDialect, Value, IO,
};
use std::path::Path;
use std::sync::{Arc, Barrier};

fn query_rows(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    let mut stmt = conn.prepare(sql).expect("prepare");
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect());
        Ok(())
    })
    .expect("run");
    rows
}

fn query_i64(conn: &Arc<Connection>, sql: &str) -> i64 {
    let rows = query_rows(conn, sql);
    assert_eq!(rows.len(), 1, "expected 1 row for `{sql}`, got {rows:?}");
    match rows[0].first() {
        Some(Value::Numeric(amphora_engine::Numeric::Integer(n))) => *n,
        other => panic!("expected integer for `{sql}`, got {other:?}"),
    }
}

fn query_text(conn: &Arc<Connection>, sql: &str) -> String {
    let rows = query_rows(conn, sql);
    assert_eq!(rows.len(), 1, "expected 1 row for `{sql}`, got {rows:?}");
    match rows[0].first() {
        Some(Value::Text(t)) => t.as_str().to_owned(),
        other => panic!("expected text for `{sql}`, got {other:?}"),
    }
}

fn open_versioned_sqlite(
    path: &Path,
    memory: Option<Arc<dyn amphora_engine::storage::versioned::memory::Source>>,
) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let mut opts = OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(
            DatabaseOpts::new()
                .with_attach(true)
                .with_without_rowid(true),
        )
        .with_versioned_storage();
    if let Some(mem) = memory {
        opts = opts.with_memory(mem);
    }
    let db = Database::open(io, path.to_str().unwrap(), opts).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

#[test]
fn open_options_versioned_bootstrap_all_11_cookies_attach_and_detached_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let main_path = dir.path().join("main.db");
    let attach_path = dir.path().join("aux.db");
    let budget = Arc::new(Capped::new(64 * 1024 * 1024));
    let mem_src: Arc<dyn amphora_engine::storage::versioned::memory::Source> = budget.clone();

    // 1. Fresh open with `OpenOptions::with_versioned_storage().with_memory(...)`:
    //    must charge to `budget` BEFORE header bootstrap and create ZERO `<path>` pager file.
    {
        let (_db, conn) = open_versioned_sqlite(&main_path, Some(Arc::clone(&mem_src)));
        assert!(
            !main_path.exists(),
            "fresh versioned open must not create pager file {}",
            main_path.display()
        );
        assert!(
            budget.held() > 0,
            "versioned storage opened via OpenOptions must charge to supplied memory Source"
        );
        assert_eq!(query_text(&conn, "PRAGMA journal_mode"), "wal");
        assert_eq!(query_text(&conn, "PRAGMA encoding"), "UTF-8");
        assert_eq!(query_i64(&conn, "PRAGMA auto_vacuum"), 0);
        assert_eq!(query_i64(&conn, "PRAGMA freelist_count"), 0);

        // Set page_size BEFORE schema creation (persisted in HeaderMetadata, 0 pager writes).
        conn.execute("PRAGMA page_size = 8192").unwrap();
        assert_eq!(query_i64(&conn, "PRAGMA page_size"), 8192);
        assert!(
            !main_path.exists(),
            "PRAGMA page_size must not create pager file"
        );

        // Populate all 11 cookies + schema + rows.
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        conn.execute("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta')")
            .unwrap();
        conn.execute("PRAGMA user_version = 42").unwrap();
        conn.execute("PRAGMA application_id = 1337").unwrap();

        let switch = conn.versioned_storage().unwrap();
        let all_cookies = HeaderDelta {
            mask: HeaderDelta::BIT_DATABASE_FORMAT
                | HeaderDelta::BIT_DEFAULT_PAGE_CACHE_SIZE
                | HeaderDelta::BIT_LARGEST_ROOT_PAGE_NUMBER
                | HeaderDelta::BIT_INCREMENTAL_VACUUM
                | HeaderDelta::BIT_FREE_PAGE_COUNT
                | HeaderDelta::BIT_PG_NEXT_OID,
            values: HeaderMetadata {
                database_format: 4,
                default_page_cache_size: -4096,
                largest_root_page_number: 12,
                incremental_vacuum: 1,
                free_page_count: 3,
                pg_next_oid: 25_000,
                ..HeaderMetadata::default()
            },
        };
        // Commit the extended cookies atomically through the production Op::Header v2 path.
        switch.commit_header_delta(all_cookies).unwrap();

        // Verify PRAGMAs read every field directly from Versioned HeaderMetadata.
        assert_eq!(query_i64(&conn, "PRAGMA user_version"), 42);
        assert_eq!(query_i64(&conn, "PRAGMA application_id"), 1337);
        assert_eq!(query_i64(&conn, "PRAGMA page_size"), 8192);
        assert_eq!(query_i64(&conn, "PRAGMA freelist_count"), 3);
        assert_eq!(query_i64(&conn, "PRAGMA auto_vacuum"), 2); // largest_root > 0 && incremental > 0
        assert_eq!(switch.header_metadata().default_page_cache_size, -4096);
        assert_eq!(switch.header_metadata().pg_next_oid, 25_000);
        assert_eq!(
            switch.schema_cookie(),
            switch.header_metadata().schema_cookie
        );

        // Attach a second DB: must open Versioned on the same memory budget with 0 pager writes!
        conn.execute(format!(
            "ATTACH DATABASE '{}' AS aux",
            attach_path.display()
        ))
        .unwrap();
        assert!(
            !attach_path.exists(),
            "ATTACH on versioned connection must not create pager file {}",
            attach_path.display()
        );
        conn.execute("CREATE TABLE aux.t_aux (k INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO aux.t_aux VALUES (7, 'attached')")
            .unwrap();
        conn.execute("PRAGMA aux.user_version = 99").unwrap();
        assert_eq!(query_i64(&conn, "PRAGMA aux.user_version"), 99);
        assert!(
            !main_path.exists() && !attach_path.exists(),
            "neither main nor attached pager file should be created on disk"
        );
    }

    // 2. Detached reopen of `<main_path>-versioned/` (NO `<main_path>` pager file on disk)
    //    with PostgresDialect to verify `dialect.load_next_oid(meta.pg_next_oid)` on open!
    {
        assert!(!main_path.exists());
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let pg_dialect = Arc::new(PostgresDialect::new());
        let db = Database::open(
            io,
            main_path.to_str().unwrap(),
            OpenOptions::new(pg_dialect)
                .db_opts(
                    DatabaseOpts::new()
                        .with_attach(true)
                        .with_without_rowid(true),
                )
                .with_versioned_storage(),
        )
        .unwrap();
        assert!(
            !main_path.exists(),
            "detached reopen must not create pager file"
        );
        let conn = db.connect(ConnectOpts::new()).unwrap();
        // Dialect OID counter must be seeded from HeaderMetadata::pg_next_oid at open time, so a
        // subsequent CREATE TABLE allocates strictly past 25_000 and persists pg_next_oid > 25_000.
        assert_eq!(
            conn.versioned_storage()
                .unwrap()
                .header_metadata()
                .pg_next_oid,
            25_000
        );
        conn.execute("CREATE TABLE pg_oid_probe (id INTEGER PRIMARY KEY)")
            .unwrap();
        assert!(
            conn.versioned_storage()
                .unwrap()
                .header_metadata()
                .pg_next_oid
                > 25_000,
            "dialect next_oid must continue monotonically past 25000 across reopen"
        );
        assert_eq!(query_i64(&conn, "PRAGMA user_version"), 42);
        assert_eq!(query_i64(&conn, "PRAGMA application_id"), 1337);
        assert_eq!(query_i64(&conn, "PRAGMA page_size"), 8192);
        assert_eq!(query_i64(&conn, "PRAGMA freelist_count"), 3);
        assert_eq!(query_i64(&conn, "PRAGMA auto_vacuum"), 2);
        assert_eq!(query_text(&conn, "PRAGMA encoding"), "UTF-8");
        assert_eq!(query_text(&conn, "PRAGMA journal_mode"), "wal");
        assert_eq!(query_i64(&conn, "SELECT count(*) FROM items"), 2);
        let meta = conn.versioned_storage().unwrap().header_metadata();
        assert_eq!(meta.database_format, 4);
        assert_eq!(meta.default_page_cache_size, -4096);
        assert_eq!(meta.largest_root_page_number, 12);
        assert_eq!(meta.incremental_vacuum, 1);
        assert_eq!(meta.free_page_count, 3);
        assert_eq!(meta.page_size, 8192);
        assert_eq!(meta.pg_next_oid, 25_001);
        assert_eq!(
            conn.versioned_storage().unwrap().schema_cookie(),
            meta.schema_cookie
        );

        // Detached reopen of attached DB preserves its cookies and rows too!
        conn.execute(format!(
            "ATTACH DATABASE '{}' AS aux",
            attach_path.display()
        ))
        .unwrap();
        assert_eq!(query_i64(&conn, "PRAGMA aux.user_version"), 99);
        assert_eq!(query_i64(&conn, "SELECT count(*) FROM aux.t_aux"), 1);
    }

    // 3. `OpenOptions::with_versioned_disk(Arc<dyn Disk>)` with Simulated disk + power_cut reopen.
    {
        let sim = Arc::new(Simulated::new(42, 2).unwrap());
        {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let db = Database::open(
                io,
                ":memory:",
                OpenOptions::new(Arc::new(SqliteDialect))
                    .with_versioned_disk(Arc::clone(&sim) as Arc<dyn Disk>),
            )
            .unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            conn.execute("CREATE TABLE sim_t (id INTEGER PRIMARY KEY)")
                .unwrap();
            conn.execute("INSERT INTO sim_t VALUES (10), (20)").unwrap();
            conn.execute("PRAGMA user_version = 314").unwrap();
        }
        sim.power_cut().unwrap();
        {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let db = Database::open(
                io,
                ":memory:",
                OpenOptions::new(Arc::new(SqliteDialect))
                    .with_versioned_disk(Arc::clone(&sim) as Arc<dyn Disk>),
            )
            .unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            assert_eq!(query_i64(&conn, "PRAGMA user_version"), 314);
            assert_eq!(query_i64(&conn, "SELECT sum(id) FROM sim_t"), 30);
        }
    }
}

/// Strips `Op::Header` from checkpoint journal 0 of a `<path>-versioned` directory to construct a
/// genuine pre-migration flat root (identical to a store written before S1a).
fn strip_header_from_versioned_journal0(versioned_dir: &Path) {
    let journal_path = versioned_dir.join("journal");
    let raw = std::fs::read(&journal_path).unwrap();
    assert!(raw.len() >= 24 + 32);
    let magic = u64::from_le_bytes(raw[0..8].try_into().unwrap());
    let body_len = usize::try_from(u64::from_le_bytes(raw[8..16].try_into().unwrap())).unwrap();
    let body = &raw[24..24 + body_len];
    let ts = u64::from_le_bytes(body[8..16].try_into().unwrap());
    let roots = usize::try_from(u64::from_le_bytes(body[24..32].try_into().unwrap())).unwrap();
    let list_len_at = 32 + roots * 8;
    let old_list_len = usize::try_from(u64::from_le_bytes(
        body[list_len_at..list_len_at + 8].try_into().unwrap(),
    ))
    .unwrap();
    let pages_tail = &body[list_len_at + 8 + old_list_len..];

    let empty_list = redo::encode(ts, &[]).unwrap();
    let mut new_body = Vec::new();
    new_body.extend_from_slice(&body[..list_len_at]);
    new_body.extend_from_slice(&u64::try_from(empty_list.len()).unwrap().to_le_bytes());
    new_body.extend_from_slice(&empty_list);
    new_body.extend_from_slice(pages_tail);

    let new_sum = twox_hash::XxHash3_64::oneshot(&new_body);
    let mut resealed = Vec::with_capacity(24 + new_body.len());
    resealed.extend_from_slice(&magic.to_le_bytes());
    resealed.extend_from_slice(&u64::try_from(new_body.len()).unwrap().to_le_bytes());
    resealed.extend_from_slice(&new_sum.to_le_bytes());
    resealed.extend_from_slice(&new_body);
    std::fs::write(&journal_path, resealed).unwrap();
}

#[test]
fn legacy_pre_migration_flat_root_complete_imports_and_detached_refuses_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let legacy_path = dir.path().join("legacy.db");

    // 1. Create a genuine populated legacy pager DB file with custom cookies.
    {
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open(
            io,
            legacy_path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("CREATE TABLE legacy_t (id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("PRAGMA user_version = 777").unwrap();
        conn.execute("PRAGMA application_id = 888").unwrap();
        let _ = query_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)");
    }
    assert!(legacy_path.exists());

    // 2. Create a pre-migration flat `<legacy>-versioned/` dir with NO `Op::Header` in journal 0.
    let versioned_dir = dir.path().join("legacy.db-versioned");
    {
        let (_db, _conn) = open_versioned_sqlite(&dir.path().join("seed.db"), None);
        // Copy seed's fresh versioned dir and strip its Op::Header to synthesize a pre-S1a root.
        let seed_dir = dir.path().join("seed.db-versioned");
        std::fs::create_dir_all(&versioned_dir).unwrap();
        for entry in std::fs::read_dir(&seed_dir).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), versioned_dir.join(entry.file_name())).unwrap();
        }
        strip_header_from_versioned_journal0(&versioned_dir);
    }

    // 3. Detached open of a pre-migration flat root (no populated `<path>` file) MUST refuse with
    //    typed `LimboError::Corrupt`, never silently zeroing cookies.
    {
        let detached_path = dir.path().join("detached_legacy.db");
        let detached_vdir = dir.path().join("detached_legacy.db-versioned");
        std::fs::create_dir_all(&detached_vdir).unwrap();
        for entry in std::fs::read_dir(&versioned_dir).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), detached_vdir.join(entry.file_name())).unwrap();
        }
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let err = Database::open(
            io,
            detached_path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
        )
        .unwrap_err();
        assert!(
            matches!(err, LimboError::Corrupt(_)),
            "detached pre-migration flat root must return Corrupt, got {err:?}"
        );
    }

    // 4. Complete open (with populated legacy `<legacy.db>`) imports legacy pager header atomically!
    {
        let (_db, conn) = open_versioned_sqlite(&legacy_path, None);
        assert_eq!(query_i64(&conn, "PRAGMA user_version"), 777);
        assert_eq!(query_i64(&conn, "PRAGMA application_id"), 888);
        assert!(
            conn.versioned_storage().unwrap().has_authoritative_header(),
            "complete open must durably promote legacy header into authoritative Op::Header"
        );
    }

    // 5. Remove legacy pager file `<legacy.db>` (+ WAL): post-migration detached reopen succeeds
    //    with 100% cookie fidelity!
    std::fs::remove_file(&legacy_path).unwrap();
    let _ = std::fs::remove_file(format!("{}-wal", legacy_path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", legacy_path.display()));
    {
        let (_db, conn) = open_versioned_sqlite(&legacy_path, None);
        assert!(!legacy_path.exists());
        assert_eq!(query_i64(&conn, "PRAGMA user_version"), 777);
        assert_eq!(query_i64(&conn, "PRAGMA application_id"), 888);
    }
}

#[test]
fn concurrent_independent_header_deltas_merge_and_same_cookie_conflicts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("delta.db");

    {
        let (db, conn1) = open_versioned_sqlite(&path, None);
        let conn2 = db.connect(ConnectOpts::new()).unwrap();

        // Independent cookies updated in overlapping transactions must merge without clobbering!
        conn1.execute("BEGIN").unwrap();
        conn1.execute("PRAGMA user_version = 7").unwrap();

        conn2.execute("BEGIN").unwrap();
        conn2.execute("PRAGMA application_id = 9").unwrap();
        conn2.execute("COMMIT").unwrap();

        conn1.execute("COMMIT").unwrap();

        assert_eq!(query_i64(&conn1, "PRAGMA user_version"), 7);
        assert_eq!(query_i64(&conn1, "PRAGMA application_id"), 9);
        assert_eq!(query_i64(&conn2, "PRAGMA user_version"), 7);
        assert_eq!(query_i64(&conn2, "PRAGMA application_id"), 9);

        // Concurrent updates to the SAME cookie must conflict cleanly (`WriteWriteConflict`).
        conn1.execute("BEGIN").unwrap();
        conn1.execute("PRAGMA user_version = 100").unwrap();

        conn2.execute("BEGIN").unwrap();
        conn2.execute("PRAGMA user_version = 200").unwrap();
        conn2.execute("COMMIT").unwrap();

        let err = conn1.execute("COMMIT").unwrap_err();
        assert!(
            matches!(err, LimboError::WriteWriteConflict),
            "same-cookie race must return WriteWriteConflict, got {err:?}"
        );
        let _ = conn1.execute("ROLLBACK");
        assert_eq!(query_i64(&conn1, "PRAGMA user_version"), 200);
        assert_eq!(query_i64(&conn1, "PRAGMA application_id"), 9);
    }

    // Detached reopen verifies merged values survived durably.
    {
        let (_db, conn) = open_versioned_sqlite(&path, None);
        assert_eq!(query_i64(&conn, "PRAGMA user_version"), 200);
        assert_eq!(query_i64(&conn, "PRAGMA application_id"), 9);
    }
}

#[test]
fn transactional_ddl_rollback_and_savepoint_leak_zero_tree_ids_and_zero_eager_redo() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ddl.db");

    {
        let (_db, conn) = open_versioned_sqlite(&path, None);
        conn.execute("CREATE TABLE base_t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        conn.execute("INSERT INTO base_t VALUES (1, 'seed')")
            .unwrap();

        let storage = conn.versioned_storage().unwrap();
        let slots_before = storage.tree_slot_count();
        let records_before = storage.log_counters().records;
        assert_eq!(
            slots_before, 4,
            "tree 0 + sqlite_schema(1) + overflow(2) + base_t(3) = 4 slots"
        );

        // 10 rolled-back DDL transactions creating tables + indexes + inserting rows must leak
        // ZERO tree IDs (4 -> 4) and emit ZERO eager redo records!
        for i in 0..10 {
            conn.execute("BEGIN").unwrap();
            conn.execute(format!(
                "CREATE TABLE rolled_{i} (id INTEGER PRIMARY KEY, k TEXT, v INT)"
            ))
            .unwrap();
            conn.execute(format!("CREATE INDEX idx_rolled_{i} ON rolled_{i}(k)"))
                .unwrap();
            conn.execute(format!("INSERT INTO rolled_{i} VALUES (1, 'x', {i})"))
                .unwrap();
            assert_eq!(
                storage.tree_slot_count(),
                slots_before,
                "uncommitted DDL must not allocate committed TreeTable slots"
            );
            assert_eq!(
                storage.log_counters().records,
                records_before,
                "uncommitted DDL must not emit eager log_alone() redo records"
            );
            conn.execute("ROLLBACK").unwrap();
        }
        assert_eq!(
            storage.tree_slot_count(),
            slots_before,
            "rolled-back DDL must leak 0 tree IDs"
        );
        assert_eq!(
            storage.log_counters().records,
            records_before,
            "rolled-back DDL must emit 0 redo records"
        );

        // Savepoint rollback inside an explicit transaction also leaks 0 tree IDs while preserving
        // outer writes.
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO base_t VALUES (2, 'kept')")
            .unwrap();
        conn.execute("SAVEPOINT sp_ddl").unwrap();
        conn.execute("CREATE TABLE sp_tmp (id INTEGER PRIMARY KEY, tag TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX idx_sp_tmp ON sp_tmp(tag)")
            .unwrap();
        conn.execute("INSERT INTO sp_tmp VALUES (1, 'gone')")
            .unwrap();
        conn.execute("ROLLBACK TO sp_ddl").unwrap();
        conn.execute("RELEASE sp_ddl").unwrap();
        conn.execute("COMMIT").unwrap();
        assert_eq!(
            storage.tree_slot_count(),
            slots_before,
            "savepoint-rolled-back DDL must leak 0 tree IDs"
        );
        assert!(conn.prepare("SELECT * FROM sp_tmp").is_err());
        assert_eq!(query_i64(&conn, "SELECT count(*) FROM base_t"), 2);

        // Committed DDL + DROP TABLE in one transaction commits atomically and survives reopen.
        conn.execute("BEGIN").unwrap();
        conn.execute("CREATE TABLE kept_t (id INTEGER PRIMARY KEY, k TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX idx_kept ON kept_t(k)").unwrap();
        conn.execute("INSERT INTO kept_t VALUES (1, 'hello'), (2, 'world')")
            .unwrap();
        conn.execute("COMMIT").unwrap();
        assert_eq!(storage.tree_slot_count(), slots_before + 2);
    }

    // Detached reopen recovers committed DDL + index order + rows cleanly.
    {
        let (_db, conn) = open_versioned_sqlite(&path, None);
        assert_eq!(query_i64(&conn, "SELECT count(*) FROM base_t"), 2);
        assert_eq!(
            query_text(&conn, "SELECT k FROM kept_t WHERE k = 'world'"),
            "world"
        );
        conn.execute("DROP TABLE kept_t").unwrap();
    }
    {
        let (_db, conn) = open_versioned_sqlite(&path, None);
        assert!(conn.prepare("SELECT * FROM kept_t").is_err());
        assert_eq!(query_i64(&conn, "SELECT count(*) FROM base_t"), 2);
    }
}

#[test]
fn write_schema_version_rollback_closes_rev_cp25_fix_1_s5() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cp25_s5.db");

    {
        let (_db, conn) = open_versioned_sqlite(&path, None);
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER UNIQUE)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 10)").unwrap();

        let v_before = query_i64(&conn, "PRAGMA schema_version");
        assert_eq!(
            v_before,
            i64::from(conn.versioned_storage().unwrap().schema_cookie())
        );

        // Advance schema_version via real DDL inside BEGIN IMMEDIATE, followed by a UNIQUE
        // violation + ROLLBACK (previously panicked in `Pager::rollback` with SIGABRT!).
        conn.execute("BEGIN IMMEDIATE").unwrap();
        conn.execute("CREATE TABLE s5_rolled_back (id INTEGER PRIMARY KEY)")
            .unwrap();
        assert_eq!(query_i64(&conn, "PRAGMA schema_version"), v_before + 1);
        let dup_err = conn.execute("INSERT INTO t VALUES (2, 10)").unwrap_err();
        assert!(
            matches!(dup_err, LimboError::Constraint(_)),
            "expected UNIQUE constraint error, got {dup_err:?}"
        );
        conn.execute("ROLLBACK").unwrap();
        assert_eq!(
            query_i64(&conn, "PRAGMA schema_version"),
            v_before,
            "rolled-back DDL schema_version write must restore prior schema_cookie"
        );
        assert_eq!(
            i64::from(conn.versioned_storage().unwrap().schema_cookie()),
            v_before
        );

        // Now commit DDL schema_version advance + row insert and verify persistence across reopen.
        conn.execute("BEGIN IMMEDIATE").unwrap();
        conn.execute("CREATE TABLE s5_committed (id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (2, 20)").unwrap();
        conn.execute("COMMIT").unwrap();
        assert_eq!(query_i64(&conn, "PRAGMA schema_version"), v_before + 1);
        assert_eq!(
            i64::from(conn.versioned_storage().unwrap().schema_cookie()),
            v_before + 1
        );
    }

    {
        let (_db, conn) = open_versioned_sqlite(&path, None);
        assert!(query_i64(&conn, "PRAGMA schema_version") >= 2);
        assert_eq!(query_i64(&conn, "SELECT sum(v) FROM t"), 30);
        assert_eq!(query_i64(&conn, "SELECT count(*) FROM s5_committed"), 0);
    }
}

#[test]
fn standalone_wait_free_read_only_snap_runs_general_sql_while_publish_gate_held() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("readpin.db");
    let (db, writer) = open_versioned_sqlite(&path, None);
    writer
        .execute("CREATE TABLE a (id INTEGER PRIMARY KEY, grp INT, val INT)")
        .unwrap();
    writer
        .execute("CREATE TABLE b (id INTEGER PRIMARY KEY, label TEXT)")
        .unwrap();
    writer
        .execute("INSERT INTO a VALUES (1, 1, 10), (2, 1, 20), (3, 2, 50)")
        .unwrap();
    writer
        .execute("INSERT INTO b VALUES (1, 'one'), (2, 'two')")
        .unwrap();
    writer.execute("PRAGMA user_version = 55").unwrap();

    let storage = writer.versioned_storage().unwrap();
    let ack_ts = storage.durable_published();
    assert!(ack_ts > 0);
    assert!(storage.latest_sealed() >= ack_ts);

    let reader = db.connect(ConnectOpts::new()).unwrap();
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let storage_bg = Arc::clone(&storage);
    let entered_bg = Arc::clone(&entered);
    let release_bg = Arc::clone(&release);

    // Hold `publish_gate.write()` exclusively on a background thread.
    let holder = std::thread::spawn(move || {
        storage_bg.at_publish(|_| {
            entered_bg.wait();
            release_bg.wait();
        });
    });

    entered.wait();
    let writes_before = storage.publish_gate_write_count();

    // Run general SQL (JOIN + GROUP BY + ORDER BY + PRAGMA + refused write) inside
    // `with_read_only_snap` AND `with_read_only_snap_at` while `publish_gate.write()` is held!
    let result = reader
        .with_read_only_snap(|c| {
            let rows = query_rows(
                c,
                "SELECT b.label, sum(a.val) FROM a JOIN b ON a.grp = b.id \
                 GROUP BY b.label ORDER BY b.label",
            );
            let uv = query_i64(c, "PRAGMA user_version");
            let write_err = c.execute("INSERT INTO a VALUES (99, 1, 1)").unwrap_err();
            assert!(
                matches!(write_err, LimboError::ReadOnly),
                "writes inside ReadOnlySnap must fail with ReadOnly, got {write_err:?}"
            );
            Ok((rows, uv))
        })
        .unwrap();

    let count_at = reader
        .with_read_only_snap_at(ack_ts, |c| Ok(query_i64(c, "SELECT count(*) FROM a")))
        .unwrap();

    let writes_after = storage.publish_gate_write_count();
    release.wait();
    holder.join().unwrap();

    assert_eq!(
        writes_after, writes_before,
        "ReadOnlySnap must execute general SQL with ZERO publish_gate.write() calls"
    );
    assert_eq!(result.1, 55);
    assert_eq!(result.0.len(), 2);
    assert_eq!(count_at, 3);
}

#[test]
fn disk_namespace_ops_simulated_crash_barriers_and_os_files_parity() {
    // 1. Simulated disk namespace ops + power_cut durability boundaries.
    let sim = Simulated::new(9, 2).unwrap();
    for bad in ["", ".", "..", "a/b", "a\\b", "a\0b"] {
        assert!(matches!(
            sim.write_file(bad, b"x"),
            Err(LimboError::InvalidArgument(_))
        ));
        assert!(matches!(
            sim.create_dir(bad),
            Err(LimboError::InvalidArgument(_))
        ));
    }

    // Unsynced file is lost on power_cut.
    sim.write_file("MANIFEST.tmp", b"v1").unwrap();
    assert_eq!(sim.read_file("MANIFEST.tmp").unwrap(), Some(b"v1".to_vec()));
    sim.power_cut().unwrap();
    assert_eq!(sim.read_file("MANIFEST.tmp").unwrap(), None);

    // Synced + renamed file without sync_dir is lost on power_cut.
    sim.write_file("MANIFEST.tmp", b"v2").unwrap();
    sim.sync_file("MANIFEST.tmp").unwrap();
    sim.rename_file("MANIFEST.tmp", "MANIFEST").unwrap();
    sim.power_cut().unwrap();
    assert_eq!(sim.read_file("MANIFEST").unwrap(), None);

    // Synced + renamed + sync_dir survives power_cut!
    sim.write_file("MANIFEST.tmp", b"v3").unwrap();
    sim.sync_file("MANIFEST.tmp").unwrap();
    sim.rename_file("MANIFEST.tmp", "MANIFEST").unwrap();
    sim.sync_dir().unwrap();
    sim.power_cut().unwrap();
    assert_eq!(sim.read_file("MANIFEST").unwrap(), Some(b"v3".to_vec()));

    // Subdirectory creation, data sync, power_cut survival, and recursive removal.
    sim.create_dir("gen-0001").unwrap();
    sim.sync_dir().unwrap();
    let sub = sim.open_subdir("gen-0001", 2).unwrap();
    sub.write_sync(VFile::Data, 0, b"gen1-data").unwrap();
    sim.power_cut().unwrap();
    assert!(sim.list_entries().unwrap().contains(&"gen-0001".to_owned()));
    let sub_after = sim.open_subdir("gen-0001", 2).unwrap();
    let mut buf = [0u8; 9];
    assert_eq!(sub_after.read_at(VFile::Data, 0, &mut buf).unwrap(), 9);
    assert_eq!(&buf, b"gen1-data");
    sim.remove_dir_all("gen-0001").unwrap();
    sim.remove_file("MANIFEST").unwrap();
    sim.sync_dir().unwrap();
    sim.power_cut().unwrap();
    assert!(sim.list_entries().unwrap().is_empty());

    // 2. Real OS Files parity on tempdir.
    let dir = tempfile::tempdir().unwrap();
    let files = Files::open(dir.path(), 2).unwrap();
    for bad in ["", ".", "..", "a/b", "a\\b", "a\0b"] {
        assert!(matches!(
            files.write_file(bad, b"x"),
            Err(LimboError::InvalidArgument(_))
        ));
    }
    files.create_dir("gen-0001").unwrap();
    files.sync_dir().unwrap();
    let os_sub = files.open_subdir("gen-0001", 2).unwrap();
    os_sub.write_sync(VFile::Data, 0, b"real-gen1").unwrap();
    files.write_file("MANIFEST.tmp", b"gen-0001").unwrap();
    files.sync_file("MANIFEST.tmp").unwrap();
    files.rename_file("MANIFEST.tmp", "MANIFEST").unwrap();
    files.sync_dir().unwrap();
    assert_eq!(
        files.read_file("MANIFEST").unwrap(),
        Some(b"gen-0001".to_vec())
    );
    let entries = files.list_entries().unwrap();
    assert!(entries.contains(&"MANIFEST".to_owned()));
    assert!(entries.contains(&"gen-0001".to_owned()));
    files.remove_file("MANIFEST").unwrap();
    files.remove_dir_all("gen-0001").unwrap();
    files.sync_dir().unwrap();
    assert_eq!(files.read_file("MANIFEST").unwrap(), None);
}

#[test]
fn passive_durable_advance_subscription_and_compaction_flusher_kick() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("passive.db");
    let (_db, conn) = open_versioned_sqlite(&path, None);
    conn.execute("CREATE TABLE log_t (id INTEGER PRIMARY KEY)")
        .unwrap();

    let storage = conn.versioned_storage().unwrap();
    let mut sub = storage.subscribe_durable_advance();
    let flushes_before = storage.durable_flusher_stats().flushes;

    // Commit in deferred mode: published > durable, and subscribing MUST NOT request a flush.
    conn.set_versioned_deferred_sync(true);
    conn.execute("INSERT INTO log_t VALUES (1)").unwrap();
    let target_ts = conn.last_versioned_commit_ts();
    assert!(target_ts > storage.durable_published());
    assert_eq!(sub.try_advance().unwrap(), None);
    assert_eq!(
        storage.durable_flusher_stats().flushes,
        flushes_before,
        "passive durable subscription must trigger 0 extra flushes"
    );

    // Park a passive observer thread on `wait_through(target_ts)`, then kick compaction flusher.
    let waiter = std::thread::spawn(move || sub.wait_through(target_ts).unwrap());
    storage.kick_durable_flusher_through(target_ts);
    let observed = waiter.join().unwrap();
    assert!(
        observed >= target_ts,
        "compaction flusher kick must advance passive subscriber to >= {target_ts}, got {observed}"
    );
    assert!(storage.durable_published() >= target_ts);
}

#[test]
fn analyze_and_provisional_table_auto_rowid_commit_and_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("analyze_provisional.db");

    {
        let (_db, conn) = open_versioned_sqlite(&path, None);
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, n INT NOT NULL, tag TEXT)")
            .unwrap();
        conn.execute("CREATE UNIQUE INDEX idx_items_n ON items(n)")
            .unwrap();
        conn.execute("INSERT INTO items VALUES (1, 10, 'alpha'), (2, 20, 'beta')")
            .unwrap();

        let storage = conn.versioned_storage().unwrap();
        let slots_before = storage.tree_slot_count();
        let records_before = storage.log_counters().records;

        // 1. Rolled-back `ANALYZE` creates provisional `sqlite_stat1` +
        //    `__turso_internal_column_stats`, populates them via auto-rowid, then discards both
        //    with 0 leaked tree IDs and 0 redo records.
        conn.execute("BEGIN").unwrap();
        conn.execute("ANALYZE").unwrap();
        assert!(query_i64(&conn, "SELECT count(*) FROM sqlite_stat1") > 0);
        assert!(query_i64(&conn, "SELECT count(*) FROM __turso_internal_column_stats") > 0);
        assert_eq!(
            storage.tree_slot_count(),
            slots_before,
            "uncommitted ANALYZE must not bump committed TreeTable slots"
        );
        assert_eq!(
            storage.log_counters().records,
            records_before,
            "uncommitted ANALYZE must emit 0 eager redo records"
        );
        conn.execute("ROLLBACK").unwrap();
        assert_eq!(
            storage.tree_slot_count(),
            slots_before,
            "rolled-back ANALYZE must leak 0 tree IDs"
        );
        assert_eq!(
            storage.log_counters().records,
            records_before,
            "rolled-back ANALYZE must emit 0 redo records"
        );
        assert!(conn.prepare("SELECT * FROM sqlite_stat1").is_err());
        assert!(conn
            .prepare("SELECT * FROM __turso_internal_column_stats")
            .is_err());

        // 2. Same-transaction `CREATE TABLE` + explicit negative rowid + auto-rowid + multi-row
        //    insert + savepoint unwind must match SQLite 3.54.1 rowid numbering on provisional
        //    tables (seed = None, never clobbered to 0 before explicit negative rowid).
        conn.execute("BEGIN").unwrap();
        conn.execute("CREATE TABLE neg_prov (v TEXT)").unwrap();
        conn.execute("SAVEPOINT sp_empty").unwrap();
        conn.execute("INSERT INTO neg_prov (v) VALUES ('one'), ('two')")
            .unwrap();
        assert_eq!(
            query_rows(&conn, "SELECT rowid, v FROM neg_prov ORDER BY rowid"),
            vec![
                vec![Value::from_i64(1), Value::from_text("one".to_owned())],
                vec![Value::from_i64(2), Value::from_text("two".to_owned())],
            ]
        );
        conn.execute("ROLLBACK TO sp_empty").unwrap();
        conn.execute("RELEASE sp_empty").unwrap();
        conn.execute("INSERT INTO neg_prov (rowid, v) VALUES (-10, 'neg')")
            .unwrap();
        conn.execute("INSERT INTO neg_prov (v) VALUES ('after_neg')")
            .unwrap();
        conn.execute("INSERT INTO neg_prov (v) VALUES ('b1'), ('b2')")
            .unwrap();
        assert_eq!(
            query_rows(&conn, "SELECT rowid, v FROM neg_prov ORDER BY rowid"),
            vec![
                vec![Value::from_i64(-10), Value::from_text("neg".to_owned())],
                vec![
                    Value::from_i64(-9),
                    Value::from_text("after_neg".to_owned()),
                ],
                vec![Value::from_i64(-8), Value::from_text("b1".to_owned())],
                vec![Value::from_i64(-7), Value::from_text("b2".to_owned())],
            ]
        );
        conn.execute("ROLLBACK").unwrap();
        assert_eq!(
            storage.tree_slot_count(),
            slots_before,
            "rolled-back provisional table must leak 0 tree IDs"
        );

        // 3. Committed `ANALYZE` promotes both stats tables cleanly and persists across reopen.
        conn.execute("ANALYZE").unwrap();
        assert_eq!(
            storage.tree_slot_count(),
            slots_before + 2,
            "committed ANALYZE promotes sqlite_stat1 and __turso_internal_column_stats"
        );
        assert!(query_i64(&conn, "SELECT count(*) FROM sqlite_stat1") > 0);
        assert!(query_i64(&conn, "SELECT count(*) FROM __turso_internal_column_stats") > 0);
    }

    // Detached reopen recovers both stats tables and their rows cleanly and loads planner stats.
    {
        let (_db, conn) = open_versioned_sqlite(&path, None);
        assert!(!path.exists());
        assert!(query_i64(&conn, "SELECT count(*) FROM sqlite_stat1") > 0);
        assert!(query_i64(&conn, "SELECT count(*) FROM __turso_internal_column_stats") > 0);
        let plan = query_rows(
            &conn,
            "EXPLAIN QUERY PLAN SELECT tag FROM items WHERE n = 20",
        );
        assert!(
            plan.iter()
                .flatten()
                .any(|v| matches!(v, Value::Text(t) if t.as_str().contains("SCAN items"))),
            "detached reopen must load ANALYZE stats into planner, got {plan:?}"
        );
    }
}

#[test]
fn provisional_ddl_sparse_and_out_of_order_replay_recovers_cleanly() {
    use amphora_engine::storage::versioned::blink::{Comparator, Descender};
    use amphora_engine::storage::versioned::durable::Database as VDatabase;
    use amphora_engine::storage::versioned::switch::Switch;
    use amphora_engine::CheckpointMode;

    let cmp = || -> Comparator { Box::new(|a: &[u8], b: &[u8]| a.cmp(b)) };

    // (a) Sparse gap: Conn A stages provisional tree 3 and rolls back while Conn B commits
    // provisional tree 4 -> detached reopen recovers tree 4 cleanly and subsequent DDL works.
    let dir = tempfile::tempdir().unwrap();
    let sparse_path = dir.path().join("sparse_provisional.db");
    {
        let (db, conn_a) = open_versioned_sqlite(&sparse_path, None);
        let conn_b = db.connect(ConnectOpts::new()).unwrap();
        let storage = conn_a.versioned_storage().unwrap();
        assert_eq!(storage.tree_slot_count(), 3);

        conn_a.execute("BEGIN").unwrap();
        conn_a
            .execute("CREATE TABLE rolled_a (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        assert_eq!(storage.tree_slot_count(), 3);

        conn_b.execute("BEGIN").unwrap();
        conn_b
            .execute("CREATE TABLE kept_b (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn_b
            .execute("INSERT INTO kept_b VALUES (1, 'from_b')")
            .unwrap();
        conn_b.execute("COMMIT").unwrap();
        assert_eq!(
            storage.tree_slot_count(),
            5,
            "tree 4 committed past provisional tree 3 leaves slot 3 empty"
        );

        conn_a.execute("ROLLBACK").unwrap();
        assert_eq!(storage.tree_slot_count(), 5);
    }
    {
        let (_db, conn) = open_versioned_sqlite(&sparse_path, None);
        assert_eq!(
            query_text(&conn, "SELECT v FROM kept_b WHERE id = 1"),
            "from_b"
        );
        assert!(conn.prepare("SELECT * FROM rolled_a").is_err());
        conn.execute("CREATE TABLE after_reopen (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO after_reopen VALUES (1, 'ok')")
            .unwrap();
    }
    {
        let (_db, conn) = open_versioned_sqlite(&sparse_path, None);
        assert_eq!(
            query_text(&conn, "SELECT v FROM kept_b WHERE id = 1"),
            "from_b"
        );
        assert_eq!(
            query_text(&conn, "SELECT v FROM after_reopen WHERE id = 1"),
            "ok"
        );
    }

    // (b) Out-of-order commit: Conn B commits provisional tree 4 BEFORE Conn A commits
    // provisional tree 3 -> crash reopen replays Op::Made(4) then Op::Made(3) cleanly.
    let sim_ooo = Arc::new(Simulated::new(31, 4).unwrap());
    let (root_a, root_b);
    {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open(
            io,
            ":memory:",
            OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_disk(sim_ooo.clone()),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        let storage = conn.versioned_storage().unwrap();
        let sw_a = Switch::new(storage.clone());
        let sw_b = Switch::new(storage.clone());

        root_a = sw_a.make_tree(true).unwrap();
        root_b = sw_b.make_tree(true).unwrap();
        assert_eq!(root_a, 3);
        assert_eq!(root_b, 4);

        // Commit tree 4 first, then tree 3 out of provisional ID order.
        sw_b.finish(false).unwrap();
        assert_eq!(storage.tree_slot_count(), 5);
        sw_a.finish(false).unwrap();
        assert_eq!(storage.tree_slot_count(), 5);
    }
    sim_ooo.power_cut().unwrap();
    {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open(
            io,
            ":memory:",
            OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_disk(sim_ooo.clone()),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        let storage = conn.versioned_storage().unwrap();
        assert_eq!(
            storage.tree_slot_count(),
            5,
            "tree_slots must stay 5 (never shrink to 4 after replaying tree 3)"
        );

        // Next provisional tree allocates slot 5 cleanly without colliding with 3 or 4.
        let sw_c = Switch::new(storage);
        let root_c = sw_c.make_tree(true).unwrap();
        assert_eq!(root_c, 5);
        sw_c.finish(false).unwrap();
    }
    // Verify BOTH recovered trees 3 and 4 (plus newly created tree 5) are live and writable/readable
    // directly through durable::Database across another crash reopen.
    sim_ooo.power_cut().unwrap();
    {
        let vdb = VDatabase::open(sim_ooo.clone(), 256, 2, cmp).unwrap();
        let mut d = Descender::new();
        let mut txn = vdb.begin().unwrap();
        vdb.put(&mut d, &mut txn, 3, b"k3", b"tree3_row").unwrap();
        vdb.put(&mut d, &mut txn, 4, b"k4", b"tree4_row").unwrap();
        vdb.put(&mut d, &mut txn, 5, b"k5", b"tree5_row").unwrap();
        vdb.commit(txn, &mut d, vdb.lane(), true).unwrap();
    }
    sim_ooo.power_cut().unwrap();
    {
        let vdb = VDatabase::open(sim_ooo, 256, 2, cmp).unwrap();
        let mut d = Descender::new();
        let snap = vdb.snapshot().unwrap();
        assert_eq!(
            vdb.get(&mut d, &snap, 3, b"k3").unwrap().as_deref(),
            Some(&b"tree3_row"[..])
        );
        assert_eq!(
            vdb.get(&mut d, &snap, 4, b"k4").unwrap().as_deref(),
            Some(&b"tree4_row"[..])
        );
        assert_eq!(
            vdb.get(&mut d, &snap, 5, b"k5").unwrap().as_deref(),
            Some(&b"tree5_row"[..])
        );
        vdb.close_snapshot(snap);
    }

    // (c) Passive checkpoint between Conn B committing tree 4 (roots[3] == 0, roots[4] != 0)
    // and Conn A committing tree 3 -> post-checkpoint Op::Made(3) replays into empty slot 3.
    let sim_ckpt = Arc::new(Simulated::new(37, 4).unwrap());
    {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open(
            io,
            ":memory:",
            OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_disk(sim_ckpt.clone()),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        let storage = conn.versioned_storage().unwrap();
        let sw_a = Switch::new(storage.clone());
        let sw_b = Switch::new(storage.clone());

        let ra = sw_a.make_tree(true).unwrap();
        let rb = sw_b.make_tree(true).unwrap();
        assert_eq!((ra, rb), (3, 4));

        sw_b.finish(false).unwrap();
        storage
            .checkpoint(CheckpointMode::Passive {
                upper_bound_inclusive: None,
            })
            .unwrap();
        sw_a.finish(false).unwrap();
    }
    sim_ckpt.power_cut().unwrap();
    {
        let vdb = VDatabase::open(sim_ckpt, 256, 2, cmp).unwrap();
        let mut d = Descender::new();
        let mut txn = vdb.begin().unwrap();
        vdb.put(&mut d, &mut txn, 3, b"p3", b"post_ckpt_3").unwrap();
        vdb.put(&mut d, &mut txn, 4, b"p4", b"pre_ckpt_4").unwrap();
        vdb.commit(txn, &mut d, vdb.lane(), true).unwrap();
        let snap = vdb.snapshot().unwrap();
        assert_eq!(
            vdb.get(&mut d, &snap, 3, b"p3").unwrap().as_deref(),
            Some(&b"post_ckpt_3"[..])
        );
        assert_eq!(
            vdb.get(&mut d, &snap, 4, b"p4").unwrap().as_deref(),
            Some(&b"pre_ckpt_4"[..])
        );
        vdb.close_snapshot(snap);

        // (d) Negative control: duplicate remake_tree on an already-occupied slot fails closed
        // with typed LimboError::Corrupt.
        let dup3 = vdb.v.remake_tree(3, cmp());
        assert!(
            matches!(dup3, Err(LimboError::Corrupt(_))),
            "duplicate remake_tree on live tree 3 must return Corrupt, got {dup3:?}"
        );
        let dup4 = vdb.v.remake_tree(4, cmp());
        assert!(
            matches!(dup4, Err(LimboError::Corrupt(_))),
            "duplicate remake_tree on live tree 4 must return Corrupt, got {dup4:?}"
        );
    }
}

#[test]
fn sealed_snapshot_keeps_row_and_cookie_together() {
    let sim = Arc::new(Simulated::new(41, 2).unwrap());
    let db = Database::open(
        Arc::new(MemoryIO::new()),
        ":memory:",
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_attach(true))
            .with_versioned_disk(sim),
    )
    .unwrap();
    let a = db.connect(ConnectOpts::new()).unwrap();
    let b = db.connect(ConnectOpts::new()).unwrap();

    b.execute("CREATE TABLE t(v INTEGER)").unwrap();
    b.execute("INSERT INTO t VALUES (11)").unwrap();
    b.execute("PRAGMA user_version = 11").unwrap();
    b.execute("PRAGMA application_id = 111").unwrap();
    let sv_11 = query_i64(&b, "PRAGMA schema_version");

    // (a) `with_read_only_snap` must keep rows and cookies at the exact pinned snapshot even
    //     when another connection commits row, cookie, and DDL updates concurrently.
    a.with_read_only_snap(|c| {
        assert_eq!(
            (
                query_i64(c, "SELECT v FROM t"),
                query_i64(c, "PRAGMA user_version"),
                query_i64(c, "PRAGMA application_id"),
                query_i64(c, "PRAGMA schema_version"),
            ),
            (11, 11, 111, sv_11)
        );
        b.execute("BEGIN").unwrap();
        b.execute("UPDATE t SET v = 22").unwrap();
        b.execute("PRAGMA user_version = 22").unwrap();
        b.execute("PRAGMA application_id = 222").unwrap();
        b.execute("CREATE TABLE u(x INTEGER)").unwrap();
        b.execute("COMMIT").unwrap();

        assert_eq!(
            (
                query_i64(c, "SELECT v FROM t"),
                query_i64(c, "PRAGMA user_version"),
                query_i64(c, "PRAGMA application_id"),
                query_i64(c, "PRAGMA schema_version"),
                query_i64(c, "SELECT count(*) FROM sqlite_schema WHERE name = 'u'"),
            ),
            (11, 11, 111, sv_11, 0)
        );
        Ok(())
    })
    .unwrap();

    // After exiting `with_read_only_snap`, `a` observes the committed `(22, 22, 222)` state.
    assert_eq!(
        (
            query_i64(&a, "SELECT v FROM t"),
            query_i64(&a, "PRAGMA user_version"),
            query_i64(&a, "PRAGMA application_id"),
            query_i64(&a, "PRAGMA schema_version"),
        ),
        (22, 22, 222, sv_11 + 1)
    );

    // (b1) Regular explicit `BEGIN` MVCC snapshot (`SELECT` first) must keep rows and cookies
    //      consistent against concurrent commits.
    a.execute("BEGIN").unwrap();
    assert_eq!(query_i64(&a, "SELECT v FROM t"), 22);
    assert_eq!(query_i64(&a, "PRAGMA user_version"), 22);
    b.execute("BEGIN").unwrap();
    b.execute("UPDATE t SET v = 33").unwrap();
    b.execute("PRAGMA user_version = 33").unwrap();
    b.execute("PRAGMA application_id = 333").unwrap();
    b.execute("COMMIT").unwrap();
    assert_eq!(
        (
            query_i64(&a, "SELECT v FROM t"),
            query_i64(&a, "PRAGMA user_version"),
            query_i64(&a, "PRAGMA application_id"),
        ),
        (22, 22, 222)
    );
    a.execute("COMMIT").unwrap();
    assert_eq!(
        (
            query_i64(&a, "SELECT v FROM t"),
            query_i64(&a, "PRAGMA user_version"),
            query_i64(&a, "PRAGMA application_id"),
        ),
        (33, 33, 333)
    );

    // (b2) Explicit `BEGIN` where `PRAGMA user_version` is the FIRST statement pins the snapshot
    //      so a subsequent `SELECT` never tears against a concurrent commit.
    a.execute("BEGIN").unwrap();
    assert_eq!(query_i64(&a, "PRAGMA user_version"), 33);
    b.execute("BEGIN").unwrap();
    b.execute("UPDATE t SET v = 44").unwrap();
    b.execute("PRAGMA user_version = 44").unwrap();
    b.execute("COMMIT").unwrap();
    assert_eq!(
        (
            query_i64(&a, "SELECT v FROM t"),
            query_i64(&a, "PRAGMA user_version"),
        ),
        (33, 33)
    );
    a.execute("COMMIT").unwrap();
    assert_eq!(
        (
            query_i64(&a, "SELECT v FROM t"),
            query_i64(&a, "PRAGMA user_version"),
        ),
        (44, 44)
    );

    // (c) Own uncommitted cookie write inside `BEGIN` is visible to self, stays isolated from
    //     concurrent commits to other cookies/rows, and rolls back cleanly.
    a.execute("BEGIN").unwrap();
    assert_eq!(query_i64(&a, "SELECT v FROM t"), 44);
    a.execute("PRAGMA user_version = 55").unwrap();
    assert_eq!(query_i64(&a, "PRAGMA user_version"), 55);
    b.execute("BEGIN").unwrap();
    b.execute("UPDATE t SET v = 66").unwrap();
    b.execute("PRAGMA application_id = 666").unwrap();
    b.execute("COMMIT").unwrap();
    assert_eq!(
        (
            query_i64(&a, "SELECT v FROM t"),
            query_i64(&a, "PRAGMA user_version"),
            query_i64(&a, "PRAGMA application_id"),
        ),
        (44, 55, 333)
    );
    a.execute("ROLLBACK").unwrap();
    assert_eq!(
        (
            query_i64(&a, "SELECT v FROM t"),
            query_i64(&a, "PRAGMA user_version"),
            query_i64(&a, "PRAGMA application_id"),
        ),
        (66, 44, 666)
    );

    // Multiple overlapping snapshots at distinct committed header versions each observe their own.
    let c = db.connect(ConnectOpts::new()).unwrap();
    a.with_read_only_snap(|ca| {
        assert_eq!(query_i64(ca, "PRAGMA user_version"), 44);
        b.execute("PRAGMA user_version = 77").unwrap();
        c.with_read_only_snap(|cc| {
            assert_eq!(query_i64(cc, "PRAGMA user_version"), 77);
            b.execute("PRAGMA user_version = 88").unwrap();
            assert_eq!(query_i64(ca, "PRAGMA user_version"), 44);
            assert_eq!(query_i64(cc, "PRAGMA user_version"), 77);
            assert_eq!(query_i64(&b, "PRAGMA user_version"), 88);
            Ok(())
        })
    })
    .unwrap();
    assert_eq!(query_i64(&a, "PRAGMA user_version"), 88);
}

#[test]
fn directory_fsync_preserves_existing_file_name() {
    // 1. Exact blind-review repro: durable file overwritten in-place without `sync_file`, followed
    //    by unrelated `create_dir` + `sync_dir` + `power_cut` must NEVER lose the durable name.
    let disk = Simulated::new(42, 2).unwrap();
    disk.write_file("manifest", b"old").unwrap();
    disk.sync_file("manifest").unwrap();
    disk.sync_dir().unwrap();
    disk.write_file("manifest", b"new").unwrap();
    disk.create_dir("generation").unwrap();
    disk.sync_dir().unwrap();
    disk.power_cut().unwrap();
    assert_eq!(
        disk.read_file("manifest").unwrap(),
        Some(b"old".to_vec()),
        "in-place unsynced overwrite + directory sync must preserve durable file name and durable bytes"
    );
    assert!(
        disk.list_entries()
            .unwrap()
            .contains(&"generation".to_owned()),
        "synced directory creation must survive power_cut"
    );

    // 2. Atomic `rename_file` over an existing durable target:
    //    - Before `sync_dir()`, `power_cut()` must keep the previous durable target (`b"old"`),
    //      even if `sync_file` was called on the renamed temp inode!
    disk.write_file("manifest.tmp", b"v2").unwrap();
    disk.sync_file("manifest.tmp").unwrap();
    disk.rename_file("manifest.tmp", "manifest").unwrap();
    disk.sync_file("manifest").unwrap();
    disk.power_cut().unwrap();
    assert_eq!(
        disk.read_file("manifest").unwrap(),
        Some(b"old".to_vec()),
        "rename over durable target without sync_dir must keep previous durable target on power_cut"
    );
    assert_eq!(disk.read_file("manifest.tmp").unwrap(), None);

    //    - After `sync_file(tmp)` + `rename_file(tmp, target)` + `sync_dir()`, `power_cut()` must
    //      yield `tmp`'s durable bytes at `target` and `tmp` absent!
    disk.write_file("manifest.tmp", b"v2").unwrap();
    disk.sync_file("manifest.tmp").unwrap();
    disk.rename_file("manifest.tmp", "manifest").unwrap();
    disk.sync_dir().unwrap();
    disk.power_cut().unwrap();
    assert_eq!(disk.read_file("manifest").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(disk.read_file("manifest.tmp").unwrap(), None);

    // 3. In-place overwrite + `sync_file` on an already-durable name persists without a second
    //    `sync_dir`; `remove_file` without `sync_dir` reverts cleanly on `power_cut`.
    disk.write_file("manifest", b"v3").unwrap();
    disk.sync_file("manifest").unwrap();
    disk.power_cut().unwrap();
    assert_eq!(disk.read_file("manifest").unwrap(), Some(b"v3".to_vec()));
    disk.remove_file("manifest").unwrap();
    disk.power_cut().unwrap();
    assert_eq!(disk.read_file("manifest").unwrap(), Some(b"v3".to_vec()));
    disk.remove_file("manifest").unwrap();
    disk.sync_dir().unwrap();
    disk.power_cut().unwrap();
    assert_eq!(disk.read_file("manifest").unwrap(), None);

    // 4. Subdirectory durability (`gen-1/manifest`) across in-place overwrite + `sync_dir` +
    //    parent `power_cut`.
    disk.create_dir("gen-1").unwrap();
    disk.sync_dir().unwrap();
    let sub = disk.open_subdir("gen-1", 2).unwrap();
    sub.write_file("manifest", b"sub-old").unwrap();
    sub.sync_file("manifest").unwrap();
    sub.sync_dir().unwrap();
    sub.write_file("manifest", b"sub-new").unwrap();
    sub.create_dir("nested").unwrap();
    sub.sync_dir().unwrap();
    disk.power_cut().unwrap();
    let sub_after = disk.open_subdir("gen-1", 2).unwrap();
    assert_eq!(
        sub_after.read_file("manifest").unwrap(),
        Some(b"sub-old".to_vec())
    );
    assert!(sub_after
        .list_entries()
        .unwrap()
        .contains(&"nested".to_owned()));

    // 5. Real OS `Files` parity for atomic `rename_file` replacing an existing file.
    let dir = tempfile::tempdir().unwrap();
    let files = Files::open(dir.path(), 2).unwrap();
    files.write_file("manifest", b"old").unwrap();
    files.sync_file("manifest").unwrap();
    files.sync_dir().unwrap();
    files.write_file("manifest.tmp", b"new").unwrap();
    files.sync_file("manifest.tmp").unwrap();
    files.rename_file("manifest.tmp", "manifest").unwrap();
    files.sync_dir().unwrap();
    assert_eq!(files.read_file("manifest").unwrap(), Some(b"new".to_vec()));
    assert_eq!(files.read_file("manifest.tmp").unwrap(), None);
}

fn rewrite_journals_with_ops(versioned_dir: &Path, ops: &[redo::Op]) {
    for name in ["journal", "journal-next"] {
        let journal_path = versioned_dir.join(name);
        if !journal_path.exists() {
            continue;
        }
        let raw = std::fs::read(&journal_path).unwrap();
        if raw.len() < 24 + 32 {
            continue;
        }
        let magic = u64::from_le_bytes(raw[0..8].try_into().unwrap());
        let body_len = usize::try_from(u64::from_le_bytes(raw[8..16].try_into().unwrap())).unwrap();
        let body = &raw[24..24 + body_len];
        let ts = u64::from_le_bytes(body[8..16].try_into().unwrap());
        let roots = usize::try_from(u64::from_le_bytes(body[24..32].try_into().unwrap())).unwrap();
        let list_len_at = 32 + roots * 8;
        let old_list_len = usize::try_from(u64::from_le_bytes(
            body[list_len_at..list_len_at + 8].try_into().unwrap(),
        ))
        .unwrap();
        let pages_tail = &body[list_len_at + 8 + old_list_len..];

        let new_list = redo::encode(ts, ops).unwrap();
        let mut new_body = Vec::new();
        new_body.extend_from_slice(&body[..list_len_at]);
        new_body.extend_from_slice(&u64::try_from(new_list.len()).unwrap().to_le_bytes());
        new_body.extend_from_slice(&new_list);
        new_body.extend_from_slice(pages_tail);

        let new_sum = twox_hash::XxHash3_64::oneshot(&new_body);
        let mut resealed = Vec::with_capacity(24 + new_body.len());
        resealed.extend_from_slice(&magic.to_le_bytes());
        resealed.extend_from_slice(&u64::try_from(new_body.len()).unwrap().to_le_bytes());
        resealed.extend_from_slice(&new_sum.to_le_bytes());
        resealed.extend_from_slice(&new_body);
        std::fs::write(&journal_path, resealed).unwrap();
    }
}

#[test]
fn r2_finding1_collect_preserves_row_and_header_for_snapshot_txn_and_read_only_snap() {
    use amphora_engine::storage::versioned::{
        blink::{Comparator, Descender},
        durable::Database as VDatabase,
    };

    // 1. Direct durable::Database collect with open Snapshot & active Txn.
    let db = VDatabase::open(
        Arc::new(Simulated::new(127, 2).unwrap()),
        256,
        2,
        || -> Comparator { Box::new(|a, b| a.cmp(b)) },
    )
    .unwrap();
    let mut d = Descender::new();
    let write = |d: &mut Descender, version: u8| {
        let mut t = db.begin().unwrap();
        db.put(d, &mut t, 1, b"k", &[version]).unwrap();
        db.set_header(&mut t, HeaderMetadata::new(0, i32::from(version), 0, 0))
            .unwrap();
        db.commit(t, d, db.lane(), true).unwrap();
    };
    write(&mut d, 11);
    let reader = db.snapshot().unwrap();
    let observed = |d: &mut Descender| {
        (
            db.get(d, &reader, 1, b"k").unwrap().unwrap(),
            db.header_at(reader.start).user_version,
        )
    };
    assert_eq!(observed(&mut d), (vec![11], 11));
    write(&mut d, 22);
    let active_txn = db.begin().unwrap();
    write(&mut d, 33);
    assert_eq!(observed(&mut d), (vec![11], 11));
    db.collect(&mut d).unwrap();
    let after_collect = observed(&mut d);
    let txn_header_after_collect = db.header_at(active_txn.start).user_version;
    db.close_snapshot(reader);
    db.abort(active_txn, &mut d).unwrap();
    assert_eq!(after_collect, (vec![11], 11));
    assert_eq!(txn_header_after_collect, 22);

    // 2. SQL connection `with_read_only_snap` survives concurrent header writes + `collect()`.
    let sim = Arc::new(Simulated::new(129, 2).unwrap());
    let sql_db = Database::open(
        Arc::new(MemoryIO::new()),
        ":memory:",
        OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_disk(sim),
    )
    .unwrap();
    let a = sql_db.connect(ConnectOpts::new()).unwrap();
    let b = sql_db.connect(ConnectOpts::new()).unwrap();
    b.execute("CREATE TABLE t(v INTEGER)").unwrap();
    b.execute("INSERT INTO t VALUES (11)").unwrap();
    b.execute("PRAGMA user_version = 11").unwrap();
    let storage = a.versioned_storage().unwrap();
    a.with_read_only_snap(|c| {
        assert_eq!(
            (
                query_i64(c, "SELECT v FROM t"),
                query_i64(c, "PRAGMA user_version")
            ),
            (11, 11)
        );
        b.execute("UPDATE t SET v = 22").unwrap();
        b.execute("PRAGMA user_version = 22").unwrap();
        b.execute("UPDATE t SET v = 33").unwrap();
        b.execute("PRAGMA user_version = 33").unwrap();
        storage
            .checkpoint(amphora_engine::CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            })
            .unwrap();
        assert_eq!(
            (
                query_i64(c, "SELECT v FROM t"),
                query_i64(c, "PRAGMA user_version")
            ),
            (11, 11)
        );
        Ok(())
    })
    .unwrap();
    assert_eq!(
        (
            query_i64(&a, "SELECT v FROM t"),
            query_i64(&a, "PRAGMA user_version")
        ),
        (33, 33)
    );
}

#[test]
fn r2_finding3_absent_readonly_and_no_create_make_zero_fs_mutations_and_existing_readonly_works() {
    use amphora_engine::OpenFlags;

    for flags in [OpenFlags::None, OpenFlags::ReadOnly] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("absent");
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let result = Database::open(
            io,
            path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect))
                .flags(flags)
                .with_versioned_storage(),
        );
        let entries: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|x| x.unwrap().file_name())
            .collect();
        assert!(
            result.is_err() && entries.is_empty(),
            "flags={flags:?} opened={} entries={entries:?}",
            result.is_ok()
        );
    }

    // Existing `<path>-versioned/` opened with `OpenFlags::ReadOnly` reads cleanly and refuses writes.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("existing");
    {
        let (_db, conn) = open_versioned_sqlite(&path, None);
        conn.execute("CREATE TABLE t(v INTEGER)").unwrap();
        conn.execute("INSERT INTO t VALUES (42)").unwrap();
    }
    assert!(!path.exists());
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let ro_db = Database::open(
        io,
        path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect))
            .flags(OpenFlags::ReadOnly)
            .with_versioned_storage(),
    )
    .unwrap();
    let ro_conn = ro_db.connect(ConnectOpts::new()).unwrap();
    assert_eq!(query_i64(&ro_conn, "SELECT v FROM t"), 42);
    assert!(matches!(
        ro_conn.execute("INSERT INTO t VALUES (99)"),
        Err(LimboError::ReadOnly)
    ));
}

#[test]
fn r2_finding4_registry_hit_rejects_versioned_mode_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let opts =
        || OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new().with_attach(true));

    // Pager-only open cached in registry -> versioned open must fail closed, never downgrade.
    let pager = Database::open(io.clone(), path.to_str().unwrap(), opts()).unwrap();
    let conn = pager.connect(ConnectOpts::new()).unwrap();
    conn.execute("CREATE TABLE legacy(v)").unwrap();
    let mismatched = Database::open(
        io.clone(),
        path.to_str().unwrap(),
        opts().with_versioned_storage(),
    );
    assert!(
        matches!(mismatched, Err(LimboError::InvalidArgument(_))),
        "versioned open on already-open pager DB must fail closed, got {}",
        mismatched.is_ok()
    );
    drop(conn);
    drop(pager);

    // Reverse direction: versioned open cached in registry -> non-versioned open fails closed.
    let vpath = dir.path().join("vdb");
    {
        let p = Database::open(io.clone(), vpath.to_str().unwrap(), opts()).unwrap();
        let c = p.connect(ConnectOpts::new()).unwrap();
        c.execute("CREATE TABLE t(v)").unwrap();
        let _ = query_rows(&c, "PRAGMA wal_checkpoint(TRUNCATE)");
    }
    let vdb = Database::open(
        io.clone(),
        vpath.to_str().unwrap(),
        opts().with_versioned_storage(),
    )
    .unwrap();
    let non_v = Database::open(io, vpath.to_str().unwrap(), opts());
    assert!(
        matches!(non_v, Err(LimboError::InvalidArgument(_))),
        "non-versioned open on already-open versioned DB must fail closed, got {}",
        non_v.is_ok()
    );
    drop(vdb);
}

#[test]
fn r2_finding5_with_read_only_snap_pins_attached_versioned_databases() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("main");
    let aux = dir.path().join("aux");
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let opts = || {
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_attach(true))
            .with_versioned_storage()
    };
    let db = Database::open(io.clone(), path.to_str().unwrap(), opts()).unwrap();
    let c = db.connect(ConnectOpts::new()).unwrap();
    c.execute(format!("ATTACH '{}' AS aux", aux.display()))
        .unwrap();
    c.execute("CREATE TABLE aux.t(v INTEGER)").unwrap();
    c.execute("INSERT INTO aux.t VALUES (17)").unwrap();

    let adb = Database::open(io, aux.to_str().unwrap(), opts()).unwrap();
    let b = adb.connect(ConnectOpts::new()).unwrap();
    let main_store = c.versioned_storage().unwrap();
    let aux_store = b.versioned_storage().unwrap();
    let main_gate_before = main_store.publish_gate_write_count();
    let aux_gate_before = aux_store.publish_gate_write_count();

    c.with_read_only_snap(|c| {
        assert_eq!(query_i64(c, "SELECT v FROM aux.t"), 17);
        // Writes to attached DB and ATTACH/DETACH must be refused ReadOnly while pinned.
        assert!(matches!(
            c.execute("UPDATE aux.t SET v = 99"),
            Err(LimboError::ReadOnly)
        ));
        assert!(matches!(
            c.execute("DETACH DATABASE aux"),
            Err(LimboError::ReadOnly)
        ));
        b.execute("UPDATE t SET v = 29")?;
        assert_eq!(query_i64(c, "SELECT v FROM aux.t"), 17);
        Ok(())
    })
    .unwrap();
    assert_eq!(query_i64(&c, "SELECT v FROM aux.t"), 29);

    // Also verify `with_read_only_snap_at` pins attached DBs and isolates concurrent attached DDL.
    let min_ts = main_store.latest_sealed();
    c.with_read_only_snap_at(min_ts, |c| {
        assert_eq!(query_i64(c, "SELECT v FROM aux.t"), 29);
        b.execute("BEGIN")?;
        b.execute("DROP TABLE t")?;
        b.execute("CREATE TABLE t(renamed INTEGER)")?;
        b.execute("INSERT INTO t VALUES (55)")?;
        b.execute("COMMIT")?;
        assert_eq!(query_i64(c, "SELECT v FROM aux.t"), 29);
        Ok(())
    })
    .unwrap();
    assert_eq!(query_i64(&c, "SELECT renamed FROM aux.t"), 55);
    assert_eq!(
        main_store.publish_gate_write_count(),
        main_gate_before,
        "with_read_only_snap must acquire zero publish_gate.write() on main"
    );
    let _ = aux_gate_before;
}

#[test]
fn r2_finding6_rollback_ddl_reclaims_root_and_split_pages_in_data_file() {
    use amphora_engine::CheckpointMode;

    let sim = Arc::new(Simulated::new(73, 2).unwrap());
    let db = Database::open(
        Arc::new(MemoryIO::new()),
        ":memory:",
        OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_disk(sim.clone()),
    )
    .unwrap();
    let c = db.connect(ConnectOpts::new()).unwrap();
    c.execute("CREATE TABLE live(id INTEGER PRIMARY KEY)")
        .unwrap();
    let store = c.versioned_storage().unwrap();
    let checkpoint = || {
        store
            .checkpoint(CheckpointMode::Passive {
                upper_bound_inclusive: None,
            })
            .unwrap();
    };
    checkpoint();
    let before = sim.len(VFile::Data).unwrap();

    // 1. 32 rolled-back empty tables must reclaim every root page cleanly.
    for _ in 0..32 {
        for sql in [
            "BEGIN",
            "CREATE TABLE transient(id INTEGER PRIMARY KEY)",
            "ROLLBACK",
        ] {
            c.execute(sql).unwrap();
        }
    }
    c.execute("INSERT INTO live VALUES (1)").unwrap();
    checkpoint();
    let after_empty = sim.len(VFile::Data).unwrap();
    assert_eq!(
        after_empty, before,
        "32 rolled-back empty tables, one row in an existing leaf"
    );

    // 2. Rolled-back tables populated with enough rows to force multi-page leaf splits must
    //    reclaim every internal and leaf page as well.
    let pad = "x".repeat(400);
    for _ in 0..4 {
        c.execute("BEGIN").unwrap();
        c.execute("CREATE TABLE transient_big(id INTEGER PRIMARY KEY, pad TEXT)")
            .unwrap();
        for i in 1..=60 {
            c.execute(format!("INSERT INTO transient_big VALUES ({i}, '{pad}')"))
                .unwrap();
        }
        c.execute("ROLLBACK").unwrap();
    }
    c.execute("INSERT INTO live VALUES (2)").unwrap();
    checkpoint();
    let after_splits = sim.len(VFile::Data).unwrap();
    assert_eq!(
        after_splits, before,
        "rolled-back multi-page provisional tables must reclaim all root, inner, and leaf pages"
    );

    // 3. Savepoint-rolled-back provisional table inside a committing txn reclaims its pages too.
    c.execute("BEGIN").unwrap();
    c.execute("INSERT INTO live VALUES (3)").unwrap();
    c.execute("SAVEPOINT sp").unwrap();
    c.execute("CREATE TABLE transient_sp(id INTEGER PRIMARY KEY, pad TEXT)")
        .unwrap();
    for i in 1..=30 {
        c.execute(format!("INSERT INTO transient_sp VALUES ({i}, '{pad}')"))
            .unwrap();
    }
    c.execute("ROLLBACK TO sp").unwrap();
    c.execute("RELEASE sp").unwrap();
    c.execute("COMMIT").unwrap();
    checkpoint();
    assert_eq!(
        sim.len(VFile::Data).unwrap(),
        before,
        "savepoint-rolled-back provisional table must not grow VFile::Data"
    );
}

#[test]
fn r2_finding7_low_reserved_provisional_tree_hole_fits_at_capacity() {
    use amphora_engine::storage::versioned::switch::Switch;

    let sim = Arc::new(Simulated::new(73, 2).unwrap());
    let db = Database::open(
        Arc::new(MemoryIO::new()),
        ":memory:",
        OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_disk(sim),
    )
    .unwrap();
    let c = db.connect(ConnectOpts::new()).unwrap();
    let storage = c.versioned_storage().unwrap();
    let low = Switch::new(storage.clone());
    let high = Switch::new(storage.clone());
    let first = low.make_tree(true).unwrap();
    let mut highest = first;
    loop {
        match high.make_tree(true) {
            Ok(root) => {
                highest = root;
                assert!(highest < 10_000);
            }
            Err(LimboError::TooBig) => break,
            Err(e) => panic!("reserve: {e:?}"),
        }
    }
    high.finish(false).unwrap();
    let slots = storage.tree_slot_count();
    low.finish(false).unwrap_or_else(|e| {
        panic!("reserved {first}, highest {highest}, slots {slots}; existing hole: {e:?}")
    });
    assert_eq!(slots, storage.tree_slot_count());
}

#[test]
fn r2_finding8_checkpoint_after_rollback_to_sole_write_and_subsequent_write() {
    let sim = Arc::new(Simulated::new(73, 2).unwrap());
    let db = Database::open(
        Arc::new(MemoryIO::new()),
        ":memory:",
        OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_disk(sim),
    )
    .unwrap();
    let a = db.connect(ConnectOpts::new()).unwrap();
    let b = db.connect(ConnectOpts::new()).unwrap();
    for sql in [
        "CREATE TABLE t(v INTEGER)",
        "BEGIN",
        "SAVEPOINT sp",
        "INSERT INTO t VALUES (1)",
    ] {
        a.execute(sql).unwrap();
    }
    assert_eq!(query_i64(&b, "PRAGMA wal_checkpoint(FULL)"), 1);
    a.execute("ROLLBACK TO sp").unwrap();
    assert_eq!(
        query_i64(&b, "PRAGMA wal_checkpoint(FULL)"),
        0,
        "undoing the transaction's sole write via ROLLBACK TO must clear WorkerSlot::writing_gen"
    );

    // Subsequent write in the same transaction on the same table must re-mark writing cleanly!
    a.execute("INSERT INTO t VALUES (2)").unwrap();
    assert_eq!(
        query_i64(&b, "PRAGMA wal_checkpoint(FULL)"),
        1,
        "writing again after ROLLBACK TO must mark WorkerSlot::writing_gen active"
    );
    a.execute("SAVEPOINT sp2").unwrap();
    a.execute("INSERT INTO t VALUES (3)").unwrap();
    a.execute("ROLLBACK TO sp2").unwrap();
    assert_eq!(
        query_i64(&b, "PRAGMA wal_checkpoint(FULL)"),
        1,
        "nested savepoint rollback with surviving outer write must keep WorkerSlot::writing_gen active"
    );
    a.execute("ROLLBACK TO sp").unwrap();
    assert_eq!(query_i64(&b, "PRAGMA wal_checkpoint(FULL)"), 0);
    a.execute("ROLLBACK").unwrap();
    assert_eq!(query_i64(&b, "PRAGMA wal_checkpoint(FULL)"), 0);
}

#[test]
fn r2_finding9_rename_file_directory_parity() {
    let dir = tempfile::tempdir().unwrap();
    let os = Files::open(dir.path(), 2).unwrap();
    let sim = Simulated::new(13, 2).unwrap();
    for disk in [&os as &dyn Disk, &sim as &dyn Disk] {
        disk.create_dir("staging").unwrap();
    }
    assert_eq!(
        os.rename_file("staging", "published").is_ok(),
        sim.rename_file("staging", "published").is_ok()
    );
    assert!(os.rename_file("staging", "published").is_err());
}

#[test]
fn r2_finding10_pre_migration_v1_header_open_preserves_legacy_pager_page_size() {
    let dir = tempfile::tempdir().unwrap();
    let legacy_path = dir.path().join("live.db");

    // 1. Create a legacy pager DB with custom page_size=8192, user_version=37, application_id=919.
    {
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open(
            io,
            legacy_path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("PRAGMA page_size = 8192").unwrap();
        conn.execute("CREATE TABLE saved(i INTEGER)").unwrap();
        conn.execute("INSERT INTO saved VALUES (17)").unwrap();
        conn.execute("PRAGMA user_version = 37").unwrap();
        conn.execute("PRAGMA application_id = 919").unwrap();
        let _ = query_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)");
    }

    // 2. Construct a genuine pre-migration v1 (4-cookie, 28-byte) `<path>-versioned/` dir with
    //    `saved(17)` and v1 `Op::Header { schema_cookie: 0, user_version: 0, application_id: 0,
    //    pg_next_oid: 25_001 }` (matching c07201ea's layout).
    let versioned_dir = dir.path().join("live.db-versioned");
    {
        let seed_path = dir.path().join("seed.db");
        {
            let (_db, conn) = open_versioned_sqlite(&seed_path, None);
            conn.execute("CREATE TABLE saved(i INTEGER)").unwrap();
            conn.execute("INSERT INTO saved VALUES (17)").unwrap();
            let store = conn.versioned_storage().unwrap();
            store
                .checkpoint(amphora_engine::CheckpointMode::Passive {
                    upper_bound_inclusive: None,
                })
                .unwrap();
        }
        let seed_vdir = dir.path().join("seed.db-versioned");
        std::fs::create_dir_all(&versioned_dir).unwrap();
        for entry in std::fs::read_dir(&seed_vdir).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), versioned_dir.join(entry.file_name())).unwrap();
        }
        // Rewrite journal 0 with a compact 28-byte v1 Op::Header (`pg_next_oid = 25001`) and
        // truncate redo files so recovery sees strictly V1Partial.
        rewrite_journals_with_ops(
            &versioned_dir,
            &[redo::Op::Header(HeaderMetadata::new(0, 0, 0, 25_001))],
        );
        for entry in std::fs::read_dir(&versioned_dir).unwrap() {
            let entry = entry.unwrap();
            if entry
                .file_name()
                .to_str()
                .is_some_and(|n| n.starts_with("redo"))
            {
                std::fs::write(entry.path(), []).unwrap();
            }
        }
    }

    // 3. Detached reopen of a V1Partial root without the legacy pager file must refuse Corrupt.
    {
        let detached_path = dir.path().join("detached_v1.db");
        let detached_vdir = dir.path().join("detached_v1.db-versioned");
        std::fs::create_dir_all(&detached_vdir).unwrap();
        for entry in std::fs::read_dir(&versioned_dir).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), detached_vdir.join(entry.file_name())).unwrap();
        }
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let err = Database::open(
            io,
            detached_path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
        )
        .unwrap_err();
        assert!(matches!(err, LimboError::Corrupt(_)), "got {err:?}");
    }

    // 4. Complete open alongside legacy `live.db` must merge legacy pager's page_size=8192 and
    //    cookies with v1's pg_next_oid=25001 and durably upgrade to V2Complete.
    {
        let (_db, c) = open_versioned_sqlite(&legacy_path, None);
        let row = query_i64(&c, "SELECT i FROM saved");
        let oid = c.versioned_storage().unwrap().header_metadata().pg_next_oid;
        let size = query_i64(&c, "PRAGMA page_size");
        let uv = query_i64(&c, "PRAGMA user_version");
        let app = query_i64(&c, "PRAGMA application_id");
        assert_eq!((row, oid, size, uv, app), (17, 25_001, 8192, 37, 919));
        assert!(c.versioned_storage().unwrap().has_authoritative_header());
    }

    // 5. Removing legacy `live.db` and reopening preserves every migrated v2 cookie!
    std::fs::remove_file(&legacy_path).unwrap();
    let _ = std::fs::remove_file(format!("{}-wal", legacy_path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", legacy_path.display()));
    {
        let (_db, c) = open_versioned_sqlite(&legacy_path, None);
        assert!(!legacy_path.exists());
        assert_eq!(
            (
                query_i64(&c, "SELECT i FROM saved"),
                c.versioned_storage().unwrap().header_metadata().pg_next_oid,
                query_i64(&c, "PRAGMA page_size"),
                query_i64(&c, "PRAGMA user_version"),
                query_i64(&c, "PRAGMA application_id"),
            ),
            (17, 25_001, 8192, 37, 919)
        );
    }
}

#[test]
fn unified_group_flusher_covers_ddl_and_header_commits_and_schema_cookie_sync_gates_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unified_flusher.db");
    let (db, conn) = open_versioned_sqlite(&path, None);
    let sibling = db.connect(ConnectOpts::new()).unwrap();
    let storage = conn.versioned_storage().unwrap();

    // 1. DDL commits (`CREATE TABLE`) must run through the ONE unified `GroupFlusher` path,
    //    never a legacy `SyncInline` fallback, and publish `schema_cookie` immediately.
    let flushes_0 = storage.durable_flusher_stats().flushes;
    conn.execute("CREATE TABLE u_t (id INTEGER PRIMARY KEY, val TEXT)")
        .unwrap();
    let flushes_1 = storage.durable_flusher_stats().flushes;
    assert!(
        flushes_1 > flushes_0,
        "CREATE TABLE must flush through unified GroupFlusher (before={flushes_0}, after={flushes_1})"
    );
    let cookie_after_create = storage.schema_cookie();
    assert_eq!(cookie_after_create, storage.header_metadata().schema_cookie);
    assert!(cookie_after_create >= 1);

    // 2. Pure DML commits run on the exact same unified `GroupFlusher` path without changing
    //    `schema_cookie` (committed_header_delta == false skips `sync_schema_cookie_from_db`).
    conn.execute("INSERT INTO u_t VALUES (1, 'alpha')").unwrap();
    conn.execute("UPDATE u_t SET val = 'beta' WHERE id = 1")
        .unwrap();
    let flushes_2 = storage.durable_flusher_stats().flushes;
    assert!(flushes_2 > flushes_1);
    assert_eq!(storage.schema_cookie(), cookie_after_create);
    assert_eq!(
        query_text(&sibling, "SELECT val FROM u_t WHERE id = 1"),
        "beta"
    );

    // 3. Subsequent schema DDL (`CREATE INDEX`, `ALTER TABLE`) updates `schema_cookie` atomically
    //    for sibling connections through the unified `GroupFlusher` path.
    conn.execute("CREATE INDEX u_t_val ON u_t (val)").unwrap();
    let cookie_after_index = storage.schema_cookie();
    assert!(cookie_after_index > cookie_after_create);
    assert_eq!(cookie_after_index, storage.header_metadata().schema_cookie);
    assert_eq!(
        query_i64(
            &sibling,
            "SELECT id FROM u_t INDEXED BY u_t_val WHERE val = 'beta'"
        ),
        1
    );

    // 4. Header-only PRAGMA commits also run through the unified `GroupFlusher` path.
    let flushes_3 = storage.durable_flusher_stats().flushes;
    conn.execute("PRAGMA user_version = 77").unwrap();
    let flushes_4 = storage.durable_flusher_stats().flushes;
    assert!(
        flushes_4 > flushes_3,
        "PRAGMA user_version must flush through unified GroupFlusher (before={flushes_3}, after={flushes_4})"
    );
    assert_eq!(query_i64(&sibling, "PRAGMA user_version"), 77);
    assert_eq!(storage.header_metadata().user_version, 77);
}

#[test]
fn r5_p3_attached_read_only_snap_wait_free_during_concurrent_ddl() {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().unwrap();
    let aux_path = dir.path().join("r5_p3_aux.db");
    let main_path = dir.path().join("r5_p3_main.db");

    let (aux_db, aux_ddl) = open_versioned_sqlite(&aux_path, None);
    let aux_probe = aux_db.connect(ConnectOpts::new()).unwrap();
    aux_ddl
        .execute("CREATE TABLE old_t (id INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    aux_ddl
        .execute("INSERT INTO old_t VALUES (1, 111)")
        .unwrap();

    let (_main_db, main_conn) = open_versioned_sqlite(&main_path, None);
    main_conn
        .execute("CREATE TABLE main_t (id INTEGER PRIMARY KEY)")
        .unwrap();
    main_conn
        .execute(format!("ATTACH DATABASE '{}' AS aux", aux_path.display()))
        .unwrap();
    assert_eq!(
        query_i64(&main_conn, "SELECT v FROM aux.old_t WHERE id = 1"),
        111
    );

    // Warm `aux_probe`'s schema cookie so `SELECT v FROM old_t WHERE id = 1` runs 0-VDBE while no
    // `SchemaHeaderWriteGuard` is held, and deterministically flips to VDBE (`insn_delta > 0`)
    // once `begin_schema_header_write()` acquires `header_writes.write()` and marks the packed
    // schema generation odd.
    let _ = query_i64(&aux_probe, "SELECT count(*) FROM sqlite_schema");
    let mut probe_stmt = aux_probe
        .prepare("SELECT v FROM old_t WHERE id = 1")
        .unwrap();
    let probe_once = |stmt: &mut amphora_engine::Statement| -> (i64, u64) {
        stmt.reset().unwrap();
        let before = stmt.metrics().insn_executed;
        let rows = stmt.run_collect_rows().unwrap();
        let delta = stmt.metrics().insn_executed.saturating_sub(before);
        let val = match rows[0].first() {
            Some(Value::Numeric(amphora_engine::Numeric::Integer(n))) => *n,
            other => panic!("expected integer, got {other:?}"),
        };
        (val, delta)
    };
    assert_eq!(probe_once(&mut probe_stmt), (111, 0));

    // Stage attached SQL DDL inside an open transaction so `COMMIT` acquires
    // `aux_storage.header_writes.write()` and then parks on `publish_gate.write()`.
    aux_ddl.execute("BEGIN").unwrap();
    aux_ddl
        .execute("CREATE TABLE stalled_ddl (id INTEGER PRIMARY KEY)")
        .unwrap();

    let aux_storage = aux_ddl.versioned_storage().unwrap();
    let gate_entered = Arc::new(Barrier::new(2));
    let gate_release = Arc::new(Barrier::new(2));
    let gate_holder = {
        let storage = Arc::clone(&aux_storage);
        let entered = Arc::clone(&gate_entered);
        let release = Arc::clone(&gate_release);
        std::thread::spawn(move || {
            storage.at_publish(|_| {
                entered.wait();
                release.wait();
            });
        })
    };
    gate_entered.wait();

    let ddl_committer = {
        let conn = Arc::clone(&aux_ddl);
        std::thread::spawn(move || conn.execute("COMMIT"))
    };

    // Wait on the exact fact that `ddl_committer` holds `header_writes.write()` (zero sleep).
    let wait_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (val, insn_delta) = probe_once(&mut probe_stmt);
        assert_eq!(val, 111);
        if insn_delta > 0 {
            break;
        }
        assert!(
            Instant::now() < wait_deadline,
            "timed out waiting for attached DDL COMMIT to acquire header_writes.write()"
        );
        std::thread::yield_now();
    }

    let writes_before_ro = aux_storage.publish_gate_write_count();
    let (ro_tx, ro_rx) = mpsc::channel();
    let ro_reader = {
        let conn = Arc::clone(&main_conn);
        std::thread::spawn(move || {
            let res = conn
                .with_read_only_snap(|c| Ok(query_i64(c, "SELECT v FROM aux.old_t WHERE id = 1")));
            let _ = ro_tx.send(res);
        })
    };

    let ro_while_held = ro_rx.recv_timeout(Duration::from_secs(3));
    let writes_after_ro = aux_storage.publish_gate_write_count();
    gate_release.wait();
    gate_holder.join().unwrap();
    let ddl_res = ddl_committer.join().unwrap();
    ro_reader.join().unwrap();

    let val = ro_while_held
        .expect(
            "with_read_only_snap on attached DB must complete wait-free while concurrent attached \
             DDL holds header_writes.write() behind publish_gate.write()",
        )
        .expect("with_read_only_snap query on aux.old_t must succeed");
    assert_eq!(val, 111);
    assert_eq!(
        writes_after_ro, writes_before_ro,
        "attached with_read_only_snap must acquire zero publish_gate.write() locks"
    );
    ddl_res.expect("attached DDL COMMIT must succeed once publish_gate is released");
    assert_eq!(
        query_i64(&main_conn, "SELECT count(*) FROM aux.stalled_ddl"),
        0
    );
}
