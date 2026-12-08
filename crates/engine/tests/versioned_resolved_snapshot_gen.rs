//! Comprehensive S1b integration suite (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.2–§1.5, §2 S1b):
//! - Speculative capture (`begin_speculative`), budget-charged chainable `VersionedOverlay` (with
//!   `tree=2` overflow BLOBs, `HeaderDelta`, read/write sets, 100% charged-byte refund on
//!   commit/abort/drop, `MemoryBudget` refusal on tight caps), and non-publishing commit-verdict
//!   (deferred FK violation, abandoned unfinished write statement, once-only triggers).
//! - Aborted PG DDL OID seam (`Dialect::current_next_oid()`, `abort_speculative()` suppressing
//!   local redo `advance_pg_next_oid` and returning `spent_pg_next_oid`).
//! - Pure unshifted-bound `EscrowSpec` validator (`where_min`/`where_max` unshifted on pre-image,
//!   `IntDomain` + `[min_bound, max_bound]` + inline width on post-image), eligibility & later-read
//!   veto, and registration-independent follower `apply_resolved` reconciling pre-existing local
//!   `EscrowSlot`s.
//! - Direct-to-disk `amphora.snapshot.v2\0` logical snapshots (refusing `.v1`/untagged/corrupt
//!   before mutation, `1×` physical write amp, `tree=1`/`tree=2`/indexes/header/escrow round-trip,
//!   `encoded_snapshot_bytes()`).
//! - Durable `CURRENT` generation publication (`Simulated` fault injection at all 3 crash
//!   boundaries, deferred unlink on last `Arc<Generation>` drop, pre-install snapshot finishes
//!   undisturbed, idle connection refresh across equal `schema_cookie` & lower replacement clock,
//!   async `Statement::poll_durable_wait` across `install_snapshot()`).
//! - Unconditional `Storage::measure_and_split(tree)` (empty, 1-key, multi-key).

use amphora_engine::storage::versioned::disk::{Disk, NamespaceFault, Simulated};
use amphora_engine::storage::versioned::durable::{
    CommitDurability, SnapshotReader, SNAPSHOT_V2_MAGIC,
};
use amphora_engine::storage::versioned::escrow_bamboo::{
    EscrowEligibility, EscrowRebaseConflict, EscrowSpec, IntDomain,
};
use amphora_engine::storage::versioned::memory::Capped;
use amphora_engine::storage::versioned::redo::Op;
use amphora_engine::storage::versioned::switch::AppliedReadPoint;
use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, MemoryIO, OpenOptions, PlatformIO,
    PostgresDialect, SqliteDialect, StepResult, Value, IO,
};
use std::path::Path;
use std::sync::Arc;
use std::task::{Context, Waker};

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
    custom_disk: Option<Arc<dyn Disk>>,
) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let mut opts = OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(DatabaseOpts::new().with_views(true))
        .with_versioned_storage();
    if let Some(mem) = memory {
        opts = opts.with_memory(mem);
    }
    if let Some(disk) = custom_disk {
        opts = opts.with_versioned_disk(disk);
    }
    let db = Database::open(io, path.to_str().unwrap(), opts).unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    (db, conn)
}

fn open_versioned_postgres(path: &Path) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let opts = OpenOptions::new(Arc::new(PostgresDialect::new()))
        .db_opts(DatabaseOpts::new().with_views(true))
        .with_versioned_storage();
    let db = Database::open(io, path.to_str().unwrap(), opts).unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    (db, conn)
}

#[test]
fn speculative_capture_chained_overlay_budget_overflow_and_apply_resolved() {
    let dir = tempfile::tempdir().unwrap();
    let budget = Arc::new(Capped::new(64 * 1024 * 1024));
    let (db, conn) = open_versioned_sqlite(&dir.path().join("spec.db"), Some(budget.clone()), None);
    let observer = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, payload BLOB)")
        .unwrap();
    conn.execute("CREATE INDEX idx_items_name ON items(name)")
        .unwrap();
    conn.execute("INSERT INTO items VALUES (1, 'alpha', X'0102')")
        .unwrap();

    let held_before = budget.held();
    let big_hex = "AB".repeat(12_000); // spills to tree=2 overflow chunks
    let _shared = conn.begin_speculative(None).unwrap();
    conn.execute(&format!(
        "INSERT INTO items VALUES (2, 'beta', X'{big_hex}')"
    ))
    .unwrap();
    conn.execute("UPDATE items SET name = 'alpha2' WHERE id = 1")
        .unwrap();
    conn.execute("PRAGMA user_version = 42").unwrap();
    assert_eq!(
        query_text(&conn, "SELECT name FROM items WHERE id = 1"),
        "alpha2"
    );
    assert_eq!(
        query_i64(&conn, "SELECT length(payload) FROM items WHERE id = 2"),
        12_000
    );

    // Live observer MUST see zero speculative mutations.
    assert_eq!(query_i64(&observer, "SELECT count(*) FROM items"), 1);
    assert_eq!(
        query_text(&observer, "SELECT name FROM items WHERE id = 1"),
        "alpha"
    );
    assert_eq!(query_i64(&observer, "PRAGMA user_version"), 0);

    let commit1 = conn.finish_speculative().unwrap();
    assert!(
        commit1.overlay.charged_bytes() > 0,
        "overlay must charge budget"
    );
    assert!(
        !commit1.ops.is_empty(),
        "ops must capture writes and overflow chunks"
    );
    assert!(
        commit1
            .ops
            .iter()
            .any(|op| matches!(op, Op::Put { tree: 2, .. })),
        "multi-page BLOB must stage tree=2 overflow chunks"
    );
    assert!(
        commit1.header_delta.is_some(),
        "PRAGMA user_version must produce HeaderDelta"
    );
    assert!(
        !commit1.read_set.read_keys.is_empty() || !commit1.read_set.read_ranges.is_empty(),
        "speculative reads must be recorded in read_set"
    );

    // Chain a child speculative capture on top of frozen commit1.overlay.
    let _child = conn
        .begin_speculative(Some(Arc::clone(&commit1.overlay)))
        .unwrap();
    assert_eq!(
        query_text(&conn, "SELECT name FROM items WHERE id = 1"),
        "alpha2",
        "chained child must observe parent overlay write"
    );
    assert_eq!(
        query_i64(&conn, "SELECT length(payload) FROM items WHERE id = 2"),
        12_000,
        "chained child must observe parent tree=2 overflow BLOB"
    );
    conn.execute("INSERT INTO items VALUES (3, 'gamma', X'FF')")
        .unwrap();
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM items"), 3);
    let _ = conn.abort_speculative().unwrap();

    // Apply commit1 via Storage::apply_resolved and verify live storage matches bit-for-bit.
    let storage = conn.versioned_storage().unwrap();
    let outcome = storage
        .apply_resolved(&commit1.ops, CommitDurability::GroupFlusher)
        .unwrap();
    storage.wait_durable(outcome.ts).unwrap();
    assert!(outcome.schema_or_header_changed);
    assert_eq!(query_i64(&observer, "SELECT count(*) FROM items"), 2);
    assert_eq!(
        query_text(&observer, "SELECT name FROM items WHERE id = 1"),
        "alpha2"
    );
    assert_eq!(
        query_i64(&observer, "SELECT length(payload) FROM items WHERE id = 2"),
        12_000
    );
    assert_eq!(query_i64(&observer, "PRAGMA user_version"), 42);

    // Dropping commit1 frees 100% of overlay-charged bytes.
    let charged = commit1.overlay.charged_bytes();
    let held_with_overlay = budget.held();
    drop(commit1);
    let held_after_drop = budget.held();
    assert!(
        held_with_overlay.saturating_sub(held_after_drop) >= charged,
        "dropping ResolvedCommit must refund 100% of overlay charged bytes ({charged}): before={held_with_overlay}, after={held_after_drop}"
    );
    let _ = held_before;

    // Tight MemoryBudget refusal on speculative overlay must return MemoryBudget without leaking.
    let tight = Arc::new(Capped::new(256 * 1024));
    let (_, tight_conn) =
        open_versioned_sqlite(&dir.path().join("tight.db"), Some(tight.clone()), None);
    tight_conn
        .execute("CREATE TABLE big (id INTEGER PRIMARY KEY, b BLOB)")
        .unwrap();
    let held_pre = tight.held();
    let _ = tight_conn.begin_speculative(None).unwrap();
    let huge = "CD".repeat(300_000);
    let err = tight_conn
        .execute(&format!("INSERT INTO big VALUES (1, X'{huge}')"))
        .unwrap_err();
    assert!(
        matches!(err, LimboError::MemoryBudget(_)),
        "expected MemoryBudget refusal, got {err:?}"
    );
    let _ = tight_conn.abort_speculative().unwrap();
    assert!(
        tight.held() <= held_pre.saturating_add(64 * 1024),
        "aborted tight overlay must refund charged bytes: pre={held_pre}, post={}",
        tight.held()
    );
}

#[test]
fn commit_verdict_deferred_fk_abandoned_write_and_once_only_trigger() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_versioned_sqlite(&dir.path().join("verdict.db"), None, None);
    let observer = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    conn.execute("PRAGMA foreign_keys = ON").unwrap();
    conn.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute(
        "CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)",
    )
    .unwrap();
    conn.execute("CREATE TABLE audit (msg TEXT)").unwrap();
    conn.execute(
        "CREATE TRIGGER trg_parent_ins AFTER INSERT ON parent BEGIN INSERT INTO audit VALUES ('ins-' || NEW.id); END",
    )
    .unwrap();

    // 1. Deferred FK violation must be rejected pre-proposal with zero live mutation.
    let _ = conn.begin_speculative(None).unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO child VALUES (1, 999)").unwrap();
    let fk_err = conn.validate_commit_verdict().unwrap_err();
    assert!(
        matches!(fk_err, LimboError::ForeignKeyConstraint(_)),
        "expected ForeignKeyConstraint from validate_commit_verdict, got {fk_err:?}"
    );
    let _ = conn.execute("ROLLBACK");
    let _ = conn.abort_speculative().unwrap();
    assert_eq!(query_i64(&observer, "SELECT count(*) FROM child"), 0);

    // 2. Abandoned unfinished write statement (INSERT ... RETURNING mid-step) must fail verdict.
    let _ = conn.begin_speculative(None).unwrap();
    conn.execute("BEGIN").unwrap();
    {
        let mut stmt = conn
            .prepare("INSERT INTO parent VALUES (10), (11) RETURNING id")
            .unwrap();
        let step = stmt.step().unwrap();
        assert!(matches!(step, StepResult::Row));
        let err = conn.validate_commit_verdict().unwrap_err();
        assert!(
            matches!(
                err,
                LimboError::StatementsInProgress(_) | LimboError::TxError(_) | LimboError::Busy
            ),
            "abandoned unfinished write must fail validate_commit_verdict, got {err:?}"
        );
    }
    let _ = conn.execute("ROLLBACK");
    let _ = conn.abort_speculative().unwrap();
    assert_eq!(query_i64(&observer, "SELECT count(*) FROM parent"), 0);

    // 3. Once-only trigger: fires during speculative capture, NOT re-fired during apply_resolved.
    let _ = conn.begin_speculative(None).unwrap();
    conn.execute("INSERT INTO parent VALUES (7)").unwrap();
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM audit"), 1);
    let commit = conn.finish_speculative().unwrap();
    assert_eq!(query_i64(&observer, "SELECT count(*) FROM audit"), 0);
    let storage = conn.versioned_storage().unwrap();
    let apply_outcome = storage
        .apply_resolved(&commit.ops, CommitDurability::GroupFlusher)
        .unwrap();
    storage.wait_durable(apply_outcome.ts).unwrap();
    assert_eq!(
        query_i64(&observer, "SELECT count(*) FROM parent"),
        1,
        "parent row must be applied"
    );
    assert_eq!(
        query_i64(&observer, "SELECT count(*) FROM audit"),
        1,
        "trigger must NOT re-fire on apply_resolved"
    );
    assert_eq!(query_text(&observer, "SELECT msg FROM audit"), "ins-7");
}

#[test]
fn aborted_pg_ddl_oid_seam_suppresses_local_redo_and_returns_spent_oid() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_versioned_postgres(&dir.path().join("pg_oid.db"));
    let storage = conn.versioned_storage().unwrap();
    let initial_oid = db.dialect().current_next_oid();
    let header_oid_before = storage.header_metadata().pg_next_oid;
    let redo_records_before = storage.log_counters().records;

    let _ = conn.begin_speculative(None).unwrap();
    conn.execute("CREATE TABLE pg_spec_abort (id INTEGER PRIMARY KEY)")
        .unwrap();
    let dialect_oid_after_ddl = db.dialect().current_next_oid();
    assert!(
        dialect_oid_after_ddl > initial_oid,
        "PG DDL must advance dialect current_next_oid: before={initial_oid}, after={dialect_oid_after_ddl}"
    );
    let spent = conn.abort_speculative().unwrap();
    assert!(
        spent >= dialect_oid_after_ddl,
        "abort_speculative must return spent_pg_next_oid >= {dialect_oid_after_ddl}, got {spent}"
    );
    assert_eq!(
        storage.log_counters().records,
        redo_records_before,
        "aborted speculative PG DDL must suppress local redo advance_pg_next_oid"
    );
    assert_eq!(
        storage.header_metadata().pg_next_oid,
        header_oid_before,
        "live header pg_next_oid must remain unchanged on speculative abort"
    );
}

#[test]
fn escrow_spec_unshifted_bounds_later_read_veto_and_follower_apply_reconcile() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_versioned_sqlite(&dir.path().join("escrow.db"), None, None);
    conn.execute("CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)")
        .unwrap();
    conn.execute("INSERT INTO acct VALUES (1, 10)").unwrap();

    // Fetch exact on-disk record bytes for rowid=1 (bal = 10) from tree.
    let storage = conn.versioned_storage().unwrap();
    let tree = query_i64(
        &conn,
        "SELECT rootpage FROM sqlite_schema WHERE type='table' AND name='acct'",
    ) as u64;
    let key8 = amphora_engine::storage::versioned::cursor::rowid_key(1);
    let gen = storage.current_generation();
    let snap = gen.db.snapshot().unwrap();
    let mut d = amphora_engine::storage::versioned::blink::Descender::new();
    let base_rec = gen.db.get(&mut d, &snap, tree, &key8).unwrap().unwrap();
    gen.db.close_snapshot(snap);

    // 1. Pure unshifted WHERE pre-image check vs CHECK post-image check + Int4 domain check.
    let pass_spec = EscrowSpec {
        tree,
        key: key8.to_vec(),
        col_idx: 1,
        delta: -5,
        domain: IntDomain::Int4,
        min_bound: Some(0),
        max_bound: Some(100),
        where_min: Some(10), // strictly unshifted: pre-image bal=10 satisfies bal >= 10!
        where_max: Some(10),
        max_inline_bytes: 1024,
    };
    assert_eq!(
        pass_spec.validate_against_record(&base_rec, &[]).unwrap(),
        5
    );

    let where_fail = EscrowSpec {
        where_min: Some(11), // pre-image bal=10 < 11 -> WhereBoundViolated
        ..pass_spec.clone()
    };
    assert!(matches!(
        where_fail.validate_against_record(&base_rec, &[]),
        Err(EscrowRebaseConflict::WhereBoundViolated { pre: 10 })
    ));

    let check_fail = EscrowSpec {
        delta: -15, // pre-image 10 passes where_min=10, post-image -5 fails min_bound=0
        ..pass_spec.clone()
    };
    assert!(matches!(
        check_fail.validate_against_record(&base_rec, &[]),
        Err(EscrowRebaseConflict::CheckBoundViolated { post: -5 })
    ));

    let domain_fail = EscrowSpec {
        delta: i64::from(i32::MAX),
        max_bound: None,
        where_max: None,
        ..pass_spec.clone()
    };
    assert!(matches!(
        domain_fail.validate_against_record(&base_rec, &[]),
        Err(EscrowRebaseConflict::DomainOverflow {
            domain: IntDomain::Int4,
            ..
        })
    ));

    // Log-order rebase over intervening same-column EscrowAdd succeeds when pre-image passes.
    let intervening = Op::EscrowAdd {
        tree,
        key: key8.to_vec(),
        col_idx: 1,
        delta: 10,
    };
    let rebase_spec = EscrowSpec {
        where_min: Some(20), // base 10 + intervening 10 = pre 20 >= 20 -> post 15!
        where_max: None,
        ..pass_spec.clone()
    };
    assert_eq!(
        rebase_spec
            .validate_log_rebase(&base_rec, storage.schema_cookie(), &[&intervening])
            .unwrap(),
        15
    );

    // Eligibility guard: any disqualifier rejects escrow.
    let eligible = EscrowEligibility {
        has_returning: false,
        read_col_before: false,
        read_col_after: false,
        has_triggers: false,
        has_secondary_index_on_col: false,
        has_foreign_key: false,
        is_generated_col: false,
        has_multi_col_check: false,
        is_non_null_int_cell: true,
        affected_rows: 1,
    };
    assert!(eligible.is_eligible());
    assert!(!EscrowEligibility {
        has_returning: true,
        ..eligible
    }
    .is_eligible());
    assert!(!EscrowEligibility {
        has_triggers: true,
        ..eligible
    }
    .is_eligible());
    assert!(!EscrowEligibility {
        has_secondary_index_on_col: true,
        ..eligible
    }
    .is_eligible());

    // 2. Later-read veto in speculative overlay demotes EscrowSpec to plain Op::Put.
    let _ = conn.begin_speculative(None).unwrap();
    let resolved_after =
        amphora_engine::storage::versioned::escrow_bamboo::patch_record_int_column(
            &base_rec,
            1,
            |_| Ok(5),
        )
        .unwrap();
    let staged = conn
        .record_speculative_escrow(pass_spec.clone(), resolved_after, eligible)
        .unwrap();
    assert!(
        staged,
        "blind update with no prior read must stage EscrowSpec"
    );
    // Now read the same row in the same speculative transaction -> triggers later-read veto!
    assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 5);
    let commit = conn.finish_speculative().unwrap();
    assert!(
        commit.escrow_specs.is_empty(),
        "later read of the same row must veto EscrowSpec"
    );
    assert!(
        commit
            .ops
            .iter()
            .any(|op| matches!(op, Op::Put { tree: t, .. } if *t == tree)),
        "vetoed EscrowSpec must demote cleanly to Op::Put"
    );

    // 3. Registration-independent follower apply_resolved reconciling a pre-existing local EscrowSlot.
    gen.db.v.enable_escrow(16).unwrap();
    gen.db
        .v
        .register_escrow_column(tree, &key8, 1, IntDomain::Int8, Some(10))
        .unwrap();
    // Apply an Op::EscrowAdd (+25) via Storage::apply_resolved while the local EscrowSlot is active!
    let apply_outcome = storage
        .apply_resolved(
            &[Op::EscrowAdd {
                tree,
                key: key8.to_vec(),
                col_idx: 1,
                delta: 25,
            }],
            CommitDurability::GroupFlusher,
        )
        .unwrap();
    storage.wait_durable(apply_outcome.ts).unwrap();
    assert_eq!(
        query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"),
        35,
        "apply_resolved must quiesce pre-existing local EscrowSlot and apply exact delta (10 + 25 = 35)"
    );
}

#[test]
fn snapshot_v2_roundtrip_1x_write_amp_v1_refusal_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let src_path = dir.path().join("src.db");
    let (_src_db, src_conn) = open_versioned_sqlite(&src_path, None, None);
    src_conn
        .execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, tag TEXT UNIQUE, body BLOB)")
        .unwrap();
    src_conn
        .execute("CREATE INDEX idx_docs_tag ON docs(tag)")
        .unwrap();
    let big_hex = "EF".repeat(10_000);
    src_conn
        .execute(&format!(
            "INSERT INTO docs VALUES (1, 'first', X'{big_hex}')"
        ))
        .unwrap();
    src_conn
        .execute("INSERT INTO docs VALUES (2, 'second', X'01020304')")
        .unwrap();
    src_conn.execute("PRAGMA user_version = 77").unwrap();
    src_conn.execute("PRAGMA application_id = 12345").unwrap();

    let src_storage = src_conn.versioned_storage().unwrap();
    assert!(src_storage.encoded_snapshot_bytes() > 0);
    let mut snap_bytes = Vec::new();
    let summary = src_storage.write_snapshot(&mut snap_bytes).unwrap();
    assert!(snap_bytes.starts_with(SNAPSHOT_V2_MAGIC));
    assert!(summary.total_rows >= 2);

    // Destination storage must refuse .v1, untagged, and corrupt headers BEFORE mutation.
    let dst_path = dir.path().join("dst.db");
    let (_dst_db, dst_conn) = open_versioned_sqlite(&dst_path, None, None);
    let dst_storage = dst_conn.versioned_storage().unwrap();
    dst_conn
        .execute("CREATE TABLE keep_me (id INTEGER PRIMARY KEY)")
        .unwrap();
    dst_conn.execute("INSERT INTO keep_me VALUES (1)").unwrap();

    assert!(matches!(
        SnapshotReader::open(&b"amphora.snapshot.v1\0extra"[..]),
        Err(LimboError::Corrupt(_))
    ));
    assert!(matches!(
        dst_storage.install_snapshot(&b"untagged-garbage-payload-bytes"[..], None, None),
        Err(LimboError::Corrupt(_))
    ));
    assert_eq!(dst_storage.storage_gen(), 0);
    assert_eq!(query_i64(&dst_conn, "SELECT count(*) FROM keep_me"), 1);

    // Install valid v2 snapshot directly to disk with 1x write amp.
    let point = AppliedReadPoint {
        applied_index: 99,
        applied_term: 4,
        closed_micros: 1_000,
        mvcc_ts: 0,
        gen_id: 1,
    };
    let (new_gen, meta) = dst_storage
        .install_snapshot(&snap_bytes[..], Some(point), Some(b"replica-meta"))
        .unwrap();
    assert_eq!(new_gen, 1);
    assert_eq!(dst_storage.storage_gen(), 1);
    assert_eq!(
        meta.pages_written, meta.allocated_pages,
        "direct-to-disk snapshot install must achieve 1x physical write amp"
    );
    assert_eq!(dst_storage.applied_read_point(), Some(point));

    // Existing idle connection seamlessly refreshes to gen-1 and sees all rows, BLOBs, and header.
    assert_eq!(query_i64(&dst_conn, "SELECT count(*) FROM docs"), 2);
    assert_eq!(
        query_text(&dst_conn, "SELECT tag FROM docs WHERE id = 1"),
        "first"
    );
    assert_eq!(
        query_i64(&dst_conn, "SELECT length(body) FROM docs WHERE id = 1"),
        10_000
    );
    assert_eq!(query_i64(&dst_conn, "PRAGMA user_version"), 77);
    assert_eq!(query_i64(&dst_conn, "PRAGMA application_id"), 12345);

    // Reopen from disk resolves CURRENT -> gen-1 cleanly.
    drop(dst_conn);
    drop(dst_storage);
    drop(_dst_db);
    let (_reopened_db, reopened_conn) = open_versioned_sqlite(&dst_path, None, None);
    assert_eq!(reopened_conn.versioned_storage().unwrap().storage_gen(), 1);
    assert_eq!(query_i64(&reopened_conn, "SELECT count(*) FROM docs"), 2);
    assert_eq!(
        query_i64(&reopened_conn, "SELECT length(body) FROM docs WHERE id = 1"),
        10_000
    );
    assert_eq!(query_i64(&reopened_conn, "PRAGMA user_version"), 77);
}

#[test]
fn current_publication_power_cut_3_boundaries_deferred_unlink_equal_cookie_and_lower_clock() {
    let dir = tempfile::tempdir().unwrap();

    // Build two snapshots with the EXACT SAME schema_cookie (1 table, 1 DDL) and a lower clock.
    let (_s1_db, s1_conn) = open_versioned_sqlite(&dir.path().join("s1.db"), None, None);
    s1_conn
        .execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    s1_conn
        .execute("INSERT INTO kv VALUES (1, 'gen1-val')")
        .unwrap();
    let cookie_s1 = s1_conn.versioned_storage().unwrap().schema_cookie();
    let mut snap1 = Vec::new();
    s1_conn
        .versioned_storage()
        .unwrap()
        .write_snapshot(&mut snap1)
        .unwrap();

    let (_s2_db, s2_conn) = open_versioned_sqlite(&dir.path().join("s2.db"), None, None);
    s2_conn
        .execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    s2_conn
        .execute("INSERT INTO kv VALUES (1, 'gen2-val')")
        .unwrap();
    let cookie_s2 = s2_conn.versioned_storage().unwrap().schema_cookie();
    assert_eq!(
        cookie_s1, cookie_s2,
        "both snapshots must share equal schema_cookie"
    );
    let mut snap2 = Vec::new();
    s2_conn
        .versioned_storage()
        .unwrap()
        .write_snapshot(&mut snap2)
        .unwrap();

    // 1. Simulated power-cut tests at all 3 CURRENT publication boundaries.
    for (fault, expect_new) in [
        (NamespaceFault::FailBeforeRename, false),
        (NamespaceFault::FailBeforeDirSync, false),
        (NamespaceFault::FailAfterDirSync, true),
    ] {
        let sim = Arc::new(Simulated::new(0, 2).unwrap());
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let opts = OpenOptions::new(Arc::new(SqliteDialect))
            .with_versioned_storage()
            .with_versioned_disk(sim.clone());
        let db = Database::open(io.clone(), ":memory:", opts).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO kv VALUES (1, 'old-val')")
            .unwrap();
        let storage = conn.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();

        sim.inject_namespace_fault(fault);
        let install_res = storage.install_snapshot(&snap1[..], None, None);
        assert!(install_res.is_err(), "injected fault {fault:?} must error");
        let _ = sim.power_cut();
        drop(conn);
        drop(storage);
        drop(db);

        let reopen_opts = OpenOptions::new(Arc::new(SqliteDialect))
            .with_versioned_storage()
            .with_versioned_disk(sim.clone());
        let reopened_db = Database::open(io, ":memory:", reopen_opts).unwrap();
        let reopened_conn = reopened_db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let got = query_text(&reopened_conn, "SELECT v FROM kv WHERE k = 1");
        if expect_new {
            assert_eq!(
                got, "gen1-val",
                "FailAfterDirSync must durably publish gen-1"
            );
            assert_eq!(reopened_conn.versioned_storage().unwrap().storage_gen(), 1);
        } else {
            assert_eq!(got, "old-val", "{fault:?} must preserve old gen cleanly");
            assert_eq!(reopened_conn.versioned_storage().unwrap().storage_gen(), 0);
        }
    }

    // 2. Live files: high clock -> lower replacement clock + equal schema_cookie + deferred unlink
    //    + pre-install snapshot finishes undisturbed + pending Statement::poll_durable_wait.
    let live_path = dir.path().join("live.db");
    let (live_db, idle_conn) = open_versioned_sqlite(&live_path, None, None);
    let reader_conn = live_db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let storage = idle_conn.versioned_storage().unwrap();

    // Install gen-1, push its clock high (> 40 commits), then warm idle_conn's cached schema & plan.
    storage.install_snapshot(&snap1[..], None, None).unwrap();
    assert_eq!(
        query_text(&idle_conn, "SELECT v FROM kv WHERE k = 1"),
        "gen1-val"
    );
    for i in 2..=45 {
        idle_conn
            .execute(&format!("INSERT INTO kv VALUES ({i}, 'row-{i}')"))
            .unwrap();
    }
    let high_ts = storage.newest();
    assert!(high_ts >= 40);

    // Start an async Statement write on gen-1 and verify pending durability wait resolves across install.
    let writer_conn = live_db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let mut pending_stmt = writer_conn
        .prepare("INSERT INTO kv VALUES (999, 'pending')")
        .unwrap();
    let waker = Waker::noop();
    let _ = pending_stmt.step_with_waker(waker).unwrap();

    // Pin a pre-install snapshot on gen-1 using with_read_only_snap, then install gen-2 INSIDE!
    let gen1_dir = dir.path().join("live.db-versioned").join("gen-1");
    assert!(gen1_dir.exists(), "gen-1 directory must exist before swap");
    let observed_inside_snap = reader_conn
        .with_read_only_snap(|rc| {
            let (gen2_id, _) = storage.install_snapshot(&snap2[..], None, None).unwrap();
            assert_eq!(gen2_id, 2);
            assert!(
                storage.newest() < high_ts,
                "replacement snapshot clock ({}) must be lower than pre-install clock ({high_ts})",
                storage.newest()
            );
            // Deferred unlink: gen-1 MUST still exist while this snapshot is open!
            assert!(
                gen1_dir.exists(),
                "gen-1 must remain on disk while pre-install snapshot holds Arc<Generation>"
            );
            // Pre-install reader STILL sees gen-1 data undisturbed!
            Ok(query_text(rc, "SELECT v FROM kv WHERE k = 1"))
        })
        .unwrap();
    assert_eq!(observed_inside_snap, "gen1-val");

    // Idle connection seamlessly refreshes across equal schema_cookie & lower replacement clock!
    assert_eq!(
        query_text(&idle_conn, "SELECT v FROM kv WHERE k = 1"),
        "gen2-val"
    );
    assert_eq!(query_i64(&idle_conn, "SELECT count(*) FROM kv"), 1);

    // Pending Statement on writer_conn completes cleanly without hanging across gen swap!
    let mut steps = 0usize;
    loop {
        steps += 1;
        assert!(
            steps < 64,
            "pending statement must not hang across gen swap"
        );
        match pending_stmt.step_with_waker(waker).unwrap() {
            StepResult::Done => break,
            StepResult::IO => continue,
            other => panic!("unexpected step result across gen swap: {other:?}"),
        }
    }
    drop(pending_stmt);

    // Trigger idle refresh on reader_conn & writer_conn so ALL Arc<Generation> for gen-1 drop!
    assert_eq!(
        query_text(&reader_conn, "SELECT v FROM kv WHERE k = 1"),
        "gen2-val"
    );
    assert_eq!(
        query_text(&writer_conn, "SELECT v FROM kv WHERE k = 1"),
        "gen2-val"
    );
    assert!(
        !gen1_dir.exists(),
        "retired gen-1 directory must be unlinked once last Arc<Generation> drops"
    );
    let _ = Context::from_waker(waker);
}

#[test]
fn measure_and_split_empty_single_key_and_multi_key() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_versioned_sqlite(&dir.path().join("split.db"), None, None);
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, payload TEXT)")
        .unwrap();
    let tree = query_i64(
        &conn,
        "SELECT rootpage FROM sqlite_schema WHERE type='table' AND name='items'",
    ) as u64;
    let storage = conn.versioned_storage().unwrap();

    // 0 keys: used_bytes == 0, split == None.
    let m0 = storage.measure_and_split(tree).unwrap();
    assert_eq!(m0.used_bytes, 0);
    assert!(m0.split.is_none());

    // 1 key: unconditional used_bytes > 0, split == None.
    conn.execute("INSERT INTO items VALUES (1, 'hello world')")
        .unwrap();
    let m1 = storage.measure_and_split(tree).unwrap();
    assert!(m1.used_bytes > 0, "1-key group must report used_bytes > 0");
    assert!(m1.split.is_none(), "1-key group must report split: None");

    // 200 keys: balanced weighted split.
    conn.execute("BEGIN").unwrap();
    for i in 2..=200 {
        conn.execute(&format!(
            "INSERT INTO items VALUES ({i}, 'payload-row-{i:04}-padding')"
        ))
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    let m200 = storage.measure_and_split(tree).unwrap();
    assert!(m200.used_bytes > m1.used_bytes);
    let split = m200
        .split
        .expect("multi-key group must return WeightedSplit");
    assert!(split.left_bytes > 0 && split.right_bytes > 0);
    assert_eq!(split.left_bytes + split.right_bytes, m200.used_bytes);
    assert_eq!(split.left_rows + split.right_rows, 200);
    assert!(!split.split_key.is_empty());
}
