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
        .db_opts(DatabaseOpts::new().with_views(true).with_attach(true))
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
    conn.execute(format!(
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
        .execute(format!("INSERT INTO big VALUES (1, X'{huge}')"))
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
        .record_speculative_escrow(pass_spec, resolved_after, eligible)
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
        .execute(format!(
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
            .execute(format!("INSERT INTO kv VALUES ({i}, 'row-{i}')"))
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
        conn.execute(format!(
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

    // Multi-page overflow BLOBs in `tree=2` must be counted in `measure_and_split` physical bytes.
    let big_hex = "9A".repeat(12_000);
    conn.execute(format!(
        "INSERT INTO items VALUES (201, CAST(X'{big_hex}' AS TEXT))"
    ))
    .unwrap();
    let m201 = storage.measure_and_split(tree).unwrap();
    assert!(
        m201.used_bytes >= m200.used_bytes + 12_000,
        "measure_and_split must include tree=2 overflow BLOB bytes: before={}, after={}",
        m200.used_bytes,
        m201.used_bytes
    );
}

#[test]
fn speculative_ddl_isolation_and_rollback_restore_pre_speculative_schema() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_versioned_sqlite(&dir.path().join("spec_ddl.db"), None, None);
    let observer = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    conn.execute("CREATE TABLE base_t (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO base_t VALUES (1, 'orig')")
        .unwrap();

    let _ = conn.begin_speculative(None).unwrap();
    conn.execute("CREATE TABLE ghost_t (id INTEGER PRIMARY KEY, label TEXT)")
        .unwrap();
    conn.execute("INSERT INTO ghost_t VALUES (1, 'spec-only')")
        .unwrap();
    assert_eq!(
        query_text(&conn, "SELECT label FROM ghost_t WHERE id = 1"),
        "spec-only"
    );

    // Neither an existing observer nor a brand-new connection may see the speculative DDL.
    assert!(
        observer.prepare("SELECT * FROM ghost_t").is_err(),
        "observer must not see uncommitted speculative CREATE TABLE"
    );
    let fresh = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    assert!(
        fresh.prepare("SELECT * FROM ghost_t").is_err(),
        "brand-new connection must not see uncommitted speculative CREATE TABLE"
    );

    // Aborting speculative capture restores the connection's own pre-speculative schema.
    let _ = conn.abort_speculative().unwrap();
    assert!(
        conn.prepare("SELECT * FROM ghost_t").is_err(),
        "aborted speculative connection must restore pre-speculative schema"
    );
    assert_eq!(
        query_text(&conn, "SELECT v FROM base_t WHERE id = 1"),
        "orig"
    );
}

#[test]
fn apply_resolved_blob_under_escrow_sparse_header_delta_and_drop_tree_precedence() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_versioned_sqlite(&dir.path().join("apply_hdr_drop.db"), None, None);
    let observer = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, bal INTEGER, payload BLOB)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 100, X'0102')")
        .unwrap();
    let docs_tree = query_i64(
        &conn,
        "SELECT rootpage FROM sqlite_schema WHERE type='table' AND name='docs'",
    ) as u64;

    // Register an active EscrowSlot on `docs` (tree != 2), then apply_resolved a multi-page BLOB
    // (staged in tree=2) on the same table without corrupting tree=2 or failing quiesce.
    let storage = conn.versioned_storage().unwrap();
    let gen = storage.current_generation();
    let key1 = amphora_engine::storage::versioned::cursor::rowid_key(1);
    gen.db.v.enable_escrow(16).unwrap();
    gen.db
        .v
        .register_escrow_column(docs_tree, &key1, 1, IntDomain::Int8, Some(100))
        .unwrap();

    let big_hex = "5C".repeat(12_000);
    let _ = conn.begin_speculative(None).unwrap();
    conn.execute(format!("INSERT INTO docs VALUES (2, 50, X'{big_hex}')"))
        .unwrap();
    conn.execute("PRAGMA user_version = 91").unwrap();
    let commit = conn.finish_speculative().unwrap();

    // Concurrent live DDL bumps schema_cookie before apply_resolved replays the sparse HeaderDelta.
    observer
        .execute("CREATE TABLE concurrent_live (id INTEGER PRIMARY KEY)")
        .unwrap();
    let live_cookie = storage.schema_cookie();
    assert!(live_cookie > 1);

    let outcome = storage
        .apply_resolved(&commit.ops, CommitDurability::GroupFlusher)
        .unwrap();
    storage.wait_durable(outcome.ts).unwrap();
    assert_eq!(
        storage.schema_cookie(),
        live_cookie,
        "sparse HeaderDelta for user_version must not clobber live schema_cookie"
    );
    assert_eq!(query_i64(&observer, "PRAGMA user_version"), 91);
    assert_eq!(
        query_i64(&observer, "SELECT length(payload) FROM docs WHERE id = 2"),
        12_000
    );

    // Speculative DROP TABLE hides both live rows and earlier same-overlay writes (no zombies).
    let _ = conn.begin_speculative(None).unwrap();
    conn.execute("INSERT INTO docs VALUES (3, 7, X'AA')")
        .unwrap();
    conn.execute("DROP TABLE docs").unwrap();
    assert!(
        conn.prepare("SELECT * FROM docs").is_err(),
        "dropped table must not be queryable inside speculative overlay"
    );
    let _ = conn.abort_speculative().unwrap();
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM docs"), 2);
}

#[test]
fn speculative_unique_index_seek_exact_scan_read_set_and_multi_escrow_preservation() {
    let dir = tempfile::tempdir().unwrap();
    let budget = Arc::new(Capped::new(64 * 1024 * 1024));
    let (_db, conn) = open_versioned_sqlite(
        &dir.path().join("spec_unique_escrow.db"),
        Some(budget.clone()),
        None,
    );
    conn.execute("CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE, a INTEGER, b INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO u VALUES (1, 'k1', 10, 20)")
        .unwrap();
    let u_tree = query_i64(
        &conn,
        "SELECT rootpage FROM sqlite_schema WHERE type='table' AND name='u'",
    ) as u64;

    // 1. Same-overlay & chained-overlay DELETE + re-INSERT on UNIQUE index must not false-conflict.
    let _ = conn.begin_speculative(None).unwrap();
    conn.execute("DELETE FROM u WHERE id = 1").unwrap();
    conn.execute("INSERT INTO u VALUES (2, 'k1', 30, 40)")
        .unwrap();
    assert_eq!(query_i64(&conn, "SELECT id FROM u WHERE code = 'k1'"), 2);
    let parent_commit = conn.finish_speculative().unwrap();

    let _ = conn
        .begin_speculative(Some(Arc::clone(&parent_commit.overlay)))
        .unwrap();
    conn.execute("UPDATE u SET code = 'k2' WHERE id = 2")
        .unwrap();
    conn.execute("INSERT INTO u VALUES (3, 'k1', 50, 60)")
        .unwrap();
    // DESC range scan must record read_ranges in commit.read_set.
    assert_eq!(
        query_rows(&conn, "SELECT id FROM u ORDER BY id DESC").len(),
        2
    );
    let child_commit = conn.finish_speculative().unwrap();
    assert!(
        !child_commit.read_set.read_ranges.is_empty(),
        "speculative DESC scan must record read ranges"
    );

    // 2. Multiple EscrowSpecs on the SAME row (same column twice + different column) are all kept.
    let storage = conn.versioned_storage().unwrap();
    let gen = storage.current_generation();
    let key1 = amphora_engine::storage::versioned::cursor::rowid_key(1);
    let snap = gen.db.snapshot().unwrap();
    let mut d = amphora_engine::storage::versioned::blink::Descender::new();
    let base_rec = gen.db.get(&mut d, &snap, u_tree, &key1).unwrap().unwrap();
    gen.db.close_snapshot(snap);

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
    let make_spec = |col_idx: u16, delta: i64| EscrowSpec {
        tree: u_tree,
        key: key1.to_vec(),
        col_idx,
        delta,
        domain: IntDomain::Int8,
        min_bound: None,
        max_bound: None,
        where_min: None,
        where_max: None,
        max_inline_bytes: 1024,
    };

    let _ = conn.begin_speculative(None).unwrap();
    let rec1 = amphora_engine::storage::versioned::escrow_bamboo::patch_record_int_column(
        &base_rec,
        2,
        |v| Ok(v + 5),
    )
    .unwrap();
    let rec2 =
        amphora_engine::storage::versioned::escrow_bamboo::patch_record_int_column(&rec1, 2, |v| {
            Ok(v + 7)
        })
        .unwrap();
    let rec3 =
        amphora_engine::storage::versioned::escrow_bamboo::patch_record_int_column(&rec2, 3, |v| {
            Ok(v + 3)
        })
        .unwrap();
    assert!(conn
        .record_speculative_escrow(make_spec(2, 5), rec1, eligible)
        .unwrap());
    assert!(conn
        .record_speculative_escrow(make_spec(2, 7), rec2, eligible)
        .unwrap());
    assert!(conn
        .record_speculative_escrow(make_spec(3, 3), rec3, eligible)
        .unwrap());
    let multi_commit = conn.finish_speculative().unwrap();
    assert_eq!(
        multi_commit.escrow_specs.len(),
        3,
        "all 3 EscrowSpecs on the same row must be preserved in order"
    );
    assert_eq!(
        multi_commit
            .escrow_specs
            .iter()
            .map(|s| (s.col_idx, s.delta))
            .collect::<Vec<_>>(),
        vec![(2, 5), (2, 7), (3, 3)]
    );
    let applied_multi = storage
        .apply_resolved(&multi_commit.ops, CommitDurability::GroupFlusher)
        .unwrap();
    storage.wait_durable(applied_multi.ts).unwrap();
    assert_eq!(query_i64(&conn, "SELECT a FROM u WHERE id = 1"), 22);
    assert_eq!(query_i64(&conn, "SELECT b FROM u WHERE id = 1"), 23);

    // 3. Iterative Drop of deep chained VersionedOverlay (500 levels) must never overflow stack.
    let src: Arc<dyn amphora_engine::storage::versioned::memory::Source> = budget;
    let mut parent: Option<Arc<amphora_engine::storage::versioned::version::VersionedOverlay>> =
        None;
    for _ in 0..500 {
        let ov = amphora_engine::storage::versioned::version::VersionedOverlay::new(
            Arc::clone(&src),
            parent,
            1,
            0,
            storage.header_metadata(),
            4,
        );
        parent = Some(ov.into_resolved_commit().overlay);
    }
    drop(parent);
}

#[test]
fn concurrent_fast_point_read_morsel_burst_new_conn_and_cached_stmt_unlink_across_swaps() {
    let dir = tempfile::tempdir().unwrap();
    let make_snap = |name: &str, val: &str| -> Vec<u8> {
        let (_db, c) = open_versioned_sqlite(&dir.path().join(name), None, None);
        c.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        c.execute("BEGIN").unwrap();
        for i in 1..=32 {
            c.execute(format!("INSERT INTO kv VALUES ({i}, '{val}-{i}')"))
                .unwrap();
        }
        c.execute("COMMIT").unwrap();
        let mut out = Vec::new();
        c.versioned_storage()
            .unwrap()
            .write_snapshot(&mut out)
            .unwrap();
        out
    };
    let snap_a = make_snap("swap_a.db", "alpha");
    let snap_b = make_snap("swap_b.db", "beta");

    let live_path = dir.path().join("concurrent_swaps.db");
    let (live_db, conn) = open_versioned_sqlite(&live_path, None, None);
    conn.execute("CREATE TABLE old_t (id INTEGER PRIMARY KEY)")
        .unwrap();
    let storage = conn.versioned_storage().unwrap();
    let gen0_weak = Arc::downgrade(&storage.current_generation().db);

    // Install gen-1 (equal schema_cookie=1, different table `kv`), verify brand-new conn reloads!
    storage.install_snapshot(&snap_a[..], None, None).unwrap();
    let fresh_conn = live_db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    assert_eq!(
        query_text(&fresh_conn, "SELECT v FROM kv WHERE k = 1"),
        "alpha-1"
    );

    // Parallel morsel scan post-swap must read gen-1 (never deleted legacy Storage::db gen-0).
    fresh_conn.set_parallel_mode(amphora_engine::morsel::ParallelMode::On);
    assert_eq!(query_i64(&fresh_conn, "SELECT SUM(k) FROM kv"), 528);

    // Hold a cached Statement on gen-1 and verify RetiredGenCleanup waits for it before unlink.
    fresh_conn.set_parallel_mode(amphora_engine::morsel::ParallelMode::Off);
    let gen1_dir = dir
        .path()
        .join("concurrent_swaps.db-versioned")
        .join("gen-1");
    let gen1_weak = Arc::downgrade(&storage.current_generation().db);
    let mut cached_stmt = fresh_conn.prepare("SELECT k, v FROM kv").unwrap();
    let _ = cached_stmt.run_collect_rows().unwrap();
    cached_stmt.reset().unwrap();

    // Concurrent fast-path point readers + ReadBurstGuard + writer installing 8 swaps: zero deadlock.
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut handles = Vec::new();
    for _ in 0..3 {
        let db_c = Arc::clone(&live_db);
        let done_c = Arc::clone(&done);
        handles.push(std::thread::spawn(move || {
            let c = db_c
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let mut stmt = c.prepare("SELECT v FROM kv WHERE k = ?1").unwrap();
            while !done_c.load(std::sync::atomic::Ordering::Acquire) {
                let _ = stmt.reset();
                let _ = stmt.bind_at(std::num::NonZeroUsize::new(1).unwrap(), Value::from_i64(7));
                if let Ok(rows) = stmt.run_collect_rows() {
                    if let Some(row) = rows.first() {
                        if let Some(Value::Text(t)) = row.first() {
                            assert!(t.as_str() == "alpha-7" || t.as_str() == "beta-7");
                        }
                    }
                }
            }
        }));
    }
    for i in 0..8 {
        let bytes = if i % 2 == 0 { &snap_b } else { &snap_a };
        storage.install_snapshot(&bytes[..], None, None).unwrap();
    }
    done.store(true, std::sync::atomic::Ordering::Release);
    for h in handles {
        h.join().unwrap();
    }

    // Refresh `conn` and `fresh_conn` to the latest generation so ONLY `cached_stmt`'s recycled
    // cursor pins gen-1; gen-1/ must stay on disk until `cached_stmt` drops, then unlink cleanly.
    assert_eq!(query_text(&conn, "SELECT v FROM kv WHERE k = 1"), "alpha-1");
    assert_eq!(
        query_text(&fresh_conn, "SELECT v FROM kv WHERE k = 1"),
        "alpha-1"
    );
    assert!(
        gen1_weak.strong_count() > 0 && gen1_dir.exists(),
        "gen-1 directory must remain on disk while cached_stmt still pins gen-1 VDatabase"
    );
    drop(cached_stmt);
    assert_eq!(
        gen1_weak.strong_count(),
        0,
        "gen-1 VDatabase must be fully released once cached_stmt drops"
    );
    assert!(
        !gen1_dir.exists(),
        "RetiredGenCleanup must unlink gen-1/ once the last gen-1 VDatabase strong ref drops"
    );
    assert_eq!(
        gen0_weak.strong_count(),
        0,
        "retired gen-0 VDatabase must be fully reclaimed once connections refresh"
    );
}

#[test]
fn snapshot_v2_dropped_index_comparator_hostile_rejection_and_encoded_bytes_bound() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_versioned_sqlite(&dir.path().join("drop_idx.db"), None, None);
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, tag TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX idx_items_tag ON items(tag)")
        .unwrap();
    conn.execute("INSERT INTO items VALUES (1, 'z'), (2, 'a'), (3, 'm')")
        .unwrap();
    let storage = conn.versioned_storage().unwrap();
    let gen = storage.current_generation();

    // Pin a snapshot BEFORE `DROP INDEX`, then drop the index concurrently and stream the snapshot.
    let snap = gen.db.snapshot().unwrap();
    conn.execute("DROP INDEX idx_items_tag").unwrap();
    let mut snap_bytes = Vec::new();
    let res = amphora_engine::storage::versioned::durable::SnapshotWriter::write_database(
        &gen.db,
        &snap,
        &mut snap_bytes,
    );
    gen.db.close_snapshot(snap);
    res.unwrap();

    let (_dst_db, dst_conn) = open_versioned_sqlite(&dir.path().join("dst_idx.db"), None, None);
    let dst_storage = dst_conn.versioned_storage().unwrap();
    dst_storage
        .install_snapshot(&snap_bytes[..], None, None)
        .unwrap();
    assert_eq!(
        query_rows(&dst_conn, "SELECT tag FROM items ORDER BY tag"),
        vec![
            vec![Value::build_text("a")],
            vec![Value::build_text("m")],
            vec![Value::build_text("z")],
        ]
    );

    // Trailing garbage bytes after SNAP_FRAME_END must be rejected as Corrupt.
    let mut trailing = snap_bytes;
    trailing.push(0xAA);
    assert!(
        matches!(
            dst_storage.install_snapshot(&trailing[..], None, None),
            Err(LimboError::Corrupt(_))
        ),
        "trailing bytes after SNAP_FRAME_END must be rejected"
    );

    // Uncheckpointed MVCC delta chain behind a pinned reader must not under-report encoded bytes.
    let (est_db, est_w) = open_versioned_sqlite(&dir.path().join("est.db"), None, None);
    let est_pin = est_db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    est_w
        .execute("CREATE TABLE b (id INTEGER PRIMARY KEY, data BLOB)")
        .unwrap();
    est_w.execute("BEGIN").unwrap();
    for i in 1..=100 {
        est_w
            .execute(format!("INSERT INTO b VALUES ({i}, X'')"))
            .unwrap();
    }
    est_w.execute("COMMIT").unwrap();
    est_pin.execute("BEGIN").unwrap();
    assert_eq!(query_i64(&est_pin, "SELECT count(*) FROM b"), 100);
    est_w.execute("BEGIN").unwrap();
    let blob_hex = "7F".repeat(700);
    for i in 1..=100 {
        est_w
            .execute(format!("UPDATE b SET data = X'{blob_hex}' WHERE id = {i}"))
            .unwrap();
    }
    est_w.execute("COMMIT").unwrap();
    let est_storage = est_w.versioned_storage().unwrap();
    let est = est_storage.encoded_snapshot_bytes();
    let mut actual = Vec::new();
    est_storage.write_snapshot(&mut actual).unwrap();
    est_pin.execute("ROLLBACK").unwrap();
    assert!(
        est >= actual.len() as u64,
        "encoded_snapshot_bytes ({est}) must not underestimate actual snapshot ({})",
        actual.len()
    );
}

#[test]
fn wave2_v1_speculative_ddl_apply_visibility_reprepare_isolation_and_maybe_reparse_guard() {
    let dir = tempfile::tempdir().unwrap();

    // 1. R2-V1-#1: Speculative DDL applied via `Storage::apply_resolved` must be visible to both
    // existing observer connections and brand-new `db.connect()` connections in the same generation.
    {
        let (db, spec_conn) = open_versioned_sqlite(&dir.path().join("apply_ddl.db"), None, None);
        let observer = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let _ = spec_conn.begin_speculative(None).unwrap();
        spec_conn.execute("BEGIN").unwrap();
        spec_conn
            .execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
            .unwrap();
        spec_conn.execute("INSERT INTO t1 VALUES (10)").unwrap();
        spec_conn.execute("SAVEPOINT sp1").unwrap();
        spec_conn
            .execute("CREATE TABLE t2 (id INTEGER PRIMARY KEY)")
            .unwrap();
        spec_conn.execute("ROLLBACK TO sp1").unwrap();
        assert!(spec_conn.prepare("SELECT * FROM t2").is_err());
        assert_eq!(query_i64(&spec_conn, "SELECT count(*) FROM t1"), 1);
        spec_conn.execute("COMMIT").unwrap();
        let commit = spec_conn.finish_speculative().unwrap();
        assert!(observer.prepare("SELECT * FROM t1").is_err());

        let storage = spec_conn.versioned_storage().unwrap();
        let out = storage
            .apply_resolved(&commit.ops, CommitDurability::GroupFlusher)
            .unwrap();
        storage.wait_durable(out.ts).unwrap();

        assert_eq!(query_i64(&observer, "SELECT count(*) FROM t1"), 1);
        let fresh = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        assert_eq!(query_i64(&fresh, "SELECT count(*) FROM t1"), 1);
        assert!(observer.prepare("SELECT * FROM t2").is_err());
    }

    // 2. R2-V1-#2 & R2-V1-#3: `maybe_reparse_schema()`, `force_reparse_schema_without_publish()`,
    // and cached `Statement::reprepare()` during speculative capture must neither leak uncommitted
    // DDL into live `Database::schema`, nor rewind prior autocommit speculative DDL, nor adopt
    // concurrent future live DDL into the speculative connection.
    {
        let (db, spec_conn) = open_versioned_sqlite(&dir.path().join("reprepare.db"), None, None);
        let observer = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        spec_conn
            .execute("CREATE TABLE base_t (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        spec_conn
            .execute("INSERT INTO base_t VALUES (1, 'orig')")
            .unwrap();
        let mut cached_stmt = spec_conn
            .prepare("SELECT v FROM base_t WHERE id = 1")
            .unwrap();
        assert_eq!(cached_stmt.run_collect_rows().unwrap().len(), 1);
        cached_stmt.reset().unwrap();

        let _ = spec_conn.begin_speculative(None).unwrap();
        observer
            .execute("CREATE TABLE live_future1 (id INTEGER PRIMARY KEY)")
            .unwrap();
        observer
            .execute("CREATE TABLE live_future2 (id INTEGER PRIMARY KEY)")
            .unwrap();
        spec_conn
            .execute("CREATE TABLE spec_only (id INTEGER PRIMARY KEY)")
            .unwrap();
        spec_conn
            .execute("INSERT INTO spec_only VALUES (7)")
            .unwrap();

        // Direct `maybe_reparse_schema` and `force_reparse_schema_without_publish` must not leak
        // `spec_only` or rewind the overlay.
        spec_conn.maybe_reparse_schema().unwrap();
        spec_conn.force_reparse_schema_without_publish().unwrap();
        assert!(observer.prepare("SELECT * FROM spec_only").is_err());

        // Cached statement hits `SchemaUpdated` -> reprepare must preserve `spec_only` and refuse
        // adopting concurrent live v3 table `live_future2`.
        assert_eq!(cached_stmt.run_collect_rows().unwrap().len(), 1);
        assert_eq!(query_i64(&spec_conn, "SELECT count(*) FROM spec_only"), 1);
        assert!(spec_conn.prepare("SELECT * FROM live_future2").is_err());
        assert!(observer.prepare("SELECT * FROM spec_only").is_err());

        let _ = spec_conn.abort_speculative().unwrap();
        assert!(observer.prepare("SELECT * FROM spec_only").is_err());
        let fresh = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        assert!(fresh.prepare("SELECT * FROM spec_only").is_err());
        assert_eq!(query_i64(&fresh, "SELECT count(*) FROM live_future2"), 0);
    }
}

#[test]
fn wave2_v1_rollback_to_veto_non_resurrection_multi_header_apply_and_budget_atomicity() {
    use amphora_engine::storage::versioned::memory::Source;
    use amphora_engine::storage::versioned::txn_arena::{HeaderDelta, HeaderMetadata};
    use amphora_engine::storage::versioned::version::VersionedOverlay;

    let dir = tempfile::tempdir().unwrap();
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

    // 1. R2-V1-#4: Savepoint overwrite + later read + ROLLBACK TO must never resurrect EscrowSpec
    // (both SQL path and direct VersionedOverlay + budget conservation check).
    {
        let (_db, conn) = open_versioned_sqlite(&dir.path().join("sp_veto.db"), None, None);
        conn.execute("CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL, tag TEXT)")
            .unwrap();
        conn.execute("INSERT INTO acct VALUES (1, 100, 'a')")
            .unwrap();
        let tree = query_i64(
            &conn,
            "SELECT rootpage FROM sqlite_schema WHERE type='table' AND name='acct'",
        ) as u64;
        let key1 = amphora_engine::storage::versioned::cursor::rowid_key(1);
        let storage = conn.versioned_storage().unwrap();
        let gen = storage.current_generation();
        let snap = gen.db.snapshot().unwrap();
        let mut d = amphora_engine::storage::versioned::blink::Descender::new();
        let base_rec = gen.db.get(&mut d, &snap, tree, &key1).unwrap().unwrap();
        gen.db.close_snapshot(snap);

        let spec = EscrowSpec {
            tree,
            key: key1.to_vec(),
            col_idx: 1,
            delta: -10,
            domain: IntDomain::Int8,
            min_bound: Some(0),
            max_bound: None,
            where_min: Some(10),
            where_max: None,
            max_inline_bytes: 1024,
        };
        let patched = amphora_engine::storage::versioned::escrow_bamboo::patch_record_int_column(
            &base_rec,
            1,
            |_| Ok(90),
        )
        .unwrap();
        let _ = conn.begin_speculative(None).unwrap();
        conn.execute("BEGIN").unwrap();
        assert!(conn
            .record_speculative_escrow(spec, patched, eligible)
            .unwrap());
        conn.execute("SAVEPOINT sp").unwrap();
        conn.execute("UPDATE acct SET tag = 'b' WHERE id = 1")
            .unwrap();
        assert_eq!(query_i64(&conn, "SELECT bal FROM acct WHERE id = 1"), 90);
        conn.execute("ROLLBACK TO sp").unwrap();
        conn.execute("COMMIT").unwrap();
        let commit = conn.finish_speculative().unwrap();
        assert!(
            commit.escrow_specs.is_empty(),
            "ROLLBACK TO sp must not resurrect a later-read-vetoed EscrowSpec"
        );
        assert!(
            !commit
                .ops
                .iter()
                .any(|op| matches!(op, Op::EscrowAdd { tree: t, .. } if *t == tree)),
            "ROLLBACK TO sp must emit plain Put, never Op::EscrowAdd after read veto"
        );

        // Direct overlay budget conservation across veto + rollback_to(sp) + rollback_to(sp0) + drop.
        let budget = Arc::new(Capped::new(4 * 1024 * 1024));
        let src: Arc<dyn Source> = budget.clone();
        let mut ov = VersionedOverlay::new(src, None, 1, 0, HeaderMetadata::default(), 4);
        let sp0 = ov.savepoint();
        let k = key1.to_vec();
        let spec_b = EscrowSpec {
            tree: 4,
            key: k.clone(),
            col_idx: 1,
            delta: -10,
            domain: IntDomain::Int8,
            min_bound: Some(0),
            max_bound: None,
            where_min: Some(10),
            where_max: None,
            max_inline_bytes: 1024,
        };
        assert!(ov
            .put_escrow_or_demote(spec_b, vec![0x11; 24], eligible)
            .unwrap());
        let sp = ov.savepoint();
        ov.put(4, k.clone(), vec![0x22; 24]).unwrap();
        ov.record_read_key(4, &k).unwrap();
        ov.rollback_to(sp).unwrap();
        let c = ov.into_resolved_commit();
        assert!(c.escrow_specs.is_empty());
        assert!(!c.ops.iter().any(|op| matches!(op, Op::EscrowAdd { .. })));
        assert_eq!(c.overlay.charged_bytes(), budget.held());
        drop(c);
        assert_eq!(budget.held(), 0);
        let _ = sp0;
    }

    // 2. R2-V1-#5: Coalesced multi-`HEADER_DELTA_TREE` apply_resolved batches must chain cleanly
    // without clobbering earlier deltas or regressing `schema_cookie`.
    {
        let (_db, conn) = open_versioned_sqlite(&dir.path().join("multi_hdr.db"), None, None);
        conn.execute("CREATE TABLE t0 (id INTEGER PRIMARY KEY)")
            .unwrap();
        let storage = conn.versioned_storage().unwrap();

        let _ = conn.begin_speculative(None).unwrap();
        conn.execute("PRAGMA user_version = 77").unwrap();
        let c1 = conn.finish_speculative().unwrap();
        let _ = conn.begin_speculative(None).unwrap();
        conn.execute("PRAGMA application_id = 88").unwrap();
        let c2 = conn.finish_speculative().unwrap();
        let mut combined = c1.ops;
        combined.extend(c2.ops);
        let out = storage
            .apply_resolved(&combined, CommitDurability::GroupFlusher)
            .unwrap();
        storage.wait_durable(out.ts).unwrap();
        let hdr = storage.header_metadata();
        assert_eq!(hdr.user_version, 77);
        assert_eq!(hdr.application_id, 88);

        let cookie_before = storage.schema_cookie();
        let _ = conn.begin_speculative(None).unwrap();
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
            .unwrap();
        let c3 = conn.finish_speculative().unwrap();
        let _ = conn.begin_speculative(None).unwrap();
        conn.execute("PRAGMA user_version = 99").unwrap();
        let c4 = conn.finish_speculative().unwrap();
        let mut combined2 = c3.ops;
        combined2.extend(c4.ops);
        let out2 = storage
            .apply_resolved(&combined2, CommitDurability::GroupFlusher)
            .unwrap();
        storage.wait_durable(out2.ts).unwrap();
        let hdr2 = storage.header_metadata();
        assert!(hdr2.schema_cookie > cookie_before);
        assert_eq!(hdr2.user_version, 99);
        assert_eq!(hdr2.application_id, 88);
    }

    // 3. V1 P3: Atomic charge-before-mutate on `put_escrow_or_demote` demotion OOM + bounded
    // `SpeculativeCursor` windowing under a tight `Capped` budget.
    {
        let budget = Arc::new(Capped::new(1024));
        let src: Arc<dyn Source> = budget.clone();
        let mut ov = VersionedOverlay::new(src, None, 1, 0, HeaderMetadata::default(), 4);
        let key1 = vec![0, 0, 0, 0, 0, 0, 0, 1];
        let spec1 = EscrowSpec {
            tree: 4,
            key: key1,
            col_idx: 1,
            delta: 5,
            domain: IntDomain::Int8,
            min_bound: None,
            max_bound: None,
            where_min: None,
            where_max: None,
            max_inline_bytes: 1024,
        };
        assert!(ov
            .put_escrow_or_demote(spec1.clone(), vec![1; 32], eligible)
            .unwrap());
        let held_before = budget.held();
        let mut ineligible = eligible;
        ineligible.has_returning = true;
        // Oversized resolved value forces MemoryBudget refusal in demotion path: must NOT mutate
        // `read_keys`, `escrow_specs`, or `budget.held()`.
        let err = ov.put_escrow_or_demote(spec1, vec![2; 4096], ineligible);
        assert!(matches!(err, Err(LimboError::MemoryBudget(_))));
        assert_eq!(budget.held(), held_before);
        let c = ov.into_resolved_commit();
        assert_eq!(c.escrow_specs.len(), 1);
        assert!(c.read_set.read_keys.is_empty());
        drop(c);
        assert_eq!(budget.held(), 0);
        let _ = HeaderDelta::default();
    }

    // Multi-page forward & backward speculative cursor scan through PAGE_SIZE-bounded windows.
    {
        let budget = Arc::new(Capped::new(16 * 1024 * 1024));
        let (_db, conn) =
            open_versioned_sqlite(&dir.path().join("spec_window.db"), Some(budget), None);
        conn.execute("CREATE TABLE big (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        let _ = conn.begin_speculative(None).unwrap();
        let pad = "x".repeat(400);
        conn.execute("BEGIN").unwrap();
        for i in 1..=60 {
            conn.execute(format!("INSERT INTO big VALUES ({i}, '{pad}-{i}')"))
                .unwrap();
        }
        conn.execute("COMMIT").unwrap();
        assert_eq!(query_i64(&conn, "SELECT COUNT(*) FROM big"), 60);
        assert_eq!(
            query_i64(&conn, "SELECT id FROM big ORDER BY id DESC LIMIT 1"),
            60
        );
        assert_eq!(
            query_rows(&conn, "SELECT id FROM big ORDER BY id DESC").len(),
            60
        );
        let _ = conn.abort_speculative().unwrap();
    }
}

#[test]
fn wave2_v2_skipping_copies_escrow_schema_gen_and_isolated_hostile_snapshots() {
    use amphora_engine::skipping::{set_skipping, skipping_counts, SkipKind};
    use amphora_engine::storage::versioned::columns_sql::Rebuy;
    use amphora_engine::storage::versioned::cursor::rowid_key;
    use amphora_engine::storage::versioned::escrow_bamboo::EscrowDelta;
    use std::hash::Hasher;

    let dir = tempfile::tempdir().unwrap();

    // 1. R2-V2-#1: SkipRegistry (ZoneMaps + Cracking) across `install_snapshot` AND `apply_resolved`.
    {
        let make_snap = |name: &str, extra: bool| -> Vec<u8> {
            let (_db, c) = open_versioned_sqlite(&dir.path().join(name), None, None);
            c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
                .unwrap();
            if extra {
                c.execute("CREATE TABLE extra_tbl (id INTEGER PRIMARY KEY)")
                    .unwrap();
            }
            c.execute("BEGIN").unwrap();
            for i in 1..=100i64 {
                c.execute(format!("INSERT INTO t VALUES ({i}, {})", 5000 + i))
                    .unwrap();
            }
            c.execute("COMMIT").unwrap();
            let mut out = Vec::new();
            c.versioned_storage()
                .unwrap()
                .write_snapshot(&mut out)
                .unwrap();
            out
        };
        let snap_eq = make_snap("skip_eq.db", false);
        let snap_diff = make_snap("skip_diff.db", true);

        for (label, kind, snap) in [
            ("zm_eq", SkipKind::ZoneMaps, &snap_eq),
            ("cr_eq", SkipKind::Cracking, &snap_eq),
            ("zm_diff", SkipKind::ZoneMaps, &snap_diff),
        ] {
            let (live_db, conn) =
                open_versioned_sqlite(&dir.path().join(format!("skip_{label}.db")), None, None);
            conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
                .unwrap();
            conn.execute("BEGIN").unwrap();
            for i in 1..=100i64 {
                conn.execute(format!("INSERT INTO t VALUES ({i}, {i})"))
                    .unwrap();
            }
            conn.execute("COMMIT").unwrap();
            set_skipping(&conn, "t", "v", Some(kind)).unwrap();
            assert_eq!(query_i64(&conn, "SELECT COUNT(*) FROM t WHERE v = 50"), 1);
            assert!(skipping_counts(&conn, "t").unwrap().consulted > 0);

            let storage = conn.versioned_storage().unwrap();
            storage.install_snapshot(&snap[..], None, None).unwrap();
            assert_eq!(query_i64(&conn, "SELECT COUNT(*) FROM t WHERE v = 5050"), 1);
            assert_eq!(
                query_i64(&conn, "SELECT COUNT(*) FROM t WHERE v >= 5001"),
                100
            );
            let fresh = live_db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            assert_eq!(
                query_i64(&fresh, "SELECT COUNT(*) FROM t WHERE v = 5050"),
                1
            );
            assert_eq!(
                query_i64(&fresh, "SELECT COUNT(*) FROM t WHERE v >= 5001"),
                100
            );

            // Rebuild on gen-1, then mutate via `Storage::apply_resolved` (bypasses VDBE hooks):
            // skipping must invalidate so new out-of-range row is immediately visible!
            set_skipping(&fresh, "t", "v", Some(kind)).unwrap();
            assert_eq!(
                query_i64(&fresh, "SELECT COUNT(*) FROM t WHERE v = 5050"),
                1
            );
            let _ = fresh.begin_speculative(None).unwrap();
            fresh.execute("INSERT INTO t VALUES (999, 99999)").unwrap();
            let c_apply = fresh.finish_speculative().unwrap();
            let out = storage
                .apply_resolved(&c_apply.ops, CommitDurability::GroupFlusher)
                .unwrap();
            storage.wait_durable(out.ts).unwrap();
            assert_eq!(
                query_i64(&fresh, "SELECT COUNT(*) FROM t WHERE v = 99999"),
                1
            );
        }
    }

    // 2. R2-V2-#2: Per-Generation `Copies` isolation across `install_snapshot` + Rebuy propagation.
    {
        let make_col_snap = |name: &str, offset: i64| -> Vec<u8> {
            let (_db, c) = open_versioned_sqlite(&dir.path().join(name), None, None);
            c.execute("CREATE TABLE col_tbl (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, v INTEGER NOT NULL, pad TEXT) COLUMNAR").unwrap();
            c.execute("BEGIN").unwrap();
            for i in 1..=2000i64 {
                c.execute(format!(
                    "INSERT INTO col_tbl VALUES ({i}, {i}, {}, 'p_{}')",
                    offset + i,
                    i % 25
                ))
                .unwrap();
            }
            c.execute("COMMIT").unwrap();
            let mut out = Vec::new();
            c.versioned_storage()
                .unwrap()
                .write_snapshot(&mut out)
                .unwrap();
            out
        };
        let snap1 = make_col_snap("col_g1.db", 0);
        let snap2 = make_col_snap("col_g2.db", 10_000);
        const SUM_G1: i64 = 40_200;
        const SUM_G2: i64 = 2_050_200;
        let sql = "SELECT SUM(v) FROM col_tbl WHERE k BETWEEN 100 AND 300";

        let (live_db, old_tx) = open_versioned_sqlite(&dir.path().join("col_live.db"), None, None);
        let storage = old_tx.versioned_storage().unwrap();
        storage.set_copy_rebuy(Rebuy::Rent);
        storage.install_snapshot(&snap1[..], None, None).unwrap();

        old_tx.execute("BEGIN").unwrap();
        assert_eq!(query_i64(&old_tx, "SELECT COUNT(*) FROM col_tbl"), 2000);
        storage.install_snapshot(&snap2[..], None, None).unwrap();

        // Pre-swap txn populates gen-1's isolated `Copies` AFTER gen-2 is installed.
        for _ in 0..5 {
            assert_eq!(query_i64(&old_tx, sql), SUM_G1);
        }
        old_tx.execute("ROLLBACK").unwrap();

        // Fresh gen-2 connection must see gen-2 data AND subsequent gen-2 inserts!
        let fresh = live_db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        for _ in 0..4 {
            assert_eq!(query_i64(&fresh, sql), SUM_G2);
        }
        fresh
            .execute("INSERT INTO col_tbl VALUES (99999, 200, 1000000, 'new_g2')")
            .unwrap();
        assert_eq!(query_i64(&fresh, sql), SUM_G2 + 1_000_000);
    }

    // 3. R2-V2-#3: Active pre-swap gen-0 txn sees exact escrow deltas across point, scan, and IN batch.
    {
        let snap2 = {
            let (_db, c) = open_versioned_sqlite(&dir.path().join("esc_s2.db"), None, None);
            c.execute("CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)")
                .unwrap();
            c.execute("INSERT INTO acct VALUES (1, 999), (2, 888)")
                .unwrap();
            let mut out = Vec::new();
            c.versioned_storage()
                .unwrap()
                .write_snapshot(&mut out)
                .unwrap();
            out
        };
        let (live_db, setup) = open_versioned_sqlite(&dir.path().join("esc_live.db"), None, None);
        setup
            .execute("CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)")
            .unwrap();
        setup
            .execute("INSERT INTO acct VALUES (1, 10), (2, 20)")
            .unwrap();
        let acct_tree = query_i64(
            &setup,
            "SELECT rootpage FROM sqlite_schema WHERE type='table' AND name='acct'",
        ) as u64;
        let storage = setup.versioned_storage().unwrap();
        let gen0 = storage.current_generation();
        let key1 = rowid_key(1);
        gen0.db.v.enable_escrow(16).unwrap();
        gen0.db
            .v
            .register_escrow_column(acct_tree, &key1, 1, IntDomain::Int8, Some(10))
            .unwrap();
        {
            let mut txn = gen0.db.begin().unwrap();
            gen0.db
                .v
                .escrow_add(
                    &mut txn,
                    acct_tree,
                    &key1,
                    1,
                    EscrowDelta {
                        delta: 50,
                        min_bound: None,
                        max_bound: None,
                        where_min: None,
                        where_max: None,
                    },
                )
                .unwrap();
            let mut d = amphora_engine::storage::versioned::blink::Descender::new();
            gen0.db.commit(txn, &mut d, gen0.db.lane(), true).unwrap();
        }
        let reader = live_db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        reader.execute("BEGIN").unwrap();
        assert_eq!(query_i64(&reader, "SELECT bal FROM acct WHERE id = 1"), 60);
        storage.install_snapshot(&snap2[..], None, None).unwrap();

        assert_eq!(query_i64(&reader, "SELECT bal FROM acct WHERE id = 1"), 60);
        let scan_vals: Vec<i64> = query_rows(&reader, "SELECT bal FROM acct ORDER BY id")
            .into_iter()
            .map(|r| match r[0] {
                Value::Numeric(amphora_engine::Numeric::Integer(n)) => n,
                ref other => panic!("unexpected {other:?}"),
            })
            .collect();
        let batch_vals: Vec<i64> = query_rows(
            &reader,
            "SELECT bal FROM acct WHERE id IN (1, 2) ORDER BY id",
        )
        .into_iter()
        .map(|r| match r[0] {
            Value::Numeric(amphora_engine::Numeric::Integer(n)) => n,
            ref other => panic!("unexpected {other:?}"),
        })
        .collect();
        assert_eq!(scan_vals, vec![60, 20]);
        assert_eq!(batch_vals, vec![60, 20]);
        reader.execute("ROLLBACK").unwrap();
    }

    // 4. R2-V2-#4: Pre-swap gen-0 DDL commit with higher cookie never overwrites lower-cookie gen-1 schema.
    {
        let snap1 = {
            let (_db, c) = open_versioned_sqlite(&dir.path().join("sg_s1.db"), None, None);
            c.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            c.execute("INSERT INTO kv VALUES (1, 'gen1-ok')").unwrap();
            let mut out = Vec::new();
            c.versioned_storage()
                .unwrap()
                .write_snapshot(&mut out)
                .unwrap();
            out
        };
        let (live_db, old_writer) =
            open_versioned_sqlite(&dir.path().join("sg_live.db"), None, None);
        for i in 1..=4 {
            old_writer
                .execute(format!("CREATE TABLE old_t{i} (id INTEGER PRIMARY KEY)"))
                .unwrap();
        }
        old_writer.execute("BEGIN").unwrap();
        old_writer
            .execute("CREATE TABLE old_t5 (id INTEGER PRIMARY KEY)")
            .unwrap();

        let storage = old_writer.versioned_storage().unwrap();
        storage.install_snapshot(&snap1[..], None, None).unwrap();
        let gen1_conn = live_db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        assert_eq!(query_i64(&gen1_conn, "SELECT COUNT(*) FROM kv"), 1);

        // Stale gen-0 DDL commits with cookie 5 > gen-1's cookie 1.
        old_writer.execute("COMMIT").unwrap();

        let fresh = live_db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        assert_eq!(
            query_text(&fresh, "SELECT v FROM kv WHERE k = 1"),
            "gen1-ok"
        );
        assert!(fresh.prepare("SELECT * FROM old_t5").is_err());
        gen1_conn.maybe_update_schema();
        assert_eq!(
            query_text(&gen1_conn, "SELECT v FROM kv WHERE k = 1"),
            "gen1-ok"
        );
    }

    // 5. R2-V2-#5: Each hostile `SNAP_FRAME_TREE_META` defect tested in complete isolation, plus
    // positive control proving post-DROP-INDEX snapshots still install cleanly.
    {
        let (_src_db, src_conn) = open_versioned_sqlite(&dir.path().join("h_src.db"), None, None);
        src_conn
            .execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        src_conn.execute("CREATE INDEX idx_kv_v ON kv(v)").unwrap();
        src_conn
            .execute("INSERT INTO kv VALUES (1, 'one'), (2, 'two')")
            .unwrap();
        // Positive control: DROP INDEX while retaining comparator in `db.orders`, then stream!
        src_conn.execute("DROP INDEX idx_kv_v").unwrap();
        let mut post_drop_snap = Vec::new();
        src_conn
            .versioned_storage()
            .unwrap()
            .write_snapshot(&mut post_drop_snap)
            .unwrap();
        let (_ok_db, ok_conn) = open_versioned_sqlite(&dir.path().join("h_ok.db"), None, None);
        ok_conn
            .versioned_storage()
            .unwrap()
            .install_snapshot(&post_drop_snap[..], None, None)
            .unwrap();
        assert_eq!(query_i64(&ok_conn, "SELECT COUNT(*) FROM kv"), 2);

        let src_storage = src_conn.versioned_storage().unwrap();
        let src_gen = src_storage.current_generation();
        let header = src_storage.header_metadata();
        let snap = src_gen.db.snapshot().unwrap();
        let mut d = amphora_engine::storage::versioned::blink::Descender::new();
        let k1 = rowid_key(1);
        let schema_row = src_gen.db.get(&mut d, &snap, 1, &k1).unwrap().unwrap();
        src_gen.db.close_snapshot(snap);

        let write_frame =
            |out: &mut Vec<u8>, hash: &mut twox_hash::XxHash3_64, kind: u8, payload: &[u8]| {
                if kind != 3 {
                    hash.write(&[kind]);
                    hash.write(payload);
                }
                let mut fhdr = [0u8; 16];
                fhdr[0] = kind;
                fhdr[1] = 0;
                fhdr[4..8].copy_from_slice(&(payload.len() as u32).to_le_bytes());
                fhdr[8..12].copy_from_slice(&(payload.len() as u32).to_le_bytes());
                let mut crc = crc32c::crc32c(&fhdr[..12]);
                crc = crc32c::crc32c_append(crc, payload);
                fhdr[12..16].copy_from_slice(&crc.to_le_bytes());
                out.extend_from_slice(&fhdr);
                out.extend_from_slice(payload);
            };
        let encode_meta = |tree_id: u64, exists: u8, byte_order: u8, order: &[u8]| -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&tree_id.to_le_bytes());
            b.push(exists);
            b.push(byte_order);
            b.extend_from_slice(&(order.len() as u32).to_le_bytes());
            b.extend_from_slice(order);
            b
        };
        let encode_rows = |tree_id: u64, rows: &[(&[u8], &[u8])]| -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&tree_id.to_le_bytes());
            b.extend_from_slice(&(rows.len() as u32).to_le_bytes());
            for (k, v) in rows {
                b.extend_from_slice(&(k.len() as u32).to_le_bytes());
                b.extend_from_slice(k);
                b.extend_from_slice(&(v.len() as u32).to_le_bytes());
                b.extend_from_slice(v);
            }
            b
        };
        let build_hostile =
            |t0: (u8, u8, &[u8], bool), t1_order: &[u8], t2_order: &[u8]| -> Vec<u8> {
                let encoded_hdr = header.encode_full();
                let mut hdr = Vec::new();
                hdr.extend_from_slice(SNAPSHOT_V2_MAGIC);
                hdr.extend_from_slice(&0u32.to_le_bytes());
                hdr.extend_from_slice(&10u64.to_le_bytes());
                hdr.extend_from_slice(&(encoded_hdr.len() as u32).to_le_bytes());
                hdr.extend_from_slice(&encoded_hdr);
                hdr.extend_from_slice(&4u64.to_le_bytes());
                let crc = crc32c::crc32c(&hdr);
                hdr.extend_from_slice(&crc.to_le_bytes());
                let mut stream = Vec::new();
                let mut hash = twox_hash::XxHash3_64::with_seed(0);
                hash.write(&hdr);
                stream.extend_from_slice(&hdr);
                write_frame(&mut stream, &mut hash, 1, &encode_meta(0, t0.0, t0.1, t0.2));
                let mut trees = 2u64;
                let mut rows = 1u64;
                if t0.3 {
                    trees += 1;
                    rows += 1;
                    write_frame(
                        &mut stream,
                        &mut hash,
                        2,
                        &encode_rows(0, &[(&k1, b"ghost-tree-0")]),
                    );
                }
                write_frame(&mut stream, &mut hash, 1, &encode_meta(1, 1, 1, t1_order));
                write_frame(
                    &mut stream,
                    &mut hash,
                    2,
                    &encode_rows(1, &[(&k1, &schema_row)]),
                );
                write_frame(&mut stream, &mut hash, 1, &encode_meta(2, 1, 1, t2_order));
                write_frame(&mut stream, &mut hash, 1, &encode_meta(3, 0, 0, &[]));
                let digest = hash.finish();
                let mut end = Vec::new();
                end.extend_from_slice(&trees.to_le_bytes());
                end.extend_from_slice(&rows.to_le_bytes());
                end.extend_from_slice(&digest.to_le_bytes());
                write_frame(&mut stream, &mut hash, 3, &end);
                stream
            };

        let cases: [(&str, Vec<u8>); 6] = [
            ("tree0_exists", build_hostile((1, 1, &[], true), &[], &[])),
            (
                "nonexistent_order",
                build_hostile((0, 0, b"GARBAGE", false), &[], &[]),
            ),
            (
                "tree1_custom_order",
                build_hostile((0, 0, &[], false), b"ORD1", &[]),
            ),
            (
                "tree2_custom_order",
                build_hostile((0, 0, &[], false), &[], b"ORD2"),
            ),
            (
                "bad_exists_flag",
                build_hostile((2, 0, &[], false), &[], &[]),
            ),
            (
                "bad_order_flag",
                build_hostile((0, 2, &[], false), &[], &[]),
            ),
        ];
        for (name, bytes) in cases {
            let (_dst_db, dst_conn) =
                open_versioned_sqlite(&dir.path().join(format!("h_{name}.db")), None, None);
            let res =
                dst_conn
                    .versioned_storage()
                    .unwrap()
                    .install_snapshot(&bytes[..], None, None);
            assert!(
                matches!(res, Err(LimboError::Corrupt(_))),
                "hostile snapshot variant `{name}` must fail with Corrupt, got {res:?}"
            );
        }
    }
}

#[test]
fn r3_begin_speculative_syncs_schema_after_apply_resolved_and_equal_cookie_snapshot() {
    let dir = tempfile::tempdir().unwrap();

    // 1A: `apply_resolved(CREATE TABLE)` -> immediate `begin_speculative(None)` + chained overlay.
    {
        let (_db, spec_conn) = open_versioned_sqlite(&dir.path().join("r3_1a.db"), None, None);
        let _ = spec_conn.begin_speculative(None).unwrap();
        spec_conn
            .execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        let c1 = spec_conn.finish_speculative().unwrap();

        let storage = spec_conn.versioned_storage().unwrap();
        let out = storage
            .apply_resolved(&c1.ops, CommitDurability::GroupFlusher)
            .unwrap();
        storage.wait_durable(out.ts).unwrap();

        let _ = spec_conn.begin_speculative(None).unwrap();
        spec_conn
            .execute("INSERT INTO t1 VALUES (1, 42)")
            .expect("INSERT INTO t1 immediately after apply_resolved(CREATE TABLE) must succeed");
        assert_eq!(query_i64(&spec_conn, "SELECT v FROM t1 WHERE id = 1"), 42);
        let c2 = spec_conn.finish_speculative().unwrap();

        // Chained speculative overlay over `c2.overlay` also sees `t1` and `c2`'s staged row.
        let _ = spec_conn
            .begin_speculative(Some(Arc::clone(&c2.overlay)))
            .unwrap();
        spec_conn
            .execute("INSERT INTO t1 VALUES (2, 84)")
            .expect("chained speculative INSERT after apply_resolved(DDL) must succeed");
        assert_eq!(query_i64(&spec_conn, "SELECT SUM(v) FROM t1"), 126);
        let c3 = spec_conn.finish_speculative().unwrap();

        let out2 = storage
            .apply_resolved(&c2.ops, CommitDurability::GroupFlusher)
            .unwrap();
        storage.wait_durable(out2.ts).unwrap();
        let out3 = storage
            .apply_resolved(&c3.ops, CommitDurability::GroupFlusher)
            .unwrap();
        storage.wait_durable(out3.ts).unwrap();
        assert_eq!(query_i64(&spec_conn, "SELECT SUM(v) FROM t1"), 126);
    }

    // 1B: `apply_resolved(CREATE INDEX)` -> immediate `begin_speculative(None)` maintains index.
    {
        let (db, spec_conn) = open_versioned_sqlite(&dir.path().join("r3_1b.db"), None, None);
        spec_conn
            .execute("CREATE TABLE t0 (id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        let _ = spec_conn.begin_speculative(None).unwrap();
        spec_conn.execute("CREATE INDEX idx_t0_v ON t0(v)").unwrap();
        let c1 = spec_conn.finish_speculative().unwrap();

        let storage = spec_conn.versioned_storage().unwrap();
        let out = storage
            .apply_resolved(&c1.ops, CommitDurability::GroupFlusher)
            .unwrap();
        storage.wait_durable(out.ts).unwrap();

        let _ = spec_conn.begin_speculative(None).unwrap();
        spec_conn
            .execute("INSERT INTO t0 VALUES (1, 100)")
            .expect("INSERT INTO t0 after apply_resolved(CREATE INDEX) must succeed");
        let c2 = spec_conn.finish_speculative().unwrap();
        let out2 = storage
            .apply_resolved(&c2.ops, CommitDurability::GroupFlusher)
            .unwrap();
        storage.wait_durable(out2.ts).unwrap();

        let fresh = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        assert_eq!(
            query_i64(
                &fresh,
                "SELECT COUNT(*) FROM t0 INDEXED BY idx_t0_v WHERE v = 100"
            ),
            1
        );
    }

    // 1C: Equal-cookie `install_snapshot` (`old_t` -> `snap_t`, cookie=1) -> `begin_speculative`.
    {
        let snap1 = {
            let (_db, c) = open_versioned_sqlite(&dir.path().join("r3_1c_snap.db"), None, None);
            c.execute("CREATE TABLE snap_t (id INTEGER PRIMARY KEY, v INTEGER)")
                .unwrap();
            c.execute("INSERT INTO snap_t VALUES (1, 777)").unwrap();
            let mut out = Vec::new();
            c.versioned_storage()
                .unwrap()
                .write_snapshot(&mut out)
                .unwrap();
            out
        };
        let (_db, conn) = open_versioned_sqlite(&dir.path().join("r3_1c_live.db"), None, None);
        conn.execute("CREATE TABLE old_t (id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        let storage = conn.versioned_storage().unwrap();
        storage.install_snapshot(&snap1[..], None, None).unwrap();

        let _ = conn.begin_speculative(None).unwrap();
        assert_eq!(query_i64(&conn, "SELECT v FROM snap_t WHERE id = 1"), 777);
        let old_res = conn.prepare("SELECT v FROM old_t WHERE id = 1");
        assert!(
            matches!(old_res, Err(LimboError::ParseError(_))),
            "deleted old_t must fail ParseError in speculative mode, got {:?}",
            old_res.err()
        );
        let _ = conn.abort_speculative().unwrap();
    }

    // 1D: Equal-cookie `install_snapshot` (`t`+`dummy` -> `t`+`idx_t_v`, cookie=2) -> `begin_speculative`.
    {
        let snap1 = {
            let (_db, c) = open_versioned_sqlite(&dir.path().join("r3_1d_snap.db"), None, None);
            c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)")
                .unwrap();
            c.execute("CREATE INDEX idx_t_v ON t(v)").unwrap();
            let mut out = Vec::new();
            c.versioned_storage()
                .unwrap()
                .write_snapshot(&mut out)
                .unwrap();
            out
        };
        let (db, conn) = open_versioned_sqlite(&dir.path().join("r3_1d_live.db"), None, None);
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        conn.execute("CREATE TABLE dummy (id INTEGER PRIMARY KEY)")
            .unwrap();
        let storage = conn.versioned_storage().unwrap();
        storage.install_snapshot(&snap1[..], None, None).unwrap();

        let _ = conn.begin_speculative(None).unwrap();
        conn.execute("INSERT INTO t VALUES (1, 42)")
            .expect("INSERT INTO t after equal-cookie snapshot swap must succeed");
        let commit = conn.finish_speculative().unwrap();
        let out = storage
            .apply_resolved(&commit.ops, CommitDurability::GroupFlusher)
            .unwrap();
        storage.wait_durable(out.ts).unwrap();

        let fresh = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        assert_eq!(query_i64(&fresh, "SELECT COUNT(*) FROM t"), 1);
        assert_eq!(
            query_i64(
                &fresh,
                "SELECT COUNT(*) FROM t INDEXED BY idx_t_v WHERE v = 42"
            ),
            1
        );
    }
}

#[test]
fn r3_with_read_only_snap_syncs_schema_across_equal_cookie_snapshot_swap() {
    let dir = tempfile::tempdir().unwrap();

    let snap1 = {
        let (_db, c) = open_versioned_sqlite(&dir.path().join("r3_2_snap.db"), None, None);
        c.execute("CREATE TABLE new_t (id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        c.execute("INSERT INTO new_t VALUES (1, 999)").unwrap();
        let mut out = Vec::new();
        c.versioned_storage()
            .unwrap()
            .write_snapshot(&mut out)
            .unwrap();
        out
    };

    // 2A: Equal-cookie `install_snapshot` (`old_t` -> `new_t`) -> `with_read_only_snap` reads `new_t`.
    {
        let (_db, conn) = open_versioned_sqlite(&dir.path().join("r3_2a_live.db"), None, None);
        conn.execute("CREATE TABLE old_t (id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO old_t VALUES (1, 111)").unwrap();
        conn.versioned_storage()
            .unwrap()
            .install_snapshot(&snap1[..], None, None)
            .unwrap();

        let v = conn
            .with_read_only_snap(|c| Ok(query_i64(c, "SELECT v FROM new_t WHERE id = 1")))
            .expect("with_read_only_snap must see new_t after equal-cookie swap");
        assert_eq!(v, 999);
    }

    // 2B: Deleted `old_t` inside `with_read_only_snap` must fail ParseError and NEVER read `new_t`.
    {
        let (_db, conn) = open_versioned_sqlite(&dir.path().join("r3_2b_live.db"), None, None);
        conn.execute("CREATE TABLE old_t (id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO old_t VALUES (1, 111)").unwrap();
        let mut pre_stmt = conn.prepare("SELECT v FROM old_t WHERE id = 1").unwrap();
        conn.versioned_storage()
            .unwrap()
            .install_snapshot(&snap1[..], None, None)
            .unwrap();

        let res = conn.with_read_only_snap(|c| {
            let mut stmt = c.prepare("SELECT v FROM old_t WHERE id = 1")?;
            stmt.run_collect_rows()
        });
        assert!(
            matches!(res, Err(LimboError::ParseError(_))),
            "deleted old_t must fail ParseError inside with_read_only_snap, got {res:?}"
        );

        // Pre-prepared statement on `old_t` must also reject instead of reading `new_t`'s rootpage.
        let pre_res = conn.with_read_only_snap(|_c| pre_stmt.run_collect_rows());
        assert!(
            matches!(pre_res, Err(LimboError::ParseError(_))),
            "pre-prepared old_t statement must reprepare and fail ParseError, got {pre_res:?}"
        );
    }

    // 2C: Attached versioned DB with equal-cookie `install_snapshot` swap inside `with_read_only_snap`.
    {
        let aux_path = dir.path().join("r3_2c_aux.db");
        let (_aux_db, aux_conn) = open_versioned_sqlite(&aux_path, None, None);
        aux_conn
            .execute("CREATE TABLE old_t (id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        aux_conn
            .execute("INSERT INTO old_t VALUES (1, 111)")
            .unwrap();

        let (_main_db, main_conn) =
            open_versioned_sqlite(&dir.path().join("r3_2c_main.db"), None, None);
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

        let aux_storage = aux_conn.versioned_storage().unwrap();
        aux_storage
            .install_snapshot(&snap1[..], None, None)
            .unwrap();

        let writes_before_swap_ro = aux_storage.publish_gate_write_count();
        let aux_new = main_conn
            .with_read_only_snap(|c| Ok(query_i64(c, "SELECT v FROM aux.new_t WHERE id = 1")))
            .expect("attached DB equal-cookie swap must expose aux.new_t in with_read_only_snap");
        assert_eq!(aux_new, 999);
        assert_eq!(
            aux_storage.publish_gate_write_count(),
            writes_before_swap_ro,
            "attached DB with_read_only_snap after equal-cookie install_snapshot must acquire ZERO publish_gate.write() locks"
        );

        let aux_old = main_conn.with_read_only_snap(|c| {
            let mut stmt = c.prepare("SELECT v FROM aux.old_t WHERE id = 1")?;
            stmt.run_collect_rows()
        });
        assert!(
            matches!(aux_old, Err(LimboError::ParseError(_))),
            "attached DB deleted aux.old_t must fail ParseError, got {aux_old:?}"
        );

        // Also prove zero `publish_gate.write()` after `apply_resolved(DDL)` on attached DB.
        let _ = aux_conn.begin_speculative(None).unwrap();
        aux_conn
            .execute("CREATE TABLE ddl_t (id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        aux_conn
            .execute("INSERT INTO ddl_t VALUES (1, 555)")
            .unwrap();
        let ddl_commit = aux_conn.finish_speculative().unwrap();
        let ddl_out = aux_storage
            .apply_resolved(&ddl_commit.ops, CommitDurability::GroupFlusher)
            .unwrap();
        aux_storage.wait_durable(ddl_out.ts).unwrap();

        let writes_before_ddl_ro = aux_storage.publish_gate_write_count();
        let aux_ddl = main_conn
            .with_read_only_snap(|c| Ok(query_i64(c, "SELECT v FROM aux.ddl_t WHERE id = 1")))
            .expect("attached DB apply_resolved(DDL) must expose aux.ddl_t in with_read_only_snap");
        assert_eq!(aux_ddl, 555);
        assert_eq!(
            aux_storage.publish_gate_write_count(),
            writes_before_ddl_ro,
            "attached DB with_read_only_snap after apply_resolved(DDL) must acquire ZERO publish_gate.write() locks"
        );

        // Concurrent wait-free proof: while a writer holds `aux_storage.at_publish(...)`
        // (`publish_gate.write()`), `main_conn.with_read_only_snap(...)` after a fresh
        // equal-cookie `install_snapshot` must complete immediately without blocking.
        aux_storage
            .install_snapshot(&snap1[..], None, None)
            .unwrap();
        let writes_before_hold = aux_storage.publish_gate_write_count();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let aux_for_writer = Arc::clone(&aux_storage);
        let writer = std::thread::spawn(move || {
            aux_for_writer.at_publish(|_| {
                entered_tx.send(()).unwrap();
                let _ = release_rx.recv();
            });
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("writer must enter aux_storage.at_publish");

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let main_for_reader = Arc::clone(&main_conn);
        let reader = std::thread::spawn(move || {
            let res = main_for_reader
                .with_read_only_snap(|c| Ok(query_i64(c, "SELECT v FROM aux.new_t WHERE id = 1")));
            let _ = done_tx.send(res);
        });
        let reader_res = done_rx.recv_timeout(std::time::Duration::from_secs(3));
        let writes_while_held = aux_storage.publish_gate_write_count();
        let _ = release_tx.send(());
        writer.join().unwrap();
        reader.join().unwrap();

        let val = reader_res
            .expect("with_read_only_snap on attached DB must NOT deadlock while publish_gate.write() is held")
            .expect("with_read_only_snap query on aux.new_t must succeed");
        assert_eq!(val, 999);
        assert_eq!(
            writes_while_held,
            writes_before_hold + 1,
            "only the background at_publish writer may increment publish_gate_write_count"
        );
    }
}

#[test]
fn r3_reparse_schema_preserves_analyze_stats_and_small_table_scan_plan() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_versioned_sqlite(&dir.path().join("r3_stats.db"), None, None);
    conn.execute("CREATE TABLE small_tbl (bid INTEGER PRIMARY KEY, bbalance INT NOT NULL)")
        .unwrap();
    conn.execute("INSERT INTO small_tbl VALUES (1, 0)").unwrap();
    conn.execute("ANALYZE").unwrap();

    let explain_has_scan = |c: &Arc<Connection>| -> bool {
        let rows = query_rows(
            c,
            "EXPLAIN QUERY PLAN SELECT bid FROM small_tbl WHERE bid = 1",
        );
        rows.iter()
            .flatten()
            .any(|v| format!("{v:?}").contains("SCAN"))
    };
    assert!(
        explain_has_scan(&conn),
        "1-row analyzed table must plan as SCAN before reparse"
    );

    // 1. `force_reparse_schema_without_publish()` must reload `sqlite_stat1` onto `fresh` instead
    //    of wiping `analyze_stats`.
    conn.force_reparse_schema_without_publish().unwrap();
    assert!(
        explain_has_scan(&conn),
        "force_reparse_schema_without_publish() must preserve analyze_stats so 1-row table stays SCAN"
    );

    // 2. `maybe_reparse_schema()` triggered by external `apply_resolved(DDL)` must preserve stats
    //    both on this connection and in shared `Database::schema` for fresh connections.
    let _ = conn.begin_speculative(None).unwrap();
    conn.execute("CREATE TABLE extra_tbl (id INTEGER PRIMARY KEY)")
        .unwrap();
    let c_ddl = conn.finish_speculative().unwrap();
    let storage = conn.versioned_storage().unwrap();
    let out = storage
        .apply_resolved(&c_ddl.ops, CommitDurability::GroupFlusher)
        .unwrap();
    storage.wait_durable(out.ts).unwrap();

    conn.maybe_reparse_schema().unwrap();
    assert!(
        explain_has_scan(&conn),
        "maybe_reparse_schema() after apply_resolved(DDL) must preserve analyze_stats"
    );
    let fresh = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    assert!(
        explain_has_scan(&fresh),
        "fresh connection adopting reparsed shared schema must keep analyze_stats"
    );
}

#[test]
fn r3_spilled_escrow_demotion_refunds_exact_heap_bytes_mid_tx() {
    use amphora_engine::storage::versioned::memory::Source;
    use amphora_engine::storage::versioned::txn_arena::HeaderMetadata;
    use amphora_engine::storage::versioned::version::VersionedOverlay;

    let key = vec![0, 0, 0, 0, 0, 0, 0, 1];
    let val = vec![0x11; 24];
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
    let make_spec = |col_idx: u16| EscrowSpec {
        tree: 4,
        key: key.clone(),
        col_idx,
        delta: 1,
        domain: IntDomain::Int8,
        min_bound: None,
        max_bound: None,
        where_min: None,
        where_max: None,
        max_inline_bytes: 1024,
    };

    // Baseline overlay holding a plain `Put(val)` + `record_read_range` (exact target live bytes).
    let base_range_bytes = {
        let b = Arc::new(Capped::new(4 * 1024 * 1024));
        let mut ov = VersionedOverlay::new(
            b.clone() as Arc<dyn Source>,
            None,
            1,
            0,
            HeaderMetadata::default(),
            4,
        );
        ov.put(4, key.clone(), val.clone()).unwrap();
        let sp = ov.savepoint();
        ov.put(4, key.clone(), vec![0x22; 24]).unwrap();
        ov.record_read_range(4, Some(&[0; 8]), Some(&[0, 0, 0, 0, 0, 0, 0, 5]))
            .unwrap();
        ov.rollback_to(sp).unwrap();
        let charged = ov.charged_bytes();
        assert_eq!(charged, b.held());
        charged
    };

    // Case A: 3 spilled `EscrowSpec`s + `put` + `record_read_range` + `rollback_to(sp)`:
    // demoting `OverlayValue::Escrow` to `Put` must refund spilled `SmallVec` heap bytes mid-tx!
    {
        let b = Arc::new(Capped::new(4 * 1024 * 1024));
        let mut ov = VersionedOverlay::new(
            b.clone() as Arc<dyn Source>,
            None,
            1,
            0,
            HeaderMetadata::default(),
            4,
        );
        for col in [1u16, 2, 3] {
            assert!(ov
                .put_escrow_or_demote(make_spec(col), val.clone(), eligible)
                .unwrap());
        }
        let before_put = ov.charged_bytes();
        let sp = ov.savepoint();
        ov.put(4, key.clone(), vec![0x22; 24]).unwrap();
        ov.record_read_range(4, Some(&[0; 8]), Some(&[0, 0, 0, 0, 0, 0, 0, 5]))
            .unwrap();
        ov.rollback_to(sp).unwrap();
        assert_eq!(ov.charged_bytes(), b.held());
        let post_rollback = ov.charged_bytes();
        let spilled_min = 3u64 * (std::mem::size_of::<usize>() as u64);
        let three_specs = 3u64 * ((key.len() + std::mem::size_of::<Option<EscrowSpec>>()) as u64);
        let range_add = (8
            + 8
            + std::mem::size_of::<amphora_engine::storage::versioned::version::SpeculativeReadRange>(
            )) as u64;
        assert!(
            post_rollback + three_specs + spilled_min <= before_put + range_add,
            "rollback_to demotion must refund spilled SmallVec bytes: before={before_put}, after={post_rollback}, specs={three_specs}, spilled_min={spilled_min}, range={range_add}"
        );
        assert!(post_rollback >= base_range_bytes);
        let mut ov2 = VersionedOverlay::new(
            Arc::new(Capped::new(4 * 1024 * 1024)) as Arc<dyn Source>,
            None,
            1,
            0,
            HeaderMetadata::default(),
            4,
        );
        for col in [1u16, 2, 3] {
            assert!(ov2
                .put_escrow_or_demote(make_spec(col), val.clone(), eligible)
                .unwrap());
        }
        let before_veto = ov2.charged_bytes();
        ov2.record_read_key(4, &key).unwrap();
        let after_veto = ov2.charged_bytes();
        let read_key_add = (key.len() + std::mem::size_of::<(u64, Vec<u8>)>()) as u64;
        assert!(
            after_veto + three_specs + spilled_min <= before_veto + read_key_add,
            "veto_escrow_for_key must refund spilled SmallVec bytes: before={before_veto}, after={after_veto}, specs={three_specs}, spilled_min={spilled_min}, rk={read_key_add}"
        );
        let sp_demote = ov2.savepoint();
        let ineligible = EscrowEligibility {
            has_returning: true,
            ..eligible
        };
        assert!(!ov2
            .put_escrow_or_demote(make_spec(4), vec![0x33; 24], ineligible)
            .unwrap());
        ov2.rollback_to(sp_demote).unwrap();
        assert_eq!(ov2.charged_bytes(), after_veto);
        drop(ov);
        assert_eq!(b.held(), 0);
    }

    // Case B: Direct `demote_put_with_read_key` over an existing spilled 3-spec `OverlayValue::Escrow`
    // must refund spilled bytes exactly once (zero underflow, zero mid-tx overcharge) and unwind cleanly.
    {
        let b = Arc::new(Capped::new(4 * 1024 * 1024));
        let mut ov = VersionedOverlay::new(
            b.clone() as Arc<dyn Source>,
            None,
            1,
            0,
            HeaderMetadata::default(),
            4,
        );
        for col in [1u16, 2, 3] {
            assert!(ov
                .put_escrow_or_demote(make_spec(col), val.clone(), eligible)
                .unwrap());
        }
        let before = ov.charged_bytes();
        let sp = ov.savepoint();
        let ineligible = EscrowEligibility {
            has_returning: true,
            ..eligible
        };
        assert!(!ov
            .put_escrow_or_demote(make_spec(4), vec![0x33; 24], ineligible)
            .unwrap());
        assert_eq!(ov.charged_bytes(), b.held());
        ov.rollback_to(sp).unwrap();
        let after = ov.charged_bytes();
        assert_eq!(after, b.held());
        let spilled_min = 3u64 * (std::mem::size_of::<usize>() as u64);
        let three_specs = 3u64 * ((key.len() + std::mem::size_of::<Option<EscrowSpec>>()) as u64);
        let read_key_add = (key.len() + std::mem::size_of::<(u64, Vec<u8>)>()) as u64;
        assert!(
            after + three_specs + spilled_min <= before + read_key_add,
            "demote_put_with_read_key + rollback_to must refund spilled SmallVec bytes: before={before}, after={after}"
        );
        drop(ov);
        assert_eq!(b.held(), 0);
    }
}

#[test]
fn r4_overlay_rollback_to_conserves_exact_bytes_for_spilled_escrow_and_shrinking_puts() {
    use amphora_engine::storage::versioned::memory::Source;
    use amphora_engine::storage::versioned::txn_arena::HeaderMetadata;
    use amphora_engine::storage::versioned::version::VersionedOverlay;

    let key = vec![0, 0, 0, 0, 0, 0, 0, 1];
    let val = vec![0x11; 24];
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
    let make_spec = |col_idx: u16| EscrowSpec {
        tree: 4,
        key: key.clone(),
        col_idx,
        delta: 1,
        domain: IntDomain::Int8,
        min_bound: None,
        max_bound: None,
        where_min: None,
        where_max: None,
        max_inline_bytes: 1024,
    };

    // Case 1A: Single spilled escrow update after savepoint + `record_read_key` + `rollback_to(sp)`
    // must match an independent oracle overlay with identical post-rollback live state to the byte.
    {
        let expected_budget = Arc::new(Capped::new(4 * 1024 * 1024));
        let mut expected_ov = VersionedOverlay::new(
            expected_budget.clone() as Arc<dyn Source>,
            None,
            1,
            0,
            HeaderMetadata::default(),
            4,
        );
        for col in [1u16, 2, 3] {
            assert!(expected_ov
                .put_escrow_or_demote(make_spec(col), val.clone(), eligible)
                .unwrap());
        }
        expected_ov.record_read_key(4, &key).unwrap();
        let expected_charged = expected_ov.charged_bytes();
        assert_eq!(expected_charged, expected_budget.held());

        let b = Arc::new(Capped::new(4 * 1024 * 1024));
        let mut ov = VersionedOverlay::new(
            b.clone() as Arc<dyn Source>,
            None,
            1,
            0,
            HeaderMetadata::default(),
            4,
        );
        for col in [1u16, 2, 3] {
            assert!(ov
                .put_escrow_or_demote(make_spec(col), val.clone(), eligible)
                .unwrap());
        }
        let sp = ov.savepoint();
        assert!(ov
            .put_escrow_or_demote(make_spec(4), val.clone(), eligible)
            .unwrap());
        ov.record_read_key(4, &key).unwrap();
        ov.rollback_to(sp).unwrap();

        assert_eq!(ov.charged_bytes(), b.held());
        assert_eq!(
            ov.charged_bytes(),
            expected_charged,
            "1A: rollback_to after spilled escrow + record_read_key must conserve exact bytes (delta == 0)"
        );
        drop(ov);
        drop(expected_ov);
        assert_eq!(b.held(), 0);
        assert_eq!(expected_budget.held(), 0);
    }

    // Case 1B: 64 KiB Put + savepoint + 130 spilled escrow updates + `record_read_key` +
    // `rollback_to(sp)` under a 512 KiB `Capped` budget must keep live bytes charged and refuse a
    // subsequent 480 KiB Put (`544 KiB > 512 KiB`).
    {
        let expected_budget = Arc::new(Capped::new(512 * 1024));
        let mut expected_ov = VersionedOverlay::new(
            expected_budget as Arc<dyn Source>,
            None,
            1,
            0,
            HeaderMetadata::default(),
            4,
        );
        expected_ov.put(5, key.clone(), vec![0xAA; 65_536]).unwrap();
        for col in [1u16, 2, 3] {
            assert!(expected_ov
                .put_escrow_or_demote(make_spec(col), val.clone(), eligible)
                .unwrap());
        }
        expected_ov.record_read_key(4, &key).unwrap();
        let expected_charged = expected_ov.charged_bytes();
        drop(expected_ov);

        let b = Arc::new(Capped::new(512 * 1024));
        let mut ov = VersionedOverlay::new(
            b.clone() as Arc<dyn Source>,
            None,
            1,
            0,
            HeaderMetadata::default(),
            4,
        );
        ov.put(5, key.clone(), vec![0xAA; 65_536]).unwrap();
        for col in [1u16, 2, 3] {
            assert!(ov
                .put_escrow_or_demote(make_spec(col), val.clone(), eligible)
                .unwrap());
        }
        let sp = ov.savepoint();
        for col in 4u16..134u16 {
            assert!(ov
                .put_escrow_or_demote(make_spec(col), val.clone(), eligible)
                .unwrap());
        }
        ov.record_read_key(4, &key).unwrap();
        ov.rollback_to(sp).unwrap();

        assert_eq!(ov.charged_bytes(), b.held());
        assert_eq!(
            ov.charged_bytes(),
            expected_charged,
            "1B: 130 spilled escrow rollbacks must conserve exact live bytes"
        );
        assert!(ov.charged_bytes() >= 65_536);
        assert!(b.held() >= 65_536);

        let overflow = ov.put(6, key.clone(), vec![0x77; 480 * 1024]);
        assert!(
            matches!(overflow, Err(LimboError::MemoryBudget(_))),
            "1B: 480 KiB Put over 64 KiB live data under 512 KiB cap must fail MemoryBudget, got {overflow:?}"
        );
        drop(ov);
        assert_eq!(b.held(), 0);
    }

    // Case 1C: Shrinking `Put(1000) -> Put(10) -> rollback_to(sp)` and
    // `Put(1000) -> Remove -> rollback_to(sp)` conserve exact bytes with 0 held on Drop.
    {
        let b = Arc::new(Capped::new(4 * 1024 * 1024));
        let mut ov = VersionedOverlay::new(
            b.clone() as Arc<dyn Source>,
            None,
            1,
            0,
            HeaderMetadata::default(),
            4,
        );
        ov.put(4, key.clone(), vec![0x42; 1000]).unwrap();
        let before = ov.charged_bytes();
        assert_eq!(before, b.held());

        let sp1 = ov.savepoint();
        ov.put(4, key.clone(), vec![0x99; 10]).unwrap();
        assert_eq!(ov.charged_bytes(), b.held());
        ov.rollback_to(sp1).unwrap();
        assert_eq!(ov.charged_bytes(), before);
        assert_eq!(b.held(), before);

        let sp2 = ov.savepoint();
        ov.remove(4, key.clone()).unwrap();
        assert_eq!(ov.charged_bytes(), b.held());
        ov.rollback_to(sp2).unwrap();
        assert_eq!(ov.charged_bytes(), before);
        assert_eq!(b.held(), before);

        drop(ov);
        assert_eq!(b.held(), 0);
    }
}

#[test]
fn r4_install_analyze_stats_guards_shared_schema_across_generations() {
    let dir = tempfile::tempdir().unwrap();

    // Build `gen-1` snapshot with equal schema cookie (2) and NO `sqlite_stat1` so
    // `SELECT id FROM t1 WHERE id = 1` plans as `SEARCH` (not `SCAN`).
    let snap1 = {
        let (_db, c) = open_versioned_sqlite(&dir.path().join("r4_stats_snap.db"), None, None);
        c.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        c.execute("CREATE TABLE t2 (id INTEGER PRIMARY KEY)")
            .unwrap();
        c.execute("INSERT INTO t1 VALUES (1, 10)").unwrap();
        let mut out = Vec::new();
        c.versioned_storage()
            .unwrap()
            .write_snapshot(&mut out)
            .unwrap();
        out
    };

    // Live DB `gen-0` has `t1` + `ANALYZE` (also schema cookie 2, WITH `sqlite_stat1` -> `SCAN`).
    let (db, old_conn) = open_versioned_sqlite(&dir.path().join("r4_stats_live.db"), None, None);
    old_conn
        .execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    old_conn.execute("INSERT INTO t1 VALUES (1, 10)").unwrap();
    old_conn.execute("ANALYZE").unwrap();

    let explain_has_scan = |c: &Arc<Connection>| -> bool {
        let rows = query_rows(c, "EXPLAIN QUERY PLAN SELECT id FROM t1 WHERE id = 1");
        rows.iter()
            .flatten()
            .any(|v| format!("{v:?}").contains("SCAN"))
    };
    assert!(
        explain_has_scan(&old_conn),
        "gen-0 1-row analyzed table must plan as SCAN"
    );

    // Pin `old_conn` on `gen-0`, install `snap1` (`gen-1`, same cookie, unanalyzed -> SEARCH),
    // advance shared `db.schema` to `gen-1`, then force-reparse `old_conn` without publishing.
    let storage = old_conn.versioned_storage().unwrap();
    old_conn
        .with_read_only_snap(|c| {
            storage.install_snapshot(&snap1[..], None, None).unwrap();
            let gen1_conn = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            assert!(
                !explain_has_scan(&gen1_conn),
                "gen-1 unanalyzed snapshot must plan as SEARCH"
            );

            // Reparsing `old_conn` on superseded `gen-0` must NOT clobber `db.schema.analyze_stats`
            // for `gen-1` even though both generations share schema_version == 2.
            c.force_reparse_schema_without_publish().unwrap();
            assert!(
                explain_has_scan(c),
                "old_conn pinned on gen-0 must retain its own gen-0 SCAN stats"
            );
            Ok(())
        })
        .unwrap();

    let fresh_gen1 = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    assert!(
        !explain_has_scan(&fresh_gen1),
        "fresh gen-1 connection must still plan as SEARCH (gen-0 reparse must not leak analyze_stats into gen-1 shared schema)"
    );
}

#[test]
fn s1b_perf_cross_generation_hoisted_guard_preserves_victim_slot_and_advances_old_watermark() {
    use amphora_engine::storage::versioned::blink::Descender;
    use amphora_engine::storage::versioned::switch::{CursorIntent, Opening, Switch};
    use amphora_engine::storage::versioned::txn_arena::HeaderDelta;
    use std::cell::RefCell;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Barrier;

    let dir = tempfile::tempdir().unwrap();

    // Part 1: Deterministic single-threaded `cursor_with_access_lazy` refresh inside `make_index`
    // (`REV-S1B-PERF-GEMINI` P1 / `repro_cross_gen_slot`).
    {
        let (db, conn) =
            open_versioned_sqlite(&dir.path().join("cross_gen_lazy_slot.db"), None, None);
        conn.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO kv VALUES (1, 'v0')").unwrap();
        let root_page = query_i64(
            &conn,
            "SELECT rootpage FROM sqlite_schema WHERE name = 'kv'",
        );

        let storage = conn.versioned_storage().unwrap();
        let gen0 = storage.current_generation();
        let mut snap_bytes = Vec::new();
        storage.write_snapshot(&mut snap_bytes).unwrap();

        conn.execute("INSERT INTO kv VALUES (2, 'v1')").unwrap();
        let gen0_before_ts = gen0.db.durable_published();
        assert!(gen0_before_ts > 0);

        let sw_a = Arc::new(Switch::new(Arc::clone(&storage)));
        assert_eq!(sw_a.db_gen(), 0);
        let pager = conn.get_pager();

        let victim_switches: RefCell<Vec<(Arc<Switch>, u64)>> = RefCell::new(Vec::new());
        let mut gen1_holder = None;
        let mut gen1_published_after = 0u64;

        let sw_a_ref = Arc::clone(&sw_a);
        let storage_ref = Arc::clone(&storage);
        let db_ref = Arc::clone(&db);
        let cursor = sw_a
            .cursor_with_access_lazy(
                root_page,
                Some(|| {
                    let (new_gen_id, _) = storage_ref
                        .install_snapshot(&snap_bytes[..], None, None)
                        .unwrap();
                    assert_eq!(new_gen_id, 1);
                    assert!(sw_a_ref.refresh_if_needed());
                    assert_eq!(sw_a_ref.db_gen(), 1);

                    let gen1 = storage_ref.current_generation();
                    assert_eq!(gen1.gen_id, 1);
                    gen1_holder = Some(Arc::clone(&gen1));

                    let conn_gen1 = db_ref
                        .connect(ConnectOpts::new().with_versioned_storage())
                        .unwrap();
                    // Pin 4 live victim readers on `gen1` at strictly increasing durable
                    // timestamps so wiping ANY single victim slot is observable via low_watermark.
                    let mut victims = Vec::new();
                    for idx in 0..4i64 {
                        let sw_v = Arc::new(Switch::new(Arc::clone(&storage_ref)));
                        assert_eq!(sw_v.db_gen(), 1);
                        let _victim_cursor = sw_v
                            .cursor_with_access(
                                root_page,
                                None,
                                pager.clone(),
                                CursorIntent::ReadOnly,
                                Opening::Autocommit,
                            )
                            .unwrap();
                        let snap_ts = gen1.db.durable_published();
                        victims.push((sw_v, snap_ts));
                        conn_gen1
                            .execute(format!(
                                "INSERT INTO kv VALUES ({}, 'gen1_{idx}')",
                                100 + idx
                            ))
                            .unwrap();
                    }
                    gen1_published_after = gen1.db.v.clock.published();
                    assert!(gen1_published_after > victims[3].1);
                    assert_eq!(gen1.db.v.clock.low_watermark(), victims[0].1);
                    *victim_switches.borrow_mut() = victims;

                    Ok(None)
                }),
                pager.clone(),
                CursorIntent::ReadOnly,
                Opening::Autocommit,
            )
            .unwrap();

        let gen1 = gen1_holder.unwrap();
        let first_victim_ts = victim_switches.borrow()[0].1;
        assert_eq!(gen1.db.v.clock.low_watermark(), first_victim_ts);

        drop(cursor);
        sw_a.finish(false).unwrap();

        // Release victims one by one: each victim's own timestamp must remain the exact
        // low_watermark until that specific victim finishes (proves zero wiped slots on gen1).
        for (idx, (sw_v, snap_ts)) in victim_switches.borrow_mut().drain(..).enumerate() {
            assert_eq!(
                gen1.db.v.clock.low_watermark(),
                snap_ts,
                "victim #{idx} slot on gen1 must stay pinned across sw_a.finish(false)"
            );
            sw_v.finish(false).unwrap();
        }
        assert!(
            gen1.db.v.clock.low_watermark() >= gen1_published_after,
            "gen1 low_watermark must advance once all victims finish"
        );

        drop(sw_a);
        let mut d = Descender::new();
        let mut txn0 = gen0.db.begin().unwrap();
        gen0.db
            .put(&mut d, &mut txn0, 1, &999_i64.to_be_bytes(), b"leak_probe")
            .unwrap();
        let gen0_after_ts = gen0.db.commit(txn0, &mut d, gen0.db.lane(), true).unwrap();
        assert!(
            gen0.db.v.clock.low_watermark() >= gen0_after_ts,
            "gen0 low_watermark must advance cleanly after sw_a finishes and drops (got {}, expected >= {})",
            gen0.db.v.clock.low_watermark(),
            gen0_after_ts
        );
    }

    // Part 2: Concurrent `Switch` refresh race across hoisted `&Generation` paths
    // (`cursor_with_access_lazy`, `effective_header_pinned`, `set_header_delta`, `make_tree`,
    // `drop_tree`, `clear`, `end_statement`, `finish`).
    {
        let (db, conn) =
            open_versioned_sqlite(&dir.path().join("cross_gen_concurrent_race.db"), None, None);
        conn.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE scratch (k INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("INSERT INTO kv VALUES (1, 'v0')").unwrap();
        let kv_root = query_i64(
            &conn,
            "SELECT rootpage FROM sqlite_schema WHERE name = 'kv'",
        );
        let scratch_root = query_i64(
            &conn,
            "SELECT rootpage FROM sqlite_schema WHERE name = 'scratch'",
        );

        let storage = conn.versioned_storage().unwrap();
        let mut snap_bytes = Vec::new();
        storage.write_snapshot(&mut snap_bytes).unwrap();
        let pager = conn.get_pager();

        let sw = Arc::new(Switch::new(Arc::clone(&storage)));
        let mut prev_gen = storage.current_generation();

        for round in 1..=12u64 {
            let (new_gen_id, _) = storage
                .install_snapshot(&snap_bytes[..], None, None)
                .unwrap();
            assert_eq!(new_gen_id, round);
            let cur_gen = storage.current_generation();
            assert_eq!(cur_gen.gen_id, round);

            // Pin a live victim reader on the newly installed generation before the race starts.
            let sw_victim = Arc::new(Switch::new(Arc::clone(&storage)));
            assert_eq!(sw_victim.db_gen(), round);
            let victim_cursor = sw_victim
                .cursor_with_access(
                    kv_root,
                    None,
                    pager.clone(),
                    CursorIntent::ReadOnly,
                    Opening::Autocommit,
                )
                .unwrap();
            let victim_snap_ts = cur_gen.db.durable_published();

            let writer_conn = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            writer_conn
                .execute(format!(
                    "INSERT INTO kv VALUES ({}, 'r{round}')",
                    1000 + round
                ))
                .unwrap();
            let cur_published_after = cur_gen.db.v.clock.published();
            assert!(cur_published_after > victim_snap_ts);
            assert_eq!(cur_gen.db.v.clock.low_watermark(), victim_snap_ts);

            // Race concurrent `sw.refresh_if_needed()` against hoisted `&Generation` operations.
            let barrier = Arc::new(Barrier::new(2));
            let stop = Arc::new(AtomicBool::new(false));
            let sw_ref = Arc::clone(&sw);
            let barrier_ref = Arc::clone(&barrier);
            let stop_ref = Arc::clone(&stop);
            let refresher = std::thread::spawn(move || {
                barrier_ref.wait();
                while !stop_ref.load(Ordering::Acquire) {
                    let _ = sw_ref.refresh_if_needed();
                    std::hint::spin_loop();
                }
            });

            barrier.wait();
            for iter in 0..16u32 {
                let c = sw
                    .cursor_with_access_lazy(
                        kv_root,
                        Some(|| Ok(None)),
                        pager.clone(),
                        CursorIntent::ReadOnly,
                        Opening::Autocommit,
                    )
                    .unwrap();
                drop(c);
                sw.finish(false).unwrap();

                let _hdr = sw.effective_header_pinned().unwrap();
                sw.finish(false).unwrap();

                sw.set_header_delta(HeaderDelta::user_version(iter as i32))
                    .unwrap();
                sw.begin_statement().unwrap();
                let tmp_tree = sw.make_tree(true).unwrap();
                sw.drop_tree(tmp_tree).unwrap();
                sw.end_statement(true).unwrap();
                sw.finish(true).unwrap();

                let _cleared = sw.clear(scratch_root, pager.clone()).unwrap();
                sw.finish(true).unwrap();
            }
            stop.store(true, Ordering::Release);
            refresher.join().unwrap();
            let _ = sw.refresh_if_needed();
            assert_eq!(sw.db_gen(), round);

            // Victim's live snapshot on `cur_gen` must NEVER be wiped.
            assert_eq!(
                cur_gen.db.v.clock.low_watermark(),
                victim_snap_ts,
                "round {round}: concurrent refresh race must not wipe cur_gen victim snapshot slot"
            );

            // Previous generation must have ZERO leaked snapshot slots.
            let mut d = Descender::new();
            let mut prev_txn = prev_gen.db.begin().unwrap();
            prev_gen
                .db
                .put(
                    &mut d,
                    &mut prev_txn,
                    1,
                    &(50_000 + round as i64).to_be_bytes(),
                    b"prev_probe",
                )
                .unwrap();
            let prev_after_ts = prev_gen
                .db
                .commit(prev_txn, &mut d, prev_gen.db.lane(), true)
                .unwrap();
            assert!(
                prev_gen.db.v.clock.low_watermark() >= prev_after_ts,
                "round {round}: previous gen low_watermark stuck at {} (< {}) due to leaked slot",
                prev_gen.db.v.clock.low_watermark(),
                prev_after_ts
            );

            drop(victim_cursor);
            sw_victim.finish(false).unwrap();
            assert!(cur_gen.db.v.clock.low_watermark() >= cur_published_after);
            prev_gen = cur_gen;
        }
    }
}

/// Regression test for `crash-112` (P0):
/// 1. A failed `Pool::allocate()` (e.g. `MemoryBudget` when every frame is latched) MUST NOT leave
///    an uninitialized page below `pool.allocated()` that causes reopen to fail with
///    `Corrupt("versioned storage: a page past the data file's end")`.
/// 2. Concurrent `Op::Made` (`apply_resolved`), `Switch::make_tree` (committed & rolled-back
///    provisional trees), `collect()` (`drain_orphaned_provisional_trees`), and `checkpoint()`
///    against a `Simulated` crash disk MUST NEVER corrupt reopen with a short `File::Data`.
#[test]
fn crash_112_failed_pool_allocate_and_provisional_tree_checkpoint_reopen() {
    use amphora_engine::storage::versioned::{
        blink::Descender, disk::File, durable::Database as VDatabase, page::PAGE_SIZE, pool::Pool,
    };
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Barrier,
    };

    // Part A: deterministic `Pool::allocate()` failure after bumping `allocated`.
    {
        let sim = Arc::new(Simulated::new(0, 1).unwrap());
        let disk: Arc<dyn Disk> = sim.clone();
        let pool = Pool::backed(2, disk.clone(), 0).unwrap();
        let (p1, p2) = (pool.allocate().unwrap(), pool.allocate().unwrap());
        pool.write(p1).unwrap()[0] = 1;
        pool.write(p2).unwrap()[0] = 2;
        assert_eq!(pool.allocated(), 2);

        let r1 = pool.read(p1).unwrap();
        let r2 = pool.read(p2).unwrap();
        assert!(matches!(pool.allocate(), Err(LimboError::MemoryBudget(_))));
        drop((r1, r2));

        assert_eq!(
            pool.allocated(),
            2,
            "failed Pool::allocate() must rewind allocated rather than leaving an uninitialized tail page"
        );
        let epoch = pool.begin_copy().unwrap();
        let pages = pool.allocated();
        pool.copy_owed(epoch, pages, &mut |page, bytes| {
            sim.write_at(File::Data, page * PAGE_SIZE as u64, bytes)
        })
        .unwrap();
        sim.sync(File::Data).unwrap();
        let reopened = Pool::backed(2, disk, pages).expect(
            "reopening pool after failed allocate + checkpoint must not fail with short data file",
        );
        assert_eq!(reopened.read(p1).unwrap()[0], 1);
        assert_eq!(reopened.read(p2).unwrap()[0], 2);
    }

    // Part B: concurrent `Op::Made`, `Switch::make_tree` (committed & aborted), `collect`, and
    // `checkpoint` over `Simulated` disk with repeated power-cut reopen verification.
    {
        use amphora_engine::CheckpointMode;
        let dir = tempfile::tempdir().unwrap();
        let sim = Arc::new(Simulated::new(0, 2).unwrap());
        let (db, setup) =
            open_versioned_sqlite(&dir.path().join("crash112.db"), None, Some(sim.clone()));
        setup
            .execute("CREATE TABLE base_t (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        let storage = setup.versioned_storage().unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Barrier::new(4));

        // Thread 1: hammers `CREATE TABLE` / `ROLLBACK` (provisional trees via `Switch::make_tree`
        // + abandoned provisional trees reclaimed by `drain_orphaned_provisional_trees`).
        let db1 = Arc::clone(&db);
        let stop1 = Arc::clone(&stop);
        let b1 = Arc::clone(&barrier);
        let t_ddl = std::thread::spawn(move || {
            let conn = db1
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            b1.wait();
            let mut n = 0u64;
            while !stop1.load(Ordering::Acquire) {
                n = n.saturating_add(1);
                let _ = conn.execute("BEGIN");
                let _ = conn.execute(format!("CREATE TABLE tmp_{n} (id INTEGER PRIMARY KEY)"));
                let _ = conn.execute("ROLLBACK");
                if n.is_multiple_of(4) {
                    let _ = conn.execute(format!("CREATE TABLE kept_{n} (id INTEGER PRIMARY KEY)"));
                    let _ = conn.execute(format!("DROP TABLE kept_{n}"));
                }
            }
        });

        // Thread 2: hammers `apply_resolved([Op::Made { tree }, Op::Dropped { tree }])`.
        let st2 = Arc::clone(&storage);
        let stop2 = Arc::clone(&stop);
        let b2 = Arc::clone(&barrier);
        let t_apply = std::thread::spawn(move || {
            b2.wait();
            let mut next_tree = 200u64;
            while !stop2.load(Ordering::Acquire) && next_tree < 450 {
                let tree = next_tree;
                next_tree += 1;
                let _ = st2.apply_resolved(
                    &[Op::Made { tree }, Op::Dropped { tree }],
                    CommitDurability::Deferred,
                );
            }
        });

        // Thread 3: hammers `collect()` (`drain_orphaned_provisional_trees`).
        let st3 = Arc::clone(&storage);
        let stop3 = Arc::clone(&stop);
        let b3 = Arc::clone(&barrier);
        let t_gc = std::thread::spawn(move || {
            b3.wait();
            let mut d = Descender::new();
            while !stop3.load(Ordering::Acquire) {
                let cur = st3.current_generation();
                let _ = cur.db.collect(&mut d);
                std::thread::yield_now();
            }
        });

        barrier.wait();
        for _ in 0..40 {
            let _ = storage.checkpoint(CheckpointMode::Passive {
                upper_bound_inclusive: None,
            });
            std::thread::yield_now();
        }
        stop.store(true, Ordering::Release);
        t_ddl.join().unwrap();
        t_apply.join().unwrap();
        t_gc.join().unwrap();

        storage
            .checkpoint(CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            })
            .unwrap();
        drop(storage);
        drop(setup);
        drop(db);

        sim.power_cut().unwrap();
        let reopened = VDatabase::open(sim, 256, 2, || Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
            .expect(
                "reopen after concurrent provisional trees + checkpoints + power cut must succeed",
            );
        let snap = reopened.snapshot().unwrap();
        let mut d = Descender::new();
        let schema_rows = reopened.scan(&mut d, &snap, 1, None, usize::MAX).unwrap();
        reopened.close_snapshot(snap);
        assert!(
            !schema_rows.is_empty(),
            "sqlite_schema must survive concurrent provisional tree checkpoints"
        );
    }
}

/// Regression test for `S1b` / `S2A-S3` (P1):
/// `Storage::apply_resolved_with_raft_index` MUST update an existing `OrderSlot` in place (rather
/// than replacing `gen.orders[tree]` with a brand-new `Arc<OrderSlot>`), so any live `VTree`
/// holding `late(old_slot)` immediately switches from fallback byte order to the real SQL index
/// comparator (`DESC`, `COLLATE NOCASE`, etc.) — both for locally-created empty index trees and
/// for split `Op::Made` + later `Op::Ordered` Raft batches.
#[test]
fn s1b_apply_resolved_initializes_existing_order_slot_in_place_for_late_comparator() {
    use amphora_engine::storage::versioned::blink::Descender;
    use amphora_engine::storage::versioned::switch::Switch;

    let dir = tempfile::tempdir().unwrap();

    // 1. Source DB: create `t`, then speculatively capture `CREATE INDEX idx_v_desc ON t(v DESC)`
    //    + 5 inserts so we capture authentic `Op::Made`, `Op::Ordered` (DESC), and `Op::Put` ops.
    let (_, src_conn) = open_versioned_sqlite(&dir.path().join("src.db"), None, None);
    src_conn
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
        .unwrap();

    let _ = src_conn.begin_speculative(None).unwrap();
    src_conn
        .execute("CREATE INDEX idx_v_desc ON t(v DESC)")
        .unwrap();
    src_conn
        .execute("INSERT INTO t VALUES (1, 10), (2, 30), (3, 20), (4, 5), (5, 40)")
        .unwrap();
    let captured = src_conn.finish_speculative().unwrap();
    let ordered_op = captured
        .ops
        .iter()
        .find_map(|op| match op {
            Op::Ordered { tree, order } => Some((*tree, order.clone())),
            _ => None,
        })
        .expect("CREATE INDEX + INSERT must emit Op::Ordered");
    let idx_tree = ordered_op.0;
    let idx_puts: Vec<(Vec<u8>, Vec<u8>)> = captured
        .ops
        .iter()
        .filter_map(|op| match op {
            Op::Put { tree, key, value } if *tree == idx_tree => Some((key.clone(), value.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(idx_puts.len(), 5, "must capture all 5 index puts");

    // Reference truth: apply the full captured commit onto a clean DB and record exact DESC keys.
    let (_, ref_conn) = open_versioned_sqlite(&dir.path().join("ref.db"), None, None);
    ref_conn
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
        .unwrap();
    let ref_storage = ref_conn.versioned_storage().unwrap();
    ref_storage
        .apply_resolved_with_raft_index(&captured.ops, CommitDurability::SyncInline, Some(1))
        .unwrap();
    let scan_keys =
        |st: &Arc<amphora_engine::storage::versioned::switch::Storage>| -> Vec<Vec<u8>> {
            let gen = st.current_generation();
            let snap = gen.db.snapshot().unwrap();
            let mut d = Descender::new();
            let rows = gen
                .db
                .scan(&mut d, &snap, idx_tree, None, usize::MAX)
                .unwrap();
            gen.db.close_snapshot(snap);
            rows.into_iter().map(|(k, _)| k).collect()
        };
    let expected_keys = scan_keys(&ref_storage);
    assert_eq!(expected_keys.len(), 5);
    // Confirm DESC order genuinely differs from raw ascending byte order (non-vacuity!).
    let mut raw_sorted = expected_keys.clone();
    raw_sorted.sort();
    assert_ne!(
        expected_keys, raw_sorted,
        "non-vacuity: DESC index keys must differ from raw ascending byte order"
    );

    // Part A: Destination DB creates `t`, then allocates `idx_tree` via `Switch::make_tree(false)`
    // (holding `late(old_slot)` in `gen.orders[idx_tree]`, unrecorded). Applying `Op::Ordered` +
    // `Op::Put` (excluding `Op::Made`, since `idx_tree` already exists!) MUST initialize `old_slot`
    // IN PLACE so `VTree`'s `late(old_slot)` sorts keys in exact DESC order (NOT raw byte order!).
    let (_dst_db, dst_conn) = open_versioned_sqlite(&dir.path().join("dst_a.db"), None, None);
    dst_conn
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
        .unwrap();
    let dst_storage = dst_conn.versioned_storage().unwrap();
    {
        let sw = Switch::new(Arc::clone(&dst_storage));
        let made_id = sw.make_tree(false).unwrap();
        assert_eq!(u64::try_from(made_id).unwrap(), idx_tree);
        sw.finish(false).unwrap();
    }
    let ops_without_made: Vec<Op> = captured
        .ops
        .iter()
        .filter(|op| !matches!(op, Op::Made { tree } if *tree == idx_tree))
        .cloned()
        .collect();
    let outcome = dst_storage
        .apply_resolved_with_raft_index(&ops_without_made, CommitDurability::SyncInline, Some(10))
        .unwrap();
    assert_eq!(outcome.raft_index, Some(10));

    assert_eq!(
        scan_keys(&dst_storage),
        expected_keys,
        "Part A: existing late(OrderSlot) index tree must sort in DESC order after apply_resolved"
    );
    let desc_vals: Vec<i64> = query_rows(&dst_conn, "SELECT v FROM t INDEXED BY idx_v_desc")
        .into_iter()
        .map(|row| match row.first() {
            Some(Value::Numeric(amphora_engine::Numeric::Integer(n))) => *n,
            other => panic!("expected integer, got {other:?}"),
        })
        .collect();
    assert_eq!(
        desc_vals,
        vec![40, 30, 20, 10, 5],
        "Part A: SQL index scan must return DESC values"
    );
    assert_eq!(
        query_text(&dst_conn, "PRAGMA integrity_check"),
        "ok",
        "Part A: PRAGMA integrity_check must pass after apply_resolved on existing late(OrderSlot)"
    );
    for expected_v in [5i64, 10, 20, 30, 40] {
        assert_eq!(
            query_i64(
                &dst_conn,
                &format!("SELECT v FROM t INDEXED BY idx_v_desc WHERE v = {expected_v}")
            ),
            expected_v,
            "Part A: DESC index seek for v={expected_v} must succeed"
        );
    }

    // Part B: Split Raft batches — Batch 1 runs `Op::Made { tree: idx_tree }` WITHOUT `Op::Ordered`,
    // Batch 2 runs `Op::Ordered { tree: idx_tree, .. }` + `Op::Put { tree: idx_tree, .. }`.
    let (_, split_conn) = open_versioned_sqlite(&dir.path().join("dst_b.db"), None, None);
    let split_storage = split_conn.versioned_storage().unwrap();
    split_storage
        .apply_resolved_with_raft_index(
            &[Op::Made { tree: idx_tree }],
            CommitDurability::SyncInline,
            Some(1),
        )
        .unwrap();
    let mut batch2 = vec![Op::Ordered {
        tree: ordered_op.0,
        order: ordered_op.1,
    }];
    for (k, v) in &idx_puts {
        batch2.push(Op::Put {
            tree: idx_tree,
            key: k.clone(),
            value: v.clone(),
        });
    }
    split_storage
        .apply_resolved_with_raft_index(&batch2, CommitDurability::SyncInline, Some(2))
        .unwrap();

    assert_eq!(
        scan_keys(&split_storage),
        expected_keys,
        "Part B: split Op::Made then Op::Ordered+Op::Put must store keys in exact DESC comparator order"
    );
}

#[test]
fn orderslot_rollback_safety_and_replicated_table_byte_order() {
    use amphora_engine::CheckpointMode;

    let dir = tempfile::tempdir().unwrap();

    let (_, asc_conn) = open_versioned_sqlite(&dir.path().join("asc.db"), None, None);
    asc_conn
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
        .unwrap();
    let _ = asc_conn.begin_speculative(None).unwrap();
    asc_conn
        .execute("CREATE INDEX idx_v_asc ON t(v ASC)")
        .unwrap();
    let cap_asc = asc_conn.finish_speculative().unwrap();
    let (idx_tree, asc_order) = cap_asc
        .ops
        .iter()
        .find_map(|op| match op {
            Op::Ordered { tree, order } => Some((*tree, order.clone())),
            _ => None,
        })
        .unwrap();

    let (_, desc_conn) = open_versioned_sqlite(&dir.path().join("desc.db"), None, None);
    desc_conn
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
        .unwrap();
    let _ = desc_conn.begin_speculative(None).unwrap();
    desc_conn
        .execute("CREATE INDEX idx_v_desc ON t(v DESC)")
        .unwrap();
    desc_conn
        .execute("INSERT INTO t VALUES (1, 10), (2, 30), (3, 20), (4, 5), (5, 40)")
        .unwrap();
    let cap_desc = desc_conn.finish_speculative().unwrap();
    let desc_order = cap_desc
        .ops
        .iter()
        .find_map(|op| match op {
            Op::Ordered { tree, order } if *tree == idx_tree => Some(order.clone()),
            _ => None,
        })
        .unwrap();

    let (_dst_db, dst_conn) = open_versioned_sqlite(&dir.path().join("dst.db"), None, None);
    dst_conn
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
        .unwrap();
    let dst_st = dst_conn.versioned_storage().unwrap();

    // 1. Replicated `Op::Made` without `Op::Ordered` keeps `byte_order = true` (B-link fast path).
    dst_st
        .apply_resolved_with_raft_index(
            &[Op::Made { tree: idx_tree }],
            CommitDurability::SyncInline,
            Some(1),
        )
        .unwrap();
    {
        let gen = dst_st.current_generation();
        assert!(!gen.db.has_recorded_order(idx_tree));
        assert!(gen.db.v.verify_tree_structure(idx_tree).is_ok());
    }

    // 2. Conflicting duplicate `Op::Ordered` in one batch is rejected cleanly.
    let dup_order_err = dst_st.apply_resolved_with_raft_index(
        &[
            Op::Ordered {
                tree: idx_tree,
                order: asc_order.clone(),
            },
            Op::Ordered {
                tree: idx_tree,
                order: desc_order,
            },
        ],
        CommitDurability::SyncInline,
        Some(2),
    );
    assert!(matches!(dup_order_err, Err(LimboError::Conflict(_))));

    // 3. Failed batch after `Op::Ordered(ASC)` rolls back completely without poisoning `idx_tree`.
    let fail_res = dst_st.apply_resolved_with_raft_index(
        &[
            Op::Ordered {
                tree: idx_tree,
                order: asc_order.clone(),
            },
            Op::Put {
                tree: 999_999,
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
        ],
        CommitDurability::SyncInline,
        Some(3),
    );
    assert!(fail_res.is_err());

    // 4. Subsequent valid DESC commit succeeds, stays ordered in memory and after checkpoint+reopen.
    let valid_desc_ops: Vec<Op> = cap_desc
        .ops
        .iter()
        .filter(|op| !matches!(op, Op::Made { tree } if *tree == idx_tree))
        .cloned()
        .collect();
    dst_st
        .apply_resolved_with_raft_index(&valid_desc_ops, CommitDurability::SyncInline, Some(4))
        .unwrap();

    // Conflicting `Op::Ordered` on an already-ordered tree must fail closed.
    let conflict_after = dst_st.apply_resolved_with_raft_index(
        &[Op::Ordered {
            tree: idx_tree,
            order: asc_order,
        }],
        CommitDurability::SyncInline,
        Some(5),
    );
    assert!(matches!(conflict_after, Err(LimboError::Conflict(_))));

    let desc_vals: Vec<i64> = query_rows(&dst_conn, "SELECT v FROM t INDEXED BY idx_v_desc")
        .into_iter()
        .map(|row| row[0].as_int().unwrap())
        .collect();
    assert_eq!(desc_vals, vec![40, 30, 20, 10, 5]);
    assert_eq!(query_text(&dst_conn, "PRAGMA integrity_check"), "ok");

    dst_st
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    drop(dst_st);
    drop(dst_conn);
    drop(_dst_db);

    let (_reopen_db, reopen_conn) = open_versioned_sqlite(&dir.path().join("dst.db"), None, None);
    let reopen_vals: Vec<i64> = query_rows(&reopen_conn, "SELECT v FROM t INDEXED BY idx_v_desc")
        .into_iter()
        .map(|row| row[0].as_int().unwrap())
        .collect();
    assert_eq!(reopen_vals, vec![40, 30, 20, 10, 5]);
    assert_eq!(
        query_i64(
            &reopen_conn,
            "SELECT v FROM t INDEXED BY idx_v_desc WHERE v = 40"
        ),
        40
    );
    assert_eq!(
        query_i64(
            &reopen_conn,
            "SELECT v FROM t INDEXED BY idx_v_desc WHERE v = 5"
        ),
        5
    );
}

#[test]
fn fast_rowid_cache_does_not_pin_retired_generations_across_snapshot_swaps() {
    let dir = tempfile::tempdir().unwrap();
    let make_snap = |name: &str, val: &str| -> Vec<u8> {
        let (_db, conn) = open_versioned_sqlite(&dir.path().join(name), None, None);
        conn.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute(format!("INSERT INTO kv VALUES (1, '{val}')"))
            .unwrap();
        let mut out = Vec::new();
        conn.versioned_storage()
            .unwrap()
            .write_snapshot(&mut out)
            .unwrap();
        out
    };
    let snap1 = make_snap("s1.db", "gen1-val");
    let snap2 = make_snap("s2.db", "gen2-val");
    let snap3 = make_snap("s3.db", "gen3-val");

    let live_path = dir.path().join("live.db");
    let (_live_db, conn) = open_versioned_sqlite(&live_path, None, None);
    let storage = conn.versioned_storage().unwrap();

    let (g1, _) = storage.install_snapshot(&snap1[..], None, None).unwrap();
    assert_eq!(g1, 1);
    let gen1_dir = dir.path().join("live.db-versioned").join("gen-1");
    assert!(gen1_dir.exists());
    let gen1_weak = Arc::downgrade(&storage.current_generation());

    let mut stmt1 = conn.prepare("SELECT v FROM kv WHERE k = 1").unwrap();
    assert_eq!(
        stmt1.run_collect_rows().unwrap()[0][0],
        Value::build_text("gen1-val")
    );
    stmt1.reset().unwrap();

    let (g2, _) = storage.install_snapshot(&snap2[..], None, None).unwrap();
    assert_eq!(g2, 2);
    assert_eq!(
        query_text(&conn, "SELECT v FROM kv WHERE k = 1"),
        "gen2-val"
    );

    let gen2_dir = dir.path().join("live.db-versioned").join("gen-2");
    let gen2_weak = Arc::downgrade(&storage.current_generation());
    let mut stmt2 = conn.prepare("SELECT v FROM kv WHERE k = 1").unwrap();
    assert_eq!(
        stmt2.run_collect_rows().unwrap()[0][0],
        Value::build_text("gen2-val")
    );
    stmt2.reset().unwrap();

    let (g3, _) = storage.install_snapshot(&snap3[..], None, None).unwrap();
    assert_eq!(g3, 3);
    assert_eq!(
        query_text(&conn, "SELECT v FROM kv WHERE k = 1"),
        "gen3-val"
    );

    // Idle prepared statements MUST NOT pin retired generations or block `gen-N/` unlink.
    assert_eq!(gen1_weak.strong_count(), 0);
    assert!(!gen1_dir.exists());
    assert_eq!(gen2_weak.strong_count(), 0);
    assert!(!gen2_dir.exists());

    // Re-executing idle statements seamlessly reads gen-3 after reprepare/cache invalidation.
    assert_eq!(
        stmt1.run_collect_rows().unwrap()[0][0],
        Value::build_text("gen3-val")
    );
    assert_eq!(
        stmt2.run_collect_rows().unwrap()[0][0],
        Value::build_text("gen3-val")
    );
}

#[test]
fn duplicate_op_made_rejects_cleanly_without_poisoning_redo_and_fresh_tree_checkpoint_safe() {
    use amphora_engine::storage::versioned::blink::Descender;
    use amphora_engine::storage::versioned::durable::Database as VDatabase;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Barrier,
    };

    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_versioned_sqlite(&dir.path().join("dup_made.db"), None, None);
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'before')").unwrap();
    let st = conn.versioned_storage().unwrap();

    let dup_res = st.apply_resolved(&[Op::Made { tree: 3 }], CommitDurability::SyncInline);
    assert!(matches!(dup_res, Err(LimboError::Conflict(_))));
    conn.execute("INSERT INTO t VALUES (2, 'after')").unwrap();
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM t"), 2);

    // Concurrent `FreshTreeSession` push/finish_and_stage under `gate.read()` + `checkpoint()`.
    let sim = Arc::new(Simulated::new(0, 2).unwrap());
    let disk: Arc<dyn Disk> = sim.clone();
    let vdb = Arc::new(
        VDatabase::open(disk.clone(), 64, 16, || {
            Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
        })
        .unwrap(),
    );
    let stop = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(Barrier::new(2));
    let vdb1 = Arc::clone(&vdb);
    let stop1 = Arc::clone(&stop);
    let b1 = Arc::clone(&barrier);
    let t_fresh = std::thread::spawn(move || {
        let mut d = Descender::new();
        b1.wait();
        for _ in 0..32u64 {
            if stop1.load(Ordering::Acquire) {
                break;
            }
            let tree = vdb1
                .make_tree(&mut d, Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
                .unwrap();
            if let Ok(mut txn) = vdb1.begin() {
                let rows: Vec<(Vec<u8>, Vec<u8>)> = (0..120u32)
                    .map(|i| (i.to_be_bytes().to_vec(), vec![b'x'; 200]))
                    .collect();
                let refs: Vec<(&[u8], &[u8])> = rows
                    .iter()
                    .map(|(k, v)| (k.as_slice(), v.as_slice()))
                    .collect();
                let _ = vdb1.build_fresh_tree(&mut d, &mut txn, tree, refs);
                let _ = vdb1.abort(txn, &mut d);
            }
            let _ = vdb1.drop_tree(&mut d, tree);
        }
    });
    barrier.wait();
    for _ in 0..64 {
        let _ = vdb.checkpoint();
        std::thread::yield_now();
    }
    stop.store(true, Ordering::Release);
    t_fresh.join().unwrap();
    let _ = vdb.checkpoint();
    drop(vdb);
    sim.power_cut().unwrap();
    let reopened = VDatabase::open(disk, 64, 16, || Box::new(|a: &[u8], b: &[u8]| a.cmp(b)));
    assert!(reopened.is_ok());
}

#[test]
fn install_snapshot_validated_rejects_and_cleans_up_or_commits_on_pass() {
    use amphora_engine::storage::versioned::blink::Descender;
    use amphora_engine::storage::versioned::switch::AppliedReadPoint;

    let dir = tempfile::tempdir().unwrap();
    let (_src_db, src_conn) = open_versioned_sqlite(&dir.path().join("src.db"), None, None);
    src_conn
        .execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)")
        .unwrap();
    src_conn
        .execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
        .unwrap();
    src_conn
        .execute("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta')")
        .unwrap();
    src_conn
        .execute("INSERT INTO notes VALUES (10, 'hello')")
        .unwrap();
    let items_tree = query_i64(
        &src_conn,
        "SELECT rootpage FROM sqlite_schema WHERE type='table' AND name='items'",
    ) as u64;
    let notes_tree = query_i64(
        &src_conn,
        "SELECT rootpage FROM sqlite_schema WHERE type='table' AND name='notes'",
    ) as u64;
    let mut snap_bytes = Vec::new();
    src_conn
        .versioned_storage()
        .unwrap()
        .write_snapshot(&mut snap_bytes)
        .unwrap();

    // Part A: real OS disk (`Files`).
    let live_path = dir.path().join("live.db");
    let (_live_db, live_conn) = open_versioned_sqlite(&live_path, None, None);
    live_conn
        .execute("CREATE TABLE live_only (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    live_conn
        .execute("INSERT INTO live_only VALUES (99, 'kept')")
        .unwrap();
    let storage = live_conn.versioned_storage().unwrap();
    let versioned_root = dir.path().join("live.db-versioned");
    let current_path = versioned_root.join("CURRENT");
    assert_eq!(storage.storage_gen(), 0);
    assert!(!current_path.exists());

    // (a) Failing `validate` callback cleans up `gen-1/` and leaves CURRENT, storage_gen, and live rows untouched.
    let reject_err = storage.install_snapshot_validated(&snap_bytes[..], None, None, |staged| {
        assert_eq!(staged.storage_gen(), 1);
        Err(LimboError::Constraint("rejected by validator".into()))
    });
    assert!(matches!(reject_err, Err(LimboError::Constraint(_))));
    assert_eq!(storage.storage_gen(), 0);
    assert!(!current_path.exists());
    assert!(!versioned_root.join("gen-1").exists());
    assert_eq!(
        query_text(&live_conn, "SELECT v FROM live_only WHERE id = 99"),
        "kept"
    );

    // (b) Passing `validate` callback inspects all tables directly on the staged on-disk Storage
    // (`1x` snapshot build, `O(page_size)` RAM) and commits CURRENT atomically.
    let ap = AppliedReadPoint {
        applied_index: 42,
        applied_term: 7,
        closed_micros: 1_000,
        mvcc_ts: 1,
        gen_id: 1,
    };
    let mut validated_schema_rows = 0usize;
    let mut validated_items = 0usize;
    let mut validated_notes = 0usize;
    let (new_gen, _meta) = storage
        .install_snapshot_validated(&snap_bytes[..], Some(ap), Some(b"marker"), |staged| {
            assert_eq!(staged.storage_gen(), 1);
            assert_eq!(staged.applied_read_point(), Some(ap));
            assert!(
                !current_path.exists(),
                "CURRENT must not publish before validate returns Ok"
            );
            let gen = staged.current_generation();
            let snap = gen.db.snapshot()?;
            let mut d = Descender::new();
            validated_schema_rows = gen.db.scan(&mut d, &snap, 1, None, usize::MAX)?.len();
            validated_items = gen
                .db
                .scan(&mut d, &snap, items_tree, None, usize::MAX)?
                .len();
            validated_notes = gen
                .db
                .scan(&mut d, &snap, notes_tree, None, usize::MAX)?
                .len();
            gen.db.close_snapshot(snap);
            // Staged generation is opened with zero background checkpointer runs.
            assert_eq!(staged.background_checkpoints(), 0);
            Ok(())
        })
        .unwrap();
    assert_eq!(new_gen, 1);
    assert_eq!(storage.storage_gen(), 1);
    assert_eq!(validated_schema_rows, 2);
    assert_eq!(validated_items, 2);
    assert_eq!(validated_notes, 1);
    assert_eq!(std::fs::read_to_string(&current_path).unwrap(), "gen-1\n");
    assert_eq!(
        query_text(&live_conn, "SELECT label FROM items WHERE id = 1"),
        "alpha"
    );
    assert_eq!(
        query_text(&live_conn, "SELECT body FROM notes WHERE id = 10"),
        "hello"
    );

    // (c) Failing second validation leaves `CURRENT` pointing at `gen-1` and cleans up `gen-2/`.
    let reject2 = storage.install_snapshot_validated(&snap_bytes[..], None, None, |staged| {
        assert_eq!(staged.storage_gen(), 2);
        Err(LimboError::Constraint("reject gen-2".into()))
    });
    assert!(matches!(reject2, Err(LimboError::Constraint(_))));
    assert_eq!(storage.storage_gen(), 1);
    assert_eq!(std::fs::read_to_string(&current_path).unwrap(), "gen-1\n");
    assert!(!versioned_root.join("gen-2").exists());
    assert_eq!(
        query_text(&live_conn, "SELECT label FROM items WHERE id = 2"),
        "beta"
    );

    // Part B: `Simulated` disk parity.
    let sim = Arc::new(Simulated::new(0, 2).unwrap());
    let (_sim_db, sim_conn) = open_versioned_sqlite(&dir.path().join("sim.db"), None, Some(sim));
    sim_conn
        .execute("CREATE TABLE sim_live (id INTEGER PRIMARY KEY)")
        .unwrap();
    sim_conn.execute("INSERT INTO sim_live VALUES (7)").unwrap();
    let sim_storage = sim_conn.versioned_storage().unwrap();
    let sim_reject =
        sim_storage.install_snapshot_validated(&snap_bytes[..], None, None, |_staged| {
            Err(LimboError::Constraint("sim reject".into()))
        });
    assert!(matches!(sim_reject, Err(LimboError::Constraint(_))));
    assert_eq!(sim_storage.storage_gen(), 0);
    assert_eq!(query_i64(&sim_conn, "SELECT id FROM sim_live"), 7);
    let (sim_gen, _) = sim_storage
        .install_snapshot_validated(&snap_bytes[..], None, None, |staged| {
            let gen = staged.current_generation();
            let snap = gen.db.snapshot()?;
            let mut d = Descender::new();
            let count = gen
                .db
                .scan(&mut d, &snap, items_tree, None, usize::MAX)?
                .len();
            gen.db.close_snapshot(snap);
            assert_eq!(count, 2);
            Ok(())
        })
        .unwrap();
    assert_eq!(sim_gen, 1);
    assert_eq!(
        query_text(&sim_conn, "SELECT label FROM items WHERE id = 2"),
        "beta"
    );
}

#[test]
fn orderslot_concurrent_stager_rollback_preserves_desc_index_order() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("orderslot_concurrent_rollback.db");
    let (db, c1) = open_versioned_sqlite(&db_path, None, None);
    let c2 = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();

    // CREATE TABLE allocates the UNIQUE(a DESC, b DESC) index tree with an unrecorded OrderSlot.
    c1.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT NOT NULL, b TEXT NOT NULL, UNIQUE(a DESC, b DESC))",
    )
    .unwrap();
    let idx_tree = query_i64(
        &c1,
        "SELECT rootpage FROM sqlite_schema WHERE type = 'index' AND tbl_name = 't'",
    ) as u64;
    let st = c1.versioned_storage().unwrap();
    assert!(!st.current_generation().db.has_recorded_order(idx_tree));

    // Both c1 and c2 concurrently stage the same unrecorded OrderSlot.
    c1.execute("BEGIN").unwrap();
    c1.execute("INSERT INTO t VALUES (1, 'k99999', 'seed-from-c1')")
        .unwrap();

    c2.execute("BEGIN").unwrap();
    let pad = "p".repeat(64);
    for i in 1..=200i64 {
        c2.execute(format!(
            "INSERT INTO t VALUES ({}, 'k{i:05}', '{pad}')",
            i + 1
        ))
        .unwrap();
    }

    // c1 rolls back while c2 is active; c2 commits cleanly.
    c1.execute("ROLLBACK").unwrap();
    c2.execute("COMMIT").unwrap();

    let c3 = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    assert_eq!(query_text(&c3, "PRAGMA integrity_check"), "ok");
    assert!(st.current_generation().db.has_recorded_order(idx_tree));
    assert!(st
        .current_generation()
        .db
        .v
        .verify_tree_structure(idx_tree)
        .is_ok());

    let observed: Vec<String> = query_rows(&c3, "SELECT a FROM t ORDER BY a DESC, b DESC")
        .into_iter()
        .map(|row| match &row[0] {
            Value::Text(t) => t.as_str().to_owned(),
            other => panic!("expected TEXT, got {other:?}"),
        })
        .collect();
    let expected: Vec<String> = (1..=200i64).rev().map(|i| format!("k{i:05}")).collect();
    assert_eq!(observed, expected);

    // Also verify savepoint rollback on a sibling unrecorded DESC index leaves OrderSlot intact.
    c1.execute(
        "CREATE TABLE t2 (id INTEGER PRIMARY KEY, a TEXT NOT NULL, b TEXT NOT NULL, UNIQUE(a DESC, b DESC))",
    )
    .unwrap();
    let idx_tree_2 = query_i64(
        &c1,
        "SELECT rootpage FROM sqlite_schema WHERE type = 'index' AND tbl_name = 't2'",
    ) as u64;
    c1.execute("BEGIN").unwrap();
    c1.execute("SAVEPOINT sp1").unwrap();
    c1.execute("INSERT INTO t2 VALUES (1, 'z1', 'p')").unwrap();
    c2.execute("BEGIN").unwrap();
    c2.execute("INSERT INTO t2 VALUES (2, 'a1', 'p')").unwrap();
    c2.execute("INSERT INTO t2 VALUES (3, 'm1', 'p')").unwrap();
    c1.execute("ROLLBACK TO sp1").unwrap();
    c1.execute("ROLLBACK").unwrap();
    c2.execute("COMMIT").unwrap();

    assert_eq!(query_text(&c3, "PRAGMA integrity_check"), "ok");
    assert!(st
        .current_generation()
        .db
        .v
        .verify_tree_structure(idx_tree_2)
        .is_ok());
    let observed_2: Vec<String> = query_rows(&c3, "SELECT a FROM t2 ORDER BY a DESC, b DESC")
        .into_iter()
        .map(|row| match &row[0] {
            Value::Text(t) => t.as_str().to_owned(),
            other => panic!("expected TEXT, got {other:?}"),
        })
        .collect();
    assert_eq!(observed_2, vec!["m1".to_owned(), "a1".to_owned()]);
}

#[test]
fn install_snapshot_validated_cleans_staged_dir_on_panic_and_retained_handle() {
    use std::panic::{catch_unwind, AssertUnwindSafe};

    let dir = tempfile::tempdir().unwrap();
    let (_src_db, src_conn) = open_versioned_sqlite(&dir.path().join("src.db"), None, None);
    src_conn
        .execute("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    src_conn
        .execute("INSERT INTO items VALUES (1, 'one')")
        .unwrap();
    let mut snap = Vec::new();
    src_conn
        .versioned_storage()
        .unwrap()
        .write_snapshot(&mut snap)
        .unwrap();

    let live_path = dir.path().join("live.db");
    let (_live_db, live_conn) = open_versioned_sqlite(&live_path, None, None);
    let storage = live_conn.versioned_storage().unwrap();
    let versioned_root = dir.path().join("live.db-versioned");

    // 1. Panic inside `validate` must unlink `gen-1/` and leave CURRENT untouched.
    let panic_res = catch_unwind(AssertUnwindSafe(|| {
        let _ = storage.install_snapshot_validated(&snap[..], None, None, |_staged| {
            panic!("boom inside validator");
        });
    }));
    assert!(panic_res.is_err());
    assert_eq!(storage.storage_gen(), 0);
    assert!(!versioned_root.join("CURRENT").exists());
    assert!(!versioned_root.join("gen-1").exists());

    // 2. Retained `Arc<Storage>` clone fails closed and defers `gen-1/` removal until clone drops.
    let mut leaked: Option<Arc<amphora_engine::storage::versioned::switch::Storage>> = None;
    let err = storage.install_snapshot_validated(&snap[..], None, None, |staged| {
        leaked = Some(Arc::clone(staged));
        Ok(())
    });
    assert!(matches!(err, Err(LimboError::InvalidArgument(_))));
    assert_eq!(storage.storage_gen(), 0);
    assert!(!versioned_root.join("CURRENT").exists());
    drop(leaked);
    assert!(!versioned_root.join("gen-1").exists());
}

#[test]
fn install_snapshot_validated_preserves_published_gen_when_sync_dir_fails_after_rename() {
    use amphora_engine::storage::versioned::disk::{File, Files};
    use std::sync::atomic::{AtomicBool, Ordering};

    struct FaultyCurrentDisk {
        inner: Arc<dyn Disk>,
        fail_sync_tmp_once: AtomicBool,
        renamed_current: AtomicBool,
        fail_sync_dir_once: AtomicBool,
    }

    impl FaultyCurrentDisk {
        fn new(inner: Arc<dyn Disk>, fail_sync_tmp: bool, fail_sync_dir: bool) -> Self {
            Self {
                inner,
                fail_sync_tmp_once: AtomicBool::new(fail_sync_tmp),
                renamed_current: AtomicBool::new(false),
                fail_sync_dir_once: AtomicBool::new(fail_sync_dir),
            }
        }
    }

    impl Disk for FaultyCurrentDisk {
        fn lanes(&self) -> usize {
            self.inner.lanes()
        }
        fn read_at(
            &self,
            file: File,
            offset: u64,
            buf: &mut [u8],
        ) -> amphora_engine::Result<usize> {
            self.inner.read_at(file, offset, buf)
        }
        fn write_at(&self, file: File, offset: u64, data: &[u8]) -> amphora_engine::Result<()> {
            self.inner.write_at(file, offset, data)
        }
        fn sync(&self, file: File) -> amphora_engine::Result<()> {
            self.inner.sync(file)
        }
        fn len(&self, file: File) -> amphora_engine::Result<u64> {
            self.inner.len(file)
        }
        fn truncate(&self, file: File, size: u64) -> amphora_engine::Result<()> {
            self.inner.truncate(file, size)
        }
        fn read_file(&self, name: &str) -> amphora_engine::Result<Option<Vec<u8>>> {
            self.inner.read_file(name)
        }
        fn write_file(&self, name: &str, bytes: &[u8]) -> amphora_engine::Result<()> {
            self.inner.write_file(name, bytes)
        }
        fn sync_file(&self, name: &str) -> amphora_engine::Result<()> {
            if name == "CURRENT.tmp" && self.fail_sync_tmp_once.swap(false, Ordering::AcqRel) {
                return Err(LimboError::InternalError(
                    "injected sync_file failure on CURRENT.tmp".into(),
                ));
            }
            self.inner.sync_file(name)
        }
        fn rename_file(&self, from: &str, to: &str) -> amphora_engine::Result<()> {
            let res = self.inner.rename_file(from, to);
            if res.is_ok() && from == "CURRENT.tmp" && to == "CURRENT" {
                self.renamed_current.store(true, Ordering::Release);
            }
            res
        }
        fn remove_file(&self, name: &str) -> amphora_engine::Result<()> {
            self.inner.remove_file(name)
        }
        fn create_dir(&self, name: &str) -> amphora_engine::Result<()> {
            self.inner.create_dir(name)
        }
        fn open_subdir(&self, name: &str, lanes: usize) -> amphora_engine::Result<Arc<dyn Disk>> {
            self.inner.open_subdir(name, lanes)
        }
        fn remove_dir_all(&self, name: &str) -> amphora_engine::Result<()> {
            self.inner.remove_dir_all(name)
        }
        fn list_entries(&self) -> amphora_engine::Result<Vec<String>> {
            self.inner.list_entries()
        }
        fn sync_dir(&self) -> amphora_engine::Result<()> {
            if self.renamed_current.load(Ordering::Acquire)
                && self.fail_sync_dir_once.swap(false, Ordering::AcqRel)
            {
                return Err(LimboError::InternalError(
                    "injected sync_dir failure after CURRENT rename".into(),
                ));
            }
            self.inner.sync_dir()
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let (_src_db, src_conn) = open_versioned_sqlite(&dir.path().join("src.db"), None, None);
    src_conn
        .execute("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT NOT NULL)")
        .unwrap();
    src_conn
        .execute("INSERT INTO items VALUES (1, 'from-snapshot'), (2, 'second-row')")
        .unwrap();
    let mut snap = Vec::new();
    src_conn
        .versioned_storage()
        .unwrap()
        .write_snapshot(&mut snap)
        .unwrap();

    // Part A: failure during `sync_file("CURRENT.tmp")` (before rename) MUST still unlink
    // `gen-1/` and `CURRENT.tmp`, leaving `CURRENT` absent and live rows intact.
    {
        let live_path = dir.path().join("live_pre_rename.db");
        let versioned_root = dir.path().join("live_pre_rename.db-versioned");
        std::fs::create_dir_all(&versioned_root).unwrap();
        let files: Arc<dyn Disk> = Arc::new(Files::open(&versioned_root, 2).unwrap());
        let faulty: Arc<dyn Disk> = Arc::new(FaultyCurrentDisk::new(files, true, false));
        let (_live_db, live_conn) = open_versioned_sqlite(&live_path, None, Some(faulty));
        live_conn
            .execute("CREATE TABLE kept (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        live_conn
            .execute("INSERT INTO kept VALUES (42, 'alive')")
            .unwrap();
        let storage = live_conn.versioned_storage().unwrap();
        let res = storage.install_snapshot_validated(&snap[..], None, None, |_| Ok(()));
        assert!(matches!(res, Err(LimboError::InternalError(_))));
        assert!(!versioned_root.join("CURRENT").exists());
        assert!(!versioned_root.join("CURRENT.tmp").exists());
        assert!(!versioned_root.join("gen-1").exists());
        assert_eq!(
            query_text(&live_conn, "SELECT v FROM kept WHERE id = 42"),
            "alive"
        );
    }

    // Part B: failure during `sync_dir()` AFTER `rename_file("CURRENT.tmp", "CURRENT")` MUST
    // preserve `gen-1/` on disk so reopening recovers all snapshot rows cleanly.
    {
        let live_path = dir.path().join("live_post_rename.db");
        let versioned_root = dir.path().join("live_post_rename.db-versioned");
        std::fs::create_dir_all(&versioned_root).unwrap();
        let files: Arc<dyn Disk> = Arc::new(Files::open(&versioned_root, 2).unwrap());
        let faulty: Arc<dyn Disk> = Arc::new(FaultyCurrentDisk::new(files, false, true));
        let (live_db, live_conn) = open_versioned_sqlite(&live_path, None, Some(faulty));
        live_conn
            .execute("CREATE TABLE live_only (id INTEGER PRIMARY KEY)")
            .unwrap();
        live_conn
            .execute("INSERT INTO live_only VALUES (9)")
            .unwrap();
        let storage = live_conn.versioned_storage().unwrap();

        let res = storage.install_snapshot_validated(&snap[..], None, None, |_| Ok(()));
        assert!(matches!(res, Err(LimboError::InternalError(_))));
        assert_eq!(
            std::fs::read_to_string(versioned_root.join("CURRENT")).unwrap(),
            "gen-1\n"
        );
        assert!(
            versioned_root.join("gen-1").exists(),
            "gen-1 must remain intact once CURRENT points to it"
        );

        drop(storage);
        drop(live_conn);
        drop(live_db);

        let (_reopen_db, reopen_conn) = open_versioned_sqlite(&live_path, None, None);
        assert_eq!(query_text(&reopen_conn, "PRAGMA integrity_check"), "ok");
        assert_eq!(
            query_text(&reopen_conn, "SELECT v FROM items WHERE id = 1"),
            "from-snapshot"
        );
        assert_eq!(
            query_text(&reopen_conn, "SELECT v FROM items WHERE id = 2"),
            "second-row"
        );
    }

    // Part C: in-process retry on the same `Storage` after a post-rename `sync_dir` failure
    // advances to `gen-2/` instead of unlinking the `CURRENT`-referenced `gen-1/`.
    {
        let live_path = dir.path().join("live_retry.db");
        let versioned_root = dir.path().join("live_retry.db-versioned");
        std::fs::create_dir_all(&versioned_root).unwrap();
        let files: Arc<dyn Disk> = Arc::new(Files::open(&versioned_root, 2).unwrap());
        let faulty: Arc<dyn Disk> = Arc::new(FaultyCurrentDisk::new(files, false, true));
        let (live_db, live_conn) = open_versioned_sqlite(&live_path, None, Some(faulty));
        let storage = live_conn.versioned_storage().unwrap();

        let first = storage.install_snapshot_validated(&snap[..], None, None, |_| Ok(()));
        assert!(matches!(first, Err(LimboError::InternalError(_))));
        assert!(versioned_root.join("gen-1").exists());

        let (retry_gen, _) = storage
            .install_snapshot_validated(&snap[..], None, None, |staged| {
                assert_eq!(staged.storage_gen(), 2);
                assert!(
                    versioned_root.join("gen-1").exists(),
                    "retry must stage into gen-2 without unlinking active CURRENT target gen-1"
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(retry_gen, 2);
        assert_eq!(
            std::fs::read_to_string(versioned_root.join("CURRENT")).unwrap(),
            "gen-2\n"
        );
        drop(storage);
        drop(live_conn);
        drop(live_db);

        let (_reopen_db, reopen_conn) = open_versioned_sqlite(&live_path, None, None);
        assert_eq!(query_text(&reopen_conn, "PRAGMA integrity_check"), "ok");
        assert_eq!(
            query_text(&reopen_conn, "SELECT v FROM items WHERE id = 2"),
            "second-row"
        );
    }
}

#[test]
fn provisional_orderslot_survives_savepoint_and_statement_rollbacks_and_same_txn_drop() {
    let dir = tempfile::tempdir().unwrap();
    let expected_desc: Vec<String> = ["k5", "k4", "k3", "k2", "k1"]
        .into_iter()
        .map(str::to_owned)
        .collect();

    for (label, use_stmt_rollback) in [("explicit_savepoint", false), ("stmt_rollback", true)] {
        let db_path = dir.path().join(format!("provisional_order_{label}.db"));
        let (db, c1) = open_versioned_sqlite(&db_path, None, None);

        c1.execute("BEGIN").unwrap();
        c1.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT NOT NULL, b TEXT NOT NULL, UNIQUE(a DESC, b DESC))",
        )
        .unwrap();

        if use_stmt_rollback {
            let err = c1.execute("INSERT INTO t VALUES (1, 'k9', 's1'), (1, 'k8', 's2')");
            assert!(
                matches!(err, Err(LimboError::Constraint(_))),
                "[{label}] expected PK conflict to trigger implicit statement rollback, got {err:?}"
            );
        } else {
            c1.execute("SAVEPOINT sp1").unwrap();
            c1.execute("INSERT INTO t VALUES (1, 'k9', 'seed')")
                .unwrap();
            c1.execute("ROLLBACK TO sp1").unwrap();
            c1.execute("RELEASE sp1").unwrap();
        }

        for i in 1..=5i64 {
            c1.execute(format!("INSERT INTO t VALUES ({}, 'k{i}', 'p')", i + 1))
                .unwrap();
        }
        c1.execute("COMMIT").unwrap();

        let idx_tree = query_i64(
            &c1,
            "SELECT rootpage FROM sqlite_schema WHERE type = 'index' AND tbl_name = 't'",
        ) as u64;
        let st = c1.versioned_storage().unwrap();
        assert!(
            st.current_generation().db.has_recorded_order(idx_tree),
            "[{label}] committed provisional DESC index must have recorded Op::Ordered"
        );
        assert!(
            st.current_generation()
                .db
                .v
                .verify_tree_structure(idx_tree)
                .is_ok(),
            "[{label}] live provisional DESC index structure must verify cleanly"
        );

        let c2 = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        assert_eq!(query_text(&c2, "PRAGMA integrity_check"), "ok");
        let live_desc: Vec<String> = query_rows(&c2, "SELECT a FROM t ORDER BY a DESC, b DESC")
            .into_iter()
            .map(|r| match &r[0] {
                Value::Text(t) => t.as_str().to_owned(),
                other => panic!("expected TEXT, got {other:?}"),
            })
            .collect();
        assert_eq!(live_desc, expected_desc);

        drop(c2);
        drop(st);
        drop(c1);
        drop(db);

        let (_db2, c3) = open_versioned_sqlite(&db_path, None, None);
        assert_eq!(query_text(&c3, "PRAGMA integrity_check"), "ok");
        let reopen_desc: Vec<String> = query_rows(&c3, "SELECT a FROM t ORDER BY a DESC, b DESC")
            .into_iter()
            .map(|r| match &r[0] {
                Value::Text(t) => t.as_str().to_owned(),
                other => panic!("expected TEXT, got {other:?}"),
            })
            .collect();
        assert_eq!(reopen_desc, expected_desc);
        assert_eq!(
            query_rows(&c3, "SELECT a FROM t WHERE a = 'k3' AND b = 'p'").len(),
            1
        );
        let dup = c3.execute("INSERT INTO t VALUES (99, 'k1', 'p')");
        assert!(
            matches!(dup, Err(LimboError::Constraint(_))),
            "[{label}] duplicate UNIQUE(a DESC, b DESC) row must be rejected after reopen, got {dup:?}"
        );
        assert_eq!(query_text(&c3, "PRAGMA integrity_check"), "ok");
    }

    // Same-transaction create + stage provisional DESC index + drop table + commit must revert
    // cleanly without leaving stale OrderSlot state.
    {
        let db_path = dir.path().join("provisional_order_same_txn_drop.db");
        let (db, c1) = open_versioned_sqlite(&db_path, None, None);
        c1.execute("BEGIN").unwrap();
        c1.execute(
            "CREATE TABLE ephemeral (id INTEGER PRIMARY KEY, a TEXT NOT NULL, UNIQUE(a DESC))",
        )
        .unwrap();
        c1.execute("INSERT INTO ephemeral VALUES (1, 'z'), (2, 'a')")
            .unwrap();
        c1.execute("DROP TABLE ephemeral").unwrap();
        c1.execute("COMMIT").unwrap();
        assert_eq!(query_text(&c1, "PRAGMA integrity_check"), "ok");
        drop(c1);
        drop(db);
        let (_db2, c2) = open_versioned_sqlite(&db_path, None, None);
        assert_eq!(query_text(&c2, "PRAGMA integrity_check"), "ok");
    }

    // Speculative capture + SAVEPOINT rollback covering first cursor open on provisional DESC
    // index must re-emit `Op::Ordered` on subsequent INSERT before `finish_speculative`.
    {
        let (_src_db, src_conn) =
            open_versioned_sqlite(&dir.path().join("spec_provisional_src.db"), None, None);
        let (_dst_db, dst_conn) =
            open_versioned_sqlite(&dir.path().join("spec_provisional_dst.db"), None, None);

        let _ = src_conn.begin_speculative(None).unwrap();
        src_conn
            .execute(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT NOT NULL, b TEXT NOT NULL, UNIQUE(a DESC, b DESC))",
            )
            .unwrap();
        src_conn.execute("SAVEPOINT sp1").unwrap();
        src_conn
            .execute("INSERT INTO t VALUES (1, 'k9', 'seed')")
            .unwrap();
        src_conn.execute("ROLLBACK TO sp1").unwrap();
        src_conn.execute("RELEASE sp1").unwrap();
        for i in 1..=5i64 {
            src_conn
                .execute(format!("INSERT INTO t VALUES ({}, 'k{i}', 'p')", i + 1))
                .unwrap();
        }
        let captured = src_conn.finish_speculative().unwrap();
        assert!(
            captured
                .ops
                .iter()
                .any(|op| matches!(op, Op::Ordered { .. })),
            "speculative ResolvedCommit must contain Op::Ordered after savepoint rollback + re-insert"
        );

        let dst_st = dst_conn.versioned_storage().unwrap();
        dst_st
            .apply_resolved(&captured.ops, CommitDurability::SyncInline)
            .unwrap();
        assert_eq!(query_text(&dst_conn, "PRAGMA integrity_check"), "ok");
        let spec_desc: Vec<String> =
            query_rows(&dst_conn, "SELECT a FROM t ORDER BY a DESC, b DESC")
                .into_iter()
                .map(|r| match &r[0] {
                    Value::Text(t) => t.as_str().to_owned(),
                    other => panic!("expected TEXT, got {other:?}"),
                })
                .collect();
        assert_eq!(spec_desc, expected_desc);
        assert_eq!(
            query_rows(&dst_conn, "SELECT a FROM t WHERE a = 'k3' AND b = 'p'").len(),
            1
        );
        let dup = dst_conn.execute("INSERT INTO t VALUES (99, 'k1', 'p')");
        assert!(matches!(dup, Err(LimboError::Constraint(_))));
    }
}

#[test]
fn speculative_write_emits_op_ordered_when_concurrent_writer_holds_staged_orderslot() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("spec_concurrent_staged_orderslot.db");
    let (db, c_norm) = open_versioned_sqlite(&db_path, None, None);

    c_norm
        .execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT NOT NULL, b TEXT NOT NULL, UNIQUE(a DESC, b DESC))",
        )
        .unwrap();

    // Concurrent normal writer holds an uncommitted staged `OrderSlot` (`recorded == false`).
    c_norm.execute("BEGIN").unwrap();
    c_norm
        .execute("INSERT INTO t VALUES (1, 'k9', 'seed')")
        .unwrap();

    let c_spec = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let _ = c_spec.begin_speculative(None).unwrap();
    for i in 1..=5i64 {
        c_spec
            .execute(format!("INSERT INTO t VALUES ({}, 'k{i}', 'p')", i + 1))
            .unwrap();
    }
    let captured = c_spec.finish_speculative().unwrap();
    assert!(
        captured
            .ops
            .iter()
            .any(|op| matches!(op, Op::Ordered { .. })),
        "speculative ResolvedCommit must emit Op::Ordered while concurrent writer holds uncommitted staged OrderSlot"
    );

    // Normal writer rolls back, reverting its staged OrderSlot (`recorded` stays false).
    c_norm.execute("ROLLBACK").unwrap();

    let st = c_norm.versioned_storage().unwrap();
    st.apply_resolved(&captured.ops, CommitDurability::SyncInline)
        .unwrap();

    let expected_desc: Vec<String> = ["k5", "k4", "k3", "k2", "k1"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    assert_eq!(query_text(&c_norm, "PRAGMA integrity_check"), "ok");
    let live_desc: Vec<String> = query_rows(&c_norm, "SELECT a FROM t ORDER BY a DESC, b DESC")
        .into_iter()
        .map(|r| match &r[0] {
            Value::Text(t) => t.as_str().to_owned(),
            other => panic!("expected TEXT, got {other:?}"),
        })
        .collect();
    assert_eq!(live_desc, expected_desc);
    assert_eq!(
        query_rows(&c_norm, "SELECT a FROM t WHERE a = 'k3' AND b = 'p'").len(),
        1
    );
    let live_dup = c_norm.execute("INSERT INTO t VALUES (99, 'k1', 'p')");
    assert!(
        matches!(live_dup, Err(LimboError::Constraint(_))),
        "live duplicate UNIQUE(a DESC, b DESC) row must be rejected, got {live_dup:?}"
    );

    drop(st);
    drop(c_spec);
    drop(c_norm);
    drop(db);

    let (_db2, c_reopen) = open_versioned_sqlite(&db_path, None, None);
    assert_eq!(query_text(&c_reopen, "PRAGMA integrity_check"), "ok");
    let reopen_desc: Vec<String> = query_rows(&c_reopen, "SELECT a FROM t ORDER BY a DESC, b DESC")
        .into_iter()
        .map(|r| match &r[0] {
            Value::Text(t) => t.as_str().to_owned(),
            other => panic!("expected TEXT, got {other:?}"),
        })
        .collect();
    assert_eq!(reopen_desc, expected_desc);
    assert_eq!(
        query_rows(&c_reopen, "SELECT a FROM t WHERE a = 'k3' AND b = 'p'").len(),
        1
    );
    let reopen_dup = c_reopen.execute("INSERT INTO t VALUES (99, 'k1', 'p')");
    assert!(
        matches!(reopen_dup, Err(LimboError::Constraint(_))),
        "reopen duplicate UNIQUE(a DESC, b DESC) row must be rejected, got {reopen_dup:?}"
    );
    assert_eq!(query_text(&c_reopen, "PRAGMA integrity_check"), "ok");
}

#[test]
fn install_snapshot_validated_propagates_current_read_error_and_advances_attempted_gen() {
    use amphora_engine::storage::versioned::disk::{File, Files};
    use std::sync::atomic::{AtomicBool, Ordering};

    struct FaultyRetryDisk {
        inner: Arc<dyn Disk>,
        renamed_current: AtomicBool,
        failed_sync_dir: AtomicBool,
        fail_next_current_read: AtomicBool,
        arm_read_error_after_sync_dir: bool,
    }

    impl FaultyRetryDisk {
        fn new(inner: Arc<dyn Disk>, arm_read_error_after_sync_dir: bool) -> Self {
            Self {
                inner,
                renamed_current: AtomicBool::new(false),
                failed_sync_dir: AtomicBool::new(false),
                fail_next_current_read: AtomicBool::new(false),
                arm_read_error_after_sync_dir,
            }
        }
    }

    impl Disk for FaultyRetryDisk {
        fn lanes(&self) -> usize {
            self.inner.lanes()
        }
        fn read_at(
            &self,
            file: File,
            offset: u64,
            buf: &mut [u8],
        ) -> amphora_engine::Result<usize> {
            self.inner.read_at(file, offset, buf)
        }
        fn write_at(&self, file: File, offset: u64, data: &[u8]) -> amphora_engine::Result<()> {
            self.inner.write_at(file, offset, data)
        }
        fn sync(&self, file: File) -> amphora_engine::Result<()> {
            self.inner.sync(file)
        }
        fn len(&self, file: File) -> amphora_engine::Result<u64> {
            self.inner.len(file)
        }
        fn truncate(&self, file: File, size: u64) -> amphora_engine::Result<()> {
            self.inner.truncate(file, size)
        }
        fn read_file(&self, name: &str) -> amphora_engine::Result<Option<Vec<u8>>> {
            if name == "CURRENT" && self.fail_next_current_read.swap(false, Ordering::AcqRel) {
                return Err(LimboError::InternalError(
                    "injected transient EIO reading CURRENT".into(),
                ));
            }
            self.inner.read_file(name)
        }
        fn write_file(&self, name: &str, bytes: &[u8]) -> amphora_engine::Result<()> {
            self.inner.write_file(name, bytes)
        }
        fn sync_file(&self, name: &str) -> amphora_engine::Result<()> {
            self.inner.sync_file(name)
        }
        fn rename_file(&self, from: &str, to: &str) -> amphora_engine::Result<()> {
            let res = self.inner.rename_file(from, to);
            if res.is_ok() && from == "CURRENT.tmp" && to == "CURRENT" {
                self.renamed_current.store(true, Ordering::Release);
            }
            res
        }
        fn remove_file(&self, name: &str) -> amphora_engine::Result<()> {
            self.inner.remove_file(name)
        }
        fn create_dir(&self, name: &str) -> amphora_engine::Result<()> {
            self.inner.create_dir(name)
        }
        fn open_subdir(&self, name: &str, lanes: usize) -> amphora_engine::Result<Arc<dyn Disk>> {
            self.inner.open_subdir(name, lanes)
        }
        fn remove_dir_all(&self, name: &str) -> amphora_engine::Result<()> {
            self.inner.remove_dir_all(name)
        }
        fn list_entries(&self) -> amphora_engine::Result<Vec<String>> {
            self.inner.list_entries()
        }
        fn sync_dir(&self) -> amphora_engine::Result<()> {
            if self.renamed_current.load(Ordering::Acquire)
                && !self.failed_sync_dir.swap(true, Ordering::AcqRel)
            {
                if self.arm_read_error_after_sync_dir {
                    self.fail_next_current_read.store(true, Ordering::Release);
                }
                return Err(LimboError::InternalError(
                    "injected EIO on sync_dir after CURRENT rename".into(),
                ));
            }
            self.inner.sync_dir()
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let (_src_db, src_conn) = open_versioned_sqlite(&dir.path().join("src.db"), None, None);
    src_conn
        .execute("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT NOT NULL)")
        .unwrap();
    src_conn
        .execute("INSERT INTO items VALUES (1, 'from-snapshot'), (2, 'second-row')")
        .unwrap();
    let mut snap = Vec::new();
    src_conn
        .versioned_storage()
        .unwrap()
        .write_snapshot(&mut snap)
        .unwrap();

    // Part A: post-rename `sync_dir` failure followed by transient `read_file("CURRENT")` EIO
    // propagates the read error without deleting `gen-1/`, and the subsequent retry stages into
    // `gen-2/` cleanly.
    {
        let live_path = dir.path().join("live_transient_read.db");
        let versioned_root = dir.path().join("live_transient_read.db-versioned");
        std::fs::create_dir_all(&versioned_root).unwrap();
        let files: Arc<dyn Disk> = Arc::new(Files::open(&versioned_root, 2).unwrap());
        let faulty: Arc<dyn Disk> = Arc::new(FaultyRetryDisk::new(files, true));
        let (live_db, live_conn) = open_versioned_sqlite(&live_path, None, Some(faulty));
        let storage = live_conn.versioned_storage().unwrap();

        let res1 = storage.install_snapshot_validated(&snap[..], None, None, |_| Ok(()));
        assert!(matches!(res1, Err(LimboError::InternalError(_))));
        assert_eq!(
            std::fs::read_to_string(versioned_root.join("CURRENT")).unwrap(),
            "gen-1\n"
        );
        assert!(versioned_root.join("gen-1").exists());

        let validator_called = AtomicBool::new(false);
        let res2 = storage.install_snapshot_validated(&snap[..], None, None, |_| {
            validator_called.store(true, Ordering::Release);
            Err(LimboError::InvalidArgument(
                "validator rejected retry".into(),
            ))
        });
        assert!(
            matches!(res2, Err(LimboError::InternalError(_))),
            "transient read_file(\"CURRENT\") error must propagate, got {res2:?}"
        );
        assert!(
            !validator_called.load(Ordering::Acquire),
            "retry must fail before staging or validating when CURRENT cannot be read"
        );
        assert_eq!(
            std::fs::read_to_string(versioned_root.join("CURRENT")).unwrap(),
            "gen-1\n"
        );
        assert!(
            versioned_root.join("gen-1").exists(),
            "gen-1 must remain intact after CURRENT read failure"
        );

        let (retry_gen, _) = storage
            .install_snapshot_validated(&snap[..], None, None, |staged| {
                assert_eq!(staged.storage_gen(), 2);
                assert!(versioned_root.join("gen-1").exists());
                Ok(())
            })
            .unwrap();
        assert_eq!(retry_gen, 2);
        assert_eq!(
            std::fs::read_to_string(versioned_root.join("CURRENT")).unwrap(),
            "gen-2\n"
        );

        drop(storage);
        drop(live_conn);
        drop(live_db);

        let (_reopen_db, reopen_conn) = open_versioned_sqlite(&live_path, None, None);
        assert_eq!(query_text(&reopen_conn, "PRAGMA integrity_check"), "ok");
        assert_eq!(
            query_text(&reopen_conn, "SELECT v FROM items WHERE id = 1"),
            "from-snapshot"
        );
    }

    // Part B: even if `CURRENT` becomes corrupt after an attempted rename of `gen-1`, the
    // in-memory monotonic attempted generation floor prevents retrying into `gen-1/`.
    {
        let live_path = dir.path().join("live_corrupt_current.db");
        let versioned_root = dir.path().join("live_corrupt_current.db-versioned");
        std::fs::create_dir_all(&versioned_root).unwrap();
        let files: Arc<dyn Disk> = Arc::new(Files::open(&versioned_root, 2).unwrap());
        let faulty: Arc<dyn Disk> = Arc::new(FaultyRetryDisk::new(files, false));
        let (live_db, live_conn) = open_versioned_sqlite(&live_path, None, Some(faulty));
        let storage = live_conn.versioned_storage().unwrap();

        let res1 = storage.install_snapshot_validated(&snap[..], None, None, |_| Ok(()));
        assert!(matches!(res1, Err(LimboError::InternalError(_))));
        assert!(versioned_root.join("gen-1").exists());

        std::fs::write(versioned_root.join("CURRENT"), b"corrupt-pointer\n").unwrap();

        let res2 = storage.install_snapshot_validated(&snap[..], None, None, |staged| {
            assert_eq!(staged.storage_gen(), 2);
            assert!(versioned_root.join("gen-1").exists());
            Err(LimboError::InvalidArgument(
                "validator rejected retry".into(),
            ))
        });
        assert!(matches!(res2, Err(LimboError::InvalidArgument(_))));
        assert!(
            versioned_root.join("gen-1").exists(),
            "monotonic attempted-gen floor must prevent reusing or unlinking gen-1"
        );

        let (retry_gen, _) = storage
            .install_snapshot_validated(&snap[..], None, None, |staged| {
                assert_eq!(staged.storage_gen(), 2);
                Ok(())
            })
            .unwrap();
        assert_eq!(retry_gen, 2);
        assert_eq!(
            std::fs::read_to_string(versioned_root.join("CURRENT")).unwrap(),
            "gen-2\n"
        );

        drop(storage);
        drop(live_conn);
        drop(live_db);

        let (_reopen_db, reopen_conn) = open_versioned_sqlite(&live_path, None, None);
        assert_eq!(query_text(&reopen_conn, "PRAGMA integrity_check"), "ok");
        assert_eq!(
            query_text(&reopen_conn, "SELECT v FROM items WHERE id = 2"),
            "second-row"
        );
    }
}

#[test]
fn install_snapshot_validated_deferred_unlink_advances_attempted_gen() {
    let dir = tempfile::tempdir().unwrap();
    let (_src_db, src_conn) = open_versioned_sqlite(&dir.path().join("src.db"), None, None);
    src_conn
        .execute("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT NOT NULL)")
        .unwrap();
    src_conn
        .execute("INSERT INTO items VALUES (1, 'critical-snapshot-row')")
        .unwrap();
    let mut snap = Vec::new();
    src_conn
        .versioned_storage()
        .unwrap()
        .write_snapshot(&mut snap)
        .unwrap();

    // Part A: retained `Arc<Storage>` on `Ok(())` defers `gen-1/` unlink and advances the
    // attempted generation floor so the next install stages and publishes into `gen-2/`.
    {
        let live_path = dir.path().join("live_retained_storage.db");
        let versioned_root = dir.path().join("live_retained_storage.db-versioned");
        let (live_db, live_conn) = open_versioned_sqlite(&live_path, None, None);
        let storage = live_conn.versioned_storage().unwrap();

        let mut retained: Option<Arc<amphora_engine::storage::versioned::switch::Storage>> = None;
        let res1 = storage.install_snapshot_validated(&snap[..], None, None, |staged| {
            retained = Some(Arc::clone(staged));
            Ok(())
        });
        assert!(matches!(res1, Err(LimboError::InvalidArgument(_))));
        assert_eq!(storage.storage_gen(), 0);
        assert!(!versioned_root.join("CURRENT").exists());
        assert!(versioned_root.join("gen-1").exists());

        let (published_gen, _) = storage
            .install_snapshot_validated(&snap[..], None, None, |staged| {
                assert_eq!(staged.storage_gen(), 2);
                Ok(())
            })
            .unwrap();
        assert_eq!(published_gen, 2);
        assert_eq!(storage.storage_gen(), 2);
        assert_eq!(
            std::fs::read_to_string(versioned_root.join("CURRENT")).unwrap(),
            "gen-2\n"
        );
        assert!(versioned_root.join("gen-1").exists());
        assert!(versioned_root.join("gen-2").exists());

        drop(retained);

        assert!(!versioned_root.join("gen-1").exists());
        assert!(versioned_root.join("gen-2").exists());
        assert_eq!(
            std::fs::read_to_string(versioned_root.join("CURRENT")).unwrap(),
            "gen-2\n"
        );
        assert_eq!(query_text(&live_conn, "PRAGMA integrity_check"), "ok");
        assert_eq!(
            query_text(&live_conn, "SELECT v FROM items WHERE id = 1"),
            "critical-snapshot-row"
        );

        drop(storage);
        drop(live_conn);
        drop(live_db);

        let (_reopen_db, reopen_conn) = open_versioned_sqlite(&live_path, None, None);
        assert_eq!(query_text(&reopen_conn, "PRAGMA integrity_check"), "ok");
        assert_eq!(
            query_text(&reopen_conn, "SELECT v FROM items WHERE id = 1"),
            "critical-snapshot-row"
        );
    }

    // Part B: validator returning `Err` while holding `Arc<Generation>` defers `gen-1/` unlink
    // and advances the attempted generation floor so the next install uses `gen-2/`.
    {
        let live_path = dir.path().join("live_retained_generation.db");
        let versioned_root = dir.path().join("live_retained_generation.db-versioned");
        let (live_db, live_conn) = open_versioned_sqlite(&live_path, None, None);
        let storage = live_conn.versioned_storage().unwrap();

        let mut retained_gen = None;
        let res1 = storage.install_snapshot_validated(&snap[..], None, None, |staged| {
            retained_gen = Some(staged.current_generation());
            Err(LimboError::Constraint("validator aborted early".into()))
        });
        assert!(matches!(res1, Err(LimboError::Constraint(_))));
        assert_eq!(storage.storage_gen(), 0);
        assert!(!versioned_root.join("CURRENT").exists());
        assert!(versioned_root.join("gen-1").exists());

        let (published_gen, _) = storage
            .install_snapshot_validated(&snap[..], None, None, |staged| {
                assert_eq!(staged.storage_gen(), 2);
                Ok(())
            })
            .unwrap();
        assert_eq!(published_gen, 2);
        assert_eq!(storage.storage_gen(), 2);
        assert_eq!(
            std::fs::read_to_string(versioned_root.join("CURRENT")).unwrap(),
            "gen-2\n"
        );
        assert!(versioned_root.join("gen-1").exists());
        assert!(versioned_root.join("gen-2").exists());

        drop(retained_gen);

        assert!(!versioned_root.join("gen-1").exists());
        assert!(versioned_root.join("gen-2").exists());
        assert_eq!(
            std::fs::read_to_string(versioned_root.join("CURRENT")).unwrap(),
            "gen-2\n"
        );
        assert_eq!(query_text(&live_conn, "PRAGMA integrity_check"), "ok");
        assert_eq!(
            query_text(&live_conn, "SELECT v FROM items WHERE id = 1"),
            "critical-snapshot-row"
        );

        drop(storage);
        drop(live_conn);
        drop(live_db);

        let (_reopen_db, reopen_conn) = open_versioned_sqlite(&live_path, None, None);
        assert_eq!(query_text(&reopen_conn, "PRAGMA integrity_check"), "ok");
        assert_eq!(
            query_text(&reopen_conn, "SELECT v FROM items WHERE id = 1"),
            "critical-snapshot-row"
        );
    }
}

/// A source of memory that counts the bytes speculative cursors ask it for.
struct Metered {
    room: Capped,
    cursors: std::sync::atomic::AtomicU64,
}

impl amphora_engine::storage::versioned::memory::Source for Metered {
    fn take(&self, what: &'static str, bytes: u64) -> amphora_engine::Result<()> {
        if what == "speculative_cursor_rows" {
            self.cursors
                .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        }
        self.room.take(what, bytes)
    }

    fn give(&self, bytes: u64) {
        self.room.give(bytes);
    }

    fn room(&self) -> amphora_engine::Result<u64> {
        self.room.room()
    }
}

/// Do: capture the same statements speculatively over a table of 500 rows and one of 50,000: a row
/// changed by its rowid and by a unique key, a row put with no rowid, both ends read, a few rows read
/// each way from a key, and the last row removed before another is put. Expect: the answers SQLite
/// gives, and the cursors' rows charged the same bytes over both tables: a statement costs the rows
/// it reads and the transaction's own, never the table's (W12B-1, `AC-NS.2.1`, `AC-MB.1.1`).
#[test]
fn w12b1_a_speculative_statement_costs_its_own_rows_not_the_tables() {
    // Rowids of one width in a record over both tables, so their rows are the same bytes.
    const BASE: i64 = 1 << 20;
    let mut charged = Vec::new();
    for rows in [500i64, 50_000] {
        let dir = tempfile::tempdir().unwrap();
        let source = Arc::new(Metered {
            room: Capped::new(1 << 30),
            cursors: std::sync::atomic::AtomicU64::new(0),
        });
        let (db, conn) =
            open_versioned_sqlite(&dir.path().join("rows.db"), Some(source.clone()), None);
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT UNIQUE, v INTEGER)")
            .unwrap();
        conn.execute(format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows}) \
             INSERT INTO t SELECT {BASE} + i, printf('k%08d', i), i % 100 FROM n"
        ))
        .unwrap();
        let values = |sql: String| -> Vec<i64> {
            query_rows(&conn, &sql)
                .iter()
                .map(|row| match row[0] {
                    Value::Numeric(amphora_engine::Numeric::Integer(n)) => n,
                    ref other => panic!("expected integer for `{sql}`, got {other:?}"),
                })
                .collect()
        };
        let last = BASE + rows;
        let seventh = BASE + 7;
        let _shared = conn.begin_speculative(None).unwrap();
        conn.execute(format!("UPDATE t SET v = -7 WHERE id = {seventh}"))
            .unwrap();
        conn.execute("UPDATE t SET v = -9 WHERE k = 'k00000009'")
            .unwrap();
        conn.execute("INSERT INTO t(k, v) VALUES ('new', 1)")
            .unwrap();
        assert_eq!(query_i64(&conn, "SELECT min(id) FROM t"), BASE + 1);
        assert_eq!(query_i64(&conn, "SELECT max(id) FROM t"), last + 1);
        for (walk, want) in [
            (
                format!("id > {} ORDER BY id LIMIT 3", BASE + 6),
                vec![-7, 8, -9],
            ),
            (format!("id >= {seventh} ORDER BY id LIMIT 1"), vec![-7]),
            (
                format!("id < {} ORDER BY id DESC LIMIT 3", BASE + 10),
                vec![-9, 8, -7],
            ),
            (
                format!("id <= {seventh} ORDER BY id DESC LIMIT 2"),
                vec![-7, 6],
            ),
        ] {
            assert_eq!(
                values(format!("SELECT v FROM t WHERE {walk}")),
                want,
                "{walk}"
            );
        }
        conn.execute("DELETE FROM t WHERE k = 'new'").unwrap();
        conn.execute(format!("DELETE FROM t WHERE id = {last}"))
            .unwrap();
        conn.execute("INSERT INTO t(k, v) VALUES ('again', 2)")
            .unwrap();
        assert_eq!(query_i64(&conn, "SELECT id FROM t WHERE k = 'again'"), last);
        charged.push(source.cursors.load(std::sync::atomic::Ordering::Relaxed));
        let commit = conn.finish_speculative().unwrap();
        // The last row kept, read to the table's end: a row another transaction puts there refuses
        // this one's rowid.
        let mut tail = (last - 1).to_be_bytes();
        tail[0] ^= 0x80;
        assert!(commit
            .read_set
            .read_ranges
            .iter()
            .any(|range| range.start.as_deref() == Some(&tail[..]) && range.end.is_none()));
        drop((commit, conn, db));
        assert_eq!(source.room.held(), 0, "{rows} rows: bytes still charged");
    }
    assert!(charged[0] > 0, "the transaction's own rows went uncharged");
    assert_eq!(
        charged[0], charged[1],
        "the cursors' bytes grew with the table"
    );
}

/// Do: over an index on a NOCASE column kept descending, stage in two chained captures names in both
/// cases put, changed and removed beside 3,000 committed ones, then read the index's order each way
/// and from names in it and between. Expect: the rows a sort of the same names by the index's own
/// rule gives, worked out beside the engine (W12B-1, `AC-NS.2.1`).
#[test]
fn w12b1_speculative_index_walks_keep_the_indexs_order_over_a_chain() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_versioned_sqlite(&dir.path().join("index.db"), None, None);
    conn.execute("CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE)")
        .unwrap();
    conn.execute("CREATE INDEX p_name ON p (name COLLATE NOCASE DESC)")
        .unwrap();
    conn.execute(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000) \
         INSERT INTO p SELECT i, printf(CASE WHEN i % 2 THEN 'Name%05d' ELSE 'nAME%05d' END, \
         (i * 7919) % 3001) FROM n",
    )
    .unwrap();
    let mut names: std::collections::BTreeMap<i64, String> = (1..=3000i64)
        .map(|i| {
            let head = if i % 2 == 1 { "Name" } else { "nAME" };
            (i, format!("{head}{:05}", (i * 7919) % 3001))
        })
        .collect();

    let _first = conn.begin_speculative(None).unwrap();
    conn.execute("DELETE FROM p WHERE id BETWEEN 400 AND 900")
        .unwrap();
    names.retain(|id, _| !(400..=900).contains(id));
    conn.execute("UPDATE p SET name = 'NAME01500x' WHERE id IN (5, 6)")
        .unwrap();
    for id in [5, 6] {
        names.insert(id, "NAME01500x".into());
    }
    let first = conn.finish_speculative().unwrap();
    let _second = conn.begin_speculative(Some(first.overlay)).unwrap();
    conn.execute("INSERT INTO p VALUES (500, 'zeta'), (4000, 'Alpha'), (4001, 'name01500X')")
        .unwrap();
    names.insert(500, "zeta".into());
    names.insert(4000, "Alpha".into());
    names.insert(4001, "name01500X".into());
    conn.execute("DELETE FROM p WHERE id = 6").unwrap();
    names.remove(&6);

    let mut order: Vec<(String, i64)> = names
        .iter()
        .map(|(id, name)| (name.to_ascii_lowercase(), *id))
        .collect();
    // Names descending, and the rowid ending each entry ascending.
    order.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    let ids = |sql: String| -> Vec<i64> {
        query_rows(&conn, &sql)
            .iter()
            .map(|row| match row[0] {
                Value::Numeric(amphora_engine::Numeric::Integer(n)) => n,
                ref other => panic!("expected integer for `{sql}`, got {other:?}"),
            })
            .collect()
    };
    let walked = |keep: &dyn Fn(&str) -> bool| -> Vec<i64> {
        order
            .iter()
            .filter(|(name, _)| keep(name))
            .map(|(_, id)| *id)
            .collect()
    };
    let on = "SELECT id FROM p INDEXED BY p_name";
    assert_eq!(
        ids(format!("{on} ORDER BY name DESC, id")),
        walked(&|_| true)
    );
    let mut back = walked(&|_| true);
    back.reverse();
    assert_eq!(ids(format!("{on} ORDER BY name, id DESC")), back);
    for probe in ["name01500x", "Name01500", "nobody", "ALPHA", "zzz", "a"] {
        let low = probe.to_ascii_lowercase();
        let low = low.as_str();
        for (op, keep) in [
            (">", &(|n: &str| n > low) as &dyn Fn(&str) -> bool),
            (">=", &|n: &str| n >= low),
            ("<", &|n: &str| n < low),
            ("<=", &|n: &str| n <= low),
            ("=", &|n: &str| n == low),
        ] {
            assert_eq!(
                ids(format!(
                    "{on} WHERE name {op} '{probe}' ORDER BY name DESC, id"
                )),
                walked(keep),
                "name {op} {probe}"
            );
        }
    }
    assert_eq!(
        query_i64(&conn, "SELECT count(*) FROM p"),
        i64::try_from(names.len()).unwrap()
    );
    conn.abort_speculative().unwrap();
}
