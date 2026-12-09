//! Comprehensive unit and real-`Storage` / `Database` integration tests for `backup::versioned`
//! across both SQLite 3.54.1 and PostgreSQL 19.0 (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5;
//! `AC-T1.12.1`, `AC-T1.12.4`, `AC-MB.1.2`, `T-T1.12.C8`, `T-T1.12.D2`, `T-T1.12.X2`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

use amphora_api::blobs::{BlobRefusal, Blobs, Listing};
use amphora_engine::storage::versioned::disk::{Disk as _, File, Files};
use amphora_engine::storage::versioned::durable::CommitDurability;
use amphora_engine::storage::versioned::redo::{self, CommitMeta, EpochMembers, Op, Tally};
use amphora_engine::storage::versioned::switch::{self, AppliedReadPoint};
use amphora_engine::{CheckpointMode, Connection, LimboError, Value};

use super::super::check::{Check, CheckCounters, CheckFailure, RowDigest};
use super::super::drill::{CheckPolicy, DrillMeter, Foreground, Pace, Pacer, Stopped, Yield};
use super::super::folder::FolderBlobs;
use super::super::plan::{Link, Unrestorable};
use super::format::{self, DialectKind, Opening, SUM_BYTES};
use super::plan::{
    self, BaseKey, BaseSummary, PitrCloseKey, RedoSegmentKey, ThroughKey, chunk_id, chunk_key,
};
use super::*;
use crate::memory::{Budget as Memory, Reading, Readings, Use};

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn fixed_memory(room_bytes: u64) -> Arc<Memory> {
    struct Fixed(u64);
    impl Readings for Fixed {
        fn read(&self) -> Reading {
            Reading {
                limit: Some(self.0),
                resident: Some(0),
            }
        }
    }
    Memory::new(Box::new(Fixed(room_bytes)))
}

/// Fault-injecting, range-counting in-memory [`Blobs`] implementation for deterministic unit &
/// integration tests (tamper, truncation, tight `object_max`, ranged-get accounting).
#[derive(Clone)]
struct MemBlobs {
    object_max: usize,
    objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    get_range_calls: Arc<AtomicUsize>,
    max_get_range_len: Arc<AtomicUsize>,
}

impl MemBlobs {
    fn new(object_max: usize) -> Self {
        Self {
            object_max,
            objects: Arc::new(Mutex::new(BTreeMap::new())),
            get_range_calls: Arc::new(AtomicUsize::new(0)),
            max_get_range_len: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn keys_with_prefix(&self, prefix: &str) -> Vec<String> {
        self.objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect()
    }

    fn flip_bit(&self, key: &str, byte_offset: usize) {
        let mut map = self.objects.lock().unwrap();
        let bytes = map.get_mut(key).expect("key exists to flip");
        bytes[byte_offset] ^= 1;
    }

    fn truncate(&self, key: &str, new_len: usize) {
        let mut map = self.objects.lock().unwrap();
        let bytes = map.get_mut(key).expect("key exists to truncate");
        bytes.truncate(new_len);
    }

    fn get_range_calls(&self) -> usize {
        self.get_range_calls.load(Ordering::Relaxed)
    }

    fn max_get_range_len(&self) -> usize {
        self.max_get_range_len.load(Ordering::Relaxed)
    }

    fn reset_counters(&self) {
        self.get_range_calls.store(0, Ordering::Relaxed);
        self.max_get_range_len.store(0, Ordering::Relaxed);
    }
}

impl Blobs for MemBlobs {
    fn object_max(&self) -> usize {
        self.object_max
    }

    fn create(&self, key: &str, bytes: &[u8], _until: Instant) -> Result<(), BlobRefusal> {
        if bytes.len() > self.object_max {
            return Err(BlobRefusal::TooLarge {
                what: "blob".to_owned(),
                size: bytes.len(),
                limit: self.object_max,
            });
        }
        let mut map = self.objects.lock().unwrap();
        if map.contains_key(key) {
            return Err(BlobRefusal::Exists(key.to_owned()));
        }
        map.insert(key.to_owned(), bytes.to_vec());
        Ok(())
    }

    fn get(&self, key: &str, _until: Instant) -> Result<Vec<u8>, BlobRefusal> {
        self.objects
            .lock()
            .unwrap()
            .get(key)
            .cloned()
            .ok_or_else(|| BlobRefusal::NotFound(key.to_owned()))
    }

    fn get_range(
        &self,
        key: &str,
        offset: u64,
        len: usize,
        _until: Instant,
    ) -> Result<Vec<u8>, BlobRefusal> {
        self.get_range_calls.fetch_add(1, Ordering::Relaxed);
        self.max_get_range_len.fetch_max(len, Ordering::Relaxed);
        let map = self.objects.lock().unwrap();
        let bytes = map
            .get(key)
            .ok_or_else(|| BlobRefusal::NotFound(key.to_owned()))?;
        let start = usize::try_from(offset).unwrap_or(usize::MAX);
        if start >= bytes.len() {
            return Ok(Vec::new());
        }
        let end = start.saturating_add(len).min(bytes.len());
        Ok(bytes[start..end].to_vec())
    }

    fn list(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
        _until: Instant,
    ) -> Result<Listing, BlobRefusal> {
        let map = self.objects.lock().unwrap();
        let mut out = Vec::new();
        let mut truncated = false;
        for (k, v) in map.iter() {
            if !k.starts_with(prefix) {
                continue;
            }
            if let Some(cursor) = after
                && k.as_str() <= cursor
            {
                continue;
            }
            if out.len() == limit {
                truncated = true;
                break;
            }
            out.push((k.clone(), u64::try_from(v.len()).unwrap()));
        }
        Ok(Listing {
            objects: out,
            truncated,
        })
    }

    fn delete(&self, key: &str, _until: Instant) -> Result<(), BlobRefusal> {
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
}

fn exec_sql(conn: &Arc<Connection>, sql: &str) -> Result<Vec<Vec<Value>>, LimboError> {
    let mut stmt = conn.prepare(sql)?;
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect());
        Ok(())
    })?;
    Ok(rows)
}

fn exec_sql_retry(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    for _ in 0..256 {
        match exec_sql(conn, sql) {
            Ok(rows) => return rows,
            Err(
                LimboError::Busy
                | LimboError::BusySnapshot
                | LimboError::WriteWriteConflict
                | LimboError::SchemaUpdated
                | LimboError::SchemaConflict,
            ) => {
                let _ = exec_sql(conn, "ROLLBACK");
                std::thread::yield_now();
            }
            Err(other) => panic!("unexpected SQL error for `{sql}`: {other:?}"),
        }
    }
    panic!("exceeded retries for `{sql}`");
}

fn fake_sec_clock(initial: u64) -> (Arc<AtomicU64>, SecClock) {
    let now = Arc::new(AtomicU64::new(initial));
    let reader = Arc::clone(&now);
    (now, Arc::new(move || reader.load(Ordering::Acquire)))
}

// ---------------------------------------------------------------------------
// Pure Core Unit Tests (format.rs & plan.rs)
// ---------------------------------------------------------------------------

/// `AC-T1.12.1`, `AC-T1.12.4`: key round-trip, strict parsing, and streaming SHA-256 `Opening`
/// across arbitrary part boundaries.
#[test]
fn pure_keys_and_streaming_opening_verification() {
    let bk = BaseKey {
        gen_id: 2,
        snap_ts: 41,
        id: 7,
    };
    let bk_str = bk.key("db1");
    assert_eq!(BaseKey::parse("db1", &bk_str).unwrap(), bk);
    assert!(matches!(
        BaseKey::parse("db1", "db1/v2/base/bad/1"),
        Err(Unrestorable::Malformed { .. })
    ));

    let ck = chunk_key("db1", 7, 3);
    assert_eq!(chunk_id("db1", &ck).unwrap(), 7);
    assert!(matches!(
        chunk_id("db1", "db1/v2/chunks/notanumber/0"),
        Err(Unrestorable::Malformed { .. })
    ));

    let sk = RedoSegmentKey {
        gen_id: 1,
        first_ts: 10,
        last_ts: 25,
        mode: ArchiveMode::Standalone,
        marks: Some((1036, 1037)),
        through: 1037,
        unknown_from: Some(1035),
        link: Some(Link::Gap),
        open_epoch: false,
    };
    assert_eq!(RedoSegmentKey::parse("db1", &sk.key("db1")).unwrap(), sk);
    let sk_open = RedoSegmentKey {
        open_epoch: true,
        ..sk
    };
    assert_eq!(
        RedoSegmentKey::parse("db1", &sk_open.key("db1")).unwrap(),
        sk_open
    );

    let pk = PitrCloseKey {
        close: PitrClose {
            up_to_index: 42,
            closed_sec: 1039,
            unknown_from: Some(1035),
        },
    };
    assert_eq!(PitrCloseKey::parse("db1", &pk.key("db1")).unwrap(), pk);

    let tk = ThroughKey {
        gen_id: 3,
        last_ts: 99,
        through: 1045,
    };
    assert_eq!(ThroughKey::parse("db1", &tk.key("db1")).unwrap(), tk);

    // Streaming SHA-256 across odd chunk boundaries including < SUM_BYTES.
    let body: Vec<u8> = (0..180u8).collect();
    let sealed_bytes = format::sealed(&body).unwrap();
    for part_size in [
        1,
        5,
        16,
        SUM_BYTES - 1,
        SUM_BYTES,
        SUM_BYTES + 1,
        sealed_bytes.len(),
    ] {
        let mut opening = Opening::default();
        let mut out = Vec::new();
        for part in sealed_bytes.chunks(part_size) {
            out.extend_from_slice(opening.feed(part));
        }
        opening.finish("k").unwrap();
        assert_eq!(out, body, "part_size={part_size}");
    }
    let mut tampered = sealed_bytes.clone();
    tampered[SUM_BYTES + 10] ^= 0x80;
    let mut opening = Opening::default();
    for part in tampered.chunks(11) {
        opening.feed(part);
    }
    assert!(opening.finish("k").is_err());
}

/// `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5: pure `plan_replicated` enforces exact `PitrClose`
/// finality, `Unrestorable::NotYetArchived`, `Unrestorable::Inexact`, duplicate-close immutability,
/// and generation gap refusal.
#[test]
fn pure_replicated_pitr_close_rules() {
    let base0 = BaseSummary {
        key: BaseKey {
            gen_id: 0,
            snap_ts: 0,
            id: 1,
        },
        mode: ArchiveMode::Replicated,
        snap_commit_sec: None,
        snap_raft_index: Some(0),
        through_sec: 0,
        total_bytes: 1024,
    };
    let seg1 = RedoSegmentKey {
        gen_id: 0,
        first_ts: 1,
        last_ts: 3,
        mode: ArchiveMode::Replicated,
        marks: Some((1, 3)),
        through: 3,
        unknown_from: None,
        link: None,
        open_epoch: false,
    };
    let closes = vec![
        PitrClose {
            up_to_index: 1,
            closed_sec: 103,
            unknown_from: None,
        },
        PitrClose {
            up_to_index: 3,
            closed_sec: 1039,
            unknown_from: None,
        },
        PitrClose {
            up_to_index: 5,
            closed_sec: 1042,
            unknown_from: Some(1040),
        },
    ];

    // Cut 103 -> earliest M with closed_sec >= 103 is (up_to_index=1, closed_sec=103).
    let bases = [base0];
    let segs = [seg1];
    let p103 = plan::plan_replicated(&bases, &segs, &[], &closes, 103).unwrap();
    assert_eq!(p103.up_to_index, 1);

    // Cut 1037 -> earliest M is (up_to_index=3, closed_sec=1039, unknown_from=None).
    let p1037 = plan::plan_replicated(&bases, &segs, &[], &closes, 1037).unwrap();
    assert_eq!(p1037.up_to_index, 3);

    // Cut 1041 -> M has unknown_from = Some(1040) <= 1041 -> Inexact!
    assert_eq!(
        plan::plan_replicated(&bases, &segs, &[], &closes, 1041),
        Err(Unrestorable::Inexact {
            asked: 1041,
            from: 1040,
        })
    );

    // Cut 1045 -> past max closed_sec (1042) -> NotYetArchived (never finalized by heartbeats!).
    assert_eq!(
        plan::plan_replicated(&bases, &segs, &[], &closes, 1045),
        Err(Unrestorable::NotYetArchived {
            asked: 1045,
            through: 1042,
        })
    );

    // Duplicate closed_sec -> Malformed.
    let dup = vec![
        PitrClose {
            up_to_index: 1,
            closed_sec: 1039,
            unknown_from: None,
        },
        PitrClose {
            up_to_index: 2,
            closed_sec: 1039,
            unknown_from: None,
        },
    ];
    assert!(matches!(
        plan::plan_replicated(&bases, &segs, &[], &dup, 1039),
        Err(Unrestorable::Malformed { .. })
    ));
}

// ---------------------------------------------------------------------------
// Suite 1A: Post-Base Write Restore on Real SQLite 3.54.1 (`FolderBlobs`)
// ---------------------------------------------------------------------------

/// Suite 1 (SQLite 3.54.1; `AC-T1.12.1`, `AC-T1.12.4`): create tables (rowid + WITHOUT ROWID +
/// secondary index + BLOB + header cookies), export base to `FolderBlobs`, commit post-base writes
/// across multiple seconds, ship redo, restore to intermediate AND final seconds, verify exact row
/// parity + cookies + `RowDigest` + `PRAGMA integrity_check`.
#[test]
fn suite_1a_sqlite_post_base_write_restore_folder_blobs() {
    let tmp = tempfile::tempdir().unwrap();
    let src_path = tmp.path().join("sqlite_src.db");
    let blobs = FolderBlobs::open(&tmp.path().join("archive"), 1024 * 1024).unwrap();
    let (now, clock) = fake_sec_clock(1000);

    let (_db, conn) =
        open_versioned_database(&src_path, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let storage = conn.versioned_storage().expect("versioned storage");
    storage.set_commit_sec_clock(Arc::clone(&clock));

    exec_sql_retry(&conn, "PRAGMA user_version = 42");
    exec_sql_retry(&conn, "PRAGMA application_id = 777");
    exec_sql_retry(
        &conn,
        "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL, payload BLOB)",
    );
    exec_sql_retry(&conn, "CREATE INDEX idx_items_label ON items (label)");
    exec_sql_retry(
        &conn,
        "CREATE TABLE kv (k TEXT PRIMARY KEY, v INTEGER NOT NULL) WITHOUT ROWID",
    );
    exec_sql_retry(
        &conn,
        "INSERT INTO items VALUES (1, 'base-row', X'DEADBEEF')",
    );
    exec_sql_retry(&conn, "INSERT INTO kv VALUES ('alpha', 10)");

    let digest_1000 = digest_versioned(&conn, DialectKind::Sqlite).unwrap();

    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "sqlite-db".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();

    let base_manifest = shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();
    assert_eq!(base_manifest.dialect, DialectKind::Sqlite);
    assert_eq!(base_manifest.header.user_version, 42);
    assert_eq!(base_manifest.header.application_id, 777);

    // Post-base writes across seconds 1001, 1002, 1003.
    now.store(1001, Ordering::Release);
    exec_sql_retry(
        &conn,
        "INSERT INTO items VALUES (2, 'sec-1001', X'01020304')",
    );
    exec_sql_retry(&conn, "INSERT INTO kv VALUES ('beta', 20)");
    let digest_1001 = digest_versioned(&conn, DialectKind::Sqlite).unwrap();

    now.store(1002, Ordering::Release);
    exec_sql_retry(
        &conn,
        "UPDATE items SET label = 'sec-1002-upd' WHERE id = 1",
    );
    exec_sql_retry(&conn, "INSERT INTO items VALUES (3, 'sec-1002', X'AABBCC')");
    let digest_1002 = digest_versioned(&conn, DialectKind::Sqlite).unwrap();

    now.store(1003, Ordering::Release);
    exec_sql_retry(&conn, "DELETE FROM kv WHERE k = 'alpha'");
    exec_sql_retry(&conn, "INSERT INTO items VALUES (4, 'sec-1003', X'FF')");
    let digest_1003 = digest_versioned(&conn, DialectKind::Sqlite).unwrap();

    let shipped = shipper
        .ship_final_through(&storage, &blobs, deadline())
        .unwrap();
    assert!(shipped.segments >= 1);
    assert!(shipped.bytes > 0);
    drop(shipper);
    drop(storage);
    drop(conn);
    drop(_db);

    // Restore to every second (base, intermediate, final) and verify full parity!
    for (sec, expected_digest, expected_count) in [
        (1000u64, &digest_1000, 1usize),
        (1001u64, &digest_1001, 2usize),
        (1002u64, &digest_1002, 3usize),
        (1003u64, &digest_1003, 4usize),
    ] {
        let dst = tmp.path().join(format!("restored_sqlite_{sec}.db"));
        let restored = restore_versioned(&blobs, "sqlite-db", sec, &dst, deadline()).unwrap();
        assert_eq!(restored.dialect, DialectKind::Sqlite);
        assert_eq!(restored.header.user_version, 42);
        assert_eq!(restored.header.application_id, 777);

        let (_rdb, rconn) =
            open_versioned_database(&dst, DialectKind::Sqlite, crate::memory::process()).unwrap();
        assert_eq!(
            integrity_check_versioned(&rconn, &mut super::super::drill::Unpaced).unwrap(),
            Ok(()),
            "PRAGMA integrity_check must pass for SQLite restore at second {sec}"
        );
        let got_digest = digest_versioned(&rconn, DialectKind::Sqlite).unwrap();
        assert_eq!(
            &got_digest, expected_digest,
            "RowDigest mismatch at SQLite second {sec}"
        );
        let rows = exec_sql_retry(&rconn, "SELECT id, label FROM items ORDER BY id");
        assert_eq!(rows.len(), expected_count);
        let uv = exec_sql_retry(&rconn, "PRAGMA user_version");
        assert_eq!(uv[0][0], Value::from_i64(42));
    }

    // Before first commit & past through both refuse typed.
    let before = restore_versioned(
        &blobs,
        "sqlite-db",
        999,
        &tmp.path().join("before.db"),
        deadline(),
    )
    .unwrap_err();
    assert_eq!(
        before.downcast_ref::<Unrestorable>(),
        Some(&Unrestorable::BeforeArchive(999))
    );
    let after = restore_versioned(
        &blobs,
        "sqlite-db",
        1004,
        &tmp.path().join("after.db"),
        deadline(),
    )
    .unwrap_err();
    assert!(matches!(
        after.downcast_ref::<Unrestorable>(),
        Some(Unrestorable::NotYetArchived { asked: 1004, .. })
    ));
}

// ---------------------------------------------------------------------------
// Suite 1B: Post-Base Write Restore on Real PostgreSQL 19.0 (`FolderBlobs`)
// ---------------------------------------------------------------------------

/// Suite 1 (PostgreSQL 19.0; `AC-T1.12.1`, `AC-T1.12.4`): create PG tables (`NUMERIC`, `BIGINT`,
/// `TEXT`, `BYTEA`, secondary index), verify `pg_next_oid`, export base to `FolderBlobs`, execute
/// post-base PG DDL + DML across seconds, restore to intermediate & final seconds, verify exact
/// row parity + `pg_next_oid` + `RowDigest` + `PRAGMA integrity_check`.
#[test]
fn suite_1b_postgres_19_post_base_write_restore_folder_blobs() {
    let tmp = tempfile::tempdir().unwrap();
    let src_path = tmp.path().join("pg_src.db");
    let blobs = FolderBlobs::open(&tmp.path().join("pg_archive"), 1024 * 1024).unwrap();
    let (now, clock) = fake_sec_clock(2000);

    let (_db, conn) =
        open_versioned_database(&src_path, DialectKind::Postgres, crate::memory::process())
            .unwrap();
    let storage = conn.versioned_storage().expect("versioned storage");
    storage.set_commit_sec_clock(Arc::clone(&clock));

    exec_sql_retry(
        &conn,
        "CREATE TABLE invoices (id BIGINT PRIMARY KEY, amount NUMERIC(12, 2) NOT NULL, memo TEXT, raw BYTEA)",
    );
    exec_sql_retry(&conn, "CREATE INDEX idx_invoices_memo ON invoices (memo)");
    exec_sql_retry(
        &conn,
        "INSERT INTO invoices VALUES (1, '1234.56', 'base-inv', X'CAFEBABE')",
    );
    let oid_at_base = storage.header_metadata().pg_next_oid;
    assert!(
        oid_at_base >= 16384,
        "PostgreSQL 19 pg_next_oid must advance past FIRST_NORMAL_OID, got {oid_at_base}"
    );
    let digest_2000 = digest_versioned(&conn, DialectKind::Postgres).unwrap();

    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "pg-db".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: None, // Auto-detected from `pg_next_oid > 0`!
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();

    let base_manifest = shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();
    assert_eq!(base_manifest.dialect, DialectKind::Postgres);
    assert_eq!(base_manifest.header.pg_next_oid, oid_at_base);

    // Post-base PG writes + DDL creating a second relation (advancing `pg_next_oid`).
    now.store(2001, Ordering::Release);
    exec_sql_retry(
        &conn,
        "INSERT INTO invoices VALUES (2, '9999.95', 'sec-2001', X'0102')",
    );
    let digest_2001 = digest_versioned(&conn, DialectKind::Postgres).unwrap();

    now.store(2002, Ordering::Release);
    exec_sql_retry(
        &conn,
        "CREATE TABLE audit_log (seq BIGINT PRIMARY KEY, note TEXT NOT NULL)",
    );
    exec_sql_retry(&conn, "INSERT INTO audit_log VALUES (10, 'ddl-at-2002')");
    exec_sql_retry(&conn, "UPDATE invoices SET amount = '1500.00' WHERE id = 1");
    let oid_at_2002 = storage.header_metadata().pg_next_oid;
    assert!(
        oid_at_2002 > oid_at_base,
        "post-base CREATE TABLE must advance pg_next_oid ({oid_at_2002} > {oid_at_base})"
    );
    let digest_2002 = digest_versioned(&conn, DialectKind::Postgres).unwrap();

    let shipped = shipper
        .ship_final_through(&storage, &blobs, deadline())
        .unwrap();
    assert!(shipped.segments >= 1);
    drop(shipper);
    drop(storage);
    drop(conn);
    drop(_db);

    // Restore at 2001 (before audit_log DDL) and 2002 (after audit_log DDL).
    for (sec, want_digest, want_oid) in [
        (2000u64, &digest_2000, oid_at_base),
        (2001u64, &digest_2001, oid_at_base),
        (2002u64, &digest_2002, oid_at_2002),
    ] {
        let dst = tmp.path().join(format!("restored_pg_{sec}.db"));
        let restored = restore_versioned(&blobs, "pg-db", sec, &dst, deadline()).unwrap();
        assert_eq!(restored.dialect, DialectKind::Postgres);
        assert_eq!(restored.header.pg_next_oid, want_oid);

        let (_rdb, rconn) =
            open_versioned_database(&dst, DialectKind::Postgres, crate::memory::process()).unwrap();
        assert_eq!(
            integrity_check_versioned(&rconn, &mut super::super::drill::Unpaced).unwrap(),
            Ok(()),
            "PRAGMA integrity_check must pass on PG 19 restore at second {sec}"
        );
        let got_digest = digest_versioned(&rconn, DialectKind::Postgres).unwrap();
        assert_eq!(
            &got_digest, want_digest,
            "PG 19 RowDigest mismatch at second {sec}"
        );
        assert_eq!(
            rconn
                .versioned_storage()
                .unwrap()
                .header_metadata()
                .pg_next_oid,
            want_oid
        );
    }
}

// ---------------------------------------------------------------------------
// Suite 2: Tear-Free Base Export Under Concurrent Writes & Checkpoints
// ---------------------------------------------------------------------------

/// Suite 2 (`AC-T1.12.4`): concurrent 2-row bank transfer writers + background checkpoint thread
/// running while `VersionedShipper::export_base` and `ship` execute; every restored base and
/// post-base cut preserves `bal1 + bal2 == 2000` and `PRAGMA integrity_check == ok`.
#[test]
fn suite_2_tear_free_base_export_under_concurrent_writes_and_checkpoints() {
    let tmp = tempfile::tempdir().unwrap();
    let src_path = tmp.path().join("bank.db");
    let blobs = MemBlobs::new(1024 * 1024);
    let (now, clock) = fake_sec_clock(3000);

    let (db, setup) =
        open_versioned_database(&src_path, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let storage = setup.versioned_storage().unwrap();
    storage.set_commit_sec_clock(Arc::clone(&clock));

    exec_sql_retry(
        &setup,
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)",
    );
    exec_sql_retry(&setup, "INSERT INTO accounts VALUES (1, 1000), (2, 1000)");

    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "bank".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(AtomicUsize::new(0));
    let ckpts = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(5));

    let mut handles = Vec::new();
    for worker in 0..3usize {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let committed = Arc::clone(&committed);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let conn = db
                .connect(amphora_engine::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            barrier.wait();
            let delta: i64 = if worker % 2 == 0 { 1 } else { -1 };
            while !stop.load(Ordering::Acquire) {
                let res = (|| -> Result<(), LimboError> {
                    exec_sql(&conn, "BEGIN")?;
                    exec_sql(
                        &conn,
                        &format!("UPDATE accounts SET bal = bal - ({delta}) WHERE id = 1"),
                    )?;
                    exec_sql(
                        &conn,
                        &format!("UPDATE accounts SET bal = bal + ({delta}) WHERE id = 2"),
                    )?;
                    exec_sql(&conn, "COMMIT")?;
                    Ok(())
                })();
                match res {
                    Ok(()) => {
                        committed.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(
                        LimboError::Busy
                        | LimboError::BusySnapshot
                        | LimboError::WriteWriteConflict,
                    ) => {
                        let _ = exec_sql(&conn, "ROLLBACK");
                    }
                    Err(e) => panic!("unexpected transfer error: {e:?}"),
                }
            }
        }));
    }

    {
        let storage = Arc::clone(&storage);
        let stop = Arc::clone(&stop);
        let ckpts = Arc::clone(&ckpts);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            while !stop.load(Ordering::Acquire) {
                if storage
                    .checkpoint(CheckpointMode::Passive {
                        upper_bound_inclusive: None,
                    })
                    .is_ok()
                {
                    ckpts.fetch_add(1, Ordering::Relaxed);
                }
                std::thread::yield_now();
            }
        }));
    }

    barrier.wait();

    // Export 6 bases while writers & checkpointer hammer storage concurrently.
    let mut exported_secs = Vec::new();
    for step in 1..=6u64 {
        while committed.load(Ordering::Relaxed) < usize::try_from(step * 4).unwrap() {
            std::thread::yield_now();
        }
        now.store(3000 + step, Ordering::Release);
        let _ = shipper
            .export_base(&storage, &blobs, 64 * 1024, deadline())
            .unwrap();
        let _ = shipper.ship(&storage, &blobs, deadline()).unwrap();
        exported_secs.push(3000 + step);
    }

    stop.store(true, Ordering::Release);
    for h in handles {
        h.join().unwrap();
    }

    assert!(committed.load(Ordering::Relaxed) >= 24);
    assert!(ckpts.load(Ordering::Relaxed) > 0);

    // Commit one final post-base transfer and seal archive.
    now.store(3010, Ordering::Release);
    exec_sql_retry(&setup, "BEGIN");
    exec_sql_retry(&setup, "UPDATE accounts SET bal = bal - 7 WHERE id = 1");
    exec_sql_retry(&setup, "UPDATE accounts SET bal = bal + 7 WHERE id = 2");
    exec_sql_retry(&setup, "COMMIT");
    shipper
        .ship_final_through(&storage, &blobs, deadline())
        .unwrap();
    drop(shipper);
    drop(storage);
    drop(setup);
    drop(db);

    for sec in exported_secs.into_iter().chain(std::iter::once(3010)) {
        let dst = tmp.path().join(format!("bank_restored_{sec}.db"));
        restore_versioned(&blobs, "bank", sec, &dst, deadline()).unwrap();
        let (_rdb, rconn) =
            open_versioned_database(&dst, DialectKind::Sqlite, crate::memory::process()).unwrap();
        assert_eq!(
            integrity_check_versioned(&rconn, &mut super::super::drill::Unpaced).unwrap(),
            Ok(())
        );
        let rows = exec_sql_retry(&rconn, "SELECT id, bal FROM accounts ORDER BY id");
        assert_eq!(rows.len(), 2);
        let bal1 = match rows[0][1] {
            Value::Numeric(amphora_engine::Numeric::Integer(v)) => v,
            ref other => panic!("expected integer bal1, got {other:?}"),
        };
        let bal2 = match rows[1][1] {
            Value::Numeric(amphora_engine::Numeric::Integer(v)) => v,
            ref other => panic!("expected integer bal2, got {other:?}"),
        };
        assert_eq!(
            bal1 + bal2,
            2000,
            "torn transfer detected at second {sec}: bal1={bal1}, bal2={bal2}"
        );
    }
}

// ---------------------------------------------------------------------------
// Suite 3A & 3B: Causal `second 1037` (Standalone + Replicated `PitrClose`)
// ---------------------------------------------------------------------------

/// Suite 3a (`AC-T1.12.1`, `T-T1.12.X2`): standalone delayed flush + backward clock skew restores
/// exact `second 1037` rows without leaking `1040` rows.
#[test]
fn suite_3a_standalone_causal_second_1037_delayed_flush_and_skew() {
    let tmp = tempfile::tempdir().unwrap();
    let src_path = tmp.path().join("causal_standalone.db");
    let blobs = MemBlobs::new(1024 * 1024);
    let (now, clock) = fake_sec_clock(1035);

    let (_db, conn) =
        open_versioned_database(&src_path, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let storage = conn.versioned_storage().unwrap();
    storage.set_commit_sec_clock(Arc::clone(&clock));

    exec_sql_retry(&conn, "CREATE TABLE ev (id INTEGER PRIMARY KEY, tag TEXT)");

    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "causal".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();
    shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();

    // Commit W1 at 1036, W2 at 1037, observe causal jump to 1040, then skew local wall clock
    // BACKWARD to 1035 before committing W3 -> W3 MUST stamp causal second 1040!
    now.store(1036, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO ev VALUES (1, 'at-1036')");

    now.store(1037, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO ev VALUES (2, 'at-1037')");

    assert_eq!(storage.observe_causal_sec(1040), 1040);
    now.store(1035, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO ev VALUES (3, 'after-jump-1040')");

    now.store(1041, Ordering::Release);
    shipper
        .ship_final_through(&storage, &blobs, deadline())
        .unwrap();
    drop(shipper);
    drop(storage);
    drop(conn);
    drop(_db);

    // Restore at 1037: keeps {1, 2}, strictly excludes 3 (committed under skewed clock 1035!).
    let dst_1037 = tmp.path().join("cut_1037.db");
    restore_versioned(&blobs, "causal", 1037, &dst_1037, deadline()).unwrap();
    let (_d1, c1) =
        open_versioned_database(&dst_1037, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let rows_1037 = exec_sql_retry(&c1, "SELECT id, tag FROM ev ORDER BY id");
    assert_eq!(rows_1037.len(), 2);
    assert_eq!(rows_1037[0][1], Value::from_text("at-1036".to_owned()));
    assert_eq!(rows_1037[1][1], Value::from_text("at-1037".to_owned()));

    // Restore at 1040: includes all 3 rows.
    let dst_1040 = tmp.path().join("cut_1040.db");
    restore_versioned(&blobs, "causal", 1040, &dst_1040, deadline()).unwrap();
    let (_d2, c2) =
        open_versioned_database(&dst_1040, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let rows_1040 = exec_sql_retry(&c2, "SELECT id, tag FROM ev ORDER BY id");
    assert_eq!(rows_1040.len(), 3);
}

/// Suite 3b (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5, `T-T1.12.X2`): replicated `PitrClose`
/// end-to-end on real `Storage`:
/// - stalled uncommitted write excluded (`up_to_index` excludes later index);
/// - independent write `W` prior to causal jump included at `1037` while post-jump `decision` is
///   strictly excluded;
/// - duplicate close with different `up_to_index` refused (immutability), identical retry ok;
/// - unclosed second refused `NotYetArchived` (heartbeats never finalize);
/// - crash-gap `unknown_from: Some(1040)` refuses `Unrestorable::Inexact` at `1041`!
#[test]
fn suite_3b_replicated_pitr_close_all_adversarial_scenarios() {
    let tmp = tempfile::tempdir().unwrap();
    let src_path = tmp.path().join("raft_src.db");
    let blobs = MemBlobs::new(1024 * 1024);

    let storage = switch::open(src_path.to_str().unwrap(), false, None).unwrap();

    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "raft-grp".to_owned(),
            mode: ArchiveMode::Replicated,
            dialect: Some(DialectKind::Sqlite),
            clock: None,
            memory: crate::memory::process(),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();

    // Base before any raft writes (`snap_raft_index == None` -> 0).
    let base = shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();
    assert_eq!(base.snap_raft_index, None);

    // Apply Raft entries 1 (fast), 2 (stalled at t=103, committed later), 3 (independent W before
    // causal jump), 4 (post-jump decision).
    for (idx, k, v) in [
        (1u64, b"k1".as_slice(), b"fast".as_slice()),
        (2u64, b"k2".as_slice(), b"stalled".as_slice()),
        (3u64, b"k3".as_slice(), b"independent-W".as_slice()),
        (4u64, b"k4".as_slice(), b"post-jump-decision".as_slice()),
    ] {
        storage
            .apply_resolved_with_raft_index(
                &[Op::Put {
                    tree: 1,
                    key: k.to_vec(),
                    value: v.to_vec(),
                }],
                CommitDurability::SyncInline,
                Some(idx),
            )
            .unwrap();
    }

    // Record quorum-committed PitrClose entries matching §1.5 scenarios.
    let close_103 = PitrClose {
        up_to_index: 1,
        closed_sec: 103,
        unknown_from: None,
    };
    shipper
        .record_pitr_close(&storage, close_103, &blobs, deadline())
        .unwrap();

    // Pre-jump close sealing independent write W (idx=3) through second 1039 before decision (idx=4).
    let close_1039 = PitrClose {
        up_to_index: 3,
        closed_sec: 1039,
        unknown_from: None,
    };
    shipper
        .record_pitr_close(&storage, close_1039, &blobs, deadline())
        .unwrap();

    // Idempotent duplicate retry succeeds; conflicting duplicate close for 1039 MUST be refused!
    shipper
        .record_pitr_close(&storage, close_1039, &blobs, deadline())
        .unwrap();
    assert!(
        shipper
            .record_pitr_close(
                &storage,
                PitrClose {
                    up_to_index: 4,
                    closed_sec: 1039,
                    unknown_from: None,
                },
                &blobs,
                deadline(),
            )
            .is_err(),
        "immutable closed_sec=1039 must reject conflicting duplicate PitrClose"
    );

    // Crash-gap PitrClose marking 1040..=1042 ambiguous after a predecessor leader crash.
    shipper
        .record_pitr_close(
            &storage,
            PitrClose {
                up_to_index: 4,
                closed_sec: 1042,
                unknown_from: Some(1040),
            },
            &blobs,
            deadline(),
        )
        .unwrap();
    drop(shipper);
    drop(storage);

    let inspect_tree1 = |path: &std::path::Path| -> BTreeMap<Vec<u8>, Vec<u8>> {
        let st = switch::open(path.to_str().unwrap(), false, None).unwrap();
        let mut buf = Vec::new();
        let _ = st.export_consistent_base(&mut buf).unwrap();
        let sim = Arc::new(amphora_engine::storage::versioned::disk::Simulated::new(0, 1).unwrap());
        let reader = amphora_engine::storage::versioned::durable::SnapshotReader::open(
            std::io::Cursor::new(buf.as_slice()),
        )
        .unwrap();
        let _ = reader.install_to_disk(&*sim, None).unwrap();
        let vdb = amphora_engine::storage::versioned::durable::Database::open(sim, 128, 2, || {
            Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
        })
        .unwrap();
        let snap = vdb.snapshot().unwrap();
        let mut d = amphora_engine::storage::versioned::blink::Descender::new();
        let rows = vdb.scan(&mut d, &snap, 1, None, usize::MAX).unwrap();
        vdb.close_snapshot(snap);
        rows.into_iter().collect()
    };

    // 1. Cut 103 -> keeps ONLY k1 (excludes stalled idx=2, W idx=3, decision idx=4).
    let dst_103 = tmp.path().join("raft_103.db");
    let r103 = restore_versioned(&blobs, "raft-grp", 103, &dst_103, deadline()).unwrap();
    assert_eq!(r103.restored_raft_index, Some(1));
    assert_eq!(
        inspect_tree1(&dst_103),
        BTreeMap::from([(b"k1".to_vec(), b"fast".to_vec())])
    );

    // 2. Cut 1037 -> INCLUDES independent W (idx=3) and EXCLUDES post-jump decision (idx=4)!
    let dst_1037 = tmp.path().join("raft_1037.db");
    let r1037 = restore_versioned(&blobs, "raft-grp", 1037, &dst_1037, deadline()).unwrap();
    assert_eq!(r1037.restored_raft_index, Some(3));
    assert_eq!(
        inspect_tree1(&dst_1037),
        BTreeMap::from([
            (b"k1".to_vec(), b"fast".to_vec()),
            (b"k2".to_vec(), b"stalled".to_vec()),
            (b"k3".to_vec(), b"independent-W".to_vec()),
        ])
    );

    // 3. Cut 1041 inside crash gap (unknown_from = 1040 <= 1041) -> Unrestorable::Inexact!
    let err_inexact = restore_versioned(
        &blobs,
        "raft-grp",
        1041,
        &tmp.path().join("raft_1041.db"),
        deadline(),
    )
    .unwrap_err();
    assert_eq!(
        err_inexact.downcast_ref::<Unrestorable>(),
        Some(&Unrestorable::Inexact {
            asked: 1041,
            from: 1040,
        })
    );

    // 4. Unclosed second 1045 -> Unrestorable::NotYetArchived!
    let err_unclosed = restore_versioned(
        &blobs,
        "raft-grp",
        1045,
        &tmp.path().join("raft_1045.db"),
        deadline(),
    )
    .unwrap_err();
    assert_eq!(
        err_unclosed.downcast_ref::<Unrestorable>(),
        Some(&Unrestorable::NotYetArchived {
            asked: 1045,
            through: 1042,
        })
    );
}

// ---------------------------------------------------------------------------
// Suite 4: Multi-Lane Epoch Seal Boundary (`9, 12, 13` / seal `14`)
// ---------------------------------------------------------------------------

/// Suite 4 (`AC-T1.12.4`, `T-T1.3.1`): multi-lane parallel redo records with out-of-order
/// timestamps across lanes (`9, 12, 13`) and `Op::EpochSeal(14)`:
/// - partially sealed (missing `m13`) -> shipper refuses to ship partial epoch (`0` segments);
/// - fully sealed (`9, 12, 13` + `seal14`) -> shipper ships `[m9, m12, m13]` and exact-cut restore
///   at `1037` keeps `{base, 9, 12}` while strictly excluding `13` (`1040`).
#[test]
fn suite_4_multi_lane_epoch_seal_9_12_13_seal_14() {
    let tmp = tempfile::tempdir().unwrap();
    let src_path = tmp.path().join("epoch_src.db");
    let src_dir = versioned_dir_of(&src_path);
    std::fs::create_dir_all(&src_dir).unwrap();
    let blobs = MemBlobs::new(1024 * 1024);

    // Seed durable checkpoint at ts=7 (commit_sec=1035) on a 2-lane Files disk.
    let disk = Arc::new(Files::open(&src_dir, 2).unwrap());
    let (now, clock) = fake_sec_clock(1035);
    {
        let st =
            switch::open_with_disk(src_path.to_str().unwrap(), false, None, Some(disk.clone()))
                .unwrap();
        st.set_commit_sec_clock(Arc::clone(&clock));
        for i in 1..=7u64 {
            st.apply_resolved(
                &[Op::Put {
                    tree: 1,
                    key: format!("k{i}").into_bytes(),
                    value: format!("v{i}").into_bytes(),
                }],
                CommitDurability::SyncInline,
            )
            .unwrap();
        }
        st.checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    }

    let put_op = |n: u64| {
        vec![Op::Put {
            tree: 1,
            key: format!("k{n}").into_bytes(),
            value: format!("v{n}").into_bytes(),
        }]
    };
    let m9 = redo::encode_epoch_member_with_meta(
        9,
        &put_op(9),
        CommitMeta {
            commit_sec: Some(1036),
            raft_index: None,
        },
    )
    .unwrap();
    let m12 = redo::encode_epoch_member_with_meta(
        12,
        &put_op(12),
        CommitMeta {
            commit_sec: Some(1037),
            raft_index: None,
        },
    )
    .unwrap();
    let m13 = redo::encode_epoch_member_with_meta(
        13,
        &put_op(13),
        CommitMeta {
            commit_sec: Some(1040),
            raft_index: None,
        },
    )
    .unwrap();
    let seal14 = redo::encode(
        14,
        &[Op::EpochSeal {
            from_ts: 7,
            members: EpochMembers {
                floor: 7,
                split_ts: 7,
                below: Tally::default(),
                above: redo::tally([m9.as_slice(), m12.as_slice(), m13.as_slice()]).unwrap(),
            },
        }],
    )
    .unwrap();

    // 1. Write PARTIAL epoch (m9 + seal14 on lane 0, m12 on lane 1, MISSING m13!).
    let partial_l0 = [m9.clone(), seal14.clone()].concat();
    disk.write_sync(File::Redo { lane: 0, turn: 1 }, 0, &partial_l0)
        .unwrap();
    disk.write_sync(File::Redo { lane: 1, turn: 1 }, 0, &m12)
        .unwrap();

    let st_partial =
        switch::open_with_disk(src_path.to_str().unwrap(), false, None, Some(disk.clone()))
            .unwrap();
    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "epoch".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &st_partial,
        &blobs,
        deadline(),
    )
    .unwrap();
    shipper
        .export_base(&st_partial, &blobs, 256 * 1024, deadline())
        .unwrap();
    let shipped_partial = shipper.ship(&st_partial, &blobs, deadline()).unwrap();
    assert_eq!(
        shipped_partial.segments, 0,
        "partially sealed epoch missing m13 must NEVER be shipped"
    );
    drop(st_partial);

    // 2. Write COMPLETE epoch (m9 + m13 + seal14 on lane 0, m12 on lane 1) and reopen storage!
    let full_l0 = [m9, m13, seal14].concat();
    disk.truncate(File::Redo { lane: 0, turn: 1 }, 0).unwrap();
    disk.write_sync(File::Redo { lane: 0, turn: 1 }, 0, &full_l0)
        .unwrap();
    disk.truncate(File::Redo { lane: 1, turn: 1 }, 0).unwrap();
    disk.write_sync(File::Redo { lane: 1, turn: 1 }, 0, &m12)
        .unwrap();

    let st_full =
        switch::open_with_disk(src_path.to_str().unwrap(), false, None, Some(disk)).unwrap();
    now.store(1041, Ordering::Release);
    let shipped_full = shipper
        .ship_final_through(&st_full, &blobs, deadline())
        .unwrap();
    assert_eq!(shipped_full.segments, 1);
    drop(shipper);
    drop(st_full);

    let read_keys = |path: &std::path::Path| -> Vec<String> {
        let st = switch::open(path.to_str().unwrap(), false, None).unwrap();
        let mut buf = Vec::new();
        let _ = st.export_consistent_base(&mut buf).unwrap();
        let sim = Arc::new(amphora_engine::storage::versioned::disk::Simulated::new(0, 1).unwrap());
        let reader = amphora_engine::storage::versioned::durable::SnapshotReader::open(
            std::io::Cursor::new(buf.as_slice()),
        )
        .unwrap();
        let _ = reader.install_to_disk(&*sim, None).unwrap();
        let vdb = amphora_engine::storage::versioned::durable::Database::open(sim, 128, 2, || {
            Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
        })
        .unwrap();
        let snap = vdb.snapshot().unwrap();
        let mut d = amphora_engine::storage::versioned::blink::Descender::new();
        let rows = vdb.scan(&mut d, &snap, 1, None, usize::MAX).unwrap();
        vdb.close_snapshot(snap);
        rows.into_iter()
            .map(|(k, _)| String::from_utf8(k).unwrap())
            .collect()
    };

    // Cut 1037 keeps {k1..k7, k9, k12} and strictly excludes k13 (1040)!
    let dst_1037 = tmp.path().join("epoch_1037.db");
    restore_versioned(&blobs, "epoch", 1037, &dst_1037, deadline()).unwrap();
    let keys_1037 = read_keys(&dst_1037);
    assert!(keys_1037.contains(&"k9".to_owned()));
    assert!(keys_1037.contains(&"k12".to_owned()));
    assert!(!keys_1037.contains(&"k13".to_owned()));

    // Cut 1040 keeps all including k13!
    let dst_1040 = tmp.path().join("epoch_1040.db");
    restore_versioned(&blobs, "epoch", 1040, &dst_1040, deadline()).unwrap();
    let keys_1040 = read_keys(&dst_1040);
    assert!(keys_1040.contains(&"k9".to_owned()));
    assert!(keys_1040.contains(&"k12".to_owned()));
    assert!(keys_1040.contains(&"k13".to_owned()));
}

// ---------------------------------------------------------------------------
// Suite 5: Generation Swap (`install_snapshot`) & `Link::Gap` Handling
// ---------------------------------------------------------------------------

/// Suite 5 (`AC-T1.12.4`): `install_snapshot` advances `gen_id` (`0 -> 1`); shipper detects the
/// generation boundary explicitly, refuses restoring across the unbridged gap, exports a fresh
/// base on `gen_id = 1`, and restores cleanly past the new generation.
#[test]
fn suite_5_generation_swap_and_link_gap_handling() {
    let tmp = tempfile::tempdir().unwrap();
    let src_path = tmp.path().join("gen_src.db");
    let blobs = MemBlobs::new(1024 * 1024);
    let (now, clock) = fake_sec_clock(1035);

    let (_db, conn) =
        open_versioned_database(&src_path, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let storage = conn.versioned_storage().unwrap();
    storage.set_commit_sec_clock(Arc::clone(&clock));

    exec_sql_retry(&conn, "CREATE TABLE g (id INTEGER PRIMARY KEY, phase TEXT)");
    exec_sql_retry(&conn, "INSERT INTO g VALUES (1, 'gen0-base')");

    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "gen".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();
    let b0 = shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();
    assert_eq!(b0.gen_id, 0);

    now.store(1036, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO g VALUES (2, 'gen0-post')");
    now.store(1037, Ordering::Release);
    shipper.ship(&storage, &blobs, deadline()).unwrap();

    // Swap active generation via `Storage::install_snapshot` (`gen_id: 0 -> 1`).
    let mut snap_bytes = Vec::new();
    let exported = storage.export_consistent_base(&mut snap_bytes).unwrap();
    let (new_gen, _) = storage
        .install_snapshot(
            std::io::Cursor::new(snap_bytes.as_slice()),
            Some(AppliedReadPoint {
                applied_index: 0,
                applied_term: 0,
                closed_micros: 0,
                mvcc_ts: exported.snap_ts,
                gen_id: 1,
            }),
            None,
        )
        .unwrap();
    assert_eq!(new_gen, 1);

    // Commit on gen_id = 1 BEFORE exporting a fresh base -> shipper detects gen swap & marks Gap!
    now.store(1038, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO g VALUES (3, 'gen1-unbridged')");
    now.store(1039, Ordering::Release);
    shipper
        .ship_final_through(&storage, &blobs, deadline())
        .unwrap();
    assert_eq!(shipper.active_gen_id(), 1);
    assert!(shipper.needs_base());

    // Second 1036 (on gen 0) STILL restores cleanly!
    let dst_1036 = tmp.path().join("gen_1036.db");
    restore_versioned(&blobs, "gen", 1036, &dst_1036, deadline()).unwrap();
    let (_d0, c0) =
        open_versioned_database(&dst_1036, DialectKind::Sqlite, crate::memory::process()).unwrap();
    assert_eq!(exec_sql_retry(&c0, "SELECT id FROM g ORDER BY id").len(), 2);

    // Second 1038 (on gen 1 before fresh base) MUST REFUSE with `NoBase(1038)`.
    let gap_err = restore_versioned(
        &blobs,
        "gen",
        1038,
        &tmp.path().join("gen_1038_gap.db"),
        deadline(),
    )
    .unwrap_err();
    assert_eq!(
        gap_err.downcast_ref::<Unrestorable>(),
        Some(&Unrestorable::NoBase(1038)),
        "expected NoBase(1038), got {gap_err:#}"
    );
    assert!(!versioned_dir_of(&tmp.path().join("gen_1038_gap.db")).exists());

    // Export fresh base on gen_id = 1, write at 1040, ship, and restore cleanly!
    let b1 = shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();
    assert_eq!(b1.gen_id, 1);
    assert!(!shipper.needs_base());

    now.store(1040, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO g VALUES (4, 'gen1-after-base')");
    shipper
        .ship_final_through(&storage, &blobs, deadline())
        .unwrap();
    drop(shipper);
    drop(storage);
    drop(conn);
    drop(_db);

    let dst_1040 = tmp.path().join("gen_1040.db");
    restore_versioned(&blobs, "gen", 1040, &dst_1040, deadline()).unwrap();
    let (_d1, c1) =
        open_versioned_database(&dst_1040, DialectKind::Sqlite, crate::memory::process()).unwrap();
    assert_eq!(exec_sql_retry(&c1, "SELECT id FROM g ORDER BY id").len(), 4);
}

// ---------------------------------------------------------------------------
// Suite 6: Tight Memory Budget (`AC-MB.1.2`) & Chunked Ranged-Get Streaming
// ---------------------------------------------------------------------------

fn incompressible_hex(seed: u64, bytes: usize) -> String {
    let mut st = seed;
    let mut out = String::with_capacity(bytes * 2);
    for _ in 0..bytes {
        let byte = u8::try_from(super::super::drill::next_random(&mut st) & 0xff).unwrap();
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Suite 6 (`AC-MB.1.2`): restore a multi-chunk base and multi-part redo segment under a memory
/// budget smaller than the base size -> succeeds via ranged gets with zero leaked budget bytes;
/// zero-room budget refuses cleanly (`PastRoom` / `SegmentPastRoom`) creating ZERO files.
#[test]
fn suite_6_tight_memory_budget_ranged_gets_and_clean_refusals() {
    let tmp = tempfile::tempdir().unwrap();
    let src_path = tmp.path().join("tight_src.db");
    // Use small object_max (2048 B) to force multi-chunk base and multi-part redo segments.
    let blobs = MemBlobs::new(2048);
    let (now, clock) = fake_sec_clock(4000);

    let (_db, conn) =
        open_versioned_database(&src_path, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let storage = conn.versioned_storage().unwrap();
    storage.set_commit_sec_clock(Arc::clone(&clock));

    exec_sql_retry(
        &conn,
        "CREATE TABLE big (id INTEGER PRIMARY KEY, body TEXT)",
    );
    for i in 1..=60i64 {
        let text = incompressible_hex(u64::try_from(i).unwrap().wrapping_mul(0x9e37), 80);
        exec_sql_retry(&conn, &format!("INSERT INTO big VALUES ({i}, '{text}')"));
    }

    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "tight".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();
    let manifest = shipper
        .export_base(&storage, &blobs, 1024, deadline())
        .unwrap();
    assert!(
        manifest.chunks >= 3,
        "non-vacuity: base must span >= 3 chunks, got {}",
        manifest.chunks
    );
    assert!(manifest.total_bytes > 2048);

    // Post-base writes spanning multiple redo segments.
    now.store(4001, Ordering::Release);
    for i in 61..=75i64 {
        let text = incompressible_hex(u64::try_from(i).unwrap().wrapping_mul(0xbf58), 80);
        exec_sql_retry(&conn, &format!("INSERT INTO big VALUES ({i}, '{text}')"));
    }
    let want_digest = digest_versioned(&conn, DialectKind::Sqlite).unwrap();
    let shipped = shipper
        .ship_final_through(&storage, &blobs, deadline())
        .unwrap();
    assert!(
        shipped.segments >= 2,
        "non-vacuity: post-base redo must span >= 2 segments, got {}",
        shipped.segments
    );

    // 1. Restore under a tight memory budget strictly SMALLER than `manifest.total_bytes` AND
    // smaller than one base chunk (900 bytes room for Use::Chunks < manifest.chunk_bytes == 1024).
    drop(shipper);
    drop(storage);
    drop(conn);
    drop(_db);
    let tight_budget = fixed_memory(900);
    let tight_stream = tight_budget.stream(Use::Chunks);
    let tight_room = tight_budget.stream_room(Use::Chunks).unwrap();
    drop(tight_stream);
    assert!(
        tight_room > 0 && tight_room < manifest.chunk_bytes,
        "non-vacuity: tight stream room ({tight_room}) must be < chunk_bytes ({})",
        manifest.chunk_bytes
    );

    blobs.reset_counters();
    let dst = tmp.path().join("tight_restored.db");
    restore_versioned_within(
        RestoreRequest {
            blobs: &blobs,
            prefix: "tight",
            second: 4001,
            path: &dst,
            memory: &tight_budget,
            until: deadline(),
        },
        &mut super::super::drill::Unpaced,
    )
    .unwrap();

    assert!(
        u64::try_from(blobs.get_range_calls()).unwrap() > manifest.chunks,
        "tight budget must fetch base chunks in multiple ranged gets ({} calls for {} chunks)",
        blobs.get_range_calls(),
        manifest.chunks
    );
    assert!(
        u64::try_from(blobs.max_get_range_len()).unwrap() <= tight_room,
        "every get_range ({}) must stay within tight stream room ({tight_room})",
        blobs.max_get_range_len()
    );
    assert_eq!(
        tight_budget.held(Use::Chunks),
        0,
        "zero leaked Use::Chunks budget bytes after restore"
    );

    let (_rdb, rconn) =
        open_versioned_database(&dst, DialectKind::Sqlite, crate::memory::process()).unwrap();
    assert_eq!(
        digest_versioned(&rconn, DialectKind::Sqlite).unwrap(),
        want_digest
    );

    // 2. Zero-room budget -> refuses PastRoom creating ZERO files!
    let zero_budget = fixed_memory(0);
    let refused_dst = tmp.path().join("no_room.db");
    let err = restore_versioned_within(
        RestoreRequest {
            blobs: &blobs,
            prefix: "tight",
            second: 4001,
            path: &refused_dst,
            memory: &zero_budget,
            until: deadline(),
        },
        &mut super::super::drill::Unpaced,
    )
    .unwrap_err();
    assert_eq!(
        err.downcast_ref::<Unrestorable>(),
        Some(&Unrestorable::PastRoom { base: manifest.id })
    );
    assert!(!versioned_dir_of(&refused_dst).exists());
    assert!(!restoring_versioned_dir_of(&refused_dst).exists());
    assert_eq!(zero_budget.held(Use::Chunks), 0);

    // 3. Budget holding 1 byte (enough for base_part = 1, too small for redo segment `log_part = 0`!)
    // -> refuses SegmentPastRoom creating ZERO files!
    let tiny_seg_budget = fixed_memory(1);
    let refused_seg_dst = tmp.path().join("no_seg_room.db");
    let seg_err = restore_versioned_within(
        RestoreRequest {
            blobs: &blobs,
            prefix: "tight",
            second: 4001,
            path: &refused_seg_dst,
            memory: &tiny_seg_budget,
            until: deadline(),
        },
        &mut super::super::drill::Unpaced,
    )
    .unwrap_err();
    assert!(
        matches!(
            seg_err.downcast_ref::<Unrestorable>(),
            Some(Unrestorable::SegmentPastRoom { .. })
        ),
        "expected SegmentPastRoom, got {seg_err:#}"
    );
    assert!(!versioned_dir_of(&refused_seg_dst).exists());
    assert!(!restoring_versioned_dir_of(&refused_seg_dst).exists());
    assert_eq!(tiny_seg_budget.held(Use::Chunks), 0);
}

// ---------------------------------------------------------------------------
// Suite 7: Tamper, Truncation & Interrupted Restore (`safe-to-rerun`)
// ---------------------------------------------------------------------------

/// Suite 7 (`AC-T1.12.4`, `safe-to-rerun`): 1-bit flip in base chunk or redo segment and chunk
/// truncation all fail closed with zero created target DB; crashed `.restoring-versioned` blocks
/// restore until explicitly cleaned up, then retry succeeds cleanly.
#[test]
fn suite_7_tamper_truncation_and_interrupted_restore_safe_to_rerun() {
    let tmp = tempfile::tempdir().unwrap();
    let src_path = tmp.path().join("tamper_src.db");
    let blobs = MemBlobs::new(1024 * 1024);
    let (now, clock) = fake_sec_clock(5000);

    let (_db, conn) =
        open_versioned_database(&src_path, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let storage = conn.versioned_storage().unwrap();
    storage.set_commit_sec_clock(Arc::clone(&clock));
    exec_sql_retry(&conn, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
    exec_sql_retry(&conn, "INSERT INTO t VALUES (1, 'base')");

    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "tamper".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();
    shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();

    now.store(5001, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO t VALUES (2, 'post')");
    shipper
        .ship_final_through(&storage, &blobs, deadline())
        .unwrap();
    drop(shipper);
    drop(storage);
    drop(conn);
    drop(_db);

    // 1. Flip 1 bit in a base chunk -> refused, zero target DB left behind.
    {
        let bad_blobs = MemBlobs {
            object_max: blobs.object_max,
            objects: Arc::new(Mutex::new(blobs.objects.lock().unwrap().clone())),
            get_range_calls: Arc::new(AtomicUsize::new(0)),
            max_get_range_len: Arc::new(AtomicUsize::new(0)),
        };
        let chunk_keys = bad_blobs.keys_with_prefix("tamper/v2/chunks/");
        bad_blobs.flip_bit(&chunk_keys[0], SUM_BYTES + 4);
        let dst = tmp.path().join("bad_chunk.db");
        assert!(restore_versioned(&bad_blobs, "tamper", 5001, &dst, deadline()).is_err());
        assert!(!versioned_dir_of(&dst).exists());
        assert!(!restoring_versioned_dir_of(&dst).exists());
    }

    // 2. Truncate a base chunk -> refused, zero target DB left behind.
    {
        let bad_blobs = MemBlobs {
            object_max: blobs.object_max,
            objects: Arc::new(Mutex::new(blobs.objects.lock().unwrap().clone())),
            get_range_calls: Arc::new(AtomicUsize::new(0)),
            max_get_range_len: Arc::new(AtomicUsize::new(0)),
        };
        let chunk_keys = bad_blobs.keys_with_prefix("tamper/v2/chunks/");
        bad_blobs.truncate(&chunk_keys[0], SUM_BYTES + 10);
        let dst = tmp.path().join("trunc_chunk.db");
        assert!(restore_versioned(&bad_blobs, "tamper", 5001, &dst, deadline()).is_err());
        assert!(!versioned_dir_of(&dst).exists());
        assert!(!restoring_versioned_dir_of(&dst).exists());
    }

    // 3. Flip 1 bit in a redo segment -> refused, zero target DB left behind.
    {
        let bad_blobs = MemBlobs {
            object_max: blobs.object_max,
            objects: Arc::new(Mutex::new(blobs.objects.lock().unwrap().clone())),
            get_range_calls: Arc::new(AtomicUsize::new(0)),
            max_get_range_len: Arc::new(AtomicUsize::new(0)),
        };
        let redo_keys = bad_blobs.keys_with_prefix("tamper/v2/redo/");
        bad_blobs.flip_bit(&redo_keys[0], SUM_BYTES + 5);
        let dst = tmp.path().join("bad_redo.db");
        assert!(restore_versioned(&bad_blobs, "tamper", 5001, &dst, deadline()).is_err());
        assert!(!versioned_dir_of(&dst).exists());
        assert!(!restoring_versioned_dir_of(&dst).exists());
    }

    // 4. Simulate interrupted restore leaving `<target>.restoring-versioned/` on disk.
    let crashed_dst = tmp.path().join("crashed_retry.db");
    let stale_staging = restoring_versioned_dir_of(&crashed_dst);
    std::fs::create_dir_all(&stale_staging).unwrap();
    std::fs::write(stale_staging.join("partial"), b"half").unwrap();

    // Restore refuses cleanly without clobbering the leftover staging dir.
    assert!(restore_versioned(&blobs, "tamper", 5001, &crashed_dst, deadline()).is_err());
    assert!(!versioned_dir_of(&crashed_dst).exists());
    assert!(stale_staging.exists());

    // After explicit cleanup, retry succeeds cleanly!
    cleanup_restoring_versioned(&crashed_dst).unwrap();
    restore_versioned(&blobs, "tamper", 5001, &crashed_dst, deadline()).unwrap();
    let (_rdb, rconn) =
        open_versioned_database(&crashed_dst, DialectKind::Sqlite, crate::memory::process())
            .unwrap();
    assert_eq!(
        exec_sql_retry(&rconn, "SELECT id FROM t ORDER BY id").len(),
        2
    );
}

// ---------------------------------------------------------------------------
// Suite 8: Paced Continuous Restore-and-Check (`T-T1.12.C8`) & Background Driver
// ---------------------------------------------------------------------------

struct CountingPace {
    ready_calls: usize,
    done_calls: usize,
    done_bytes: u64,
    inner: Pacer,
}

impl Pace for CountingPace {
    fn ready(&mut self) -> anyhow::Result<()> {
        self.ready_calls += 1;
        self.inner.ready()
    }

    fn done(&mut self, file: Option<&std::fs::File>, bytes: u64) -> anyhow::Result<()> {
        self.done_calls += 1;
        self.done_bytes += bytes;
        self.inner.done(file, bytes)
    }
}

/// Suite 8 (`T-T1.12.C8`): paced restore-and-check under `CheckPolicy::Shared` against active
/// `Foreground::call()` load invokes `Pace` across base chunks, redo segments, engine recovery
/// (`RecoveryPaceHook`), `PRAGMA integrity_check`, and `RowDigest`, detects row mismatches, stops
/// cleanly with `Stopped` on foreground shutdown, and drives `VersionedShippingHandle` end-to-end.
#[test]
fn suite_8_paced_continuous_restore_and_check_and_shipping_driver() {
    let tmp = tempfile::tempdir().unwrap();
    let src_path = tmp.path().join("paced_src.db");
    let blobs = Arc::new(MemBlobs::new(2048));
    let (now, clock) = fake_sec_clock(6000);

    let (_db, conn) =
        open_versioned_database(&src_path, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let storage = conn.versioned_storage().unwrap();
    storage.set_commit_sec_clock(Arc::clone(&clock));

    exec_sql_retry(&conn, "CREATE TABLE p (id INTEGER PRIMARY KEY, body TEXT)");
    for i in 1..=25i64 {
        exec_sql_retry(
            &conn,
            &format!("INSERT INTO p VALUES ({i}, 'base-{}')", "a".repeat(80)),
        );
    }

    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "paced".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &storage,
        blobs.as_ref(),
        deadline(),
    )
    .unwrap();
    let manifest = shipper
        .export_base(&storage, blobs.as_ref(), 1024, deadline())
        .unwrap();

    now.store(6001, Ordering::Release);
    for i in 26..=30i64 {
        exec_sql_retry(&conn, &format!("INSERT INTO p VALUES ({i}, 'post-{i}')"));
    }
    let want_digest = digest_versioned(&conn, DialectKind::Sqlite).unwrap();
    let shipped = shipper
        .ship_final_through(&storage, blobs.as_ref(), deadline())
        .unwrap();
    assert!(shipped.segments >= 1);

    // 1. Paced check under `CheckPolicy::Shared(Duration::ZERO)` with active foreground call held!
    let foreground = Arc::new(Foreground::default());
    let meter = Arc::new(DrillMeter::default());
    let counters = CheckCounters::default();
    let policy = CheckPolicy::Shared(Duration::ZERO).pace().unwrap();
    let mut spy = CountingPace {
        ready_calls: 0,
        done_calls: 0,
        done_bytes: 0,
        inner: Pacer::new(Arc::clone(&foreground), Arc::clone(&meter), policy),
    };
    let held_call = foreground.call();
    let scratch = tmp.path().join("paced_scratch.db");
    let source_ok = |_: u64| Ok(Some(want_digest.clone()));
    let outcome = restore_and_check_versioned_within(
        CheckRequest {
            blobs: blobs.as_ref(),
            prefix: "paced",
            second: 6001,
            scratch: &scratch,
            source: &source_ok,
            counters: &counters,
            memory: &crate::memory::process(),
            until: deadline(),
        },
        &mut spy,
    )
    .unwrap();
    drop(held_call);

    assert!(matches!(outcome.check, Check::Passed { second: 6001, .. }));
    assert_eq!(counters.passed.load(Ordering::Relaxed), 1);
    assert_eq!(counters.failed.load(Ordering::Relaxed), 0);
    // Must pace: base chunks + redo segments + >= 5 engine replay steps + integrity + digest!
    let min_expected_steps = usize::try_from(manifest.chunks).unwrap() + shipped.segments + 5 + 2;
    assert!(
        spy.ready_calls >= min_expected_steps,
        "expected >= {min_expected_steps} paced ready() steps (base+redo+replay+integrity+digest), got {}",
        spy.ready_calls
    );
    assert!(
        meter.forced.load(Ordering::Relaxed) >= u64::try_from(min_expected_steps).unwrap(),
        "Shared policy must step through active foreground load via forced steps"
    );

    // 2. Mismatched source digest -> Check::Failed { why: CheckFailure::Rows }!
    remove_versioned(&scratch).unwrap();
    let bad_digest = RowDigest(vec![("p".to_owned(), 999, [0u8; 32])]);
    let source_bad = |_: u64| Ok(Some(bad_digest.clone()));
    let fail_out = restore_and_check_versioned(
        blobs.as_ref(),
        "paced",
        &scratch,
        &source_bad,
        &counters,
        deadline(),
    )
    .unwrap();
    assert!(matches!(
        fail_out.check,
        Check::Failed {
            second: 6001,
            why: CheckFailure::Rows { .. }
        }
    ));
    assert_eq!(counters.failed.load(Ordering::Relaxed), 1);

    // 3. Foreground shutdown during Yield::Fully paced check stops cleanly with `Stopped` uncounted!
    remove_versioned(&scratch).unwrap();
    let fg_stop = Arc::new(Foreground::default());
    let meter_stop = Arc::new(DrillMeter::default());
    let counters_stop = Arc::new(CheckCounters::default());
    let held = fg_stop.call();
    let blobs_t = Arc::clone(&blobs);
    let scratch_t = scratch.clone();
    let want_t = want_digest.clone();
    let counters_t = Arc::clone(&counters_stop);
    let fg_t = Arc::clone(&fg_stop);
    let handle = std::thread::spawn(move || {
        let mut pacer = Pacer::new(fg_t, meter_stop, Yield::Fully);
        let src = |_: u64| Ok(Some(want_t.clone()));
        restore_and_check_versioned_within(
            CheckRequest {
                blobs: blobs_t.as_ref(),
                prefix: "paced",
                second: 6001,
                scratch: &scratch_t,
                source: &src,
                counters: &counters_t,
                memory: &crate::memory::process(),
                until: deadline(),
            },
            &mut pacer,
        )
    });
    fg_stop.end();
    drop(held);
    let stop_err = handle.join().unwrap().unwrap_err();
    assert_eq!(stop_err.downcast_ref::<Stopped>(), Some(&Stopped));
    assert_eq!(counters_stop.passed.load(Ordering::Relaxed), 0);
    assert_eq!(counters_stop.failed.load(Ordering::Relaxed), 0);

    // 4. Event-driven `VersionedShippingHandle` runs background shipping + continuous check + clean
    // shutdown.
    let bg_blobs: Arc<dyn Blobs> = Arc::new(MemBlobs::new(1024 * 1024));
    let bg_scratch = tmp.path().join("bg_check.db");
    let expected_bg = Arc::new(Mutex::new(BTreeMap::<u64, RowDigest>::new()));
    expected_bg
        .lock()
        .unwrap()
        .insert(6001, want_digest.clone());
    let oracle_map = Arc::clone(&expected_bg);
    let handle = VersionedShippingHandle::start(
        Arc::clone(&storage),
        VersionedArchive {
            blobs: Arc::clone(&bg_blobs),
            prefix: "bg".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory_cap: 256 * 1024,
            memory: crate::memory::process(),
            patience: Duration::from_secs(30),
            check: CheckPolicy::Scratch(Some(bg_scratch)),
            source_digest: Some(Arc::new(move |sec| {
                Ok(oracle_map.lock().unwrap().get(&sec).cloned())
            })),
            source_path: Some(src_path.clone()),
        },
        deadline(),
    )
    .unwrap();
    let shipping = handle.shipping();
    shipping
        .wait(deadline(), |s| s.bases >= 1 && s.rounds >= 1)
        .unwrap();

    now.store(6002, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO p VALUES (31, 'bg-event')");
    let digest_6002 = digest_versioned(&conn, DialectKind::Sqlite).unwrap();
    expected_bg.lock().unwrap().insert(6002, digest_6002);
    now.store(6003, Ordering::Release);
    handle.notify_commit();
    shipping
        .wait(deadline(), |s| {
            s.shipped.segments >= 1 && matches!(s.last_check, Some(Check::Passed { .. }))
        })
        .unwrap();
    handle.shutdown().unwrap();
    let final_status = shipping.status().unwrap();
    assert!(final_status.ended);
    assert_eq!(final_status.failures, 0);
    assert!(shipping.checks().passed.load(Ordering::Relaxed) >= 1);
}

// ---------------------------------------------------------------------------
// Suite 9: Retention Expiration (`expire_versioned`)
// ---------------------------------------------------------------------------

/// Suite 9 (`AC-T1.12.1`): `expire_versioned` deletes old bases, chunks, and segments preceding
/// the retention floor while strictly preserving restorability of every second at or after the
/// retention boundary.
#[test]
fn suite_9_retention_expiration_preserves_unexpired_seconds() {
    let tmp = tempfile::tempdir().unwrap();
    let src_path = tmp.path().join("ret_src.db");
    let blobs = MemBlobs::new(1024 * 1024);
    let (now, clock) = fake_sec_clock(1000);

    let (_db, conn) =
        open_versioned_database(&src_path, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let storage = conn.versioned_storage().unwrap();
    storage.set_commit_sec_clock(Arc::clone(&clock));
    exec_sql_retry(&conn, "CREATE TABLE r (id INTEGER PRIMARY KEY)");
    exec_sql_retry(&conn, "INSERT INTO r VALUES (1)");

    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "ret".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();

    // Base 1 at 1000, writes at 1005.
    let b1 = shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();
    now.store(1005, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO r VALUES (2)");
    now.store(1006, Ordering::Release);
    shipper.ship(&storage, &blobs, deadline()).unwrap();

    // Base 2 at 1010, writes at 1015.
    now.store(1010, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO r VALUES (3)");
    let d1010 = digest_versioned(&conn, DialectKind::Sqlite).unwrap();
    let b2 = shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();
    now.store(1015, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO r VALUES (4)");
    let d1015 = digest_versioned(&conn, DialectKind::Sqlite).unwrap();
    now.store(1016, Ordering::Release);
    shipper.ship(&storage, &blobs, deadline()).unwrap();

    // Base 3 at 1020, writes at 1025.
    now.store(1020, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO r VALUES (5)");
    let d1020 = digest_versioned(&conn, DialectKind::Sqlite).unwrap();
    let _b3 = shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();
    now.store(1025, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO r VALUES (6)");
    let d1025 = digest_versioned(&conn, DialectKind::Sqlite).unwrap();
    shipper
        .ship_final_through(&storage, &blobs, deadline())
        .unwrap();
    drop(shipper);
    drop(storage);
    drop(conn);
    drop(_db);

    assert_ne!(b1.id, b2.id);

    // Expire everything older than 15 seconds before 1025 -> retention floor = 1010!
    let deleted = expire_versioned(&blobs, "ret", 1025, 15, deadline()).unwrap();
    assert!(
        deleted >= 3,
        "expected base 1 + its chunks + old redo deleted, got {deleted}"
    );

    // Base 1's chunks and manifest must be gone.
    assert!(
        blobs
            .keys_with_prefix(&format!("ret/v2/chunks/{:020}/", b1.id))
            .is_empty(),
        "expired base 1 chunks must be deleted"
    );

    // Unexpired seconds 1010, 1015, 1020, 1025 MUST all restore identically!
    for (sec, want) in [
        (1010u64, &d1010),
        (1015u64, &d1015),
        (1020u64, &d1020),
        (1025u64, &d1025),
    ] {
        let dst = tmp.path().join(format!("ret_keep_{sec}.db"));
        restore_versioned(&blobs, "ret", sec, &dst, deadline()).unwrap();
        let (_rdb, rconn) =
            open_versioned_database(&dst, DialectKind::Sqlite, crate::memory::process()).unwrap();
        assert_eq!(
            digest_versioned(&rconn, DialectKind::Sqlite).unwrap(),
            *want,
            "retention broke restore at unexpired second {sec}"
        );
    }

    // Expired second 1005 MUST refuse BeforeArchive!
    let expired_err = restore_versioned(
        &blobs,
        "ret",
        1005,
        &tmp.path().join("ret_expired_1005.db"),
        deadline(),
    )
    .unwrap_err();
    assert_eq!(
        expired_err.downcast_ref::<Unrestorable>(),
        Some(&Unrestorable::BeforeArchive(1005))
    );
}

/// Additional coverage: standalone `unknown_from` mark-gap `Unrestorable::Inexact`, `T-T1.12.X2`
/// empty pre-jump `PitrClose { up_to_index: 0, closed_sec: 1039 }`, `VersionedShipper` reopen
/// continuity, `sec_clock_from_ns`, and `VersionedShippingHandle::request_base` + `record_pitr_close`.
#[test]
fn suite_10_standalone_inexact_empty_pre_jump_close_and_shipper_reopen() {
    let ns_clock: super::super::Clock = Arc::new(|| 1037 * super::super::SECOND_NS);
    assert_eq!(sec_clock_from_ns(ns_clock)(), 1037);
    assert!(system_sec_clock()() > 0);

    // 1. Standalone mark-gap `unknown_from` -> Unrestorable::Inexact, plus shipper reopen continuity.
    let tmp = tempfile::tempdir().unwrap();
    let src_path = tmp.path().join("inexact_src.db");
    let blobs = MemBlobs::new(1024 * 1024);
    let (now, clock) = fake_sec_clock(1030);
    let (_db, conn) =
        open_versioned_database(&src_path, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let storage = conn.versioned_storage().unwrap();
    storage.set_commit_sec_clock(Arc::clone(&clock));
    exec_sql_retry(&conn, "CREATE TABLE m (id INTEGER PRIMARY KEY)");
    exec_sql_retry(&conn, "INSERT INTO m VALUES (1)");

    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "inexact".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();
    shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();
    now.store(1035, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO m VALUES (2)");
    shipper.mark_unknown_from(1032);
    now.store(1036, Ordering::Release);
    shipper
        .ship_final_through(&storage, &blobs, deadline())
        .unwrap();
    let shipped_ts_before = shipper.shipped_ts();
    assert!(shipped_ts_before > 0);

    let err = restore_versioned(
        &blobs,
        "inexact",
        1034,
        &tmp.path().join("inexact_1034.db"),
        deadline(),
    )
    .unwrap_err();
    assert_eq!(
        err.downcast_ref::<Unrestorable>(),
        Some(&Unrestorable::Inexact {
            asked: 1034,
            from: 1032,
        })
    );

    // Reopen shipper on the same archive and verify cursor continuity!
    let mut reopened = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "inexact".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();
    assert_eq!(reopened.shipped_ts(), shipped_ts_before);
    now.store(1038, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO m VALUES (3)");
    reopened
        .ship_final_through(&storage, &blobs, deadline())
        .unwrap();
    drop(reopened);
    drop(shipper);
    drop(storage);
    drop(conn);
    drop(_db);
    assert_eq!(
        newest_versioned_second(&blobs, "inexact", deadline()).unwrap(),
        Some(1038)
    );
    let dst_1038 = tmp.path().join("inexact_1038.db");
    restore_versioned_paced(
        &blobs,
        "inexact",
        1038,
        &dst_1038,
        &mut super::super::drill::Unpaced,
        deadline(),
    )
    .unwrap();
    let (_d, c) =
        open_versioned_database(&dst_1038, DialectKind::Sqlite, crate::memory::process()).unwrap();
    assert_eq!(exec_sql_retry(&c, "SELECT id FROM m ORDER BY id").len(), 3);
    drop(c);
    drop(_d);

    // 2. Replicated empty pre-jump `PitrClose { up_to_index: 0, closed_sec: 1039, unknown_from: None }`
    // (`T-T1.12.X2`) via background `VersionedShippingHandle` (`request_base` + `record_pitr_close`).
    let raft_src = tmp.path().join("x2_raft.db");
    let raft_storage = switch::open(raft_src.to_str().unwrap(), false, None).unwrap();
    let raft_blobs: Arc<dyn Blobs> = Arc::new(MemBlobs::new(1024 * 1024));
    let handle = VersionedShippingHandle::start(
        Arc::clone(&raft_storage),
        VersionedArchive {
            blobs: Arc::clone(&raft_blobs),
            prefix: "x2".to_owned(),
            mode: ArchiveMode::Replicated,
            dialect: Some(DialectKind::Sqlite),
            clock: None,
            memory_cap: 256 * 1024,
            memory: crate::memory::process(),
            patience: Duration::from_secs(30),
            check: CheckPolicy::Off,
            source_digest: None,
            source_path: None,
        },
        deadline(),
    )
    .unwrap();
    let shipping = handle.shipping();
    shipping.wait(deadline(), |s| s.bases >= 1).unwrap();
    handle.request_base().unwrap();
    shipping.wait(deadline(), |s| s.bases >= 2).unwrap();
    handle
        .record_pitr_close(PitrClose {
            up_to_index: 0,
            closed_sec: 1039,
            unknown_from: None,
        })
        .unwrap();
    handle.shutdown().unwrap();
    drop(raft_storage);

    let dst_x2 = tmp.path().join("x2_1037.db");
    let rx2 = restore_versioned(raft_blobs.as_ref(), "x2", 1037, &dst_x2, deadline()).unwrap();
    assert_eq!(rx2.cut.1, 0);
    assert_eq!(
        newest_versioned_second(raft_blobs.as_ref(), "x2", deadline()).unwrap(),
        Some(1039)
    );
}

// ---------------------------------------------------------------------------
// Suite 11: Adversarial Regression Coverage for V1 + V2 Blockers (#1–#13)
// ---------------------------------------------------------------------------

type OnCreateHook = Arc<dyn Fn(&str) -> Result<(), BlobRefusal> + Send + Sync>;

#[derive(Clone)]
struct HookBlobs {
    inner: MemBlobs,
    on_create: Arc<Mutex<Option<OnCreateHook>>>,
}

impl HookBlobs {
    fn new(object_max: usize) -> Self {
        Self {
            inner: MemBlobs::new(object_max),
            on_create: Arc::new(Mutex::new(None)),
        }
    }

    fn set_on_create(&self, hook: Option<OnCreateHook>) {
        *self.on_create.lock().unwrap() = hook;
    }

    fn keys(&self, prefix: &str) -> Vec<String> {
        self.inner.keys_with_prefix(prefix)
    }

    fn remove_key(&self, key: &str) {
        self.inner.objects.lock().unwrap().remove(key);
    }

    fn put_raw(&self, key: String, bytes: Vec<u8>) {
        self.inner.objects.lock().unwrap().insert(key, bytes);
    }
}

impl Blobs for HookBlobs {
    fn object_max(&self) -> usize {
        self.inner.object_max()
    }

    fn create(&self, key: &str, bytes: &[u8], until: Instant) -> Result<(), BlobRefusal> {
        let hook = self.on_create.lock().unwrap().clone();
        if let Some(h) = hook {
            h(key)?;
        }
        self.inner.create(key, bytes, until)
    }

    fn get(&self, key: &str, until: Instant) -> Result<Vec<u8>, BlobRefusal> {
        self.inner.get(key, until)
    }

    fn get_range(
        &self,
        key: &str,
        offset: u64,
        len: usize,
        until: Instant,
    ) -> Result<Vec<u8>, BlobRefusal> {
        self.inner.get_range(key, offset, len, until)
    }

    fn list(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
        until: Instant,
    ) -> Result<Listing, BlobRefusal> {
        self.inner.list(prefix, after, limit, until)
    }

    fn delete(&self, key: &str, until: Instant) -> Result<(), BlobRefusal> {
        self.inner.delete(key, until)
    }
}

fn inspect_tree1_keys(path: &std::path::Path) -> Vec<String> {
    let st = switch::open(path.to_str().unwrap(), false, None).unwrap();
    let mut buf = Vec::new();
    let _ = st.export_consistent_base(&mut buf).unwrap();
    let sim = Arc::new(amphora_engine::storage::versioned::disk::Simulated::new(0, 1).unwrap());
    let reader = amphora_engine::storage::versioned::durable::SnapshotReader::open(
        std::io::Cursor::new(buf.as_slice()),
    )
    .unwrap();
    let _ = reader.install_to_disk(&*sim, None).unwrap();
    let vdb = amphora_engine::storage::versioned::durable::Database::open(sim, 128, 2, || {
        Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
    })
    .unwrap();
    let snap = vdb.snapshot().unwrap();
    let mut d = amphora_engine::storage::versioned::blink::Descender::new();
    let rows = vdb.scan(&mut d, &snap, 1, None, usize::MAX).unwrap();
    vdb.close_snapshot(snap);
    rows.into_iter()
        .map(|(k, _)| String::from_utf8_lossy(&k).into_owned())
        .collect()
}

/// Blocker #1 (`AC-T1.12.1`, `AC-T1.12.4`): exporting a second base on the same generation MUST
/// NOT advance `shipped_ts` or `redo_pin` past unshipped commits between Base 1 and Base 2.
#[test]
fn regression_1_second_base_preserves_unshipped_commits() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("r1_standalone.db");
    let blobs = HookBlobs::new(1024 * 1024);
    let (now, clock) = fake_sec_clock(100);
    let (_db, conn) =
        open_versioned_database(&src, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let storage = conn.versioned_storage().unwrap();
    storage.set_commit_sec_clock(Arc::clone(&clock));
    exec_sql_retry(&conn, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    exec_sql_retry(&conn, "INSERT INTO t VALUES (1)");

    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "r1s".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();
    let b1 = shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();
    let shipped_after_b1 = shipper.shipped_ts();
    assert_eq!(shipped_after_b1, b1.snap_ts);

    now.store(101, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO t VALUES (2)");
    now.store(102, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO t VALUES (3)");
    let _b2 = shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();
    assert_eq!(shipper.shipped_ts(), shipped_after_b1);

    now.store(103, Ordering::Release);
    exec_sql_retry(&conn, "INSERT INTO t VALUES (4)");
    shipper
        .ship_final_through(&storage, &blobs, deadline())
        .unwrap();

    let dst_101 = tmp.path().join("r1s_101.db");
    restore_versioned(&blobs, "r1s", 101, &dst_101, deadline()).unwrap();
    let (_d, c) =
        open_versioned_database(&dst_101, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let rows = exec_sql_retry(&c, "SELECT id FROM t ORDER BY id");
    assert_eq!(rows.len(), 2);
}

/// Blocker #2 (`AC-T1.12.4`): missing segment, torn unsealed epoch, out-of-order/duplicate ts,
/// empty segment, and conflicting overlapping retried segments refuse fail-closed, while
/// byte-identical overlapping retried segments succeed.
#[test]
fn regression_2_segment_chain_seal_and_overlap_verification() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("r2_src.db");
    let blobs = HookBlobs::new(1024 * 1024);
    let (_now, clock) = fake_sec_clock(1000);
    let storage = switch::open(src.to_str().unwrap(), false, None).unwrap();
    storage.set_commit_sec_clock(Arc::clone(&clock));
    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "r2".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();
    let base = shipper
        .export_base(&storage, &blobs, 256 * 1024, deadline())
        .unwrap();
    drop(shipper);
    drop(storage);

    let put = |k: &[u8], v: &[u8]| {
        vec![Op::Put {
            tree: 1,
            key: k.to_vec(),
            value: v.to_vec(),
        }]
    };
    let meta = CommitMeta {
        commit_sec: Some(1001),
        raft_index: None,
    };
    let r1 = redo::encode_with_meta(1, &put(b"k1", b"v1"), meta).unwrap();
    let r2_good = redo::encode_with_meta(2, &put(b"k2", b"GOOD"), meta).unwrap();
    let r2_evil = redo::encode_with_meta(2, &put(b"k2", b"EVIL"), meta).unwrap();
    let r3 = redo::encode_with_meta(3, &put(b"k3", b"v3"), meta).unwrap();

    // 1. Conflicting overlapping retried segments -> Malformed.
    let seg_a = format::RedoSegment {
        format: format::ARCHIVE_FORMAT,
        mode: ArchiveMode::Standalone,
        gen_id: base.gen_id,
        first_ts: 1,
        last_ts: 2,
        min_commit_sec: Some(1001),
        max_commit_sec: Some(1001),
        min_raft_index: None,
        max_raft_index: None,
        through: 1000,
        unknown_from: None,
        link: Some(Link::Whole(0)),
        open_epoch: false,
        record_count: 2,
        records: [r1.clone(), r2_good.clone()].concat(),
    };
    let seg_b_bad = format::RedoSegment {
        format: format::ARCHIVE_FORMAT,
        mode: ArchiveMode::Standalone,
        gen_id: base.gen_id,
        first_ts: 2,
        last_ts: 3,
        min_commit_sec: Some(1001),
        max_commit_sec: Some(1001),
        min_raft_index: None,
        max_raft_index: None,
        through: 1001,
        unknown_from: None,
        link: Some(Link::Whole(1)),
        open_epoch: false,
        record_count: 2,
        records: [r2_evil, r3.clone()].concat(),
    };
    let key_a = RedoSegmentKey {
        gen_id: base.gen_id,
        first_ts: 1,
        last_ts: 2,
        mode: ArchiveMode::Standalone,
        marks: Some((1001, 1001)),
        through: 1000,
        unknown_from: None,
        link: Some(Link::Whole(0)),
        open_epoch: false,
    }
    .key("r2");
    let key_b = RedoSegmentKey {
        gen_id: base.gen_id,
        first_ts: 2,
        last_ts: 3,
        mode: ArchiveMode::Standalone,
        marks: Some((1001, 1001)),
        through: 1001,
        unknown_from: None,
        link: Some(Link::Whole(1)),
        open_epoch: false,
    }
    .key("r2");
    blobs.put_raw(key_a.clone(), format::encode(&seg_a).unwrap());
    blobs.put_raw(key_b.clone(), format::encode(&seg_b_bad).unwrap());
    let bad_err = restore_versioned(
        &blobs,
        "r2",
        1001,
        &tmp.path().join("r2_bad.db"),
        deadline(),
    )
    .unwrap_err();
    assert!(
        matches!(
            bad_err.downcast_ref::<Unrestorable>(),
            Some(Unrestorable::Malformed { .. })
        ),
        "expected Malformed on conflicting overlap, got {bad_err:#}"
    );

    // 2. Byte-identical overlapping retried segments -> Ok with all 3 keys!
    let seg_b_ok = format::RedoSegment {
        records: [r2_good, r3].concat(),
        ..seg_b_bad
    };
    blobs.put_raw(key_b.clone(), format::encode(&seg_b_ok).unwrap());
    let dst_ok = tmp.path().join("r2_ok.db");
    restore_versioned(&blobs, "r2", 1001, &dst_ok, deadline()).unwrap();
    assert_eq!(inspect_tree1_keys(&dst_ok), vec!["k1", "k2", "k3"]);

    // 3. Delete seg_a -> broken Link::Whole(1) chain -> Short!
    blobs.remove_key(&key_a);
    let short_err = restore_versioned(
        &blobs,
        "r2",
        1001,
        &tmp.path().join("r2_short.db"),
        deadline(),
    )
    .unwrap_err();
    assert!(
        matches!(
            short_err.downcast_ref::<Unrestorable>(),
            Some(Unrestorable::Short { .. })
        ),
        "expected Short on missing segment, got {short_err:#}"
    );
}

/// Blockers #3, #4, #5, #8 (`AC-T1.12.1`, `AC-T1.12.4`, `T-T1.12.D2`):
/// - Deferred Raft commits are flushed & shipped before `ThroughKey` on `record_pitr_close`,
/// - 0-op Raft metadata commits restore cleanly,
/// - Expired replicated seconds return `BeforeArchive` instead of snapping forward,
/// - Standalone `ship()` never publishes `ThroughKey` ahead of unflushed `Deferred` commits.
#[test]
fn regression_3_4_5_8_deferred_zero_op_and_replicated_expiration() {
    let tmp = tempfile::tempdir().unwrap();

    // A. Replicated: Deferred commit + 0-op Raft commit + expiration -> BeforeArchive.
    let r_src = tmp.path().join("r345_raft.db");
    let r_blobs = HookBlobs::new(1024 * 1024);
    let r_st = switch::open(r_src.to_str().unwrap(), false, None).unwrap();
    r_st.apply_resolved_with_raft_index(&[], CommitDurability::SyncInline, Some(1))
        .unwrap();
    let mut r_ship = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "r345".to_owned(),
            mode: ArchiveMode::Replicated,
            dialect: Some(DialectKind::Sqlite),
            clock: None,
            memory: crate::memory::process(),
        },
        &r_st,
        &r_blobs,
        deadline(),
    )
    .unwrap();
    r_ship
        .export_base(&r_st, &r_blobs, 256 * 1024, deadline())
        .unwrap();
    r_st.apply_resolved_with_raft_index(
        &[Op::Put {
            tree: 1,
            key: b"k2".to_vec(),
            value: b"deferred".to_vec(),
        }],
        CommitDurability::Deferred,
        Some(2),
    )
    .unwrap();
    r_ship
        .record_pitr_close(
            &r_st,
            PitrClose {
                up_to_index: 2,
                closed_sec: 100,
                unknown_from: None,
            },
            &r_blobs,
            deadline(),
        )
        .unwrap();
    let dst_100 = tmp.path().join("r345_100.db");
    let r100 = restore_versioned(&r_blobs, "r345", 100, &dst_100, deadline()).unwrap();
    assert_eq!(r100.restored_raft_index, Some(2));
    assert_eq!(inspect_tree1_keys(&dst_100), vec!["k2"]);

    // Commit idx=3, Base 2, close 110, expire older than 110 -> second 100 refuses BeforeArchive!
    r_st.apply_resolved_with_raft_index(
        &[Op::Put {
            tree: 1,
            key: b"k3".to_vec(),
            value: b"v3".to_vec(),
        }],
        CommitDurability::SyncInline,
        Some(3),
    )
    .unwrap();
    r_ship.ship(&r_st, &r_blobs, deadline()).unwrap();
    r_ship
        .export_base(&r_st, &r_blobs, 256 * 1024, deadline())
        .unwrap();
    r_ship
        .record_pitr_close(
            &r_st,
            PitrClose {
                up_to_index: 3,
                closed_sec: 110,
                unknown_from: None,
            },
            &r_blobs,
            deadline(),
        )
        .unwrap();
    let deleted = expire_versioned(&r_blobs, "r345", 120, 10, deadline()).unwrap();
    assert!(deleted >= 1);
    let exp_err = restore_versioned(
        &r_blobs,
        "r345",
        100,
        &tmp.path().join("r345_exp.db"),
        deadline(),
    )
    .unwrap_err();
    assert_eq!(
        exp_err.downcast_ref::<Unrestorable>(),
        Some(&Unrestorable::BeforeArchive(100))
    );

    // B. Standalone delayed flush: ship() refuses premature ThroughKey; ship_final_through flushes!
    let s_src = tmp.path().join("r8_standalone.db");
    let s_blobs = HookBlobs::new(1024 * 1024);
    let (now, clock) = fake_sec_clock(200);
    let s_st = switch::open(s_src.to_str().unwrap(), false, None).unwrap();
    s_st.set_commit_sec_clock(Arc::clone(&clock));
    s_st.apply_resolved(
        &[Op::Put {
            tree: 1,
            key: b"k1".to_vec(),
            value: b"v1".to_vec(),
        }],
        CommitDurability::SyncInline,
    )
    .unwrap();
    let mut s_ship = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "r8s".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &s_st,
        &s_blobs,
        deadline(),
    )
    .unwrap();
    s_ship
        .export_base(&s_st, &s_blobs, 256 * 1024, deadline())
        .unwrap();
    now.store(201, Ordering::Release);
    s_st.apply_resolved(
        &[Op::Put {
            tree: 1,
            key: b"k2".to_vec(),
            value: b"deferred".to_vec(),
        }],
        CommitDurability::Deferred,
    )
    .unwrap();
    now.store(202, Ordering::Release);
    s_ship.ship(&s_st, &s_blobs, deadline()).unwrap();
    let premature = restore_versioned(
        &s_blobs,
        "r8s",
        201,
        &tmp.path().join("r8s_201_premature.db"),
        deadline(),
    )
    .unwrap_err();
    assert!(matches!(
        premature.downcast_ref::<Unrestorable>(),
        Some(Unrestorable::NotYetArchived { .. })
    ));
    s_ship
        .ship_final_through(&s_st, &s_blobs, deadline())
        .unwrap();
    let dst_201 = tmp.path().join("r8s_201_ok.db");
    restore_versioned(&s_blobs, "r8s", 201, &dst_201, deadline()).unwrap();
    assert_eq!(inspect_tree1_keys(&dst_201), vec!["k1", "k2"]);
}

/// Blockers #6 & #7 (`T-T1.12.X2`, `safe-to-rerun`):
/// - Uncommitted `observe_causal_sec` never poisons `Manifest::snap_commit_sec` (pre- and
///   post-checkpoint),
/// - Concurrent `install_snapshot` during `export_base` aborts BEFORE publishing any stale gen-0
///   manifest, updates `active_gen_id` + `needs_base = true`, and retries cleanly on gen 1.
#[test]
fn regression_6_7_snap_commit_sec_and_concurrent_gen_swap_abort() {
    let tmp = tempfile::tempdir().unwrap();

    // A. observe_causal_sec excluded before AND after checkpoint.
    let src_a = tmp.path().join("r6a.db");
    let blobs_a = HookBlobs::new(1024 * 1024);
    let (now, clock) = fake_sec_clock(1035);
    let (_db, conn) =
        open_versioned_database(&src_a, DialectKind::Sqlite, crate::memory::process()).unwrap();
    let st_a = conn.versioned_storage().unwrap();
    st_a.set_commit_sec_clock(Arc::clone(&clock));
    exec_sql_retry(&conn, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    exec_sql_retry(&conn, "INSERT INTO t VALUES (1)");
    st_a.checkpoint(CheckpointMode::Truncate {
        upper_bound_inclusive: None,
    })
    .unwrap();
    assert_eq!(st_a.observe_causal_sec(1040), 1040);

    let mut ship_a = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "r6a".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &st_a,
        &blobs_a,
        deadline(),
    )
    .unwrap();
    let m_a = ship_a
        .export_base(&st_a, &blobs_a, 256 * 1024, deadline())
        .unwrap();
    assert_eq!(m_a.snap_commit_sec, Some(1035));
    now.store(1040, Ordering::Release);
    ship_a
        .ship_final_through(&st_a, &blobs_a, deadline())
        .unwrap();
    restore_versioned(
        &blobs_a,
        "r6a",
        1037,
        &tmp.path().join("r6a_1037.db"),
        deadline(),
    )
    .unwrap();

    // B. Concurrent install_snapshot during export_base aborts without publishing gen-0 manifest!
    let src_b = tmp.path().join("r7b.db");
    let blobs_b = HookBlobs::new(1024 * 1024);
    let st_b = switch::open(src_b.to_str().unwrap(), false, None).unwrap();
    st_b.apply_resolved_with_raft_index(
        &[Op::Put {
            tree: 1,
            key: b"k1".to_vec(),
            value: b"v1".to_vec(),
        }],
        CommitDurability::SyncInline,
        Some(1),
    )
    .unwrap();
    let mut snap_bytes = Vec::new();
    let exp0 = st_b.export_consistent_base(&mut snap_bytes).unwrap();
    st_b.apply_resolved_with_raft_index(
        &[Op::Put {
            tree: 1,
            key: b"k2_unflushed".to_vec(),
            value: b"v2".to_vec(),
        }],
        CommitDurability::Deferred,
        Some(2),
    )
    .unwrap();
    let mut ship_b = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "r7b".to_owned(),
            mode: ArchiveMode::Replicated,
            dialect: Some(DialectKind::Sqlite),
            clock: None,
            memory: crate::memory::process(),
        },
        &st_b,
        &blobs_b,
        deadline(),
    )
    .unwrap();

    let swapped = Arc::new(AtomicBool::new(false));
    let swapped_c = Arc::clone(&swapped);
    let st_c = Arc::clone(&st_b);
    let snap_c = snap_bytes.clone();
    blobs_b.set_on_create(Some(Arc::new(move |key: &str| {
        if key.contains("/v2/chunks/") && !swapped_c.swap(true, Ordering::AcqRel) {
            let _ = st_c.install_snapshot(
                std::io::Cursor::new(snap_c.as_slice()),
                Some(AppliedReadPoint {
                    applied_index: 1,
                    applied_term: 1,
                    closed_micros: 0,
                    mvcc_ts: exp0.snap_ts,
                    gen_id: 1,
                }),
                None,
            );
        }
        Ok(())
    })));
    assert!(
        ship_b
            .export_base(&st_b, &blobs_b, 256 * 1024, deadline())
            .is_err()
    );
    assert!(blobs_b.keys("r7b/v2/base/").is_empty());
    assert!(ship_b.needs_base());
    assert_eq!(ship_b.active_gen_id(), 1);
    let m1 = ship_b
        .export_base(&st_b, &blobs_b, 256 * 1024, deadline())
        .unwrap();
    assert_eq!(m1.gen_id, 1);
    assert!(!ship_b.needs_base());
}

/// Blockers #9, #10, #11, #12, #13 (`fail-safely`, `no-picked-constants`, `AC-MB.1.2`):
/// - `ShipWorker` retains queued `PitrClose` across transient blob outages,
/// - `VersionedShippingHandle::drop` never deadlocks under burst `notify_commit`,
/// - `ship.rs` uses full `object_max` & `read_redo_segment` succeeds under tight 1000B budget,
/// - `VersionedShipper::open` preserves intra-gen `Link::Gap` (`needs_base == true`) &
///   `redo_bytes_since_base`,
/// - `VersionedChecker` logs/counts non-`Stopped` errors,
/// - `open_recovering_paced` unwinds cleanly when `Pace::ready()` panics.
#[test]
fn regression_9_10_11_12_13_shipping_memory_checker_and_paced_unwind() {
    let tmp = tempfile::tempdir().unwrap();

    // A. Blocker #11B (full object_max) + #11A (tight 1000B budget multi-part restore) +
    //    Blocker #13 (Pace panic unwind without deadlock).
    let src = tmp.path().join("r11.db");
    let blobs = HookBlobs::new(2048);
    let (now, clock) = fake_sec_clock(300);
    let storage = switch::open(src.to_str().unwrap(), false, None).unwrap();
    storage.set_commit_sec_clock(Arc::clone(&clock));
    let mut shipper = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "r11".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: fixed_memory(16 * 1024 * 1024),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();
    shipper
        .export_base(&storage, &blobs, 1024, deadline())
        .unwrap();
    now.store(301, Ordering::Release);
    storage
        .apply_resolved(
            &[
                Op::Put {
                    tree: 1,
                    key: b"b1".to_vec(),
                    value: vec![0x55; 380],
                },
                Op::Put {
                    tree: 1,
                    key: b"b2".to_vec(),
                    value: vec![0x66; 380],
                },
                Op::Put {
                    tree: 1,
                    key: b"b3".to_vec(),
                    value: vec![0x77; 380],
                },
            ],
            CommitDurability::SyncInline,
        )
        .unwrap();
    shipper
        .ship_final_through(&storage, &blobs, deadline())
        .unwrap();
    let reopen = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "r11".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: fixed_memory(16 * 1024 * 1024),
        },
        &storage,
        &blobs,
        deadline(),
    )
    .unwrap();
    assert!(reopen.redo_bytes_since_base() > 0);
    assert!(!reopen.needs_base());

    // Canonical 20-digit key rejection (V1 Nit #1).
    assert!(matches!(
        BaseKey::parse("p", "p/v2/base/0/0/1"),
        Err(Unrestorable::Malformed { .. })
    ));

    // Pace panic during replay unwinds cleanly without deadlock (#13).
    struct PanicPace(usize);
    impl Pace for PanicPace {
        fn ready(&mut self) -> anyhow::Result<()> {
            self.0 += 1;
            if self.0 == 4 {
                panic!("injected pace panic");
            }
            Ok(())
        }
        fn done(&mut self, _: Option<&std::fs::File>, _: u64) -> anyhow::Result<()> {
            Ok(())
        }
    }
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut p = PanicPace(0);
        let _ = restore_versioned_paced(
            &blobs,
            "r11",
            301,
            &tmp.path().join("r13_panic.db"),
            &mut p,
            deadline(),
        );
    }));
    assert!(caught.is_err());

    // B. Blockers #9 & #10: ShipWorker persists PitrClose across transient Timeout + Drop never deadlocks.
    let src_s = tmp.path().join("r9_10.db");
    let blobs_s = Arc::new(HookBlobs::new(1024 * 1024));
    let st_s = switch::open(src_s.to_str().unwrap(), false, None).unwrap();
    st_s.apply_resolved_with_raft_index(
        &[Op::Put {
            tree: 1,
            key: b"k1".to_vec(),
            value: b"v1".to_vec(),
        }],
        CommitDurability::SyncInline,
        Some(1),
    )
    .unwrap();
    let handle = VersionedShippingHandle::start(
        Arc::clone(&st_s),
        VersionedArchive {
            blobs: Arc::clone(&blobs_s) as Arc<dyn Blobs>,
            prefix: "r910".to_owned(),
            mode: ArchiveMode::Replicated,
            dialect: Some(DialectKind::Sqlite),
            clock: None,
            memory_cap: 256 * 1024,
            memory: crate::memory::process(),
            patience: Duration::from_secs(5),
            check: CheckPolicy::Off,
            source_digest: None,
            source_path: None,
        },
        deadline(),
    )
    .unwrap();
    handle
        .shipping()
        .wait(deadline(), |s| s.bases >= 1)
        .unwrap();
    let fail_once = Arc::new(AtomicBool::new(true));
    let fail_c = Arc::clone(&fail_once);
    blobs_s.set_on_create(Some(Arc::new(move |key: &str| {
        if key.contains("/v2/pitr/") && fail_c.swap(false, Ordering::AcqRel) {
            return Err(BlobRefusal::Timeout);
        }
        Ok(())
    })));
    st_s.apply_resolved_with_raft_index(
        &[Op::Put {
            tree: 1,
            key: b"k2".to_vec(),
            value: b"v2".to_vec(),
        }],
        CommitDurability::SyncInline,
        Some(2),
    )
    .unwrap();
    handle
        .record_pitr_close(PitrClose {
            up_to_index: 2,
            closed_sec: 105,
            unknown_from: None,
        })
        .unwrap();
    handle
        .shipping()
        .wait(deadline(), |s| s.failures >= 1)
        .unwrap();
    for _ in 0..512 {
        handle.notify_commit();
    }
    let prev_rounds = handle.shipping().status().unwrap().rounds;
    st_s.apply_resolved_with_raft_index(
        &[Op::Put {
            tree: 1,
            key: b"k3".to_vec(),
            value: b"v3".to_vec(),
        }],
        CommitDurability::SyncInline,
        Some(3),
    )
    .unwrap();
    handle
        .record_pitr_close(PitrClose {
            up_to_index: 3,
            closed_sec: 110,
            unknown_from: None,
        })
        .unwrap();
    handle
        .shipping()
        .wait(deadline(), |s| s.rounds > prev_rounds)
        .unwrap();
    drop(handle);
    let dst_105 = tmp.path().join("r910_105.db");
    restore_versioned(blobs_s.as_ref(), "r910", 105, &dst_105, deadline()).unwrap();
    assert_eq!(inspect_tree1_keys(&dst_105), vec!["k1", "k2"]);
}

/// R2 Blocker #1 (`REV-S4A-R2-V1` #1 + `REV-S4A-R2-V2` #2; `safe-to-rerun`, `AC-T1.12.4`):
/// - Mid-epoch transient `Blobs` outage + shipper restart (`VersionedShipper::open`) keeps
///   `shipped_ts` / `redo_pin` / `through_key` at the pre-epoch floor and ships authentic seals;
/// - Live 4-thread SQLite out-of-order multi-stripe flushes (`FLAG_LZ4 | FLAG_EPOCH_MEMBER`) never
///   drop `Op::EpochSeal` across `ship()` retry;
/// - Empty/preceding `Op::EpochSeal` ahead of a serial commit advances `epoch_floor` cleanly.
#[test]
fn regression_r2_1_multi_lane_mid_epoch_outage_restart_out_of_order_and_empty_seal() {
    let tmp = tempfile::tempdir().unwrap();

    // A. Deterministic 2-lane split + transient Timeout on Seg 2 + fresh VersionedShipper::open.
    {
        let src = tmp.path().join("r2_1a.db");
        let src_dir = versioned_dir_of(&src);
        std::fs::create_dir_all(&src_dir).unwrap();
        let disk = Arc::new(Files::open(&src_dir, 2).unwrap());
        let (now, clock) = fake_sec_clock(1035);
        let blobs = HookBlobs::new(1150);

        let mut shipper = {
            let st0 =
                switch::open_with_disk(src.to_str().unwrap(), false, None, Some(disk.clone()))
                    .unwrap();
            st0.set_commit_sec_clock(Arc::clone(&clock));
            for i in 1..=7u64 {
                st0.apply_resolved(
                    &[Op::Put {
                        tree: 1,
                        key: format!("k{i}").into_bytes(),
                        value: format!("v{i}").into_bytes(),
                    }],
                    CommitDurability::SyncInline,
                )
                .unwrap();
            }
            st0.checkpoint(CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            })
            .unwrap();
            let mut sh = VersionedShipper::open(
                VersionedShipperConfig {
                    prefix: "r2_1a".to_owned(),
                    mode: ArchiveMode::Standalone,
                    dialect: Some(DialectKind::Sqlite),
                    clock: Some(Arc::clone(&clock)),
                    memory: crate::memory::process(),
                },
                &st0,
                &blobs,
                deadline(),
            )
            .unwrap();
            sh.export_base(&st0, &blobs, 1024, deadline()).unwrap();
            sh
        };

        let big_put = |n: u64| {
            vec![Op::Put {
                tree: 1,
                key: format!("k{n}").into_bytes(),
                value: vec![b'a' + u8::try_from(n % 20).unwrap(); 350],
            }]
        };
        let m9 = redo::encode_epoch_member_with_meta(
            9,
            &big_put(9),
            CommitMeta {
                commit_sec: Some(1036),
                raft_index: None,
            },
        )
        .unwrap();
        let m12 = redo::encode_epoch_member_with_meta(
            12,
            &big_put(12),
            CommitMeta {
                commit_sec: Some(1037),
                raft_index: None,
            },
        )
        .unwrap();
        let m13 = redo::encode_epoch_member_with_meta(
            13,
            &big_put(13),
            CommitMeta {
                commit_sec: Some(1040),
                raft_index: None,
            },
        )
        .unwrap();
        let seal14 = redo::encode(
            14,
            &[Op::EpochSeal {
                from_ts: 7,
                members: EpochMembers {
                    floor: 7,
                    split_ts: 7,
                    below: Tally::default(),
                    above: redo::tally([m9.as_slice(), m12.as_slice(), m13.as_slice()]).unwrap(),
                },
            }],
        )
        .unwrap();
        disk.write_sync(
            File::Redo { lane: 0, turn: 1 },
            0,
            &[m9, m13, seal14].concat(),
        )
        .unwrap();
        disk.write_sync(File::Redo { lane: 1, turn: 1 }, 0, &m12)
            .unwrap();
        let st = switch::open_with_disk(src.to_str().unwrap(), false, None, Some(disk)).unwrap();

        let creates = Arc::new(AtomicUsize::new(0));
        let creates_c = Arc::clone(&creates);
        blobs.set_on_create(Some(Arc::new(move |key: &str| {
            if key.contains("/v2/redo/") && creates_c.fetch_add(1, Ordering::AcqRel) == 1 {
                return Err(BlobRefusal::Timeout);
            }
            Ok(())
        })));
        now.store(1041, Ordering::Release);
        assert!(shipper.ship(&st, &blobs, deadline()).is_err());
        assert_eq!(shipper.shipped_ts(), 7);
        blobs.set_on_create(None);

        // Restarting a fresh shipper mid-epoch must ALSO resume at pre-epoch floor 7.
        let mut restarted = VersionedShipper::open(
            VersionedShipperConfig {
                prefix: "r2_1a".to_owned(),
                mode: ArchiveMode::Standalone,
                dialect: Some(DialectKind::Sqlite),
                clock: Some(Arc::clone(&clock)),
                memory: crate::memory::process(),
            },
            &st,
            &blobs,
            deadline(),
        )
        .unwrap();
        assert_eq!(restarted.shipped_ts(), 7);
        restarted
            .ship_final_through(&st, &blobs, deadline())
            .unwrap();
        assert_eq!(restarted.shipped_ts(), 14);

        let dst_1037 = tmp.path().join("r2_1a_1037.db");
        restore_versioned(&blobs, "r2_1a", 1037, &dst_1037, deadline()).unwrap();
        let keys_1037 = inspect_tree1_keys(&dst_1037);
        assert!(keys_1037.contains(&"k9".to_owned()));
        assert!(keys_1037.contains(&"k12".to_owned()));
        assert!(!keys_1037.contains(&"k13".to_owned()));

        let dst_1040 = tmp.path().join("r2_1a_1040.db");
        restore_versioned(&blobs, "r2_1a", 1040, &dst_1040, deadline()).unwrap();
        assert_eq!(inspect_tree1_keys(&dst_1040).len(), 10);
    }

    // B. Live 4-thread SQLite multi-writer parallel commits + transient Timeout mid-epoch.
    {
        let src = tmp.path().join("r2_1b_real.db");
        let (db, conn) =
            open_versioned_database(&src, DialectKind::Sqlite, crate::memory::process()).unwrap();
        let storage = conn.versioned_storage().unwrap();
        let _ = storage.observe_causal_sec(1);
        exec_sql(&conn, "CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)").unwrap();
        let blobs = HookBlobs::new(1024);
        let mut shipper = VersionedShipper::open(
            VersionedShipperConfig {
                prefix: "r2_1b".to_owned(),
                mode: ArchiveMode::Standalone,
                dialect: Some(DialectKind::Sqlite),
                clock: None,
                memory: crate::memory::process(),
            },
            &storage,
            &blobs,
            deadline(),
        )
        .unwrap();
        shipper
            .export_base(&storage, &blobs, 900, deadline())
            .unwrap();

        let barrier = Arc::new(std::sync::Barrier::new(4));
        let mut handles = Vec::new();
        for tid in 0..4u64 {
            let b = Arc::clone(&barrier);
            let db_ref = Arc::clone(&db);
            handles.push(std::thread::spawn(move || {
                let c = db_ref.connect(amphora_engine::ConnectOpts::new()).unwrap();
                let pad = "x".repeat(350);
                b.wait();
                for j in 0..4u64 {
                    let id = tid * 100 + j + 1;
                    let sql = format!("INSERT INTO t VALUES ({id}, '{pad}')");
                    loop {
                        let mut st = c.prepare(&sql).unwrap();
                        match st.run_with_row_callback(|_| Ok(())) {
                            Ok(()) => break,
                            Err(e)
                                if e.to_string().contains("conflict")
                                    || e.to_string().contains("busy")
                                    || e.to_string().contains("locked") =>
                            {
                                continue;
                            }
                            Err(e) => panic!("unexpected SQL error: {e}"),
                        }
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let creates = Arc::new(AtomicUsize::new(0));
        let creates_c = Arc::clone(&creates);
        blobs.set_on_create(Some(Arc::new(move |key: &str| {
            if key.contains("/v2/redo/") && creates_c.fetch_add(1, Ordering::AcqRel) == 1 {
                return Err(BlobRefusal::Timeout);
            }
            Ok(())
        })));
        let _ = shipper.ship(&storage, &blobs, deadline());
        blobs.set_on_create(None);
        shipper
            .ship_final_through(&storage, &blobs, deadline())
            .unwrap();
        let cut_sec = storage.latest_commit_sec().max(1);
        let dst = tmp.path().join("r2_1b_restored.db");
        restore_versioned(&blobs, "r2_1b", cut_sec, &dst, deadline()).unwrap();
        let (_rdb, rconn) =
            open_versioned_database(&dst, DialectKind::Sqlite, crate::memory::process()).unwrap();
        let mut cnt = 0i64;
        let mut st = rconn.prepare("SELECT COUNT(*) FROM t").unwrap();
        st.run_with_row_callback(|row| {
            if let Some(amphora_engine::Value::Numeric(amphora_engine::Numeric::Integer(n))) =
                row.get_values().next()
            {
                cnt = *n;
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(cnt, 16);
    }

    // C. Empty/preceding Op::EpochSeal before a serial commit.
    {
        let src = tmp.path().join("r2_1c.db");
        let src_dir = versioned_dir_of(&src);
        std::fs::create_dir_all(&src_dir).unwrap();
        let disk = Arc::new(Files::open(&src_dir, 2).unwrap());
        let (now, clock) = fake_sec_clock(1035);
        let blobs = HookBlobs::new(1024 * 1024);

        let mut shipper = {
            let st = switch::open_with_disk(src.to_str().unwrap(), false, None, Some(disk.clone()))
                .unwrap();
            st.set_commit_sec_clock(Arc::clone(&clock));
            for i in 1..=7u64 {
                st.apply_resolved(
                    &[Op::Put {
                        tree: 1,
                        key: format!("k{i}").into_bytes(),
                        value: format!("v{i}").into_bytes(),
                    }],
                    CommitDurability::SyncInline,
                )
                .unwrap();
            }
            st.checkpoint(CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            })
            .unwrap();
            let mut sh = VersionedShipper::open(
                VersionedShipperConfig {
                    prefix: "r2_1c".to_owned(),
                    mode: ArchiveMode::Standalone,
                    dialect: Some(DialectKind::Sqlite),
                    clock: Some(Arc::clone(&clock)),
                    memory: crate::memory::process(),
                },
                &st,
                &blobs,
                deadline(),
            )
            .unwrap();
            sh.export_base(&st, &blobs, 256 * 1024, deadline()).unwrap();
            sh
        };

        let empty_seal8 = redo::encode(
            8,
            &[Op::EpochSeal {
                from_ts: 7,
                members: EpochMembers {
                    floor: 7,
                    split_ts: 7,
                    below: Tally::default(),
                    above: Tally::default(),
                },
            }],
        )
        .unwrap();
        let serial9 = redo::encode_with_meta(
            9,
            &[Op::Put {
                tree: 1,
                key: b"k9_serial".to_vec(),
                value: b"v9".to_vec(),
            }],
            CommitMeta {
                commit_sec: Some(1036),
                raft_index: None,
            },
        )
        .unwrap();
        disk.write_sync(
            File::Redo { lane: 0, turn: 1 },
            0,
            &[empty_seal8, serial9].concat(),
        )
        .unwrap();
        let st2 = switch::open_with_disk(src.to_str().unwrap(), false, None, Some(disk)).unwrap();
        st2.set_commit_sec_clock(Arc::clone(&clock));
        now.store(1037, Ordering::Release);
        shipper
            .ship_final_through(&st2, &blobs, deadline())
            .unwrap();
        let dst = tmp.path().join("r2_1c_restored.db");
        restore_versioned(&blobs, "r2_1c", 1036, &dst, deadline()).unwrap();
        assert!(inspect_tree1_keys(&dst).contains(&"k9_serial".to_owned()));
    }
}

/// R2 Blocker #2 (`REV-S4A-R2-V2` #1; `AC-T1.12.4`):
/// `RedoStager` unconditionally enforces exact engine `seal_holds` across `split_ts > verified`
/// and `floor < verified`, refusing torn seals fail-closed with zero restored files while
/// admitting valid split-checkpoint seals cleanly.
#[test]
fn regression_r2_2_redo_stager_exact_seal_holds_and_post_recovery_cut_verification() {
    let tmp = tempfile::tempdir().unwrap();
    let put = |n: u64| {
        vec![Op::Put {
            tree: 1,
            key: format!("k{n}").into_bytes(),
            value: format!("v{n}").into_bytes(),
        }]
    };
    let m9 = redo::encode_epoch_member_with_meta(
        9,
        &put(9),
        CommitMeta {
            commit_sec: Some(1036),
            raft_index: None,
        },
    )
    .unwrap();
    let m12 = redo::encode_epoch_member_with_meta(
        12,
        &put(12),
        CommitMeta {
            commit_sec: Some(1037),
            raft_index: None,
        },
    )
    .unwrap();
    let m13 = redo::encode_epoch_member_with_meta(
        13,
        &put(13),
        CommitMeta {
            commit_sec: Some(1040),
            raft_index: None,
        },
    )
    .unwrap();

    // A. Torn seal with `split_ts = 10 > verified_durable_ts = 7` missing m12 -> Malformed.
    let (_now, clock) = fake_sec_clock(1035);
    let src_a = tmp.path().join("r2_2a.db");
    let blobs_a = HookBlobs::new(1024 * 1024);
    let st_a = switch::open(src_a.to_str().unwrap(), false, None).unwrap();
    st_a.set_commit_sec_clock(Arc::clone(&clock));
    for i in 1..=7u64 {
        st_a.apply_resolved(&put(i), CommitDurability::SyncInline)
            .unwrap();
    }
    let mut sh_a = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "r2_2a".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &st_a,
        &blobs_a,
        deadline(),
    )
    .unwrap();
    let base_a = sh_a
        .export_base(&st_a, &blobs_a, 256 * 1024, deadline())
        .unwrap();
    let seal_split = redo::encode(
        14,
        &[Op::EpochSeal {
            from_ts: 7,
            members: EpochMembers {
                floor: 7,
                split_ts: 10,
                below: redo::tally([m9.as_slice()]).unwrap(),
                above: redo::tally([m12.as_slice(), m13.as_slice()]).unwrap(),
            },
        }],
    )
    .unwrap();
    let seg_key_a = RedoSegmentKey {
        gen_id: base_a.gen_id,
        first_ts: 9,
        last_ts: 14,
        mode: ArchiveMode::Standalone,
        marks: Some((1036, 1040)),
        through: 1040,
        unknown_from: None,
        link: Some(Link::Whole(7)),
        open_epoch: false,
    };
    let seg_a = format::RedoSegment {
        format: format::ARCHIVE_FORMAT,
        mode: ArchiveMode::Standalone,
        gen_id: base_a.gen_id,
        first_ts: 9,
        last_ts: 14,
        min_commit_sec: Some(1036),
        max_commit_sec: Some(1040),
        min_raft_index: None,
        max_raft_index: None,
        through: 1040,
        unknown_from: None,
        link: Some(Link::Whole(7)),
        open_epoch: false,
        record_count: 3,
        records: [m9.clone(), m13.clone(), seal_split.clone()].concat(),
    };
    blobs_a.put_raw(seg_key_a.key("r2_2a"), format::encode(&seg_a).unwrap());
    let dst_a = tmp.path().join("r2_2a_dst.db");
    let err_a = restore_versioned(&blobs_a, "r2_2a", 1040, &dst_a, deadline()).unwrap_err();
    assert!(
        matches!(
            err_a.downcast_ref::<Unrestorable>(),
            Some(Unrestorable::Malformed { .. })
        ),
        "expected Malformed for torn split_ts seal, got {err_a:#}"
    );
    assert!(!versioned_dir_of(&dst_a).exists());

    // B. Torn seal with `floor = 6 < verified_durable_ts = 7` (after snap_ts = 0 + serial 1..=7).
    let src_b = tmp.path().join("r2_2b.db");
    let blobs_b = HookBlobs::new(1024 * 1024);
    let st_b = switch::open(src_b.to_str().unwrap(), false, None).unwrap();
    st_b.set_commit_sec_clock(Arc::clone(&clock));
    let mut sh_b = VersionedShipper::open(
        VersionedShipperConfig {
            prefix: "r2_2b".to_owned(),
            mode: ArchiveMode::Standalone,
            dialect: Some(DialectKind::Sqlite),
            clock: Some(Arc::clone(&clock)),
            memory: crate::memory::process(),
        },
        &st_b,
        &blobs_b,
        deadline(),
    )
    .unwrap();
    let _ = sh_b
        .export_base(&st_b, &blobs_b, 256 * 1024, deadline())
        .unwrap();
    for i in 1..=7u64 {
        st_b.apply_resolved(&put(i), CommitDurability::SyncInline)
            .unwrap();
    }
    sh_b.ship(&st_b, &blobs_b, deadline()).unwrap();
    let seal_floor = redo::encode(
        14,
        &[Op::EpochSeal {
            from_ts: 7,
            members: EpochMembers {
                floor: 6,
                split_ts: 7,
                below: Tally::default(),
                above: redo::tally([m9.as_slice(), m12.as_slice(), m13.as_slice()]).unwrap(),
            },
        }],
    )
    .unwrap();
    let seg_b_key = seg_key_a.key("r2_2b");
    blobs_b.put_raw(
        seg_b_key.clone(),
        format::encode(&format::RedoSegment {
            records: [m9.clone(), m13.clone(), seal_floor].concat(),
            ..seg_a.clone()
        })
        .unwrap(),
    );
    let dst_b = tmp.path().join("r2_2b_dst.db");
    let err_b = restore_versioned(&blobs_b, "r2_2b", 1040, &dst_b, deadline()).unwrap_err();
    assert!(
        matches!(
            err_b.downcast_ref::<Unrestorable>(),
            Some(Unrestorable::Malformed { .. })
        ),
        "expected Malformed for torn floor<verified seal, got {err_b:#}"
    );
    assert!(!versioned_dir_of(&dst_b).exists());

    // C. Valid split-checkpoint seal with all members [m9, m12, m13] restores cleanly.
    blobs_b.put_raw(
        seg_b_key,
        format::encode(&format::RedoSegment {
            record_count: 4,
            records: [m9, m12, m13, seal_split].concat(),
            ..seg_a
        })
        .unwrap(),
    );
    let dst_ok = tmp.path().join("r2_2b_ok.db");
    let res = restore_versioned(&blobs_b, "r2_2b", 1040, &dst_ok, deadline()).unwrap();
    assert_eq!(res.restored_ts, 14);
    assert_eq!(inspect_tree1_keys(&dst_ok).len(), 10);
}

/// R2 Blockers #3 & #4 (`REV-S4A-R2-V1` #2, #3 + `REV-S4A-R2-V2` #3; `AC-T1.12.1`, `safe-to-rerun`):
/// - Replicated `expire_versioned` with >= 3 `PitrClose`s anchors `boundary_sec` strictly on
///   `up_to_index < min_kept_base_idx`, refusing expired cuts with `BeforeArchive`;
/// - Retrying `record_pitr_close` across an `install_snapshot` generation swap succeeds idempotently.
#[test]
fn regression_r2_3_replicated_expiration_3_closes_and_pitr_close_retry_across_gen_swap() {
    let tmp = tempfile::tempdir().unwrap();
    let put = |n: u64| {
        vec![Op::Put {
            tree: 1,
            key: format!("k{n}").into_bytes(),
            value: format!("v{n}").into_bytes(),
        }]
    };

    // A. 3-close replicated retention across Base 2 -> expired second 100 refuses BeforeArchive(100).
    {
        let src = tmp.path().join("r2_3a.db");
        let blobs = HookBlobs::new(1024 * 1024);
        let st = switch::open(src.to_str().unwrap(), false, None).unwrap();
        let mut sh = VersionedShipper::open(
            VersionedShipperConfig {
                prefix: "r2_3a".to_owned(),
                mode: ArchiveMode::Replicated,
                dialect: Some(DialectKind::Sqlite),
                clock: None,
                memory: crate::memory::process(),
            },
            &st,
            &blobs,
            deadline(),
        )
        .unwrap();
        st.apply_resolved_with_raft_index(&put(1), CommitDurability::SyncInline, Some(1))
            .unwrap();
        sh.export_base(&st, &blobs, 256 * 1024, deadline()).unwrap();
        sh.record_pitr_close(
            &st,
            PitrClose {
                up_to_index: 1,
                closed_sec: 100,
                unknown_from: None,
            },
            &blobs,
            deadline(),
        )
        .unwrap();
        st.apply_resolved_with_raft_index(&put(2), CommitDurability::SyncInline, Some(2))
            .unwrap();
        sh.export_base(&st, &blobs, 256 * 1024, deadline()).unwrap();
        sh.record_pitr_close(
            &st,
            PitrClose {
                up_to_index: 2,
                closed_sec: 105,
                unknown_from: None,
            },
            &blobs,
            deadline(),
        )
        .unwrap();
        st.apply_resolved_with_raft_index(&put(3), CommitDurability::SyncInline, Some(3))
            .unwrap();
        sh.record_pitr_close(
            &st,
            PitrClose {
                up_to_index: 3,
                closed_sec: 110,
                unknown_from: None,
            },
            &blobs,
            deadline(),
        )
        .unwrap();

        let _ = expire_versioned(&blobs, "r2_3a", 120, 10, deadline()).unwrap();
        let err = restore_versioned(
            &blobs,
            "r2_3a",
            100,
            &tmp.path().join("r2_3a_100.db"),
            deadline(),
        )
        .unwrap_err();
        assert_eq!(
            err.downcast_ref::<Unrestorable>(),
            Some(&Unrestorable::BeforeArchive(100))
        );
        let dst_105 = tmp.path().join("r2_3a_105.db");
        restore_versioned(&blobs, "r2_3a", 105, &dst_105, deadline()).unwrap();
        assert_eq!(inspect_tree1_keys(&dst_105), vec!["k1", "k2"]);
        let dst_110 = tmp.path().join("r2_3a_110.db");
        restore_versioned(&blobs, "r2_3a", 110, &dst_110, deadline()).unwrap();
        assert_eq!(inspect_tree1_keys(&dst_110), vec!["k1", "k2", "k3"]);
    }

    // B. PitrClose retry after ThroughKey transient Timeout + install_snapshot gen 0 -> gen 1.
    {
        let src = tmp.path().join("r2_3b.db");
        let blobs = HookBlobs::new(1024 * 1024);
        let st = switch::open(src.to_str().unwrap(), false, None).unwrap();
        st.apply_resolved_with_raft_index(&put(1), CommitDurability::SyncInline, Some(1))
            .unwrap();
        let mut snap = Vec::new();
        let exp0 = st.export_consistent_base(&mut snap).unwrap();
        let mut sh = VersionedShipper::open(
            VersionedShipperConfig {
                prefix: "r2_3b".to_owned(),
                mode: ArchiveMode::Replicated,
                dialect: Some(DialectKind::Sqlite),
                clock: None,
                memory: crate::memory::process(),
            },
            &st,
            &blobs,
            deadline(),
        )
        .unwrap();
        sh.export_base(&st, &blobs, 256 * 1024, deadline()).unwrap();

        let fail_through = Arc::new(AtomicBool::new(true));
        let fail_c = Arc::clone(&fail_through);
        blobs.set_on_create(Some(Arc::new(move |key: &str| {
            if key.contains("/v2/through/") && fail_c.swap(false, Ordering::AcqRel) {
                return Err(BlobRefusal::Timeout);
            }
            Ok(())
        })));
        let close = PitrClose {
            up_to_index: 2,
            closed_sec: 105,
            unknown_from: None,
        };
        assert!(
            sh.record_pitr_close(&st, close, &blobs, deadline())
                .is_err()
        );

        blobs.set_on_create(None);
        st.install_snapshot(
            std::io::Cursor::new(snap.as_slice()),
            Some(AppliedReadPoint {
                applied_index: 1,
                applied_term: 1,
                closed_micros: 0,
                mvcc_ts: exp0.snap_ts,
                gen_id: 1,
            }),
            None,
        )
        .unwrap();
        sh.record_pitr_close(&st, close, &blobs, deadline())
            .unwrap();
        assert_eq!(sh.last_pitr_close(), Some(close));
    }
}

/// R2 Blockers #5 & #6 + P3 fixes (`REV-S4A-R2-V2` #4, #5 + P3 #1, #3; `AC-T1.12.4`, `CLAUDE.md §2`):
/// - Explicit `open_epoch` preserves real marks on multi-segment parallel epochs after empty base;
/// - Forged `Link::Whole` (standalone & replicated witnesses), stripped `unknown_from`, and
///   inflated key `through` with 0 sealed bytes modified are refused `Unrestorable::Malformed`;
/// - Header-straddling ranged redo restore releases `head_charges` before streaming `rest`;
/// - `ShipInbox` bounds `sig.closes + in_flight_closes <= closes_cap` under sustained outage.
#[test]
fn regression_r2_4_open_epoch_marks_key_auth_witness_straddle_and_inbox_cap() {
    let tmp = tempfile::tempdir().unwrap();
    let put = |n: u64| {
        vec![Op::Put {
            tree: 1,
            key: format!("k{n}").into_bytes(),
            value: format!("v{n}").into_bytes(),
        }]
    };

    // A. Multi-segment parallel epoch after empty base preserves Segment 1's marks (`sec=100`).
    {
        let src = tmp.path().join("r2_4a.db");
        let src_dir = versioned_dir_of(&src);
        std::fs::create_dir_all(&src_dir).unwrap();
        let disk = Arc::new(Files::open(&src_dir, 2).unwrap());
        let (now, clock) = fake_sec_clock(100);
        let blobs = HookBlobs::new(750);
        let mut sh = {
            let st0 =
                switch::open_with_disk(src.to_str().unwrap(), false, None, Some(disk.clone()))
                    .unwrap();
            st0.set_commit_sec_clock(Arc::clone(&clock));
            let mut sh = VersionedShipper::open(
                VersionedShipperConfig {
                    prefix: "r2_4a".to_owned(),
                    mode: ArchiveMode::Standalone,
                    dialect: Some(DialectKind::Sqlite),
                    clock: Some(Arc::clone(&clock)),
                    memory: crate::memory::process(),
                },
                &st0,
                &blobs,
                deadline(),
            )
            .unwrap();
            sh.export_base(&st0, &blobs, 750 - 32, deadline()).unwrap();
            sh
        };
        let big_put = |n: u64| {
            vec![Op::Put {
                tree: 1,
                key: format!("k{n}").into_bytes(),
                value: vec![b'y'; 250],
            }]
        };
        let m1 = redo::encode_epoch_member_with_meta(
            1,
            &big_put(1),
            CommitMeta {
                commit_sec: Some(100),
                raft_index: None,
            },
        )
        .unwrap();
        let m3 = redo::encode_epoch_member_with_meta(
            3,
            &big_put(3),
            CommitMeta {
                commit_sec: Some(105),
                raft_index: None,
            },
        )
        .unwrap();
        let seal4 = redo::encode(
            4,
            &[Op::EpochSeal {
                from_ts: 0,
                members: EpochMembers {
                    floor: 0,
                    split_ts: 0,
                    below: Tally::default(),
                    above: redo::tally([m1.as_slice(), m3.as_slice()]).unwrap(),
                },
            }],
        )
        .unwrap();
        disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &[m1, seal4].concat())
            .unwrap();
        disk.write_sync(File::Redo { lane: 1, turn: 0 }, 0, &m3)
            .unwrap();
        let st = switch::open_with_disk(src.to_str().unwrap(), false, None, Some(disk)).unwrap();
        now.store(106, Ordering::Release);
        sh.ship_final_through(&st, &blobs, deadline()).unwrap();

        let dst = tmp.path().join("r2_4a_100.db");
        restore_versioned(&blobs, "r2_4a", 100, &dst, deadline()).unwrap();
        assert_eq!(inspect_tree1_keys(&dst), vec!["k1"]);
    }

    // B. Authenticated RedoSegmentKey metadata (forged Link::Whole standalone & replicated witness,
    //    stripped unknown_from, inflated through) with 0 sealed bytes modified -> Malformed.
    {
        let src = tmp.path().join("r2_4b_s.db");
        let blobs = HookBlobs::new(1024 * 1024);
        let (now, clock) = fake_sec_clock(100);
        let st = switch::open(src.to_str().unwrap(), false, None).unwrap();
        st.set_commit_sec_clock(Arc::clone(&clock));
        st.apply_resolved(&put(1), CommitDurability::SyncInline)
            .unwrap();
        let mut sh = VersionedShipper::open(
            VersionedShipperConfig {
                prefix: "r2_4b".to_owned(),
                mode: ArchiveMode::Standalone,
                dialect: Some(DialectKind::Sqlite),
                clock: Some(Arc::clone(&clock)),
                memory: crate::memory::process(),
            },
            &st,
            &blobs,
            deadline(),
        )
        .unwrap();
        let base = sh.export_base(&st, &blobs, 256 * 1024, deadline()).unwrap();
        now.store(101, Ordering::Release);
        st.apply_resolved(&put(2), CommitDurability::SyncInline)
            .unwrap();
        sh.ship(&st, &blobs, deadline()).unwrap();
        now.store(102, Ordering::Release);
        st.apply_resolved(&put(3), CommitDurability::SyncInline)
            .unwrap();
        sh.ship_final_through(&st, &blobs, deadline()).unwrap();
        let segs = blobs.keys("r2_4b/v2/redo/");

        // Standalone witness forged Link::Whole
        let blobs_w = HookBlobs::new(1024 * 1024);
        for (k, v) in blobs.inner.objects.lock().unwrap().iter() {
            if !k.contains("/v2/through/") {
                blobs_w.put_raw(k.clone(), v.clone());
            }
        }
        blobs_w.remove_key(&segs[0]);
        let seg2_bytes = blobs_w
            .inner
            .objects
            .lock()
            .unwrap()
            .remove(&segs[1])
            .unwrap();
        let mut p2 = RedoSegmentKey::parse("r2_4b", &segs[1]).unwrap();
        p2.link = Some(Link::Whole(base.snap_ts));
        blobs_w.put_raw(p2.key("r2_4b"), seg2_bytes.clone());
        let err_w = restore_versioned(
            &blobs_w,
            "r2_4b",
            101,
            &tmp.path().join("r2_4b_w.db"),
            deadline(),
        )
        .unwrap_err();
        assert!(matches!(
            err_w.downcast_ref::<Unrestorable>(),
            Some(Unrestorable::Malformed { .. })
        ));

        // Inflated key `through`
        let blobs_t = HookBlobs::new(1024 * 1024);
        for (k, v) in blobs.inner.objects.lock().unwrap().iter() {
            if !k.contains("/v2/through/") {
                blobs_t.put_raw(k.clone(), v.clone());
            }
        }
        blobs_t.remove_key(&segs[1]);
        let mut pt = RedoSegmentKey::parse("r2_4b", &segs[1]).unwrap();
        pt.through = 9999;
        blobs_t.put_raw(pt.key("r2_4b"), seg2_bytes);
        let err_t = restore_versioned(
            &blobs_t,
            "r2_4b",
            5000,
            &tmp.path().join("r2_4b_t.db"),
            deadline(),
        )
        .unwrap_err();
        assert!(matches!(
            err_t.downcast_ref::<Unrestorable>(),
            Some(Unrestorable::Malformed { .. })
        ));

        // Replicated witness forged Link::Whole
        let src_r = tmp.path().join("r2_4b_r.db");
        let blobs_r = HookBlobs::new(1024 * 1024);
        let st_r = switch::open(src_r.to_str().unwrap(), false, None).unwrap();
        let mut sh_r = VersionedShipper::open(
            VersionedShipperConfig {
                prefix: "r2_4br".to_owned(),
                mode: ArchiveMode::Replicated,
                dialect: Some(DialectKind::Sqlite),
                clock: None,
                memory: crate::memory::process(),
            },
            &st_r,
            &blobs_r,
            deadline(),
        )
        .unwrap();
        let base_r = sh_r
            .export_base(&st_r, &blobs_r, 256 * 1024, deadline())
            .unwrap();
        st_r.apply_resolved_with_raft_index(&put(1), CommitDurability::SyncInline, Some(1))
            .unwrap();
        sh_r.record_pitr_close(
            &st_r,
            PitrClose {
                up_to_index: 1,
                closed_sec: 100,
                unknown_from: None,
            },
            &blobs_r,
            deadline(),
        )
        .unwrap();
        st_r.apply_resolved_with_raft_index(&put(2), CommitDurability::SyncInline, Some(2))
            .unwrap();
        sh_r.record_pitr_close(
            &st_r,
            PitrClose {
                up_to_index: 2,
                closed_sec: 101,
                unknown_from: None,
            },
            &blobs_r,
            deadline(),
        )
        .unwrap();
        let rsegs = blobs_r.keys("r2_4br/v2/redo/");
        blobs_r.remove_key(&rsegs[0]);
        let rseg2 = blobs_r
            .inner
            .objects
            .lock()
            .unwrap()
            .remove(&rsegs[1])
            .unwrap();
        let mut rp2 = RedoSegmentKey::parse("r2_4br", &rsegs[1]).unwrap();
        rp2.link = Some(Link::Whole(base_r.snap_ts));
        blobs_r.put_raw(rp2.key("r2_4br"), rseg2);
        for tk in blobs_r.keys("r2_4br/v2/through/") {
            blobs_r.remove_key(&tk);
        }
        let err_r = restore_versioned(
            &blobs_r,
            "r2_4br",
            100,
            &tmp.path().join("r2_4br_dst.db"),
            deadline(),
        )
        .unwrap_err();
        assert!(matches!(
            err_r.downcast_ref::<Unrestorable>(),
            Some(Unrestorable::Malformed { .. })
        ));

        // Stripped `unknown_from`
        let src_u = tmp.path().join("r2_4b_u.db");
        let blobs_u = HookBlobs::new(1024 * 1024);
        let (now_u, clock_u) = fake_sec_clock(100);
        let st_u = switch::open(src_u.to_str().unwrap(), false, None).unwrap();
        st_u.set_commit_sec_clock(Arc::clone(&clock_u));
        st_u.apply_resolved(&put(1), CommitDurability::SyncInline)
            .unwrap();
        let mut sh_u = VersionedShipper::open(
            VersionedShipperConfig {
                prefix: "r2_4bu".to_owned(),
                mode: ArchiveMode::Standalone,
                dialect: Some(DialectKind::Sqlite),
                clock: Some(Arc::clone(&clock_u)),
                memory: crate::memory::process(),
            },
            &st_u,
            &blobs_u,
            deadline(),
        )
        .unwrap();
        sh_u.export_base(&st_u, &blobs_u, 256 * 1024, deadline())
            .unwrap();
        sh_u.mark_unknown_from(101);
        now_u.store(101, Ordering::Release);
        st_u.apply_resolved(&put(2), CommitDurability::SyncInline)
            .unwrap();
        sh_u.ship_final_through(&st_u, &blobs_u, deadline())
            .unwrap();
        let ukey = blobs_u.keys("r2_4bu/v2/redo/")[0].clone();
        let ubytes = blobs_u.inner.objects.lock().unwrap().remove(&ukey).unwrap();
        let mut pu = RedoSegmentKey::parse("r2_4bu", &ukey).unwrap();
        pu.unknown_from = None;
        blobs_u.put_raw(pu.key("r2_4bu"), ubytes);
        let err_u = restore_versioned(
            &blobs_u,
            "r2_4bu",
            101,
            &tmp.path().join("r2_4bu_dst.db"),
            deadline(),
        )
        .unwrap_err();
        assert!(matches!(
            err_u.downcast_ref::<Unrestorable>(),
            Some(Unrestorable::Malformed { .. })
        ));

        // C. Header-straddle ranged redo restore under tight `Use::Chunks` room (`room = 82`,
        //    `part_cap = 41`: part 1 holds 32B SHA-256 + partial RedoSegmentHead, part 2 completes
        //    head + record payload; without releasing `head_charges` before `rec_buf.stream`,
        //    this triple-charges `rest` and fails `SegmentPastRoom`).
        let tight_mem = fixed_memory(82);
        let tight_stream = tight_mem.stream(Use::Chunks);
        let tight_room = tight_mem.stream_room(Use::Chunks).unwrap();
        drop(tight_stream);
        assert!(
            tight_room > 64 && tight_room <= 96,
            "non-vacuity: tight_room={tight_room} must straddle RedoSegmentHead across parts 1 & 2"
        );
        let dst_straddle = tmp.path().join("r2_4c_straddle.db");
        restore_versioned_within(
            RestoreRequest {
                blobs: &blobs,
                prefix: "r2_4b",
                second: 102,
                path: &dst_straddle,
                memory: &tight_mem,
                until: deadline(),
            },
            &mut super::super::drill::Unpaced,
        )
        .unwrap();
        assert_eq!(inspect_tree1_keys(&dst_straddle), vec!["k1", "k2", "k3"]);
    }

    // D. P3 `ShipInbox` bounds `closes + in_flight_closes <= closes_cap` under sustained outage.
    {
        let src = tmp.path().join("r2_4d.db");
        let blobs = Arc::new(HookBlobs::new(1024 * 1024));
        let st = switch::open(src.to_str().unwrap(), false, None).unwrap();
        let handle = VersionedShippingHandle::start(
            Arc::clone(&st),
            VersionedArchive {
                blobs: Arc::clone(&blobs) as Arc<dyn Blobs>,
                prefix: "r2_4d".to_owned(),
                mode: ArchiveMode::Replicated,
                dialect: Some(DialectKind::Sqlite),
                clock: None,
                // `memory_cap == size_of::<PitrClose>()` -> `closes_cap == 1`.
                memory_cap: std::mem::size_of::<PitrClose>(),
                memory: crate::memory::process(),
                patience: Duration::from_secs(5),
                check: CheckPolicy::Off,
                source_digest: None,
                source_path: None,
            },
            deadline(),
        )
        .unwrap();
        handle
            .shipping()
            .wait(deadline(), |s| s.failures >= 1 || s.bases >= 1)
            .unwrap();
        blobs.set_on_create(Some(Arc::new(|_| {
            Err(BlobRefusal::Unavailable("outage".to_owned()))
        })));
        handle
            .record_pitr_close(PitrClose {
                up_to_index: 1,
                closed_sec: 100,
                unknown_from: None,
            })
            .unwrap();
        let prev_failures = handle.shipping().status().unwrap().failures;
        handle
            .shipping()
            .wait(deadline(), |s| s.failures > prev_failures)
            .unwrap();
        // Close #1 is now in `ShipWorker::pending_closes` (`in_flight_closes == 1 == closes_cap`).
        // Enqueuing Close #2 MUST fail closed rather than growing `pending_closes` unboundedly.
        assert!(
            handle
                .record_pitr_close(PitrClose {
                    up_to_index: 2,
                    closed_sec: 101,
                    unknown_from: None,
                })
                .is_err()
        );
        drop(handle);
    }
}

/// Regression (`R3 V1 #1`, `AC-T1.12.1`, `AC-T1.12.4`):
/// Online `export_base` pins strictly on `durable_visible` (never mid-epoch `visible`), so
/// concurrent deferred and default-FULL parallel writers never produce an un-restorable mid-epoch
/// `Base 2`, and `expire_versioned` deleting `Base 1` keeps the entire archive restorable.
#[test]
fn regression_r3_1_online_export_base_never_pins_mid_epoch_and_survives_expire() {
    let tmp = tempfile::tempdir().unwrap();
    let pinned_sec = 2_000_000_000u64;

    // A. Deterministic deferred parallel commit + SELECT before Base 2 + expire_versioned.
    {
        let src = tmp.path().join("r3_1a.db");
        let blob_dir = tmp.path().join("r3_1a_blobs");
        std::fs::create_dir_all(&blob_dir).unwrap();
        let blobs = FolderBlobs::open(&blob_dir, 4 * 1024 * 1024).unwrap();

        let (db, conn) =
            open_versioned_database(&src, DialectKind::Sqlite, crate::memory::process()).unwrap();
        let storage = conn.versioned_storage().unwrap();
        let _ = storage.observe_causal_sec(pinned_sec);
        exec_sql_retry(&conn, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
        exec_sql_retry(&conn, "INSERT INTO t VALUES (0, 'warmup')");

        let mut shipper = VersionedShipper::open(
            VersionedShipperConfig {
                prefix: "r3_1a".to_owned(),
                mode: ArchiveMode::Standalone,
                dialect: Some(DialectKind::Sqlite),
                clock: None,
                memory: crate::memory::process(),
            },
            &storage,
            &blobs,
            deadline(),
        )
        .unwrap();
        let b1 = shipper
            .export_base(&storage, &blobs, 1024 * 1024, deadline())
            .unwrap();

        let c2 = db.connect(amphora_engine::ConnectOpts::new()).unwrap();
        c2.set_versioned_deferred_sync(true);
        exec_sql_retry(&c2, "INSERT INTO t VALUES (1, 'v1')");
        let cnt = exec_sql_retry(&c2, "SELECT COUNT(*) FROM t");
        assert_eq!(cnt[0][0], Value::from_i64(2));

        let b2 = shipper
            .export_base(&storage, &blobs, 1024 * 1024, deadline())
            .unwrap();
        assert!(b2.snap_ts > b1.snap_ts);
        assert_eq!(b2.snap_ts, storage.durable_published());

        let sec2 = pinned_sec + 20;
        let _ = storage.observe_causal_sec(sec2);
        exec_sql_retry(&conn, "INSERT INTO t VALUES (2, 'v2')");
        shipper
            .ship_final_through(&storage, &blobs, deadline())
            .unwrap();

        let deleted = expire_versioned(&blobs, "r3_1a", sec2 + 5, 10, deadline()).unwrap();
        assert!(deleted >= 1);
        let rem_bases = blobs
            .list("r3_1a/v2/base/", None, 100, deadline())
            .unwrap()
            .objects;
        assert_eq!(rem_bases.len(), 1);

        let dst = tmp.path().join("r3_1a_restored.db");
        let restored = restore_versioned(&blobs, "r3_1a", sec2, &dst, deadline()).unwrap();
        assert_eq!(restored.base, b2.id);
        let (_rdb, rconn) =
            open_versioned_database(&dst, DialectKind::Sqlite, crate::memory::process()).unwrap();
        let rows = exec_sql_retry(&rconn, "SELECT id FROM t ORDER BY id");
        assert_eq!(
            rows,
            vec![
                vec![Value::from_i64(0)],
                vec![Value::from_i64(1)],
                vec![Value::from_i64(2)],
            ]
        );
    }

    // B. Default `PRAGMA synchronous = FULL` concurrent 4-writer INSERT + 2-reader UPDATE +
    //    repeated online `export_base` calls.
    {
        let src = tmp.path().join("r3_1b.db");
        let blob_dir = tmp.path().join("r3_1b_blobs");
        std::fs::create_dir_all(&blob_dir).unwrap();
        let blobs = FolderBlobs::open(&blob_dir, 4 * 1024 * 1024).unwrap();

        let (db, conn) =
            open_versioned_database(&src, DialectKind::Sqlite, crate::memory::process()).unwrap();
        let storage = conn.versioned_storage().unwrap();
        let _ = storage.observe_causal_sec(pinned_sec);
        exec_sql_retry(&conn, "CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)");
        exec_sql_retry(&conn, "INSERT INTO t VALUES (0, 'warmup')");

        let mut shipper = VersionedShipper::open(
            VersionedShipperConfig {
                prefix: "r3_1b".to_owned(),
                mode: ArchiveMode::Standalone,
                dialect: Some(DialectKind::Sqlite),
                clock: None,
                memory: crate::memory::process(),
            },
            &storage,
            &blobs,
            deadline(),
        )
        .unwrap();
        let _b1 = shipper
            .export_base(&storage, &blobs, 1024 * 1024, deadline())
            .unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let mut handles = Vec::new();
        for tid in 0..4u64 {
            let db_ref = Arc::clone(&db);
            let stop_ref = Arc::clone(&stop);
            handles.push(std::thread::spawn(move || {
                let c = db_ref.connect(amphora_engine::ConnectOpts::new()).unwrap();
                let pad = "p".repeat(64);
                let mut seq = 0u64;
                while !stop_ref.load(Ordering::Acquire) {
                    seq += 1;
                    let id = tid * 100_000 + seq;
                    exec_sql_retry(&c, &format!("INSERT INTO t VALUES ({id}, '{pad}')"));
                }
            }));
        }
        for _ in 0..2 {
            let db_ref = Arc::clone(&db);
            let stop_ref = Arc::clone(&stop);
            handles.push(std::thread::spawn(move || {
                let c = db_ref.connect(amphora_engine::ConnectOpts::new()).unwrap();
                while !stop_ref.load(Ordering::Acquire) {
                    let _ = exec_sql(&c, "UPDATE t SET pad = 'u' WHERE id = -1");
                }
            }));
        }

        let mut exported = 0u32;
        let loop_start = Instant::now();
        while exported < 8 && loop_start.elapsed() < Duration::from_secs(10) {
            let prev = storage.latest_published();
            while storage.latest_published() == prev
                && loop_start.elapsed() < Duration::from_secs(10)
            {
                std::thread::yield_now();
            }
            let _ = shipper
                .export_base(&storage, &blobs, 1024 * 1024, deadline())
                .unwrap();
            exported += 1;
        }
        stop.store(true, Ordering::Release);
        for h in handles {
            h.join().unwrap();
        }
        assert!(exported >= 4, "non-vacuity: exported {exported} bases");

        shipper
            .ship_final_through(&storage, &blobs, deadline())
            .unwrap();
        let live_cnt = exec_sql_retry(&conn, "SELECT COUNT(*) FROM t");
        let cut_sec = storage.latest_commit_sec().max(1);
        let dst = tmp.path().join("r3_1b_restored.db");
        restore_versioned(&blobs, "r3_1b", cut_sec, &dst, deadline()).unwrap();
        let (_rdb, rconn) =
            open_versioned_database(&dst, DialectKind::Sqlite, crate::memory::process()).unwrap();
        let restored_cnt = exec_sql_retry(&rconn, "SELECT COUNT(*) FROM t");
        assert_eq!(restored_cnt, live_cnt);
    }
}

/// Regression (`R3 V2 #2`, `AC-T1.12.4`):
/// Defense-in-depth `RedoStager` bridges authentic pre-`snap_ts` members of a straddling
/// `Op::EpochSeal` (both `split_ts < snap_ts` and `floor < snap_ts < split_ts`) and re-anchors
/// the verified seal at `snap_ts`, while strictly refusing tampered/missing members.
#[test]
fn regression_r3_2_redo_stager_straddle_seal_recovery_and_tamper_rejection() {
    let tmp = tempfile::tempdir().unwrap();
    let put = |n: u64| {
        vec![Op::Put {
            tree: 1,
            key: format!("k{n}").into_bytes(),
            value: format!("v{n}").into_bytes(),
        }]
    };

    // A. Authentic straddling seal (`floor=0, split_ts=0 < Base2.snap_ts=2`) restores cleanly.
    {
        let src = tmp.path().join("r3_2a_src.db");
        let src_dir = versioned_dir_of(&src);
        std::fs::create_dir_all(&src_dir).unwrap();
        let disk = Arc::new(Files::open(&src_dir, 2).unwrap());
        let (now, clock) = fake_sec_clock(100);
        let blobs = MemBlobs::new(1024 * 1024);

        let m1 = redo::encode_epoch_member_with_meta(
            1,
            &put(1),
            CommitMeta {
                commit_sec: Some(101),
                raft_index: None,
            },
        )
        .unwrap();
        let m2 = redo::encode_epoch_member_with_meta(
            2,
            &put(2),
            CommitMeta {
                commit_sec: Some(102),
                raft_index: None,
            },
        )
        .unwrap();
        let m3 = redo::encode_epoch_member_with_meta(
            3,
            &put(3),
            CommitMeta {
                commit_sec: Some(103),
                raft_index: None,
            },
        )
        .unwrap();
        let seal4 = redo::encode(
            4,
            &[Op::EpochSeal {
                from_ts: 0,
                members: EpochMembers {
                    floor: 0,
                    split_ts: 0,
                    below: Tally::default(),
                    above: redo::tally([m1.as_slice(), m2.as_slice(), m3.as_slice()]).unwrap(),
                },
            }],
        )
        .unwrap();

        let mut sh = {
            let st0 =
                switch::open_with_disk(src.to_str().unwrap(), false, None, Some(disk.clone()))
                    .unwrap();
            st0.set_commit_sec_clock(Arc::clone(&clock));
            let mut sh = VersionedShipper::open(
                VersionedShipperConfig {
                    prefix: "r3_2a".to_owned(),
                    mode: ArchiveMode::Standalone,
                    dialect: Some(DialectKind::Sqlite),
                    clock: Some(Arc::clone(&clock)),
                    memory: crate::memory::process(),
                },
                &st0,
                &blobs,
                deadline(),
            )
            .unwrap();
            sh.export_base(&st0, &blobs, 256 * 1024, deadline())
                .unwrap();
            sh
        };

        disk.write_sync(
            File::Redo { lane: 0, turn: 0 },
            0,
            &[m1.clone(), m3.clone(), seal4.clone()].concat(),
        )
        .unwrap();
        disk.write_sync(File::Redo { lane: 1, turn: 0 }, 0, &m2)
            .unwrap();

        let mid_path = tmp.path().join("r3_2a_mid.db");
        let mid_dir = versioned_dir_of(&mid_path);
        std::fs::create_dir_all(&mid_dir).unwrap();
        for entry in std::fs::read_dir(&src_dir).unwrap() {
            let e = entry.unwrap();
            std::fs::copy(e.path(), mid_dir.join(e.file_name())).unwrap();
        }
        let base2 = {
            let st_at2 = switch::open_recovering_through(
                mid_path.to_str().unwrap(),
                false,
                None,
                None,
                redo::RecoveryCut::CommitTs(2),
                None,
            )
            .unwrap();
            st_at2.set_commit_sec_clock(Arc::clone(&clock));
            sh.export_base(&st_at2, &blobs, 256 * 1024, deadline())
                .unwrap()
        };
        assert_eq!(base2.snap_ts, 2);

        let st = switch::open_with_disk(src.to_str().unwrap(), false, None, Some(disk)).unwrap();
        st.set_commit_sec_clock(Arc::clone(&clock));
        now.store(104, Ordering::Release);
        sh.ship_final_through(&st, &blobs, deadline()).unwrap();

        let dst = tmp.path().join("r3_2a_dst103.db");
        let restored = restore_versioned(&blobs, "r3_2a", 103, &dst, deadline()).unwrap();
        assert_eq!(restored.base, base2.id);
        assert_eq!(restored.restored_ts, 4);
        assert_eq!(inspect_tree1_keys(&dst), vec!["k1", "k2", "k3"]);

        // B. Tampered straddling segment dropping pre-snap `m1@1` MUST refuse `Malformed`.
        let blobs_tamper = blobs.clone();
        let seg_keys = blobs_tamper.keys_with_prefix("r3_2a/v2/redo/");
        assert_eq!(seg_keys.len(), 1);
        let seg_key = seg_keys[0].clone();
        let bad_seg = format::RedoSegment {
            format: format::ARCHIVE_FORMAT,
            mode: ArchiveMode::Standalone,
            gen_id: base2.gen_id,
            first_ts: 2,
            last_ts: 4,
            min_commit_sec: Some(102),
            max_commit_sec: Some(103),
            min_raft_index: None,
            max_raft_index: None,
            through: 103,
            unknown_from: None,
            link: Some(Link::Whole(0)),
            open_epoch: false,
            record_count: 3,
            records: [m2.clone(), m3.clone(), seal4.clone()].concat(),
        };
        blobs_tamper.objects.lock().unwrap().remove(&seg_key);
        let bad_key = RedoSegmentKey {
            gen_id: base2.gen_id,
            first_ts: 2,
            last_ts: 4,
            mode: ArchiveMode::Standalone,
            marks: Some((102, 103)),
            through: 103,
            unknown_from: None,
            link: Some(Link::Whole(0)),
            open_epoch: false,
        }
        .key("r3_2a");
        blobs_tamper
            .create(&bad_key, &format::encode(&bad_seg).unwrap(), deadline())
            .unwrap();
        let err_tamper = restore_versioned(
            &blobs_tamper,
            "r3_2a",
            103,
            &tmp.path().join("r3_2a_tamper.db"),
            deadline(),
        )
        .unwrap_err();
        assert!(
            matches!(
                err_tamper.downcast_ref::<Unrestorable>(),
                Some(Unrestorable::Malformed { .. })
            ),
            "dropping pre-snap member from straddling seal must refuse Malformed, got {err_tamper:#}"
        );

        // C. Authentic split-epoch straddling seal (`floor=0 < snap_ts=2 < split_ts=3`) also
        //    proves `pre_bridge.join(total_staged_tally) == below.join(above)` and restores cleanly.
        let blobs_split = blobs.clone();
        blobs_split.objects.lock().unwrap().remove(&seg_key);
        for tk in blobs_split.keys_with_prefix("r3_2a/v2/through/") {
            blobs_split.objects.lock().unwrap().remove(&tk);
        }
        let m4 = redo::encode_epoch_member_with_meta(
            4,
            &put(4),
            CommitMeta {
                commit_sec: Some(104),
                raft_index: None,
            },
        )
        .unwrap();
        let seal5_split = redo::encode(
            5,
            &[Op::EpochSeal {
                from_ts: 0,
                members: EpochMembers {
                    floor: 0,
                    split_ts: 3,
                    below: redo::tally([m1.as_slice(), m2.as_slice(), m3.as_slice()]).unwrap(),
                    above: redo::tally([m4.as_slice()]).unwrap(),
                },
            }],
        )
        .unwrap();
        let split_seg = format::RedoSegment {
            format: format::ARCHIVE_FORMAT,
            mode: ArchiveMode::Standalone,
            gen_id: base2.gen_id,
            first_ts: 1,
            last_ts: 5,
            min_commit_sec: Some(101),
            max_commit_sec: Some(104),
            min_raft_index: None,
            max_raft_index: None,
            through: 104,
            unknown_from: None,
            link: Some(Link::Whole(0)),
            open_epoch: false,
            record_count: 5,
            records: [m1, m2, m3, m4, seal5_split].concat(),
        };
        let split_key = RedoSegmentKey {
            gen_id: base2.gen_id,
            first_ts: 1,
            last_ts: 5,
            mode: ArchiveMode::Standalone,
            marks: Some((101, 104)),
            through: 104,
            unknown_from: None,
            link: Some(Link::Whole(0)),
            open_epoch: false,
        }
        .key("r3_2a");
        blobs_split
            .create(&split_key, &format::encode(&split_seg).unwrap(), deadline())
            .unwrap();
        let dst_split = tmp.path().join("r3_2a_split_dst.db");
        let r_split =
            restore_versioned(&blobs_split, "r3_2a", 104, &dst_split, deadline()).unwrap();
        assert_eq!(r_split.base, base2.id);
        assert_eq!(r_split.restored_ts, 5);
        assert_eq!(inspect_tree1_keys(&dst_split), vec!["k1", "k2", "k3", "k4"]);
    }
}

/// Regression (`R3 V1 #2`, `R3 V2 #1`, `R3 V1 P3/P4`, `T-T1.12.D2`):
/// 1. Standalone `ship` / `ship_final_through` never publish `ThroughKey` while `needs_base == true`.
/// 2. Trailing `Op::EpochSeal` past `shipped_ts` still publishes `ThroughKey` anchored at `shipped_ts`.
/// 3. `Storage::disk_on_gen` refuses stale generations across `install_snapshot`.
/// 4. `VersionedShipper::open` preserves `pending_link = Some(Link::Gap)` for an `open_epoch` gap.
#[test]
fn regression_r3_3_standalone_through_guards_trailing_seal_disk_on_gen_and_open_gap_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let put = |n: u64| {
        vec![Op::Put {
            tree: 1,
            key: format!("k{n}").into_bytes(),
            value: format!("v{n}").into_bytes(),
        }]
    };

    // A. `!self.needs_base` guard across `InvalidArgument` gap, then mending base recovery.
    {
        let src = tmp.path().join("r3_3a.db");
        let blobs = MemBlobs::new(1024 * 1024);
        let (now, clock) = fake_sec_clock(100);
        let st = switch::open(src.to_str().unwrap(), false, None).unwrap();
        st.set_commit_sec_clock(Arc::clone(&clock));
        st.apply_resolved(&put(1), CommitDurability::SyncInline)
            .unwrap();
        let mut sh = VersionedShipper::open(
            VersionedShipperConfig {
                prefix: "r3_3a".to_owned(),
                mode: ArchiveMode::Standalone,
                dialect: Some(DialectKind::Sqlite),
                clock: Some(Arc::clone(&clock)),
                memory: crate::memory::process(),
            },
            &st,
            &blobs,
            deadline(),
        )
        .unwrap();
        sh.export_base(&st, &blobs, 256 * 1024, deadline()).unwrap();
        drop(sh);

        now.store(101, Ordering::Release);
        for i in 2..=5u64 {
            st.apply_resolved(&put(i), CommitDurability::SyncInline)
                .unwrap();
        }
        st.checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
        now.store(102, Ordering::Release);
        for i in 6..=9u64 {
            st.apply_resolved(&put(i), CommitDurability::SyncInline)
                .unwrap();
        }
        st.checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();

        let mut sh2 = VersionedShipper::open(
            VersionedShipperConfig {
                prefix: "r3_3a".to_owned(),
                mode: ArchiveMode::Standalone,
                dialect: Some(DialectKind::Sqlite),
                clock: Some(Arc::clone(&clock)),
                memory: crate::memory::process(),
            },
            &st,
            &blobs,
            deadline(),
        )
        .unwrap();
        now.store(105, Ordering::Release);
        sh2.ship(&st, &blobs, deadline()).unwrap();
        assert!(sh2.needs_base());
        assert!(blobs.keys_with_prefix("r3_3a/v2/through/").is_empty());
        sh2.ship_final_through(&st, &blobs, deadline()).unwrap();
        assert!(sh2.needs_base());
        assert!(blobs.keys_with_prefix("r3_3a/v2/through/").is_empty());
        assert!(blobs.keys_with_prefix("r3_3a/v2/redo/").is_empty());

        // Mending base clears `needs_base` and lets `ship_final_through` seal the archive cleanly.
        sh2.export_base(&st, &blobs, 256 * 1024, deadline())
            .unwrap();
        assert!(!sh2.needs_base());
        sh2.ship_final_through(&st, &blobs, deadline()).unwrap();
        assert_eq!(blobs.keys_with_prefix("r3_3a/v2/through/").len(), 1);
        let dst = tmp.path().join("r3_3a_restored.db");
        restore_versioned(&blobs, "r3_3a", 105, &dst, deadline()).unwrap();
        assert_eq!(inspect_tree1_keys(&dst).len(), 9);
    }

    // B. Trailing `Op::EpochSeal` past `shipped_ts` publishes `ThroughKey` anchored at `shipped_ts`.
    {
        let src = tmp.path().join("r3_3b.db");
        let src_dir = versioned_dir_of(&src);
        std::fs::create_dir_all(&src_dir).unwrap();
        let disk = Arc::new(Files::open(&src_dir, 2).unwrap());
        let (now, clock) = fake_sec_clock(100);
        let blobs = MemBlobs::new(1024 * 1024);

        let rec1 = redo::encode_with_meta(
            1,
            &put(1),
            CommitMeta {
                commit_sec: Some(100),
                raft_index: None,
            },
        )
        .unwrap();
        let mut sh = {
            let st0 =
                switch::open_with_disk(src.to_str().unwrap(), false, None, Some(disk.clone()))
                    .unwrap();
            drop(st0);
            disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &rec1)
                .unwrap();
            let st1 =
                switch::open_with_disk(src.to_str().unwrap(), false, None, Some(disk.clone()))
                    .unwrap();
            st1.set_commit_sec_clock(Arc::clone(&clock));
            let mut sh = VersionedShipper::open(
                VersionedShipperConfig {
                    prefix: "r3_3b".to_owned(),
                    mode: ArchiveMode::Standalone,
                    dialect: Some(DialectKind::Sqlite),
                    clock: Some(Arc::clone(&clock)),
                    memory: crate::memory::process(),
                },
                &st1,
                &blobs,
                deadline(),
            )
            .unwrap();
            let b1 = sh
                .export_base(&st1, &blobs, 256 * 1024, deadline())
                .unwrap();
            assert_eq!(b1.snap_ts, 1);
            assert_eq!(sh.shipped_ts(), 1);
            sh
        };

        // Write `rec1` followed immediately by trailing empty `Op::EpochSeal(ts=2)` so
        // `latest_published == 2`, `durable_published == 2`, while `shipped_ts == 1` and
        // `read_committed_redo_records(1, Some(2))` returns empty.
        let trailing_seal = redo::encode(
            2,
            &[Op::EpochSeal {
                from_ts: 1,
                members: EpochMembers {
                    floor: 1,
                    split_ts: 1,
                    below: Tally::default(),
                    above: Tally::default(),
                },
            }],
        )
        .unwrap();
        disk.write_sync(
            File::Redo { lane: 0, turn: 0 },
            0,
            &[rec1, trailing_seal].concat(),
        )
        .unwrap();

        let st = switch::open_with_disk(src.to_str().unwrap(), false, None, Some(disk)).unwrap();
        st.set_commit_sec_clock(Arc::clone(&clock));
        assert_eq!(st.latest_published(), 2);
        assert_eq!(st.durable_published(), 2);
        assert_eq!(sh.shipped_ts(), 1);

        now.store(102, Ordering::Release);
        sh.ship(&st, &blobs, deadline()).unwrap();
        assert_eq!(sh.shipped_ts(), 1);
        let tks_after_ship = blobs.keys_with_prefix("r3_3b/v2/through/");
        assert_eq!(tks_after_ship.len(), 1);
        let tk1 = ThroughKey::parse("r3_3b", &tks_after_ship[0]).unwrap();
        assert_eq!(tk1.last_ts, 1);
        assert_eq!(tk1.through, 101);

        sh.ship_final_through(&st, &blobs, deadline()).unwrap();
        assert_eq!(sh.shipped_ts(), 1);
        let tks_final = blobs.keys_with_prefix("r3_3b/v2/through/");
        assert_eq!(tks_final.len(), 1);
        let tk2 = ThroughKey::parse("r3_3b", &tks_final[0]).unwrap();
        assert_eq!(tk2.last_ts, 1);
        assert_eq!(tk2.through, 102);

        let dst = tmp.path().join("r3_3b_restored.db");
        restore_versioned(&blobs, "r3_3b", 102, &dst, deadline()).unwrap();
        assert_eq!(inspect_tree1_keys(&dst), vec!["k1"]);
    }

    // C. `Storage::disk_on_gen` enforces exact generation matching across `install_snapshot`.
    {
        let src = tmp.path().join("r3_3c.db");
        let st = switch::open(src.to_str().unwrap(), false, None).unwrap();
        st.apply_resolved(&put(1), CommitDurability::SyncInline)
            .unwrap();
        assert!(st.disk_on_gen(0).is_some());
        assert!(st.disk_on_gen(1).is_none());
        let mut snap = Vec::new();
        let _ = st.export_consistent_base(&mut snap).unwrap();
        let (new_gen, _) = st
            .install_snapshot(std::io::Cursor::new(snap.as_slice()), None, None)
            .unwrap();
        assert_eq!(new_gen, 1);
        assert!(st.disk_on_gen(0).is_none());
        assert!(st.disk_on_gen(1).is_some());
    }

    // D. `VersionedShipper::open` preserves `pending_link = Some(Link::Gap)` for an `open_epoch`
    //    `Link::Gap` segment past `base_snap_ts`.
    {
        let src = tmp.path().join("r3_3d.db");
        let src_dir = versioned_dir_of(&src);
        std::fs::create_dir_all(&src_dir).unwrap();
        let disk = Arc::new(Files::open(&src_dir, 2).unwrap());
        let (_now, clock) = fake_sec_clock(100);
        let blobs = MemBlobs::new(1024 * 1024);

        let m2 = redo::encode_epoch_member_with_meta(
            2,
            &put(2),
            CommitMeta {
                commit_sec: Some(101),
                raft_index: None,
            },
        )
        .unwrap();
        let m3 = redo::encode_epoch_member_with_meta(
            3,
            &put(3),
            CommitMeta {
                commit_sec: Some(102),
                raft_index: None,
            },
        )
        .unwrap();
        let seal4 = redo::encode(
            4,
            &[Op::EpochSeal {
                from_ts: 0,
                members: EpochMembers {
                    floor: 0,
                    split_ts: 0,
                    below: Tally::default(),
                    above: redo::tally([m2.as_slice(), m3.as_slice()]).unwrap(),
                },
            }],
        )
        .unwrap();
        drop(
            switch::open_with_disk(src.to_str().unwrap(), false, None, Some(disk.clone())).unwrap(),
        );
        disk.write_sync(
            File::Redo { lane: 0, turn: 0 },
            0,
            &[m2.clone(), m3, seal4].concat(),
        )
        .unwrap();
        let st = switch::open_with_disk(src.to_str().unwrap(), false, None, Some(disk)).unwrap();
        st.set_commit_sec_clock(Arc::clone(&clock));

        // Seed an archive where a crashed prior shipper only wrote an `open_epoch` `Link::Gap`
        // segment (`2..=2/g/o`) on `gen 0` before dying.
        let open_gap_seg = format::RedoSegment {
            format: format::ARCHIVE_FORMAT,
            mode: ArchiveMode::Standalone,
            gen_id: 0,
            first_ts: 2,
            last_ts: 2,
            min_commit_sec: Some(101),
            max_commit_sec: Some(101),
            min_raft_index: None,
            max_raft_index: None,
            through: 0,
            unknown_from: None,
            link: Some(Link::Gap),
            open_epoch: true,
            record_count: 1,
            records: m2,
        };
        let open_gap_key = RedoSegmentKey {
            gen_id: 0,
            first_ts: 2,
            last_ts: 2,
            mode: ArchiveMode::Standalone,
            marks: Some((101, 101)),
            through: 0,
            unknown_from: None,
            link: Some(Link::Gap),
            open_epoch: true,
        }
        .key("r3_3d");
        blobs
            .create(
                &open_gap_key,
                &format::encode(&open_gap_seg).unwrap(),
                deadline(),
            )
            .unwrap();

        let mut sh = VersionedShipper::open(
            VersionedShipperConfig {
                prefix: "r3_3d".to_owned(),
                mode: ArchiveMode::Standalone,
                dialect: Some(DialectKind::Sqlite),
                clock: Some(Arc::clone(&clock)),
                memory: crate::memory::process(),
            },
            &st,
            &blobs,
            deadline(),
        )
        .unwrap();
        assert!(sh.needs_base());
        sh.ship(&st, &blobs, deadline()).unwrap();

        let seg_keys = blobs.keys_with_prefix("r3_3d/v2/redo/");
        let closed: Vec<RedoSegmentKey> = seg_keys
            .iter()
            .map(|k| RedoSegmentKey::parse("r3_3d", k).unwrap())
            .filter(|k| !k.open_epoch)
            .collect();
        assert_eq!(closed.len(), 1);
        assert_eq!(
            closed[0].link,
            Some(Link::Gap),
            "reopened open_epoch Link::Gap must NOT be rewritten to Link::Whole(0)"
        );
    }
}
