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

//! Behavior tests for prepared SQL rowid point reads on the versioned storage
//! (`SELECT id, val FROM kv WHERE id = ?`), whose leaf and inner-page searches start from a
//! position interpolated between page fences and must answer exactly as a sorted map for any
//! spread of keys, while a writer splits the pages under the readers.
//!
//! Requirements covered: `AC-NS.2.1` (the engine's suites pass on the new storage: reads return
//! every committed row exactly), `AC-NS.2.4` (pages split by bytes under concurrent readers).

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Barrier};

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, OpenOptions, PlatformIO, SqliteDialect,
    Statement, StepResult, Value, IO,
};

fn open_kv_db(dir: &std::path::Path) -> (Arc<PlatformIO>, Arc<Database>) {
    let path = dir.join("kv.db");
    let io = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open(
        io.clone(),
        path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .unwrap();
    let setup = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    setup
        .execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
        .unwrap();
    (io, db)
}

fn connect(db: &Arc<Database>) -> Arc<Connection> {
    db.connect(ConnectOpts::new().with_versioned_storage())
        .unwrap()
}

fn val_of(id: i64) -> String {
    format!("val-{id}")
}

fn insert_all(conn: &Arc<Connection>, ids: &[i64]) {
    for chunk in ids.chunks(500) {
        let mut sql = String::from("INSERT INTO kv(id, val) VALUES ");
        for (i, id) in chunk.iter().enumerate() {
            if i > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("({id}, '{}')", val_of(*id)));
        }
        conn.execute(&sql).unwrap();
    }
}

/// One prepared point read, reset and rebound for `id`: the row's `val` when found.
fn point_read(io: &Arc<PlatformIO>, stmt: &mut Statement, id: i64) -> Option<String> {
    stmt.reset().unwrap();
    stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(id))
        .unwrap();
    let mut found = None;
    loop {
        match stmt.step().unwrap() {
            StepResult::Row => {
                let row = stmt.row().unwrap();
                assert_eq!(row.get_value(0).as_int(), Some(id), "row for another id");
                assert!(found.is_none(), "two rows for id {id}");
                found = Some(row.get_value(1).to_text().unwrap().to_owned());
            }
            StepResult::Done => return found,
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => io.step().unwrap(),
            other => panic!("unexpected step result {other:?}"),
        }
    }
}

/// The key shapes the searches must not care about: dense, dense with holes, powers of two (an
/// interpolation's worst spread), negatives, the `i64` extremes, and seeded sparse keys.
fn key_shapes() -> Vec<(&'static str, Vec<i64>)> {
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let mut sparse: Vec<i64> = (0..3_000)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as i64
        })
        .collect();
    sparse.sort_unstable();
    sparse.dedup();
    let mut skewed: Vec<i64> = (0..63).map(|e| 1i64 << e).collect();
    skewed.extend((0..63).map(|e| -(1i64 << e)));
    skewed.extend([i64::MIN, i64::MAX, 0]);
    skewed.sort_unstable();
    vec![
        ("dense", (1..=6_000).collect()),
        ("holes", (1..=9_000).filter(|id| id % 3 != 0).collect()),
        ("negative", (-6_000..-1).collect()),
        ("skewed_and_extremes", skewed),
        ("sparse", sparse),
    ]
}

/// Do: fill a table with each key shape, delete every fifth key, then read every key, its two
/// neighbors, and both `i64` extremes through one prepared statement. Expect: exactly the
/// sorted map's answer for each (`AC-NS.2.1`): the inserted `val` for live keys, no row for
/// deleted or never-inserted keys.
#[test]
fn point_reads_answer_as_a_sorted_map_for_every_key_shape() {
    for (shape, ids) in key_shapes() {
        let dir = tempfile::tempdir().unwrap();
        let (io, db) = open_kv_db(dir.path());
        let conn = connect(&db);
        insert_all(&conn, &ids);
        let mut oracle: BTreeMap<i64, String> = ids.iter().map(|&id| (id, val_of(id))).collect();
        for &id in ids.iter().step_by(5) {
            conn.execute(format!("DELETE FROM kv WHERE id = {id}"))
                .unwrap();
            oracle.remove(&id);
        }
        let mut stmt = conn.prepare("SELECT id, val FROM kv WHERE id = ?").unwrap();
        let mut probes: Vec<i64> = vec![i64::MIN, i64::MAX];
        for &id in &ids {
            probes.extend([id.wrapping_sub(1), id, id.wrapping_add(1)]);
        }
        let mut hits = 0usize;
        for id in probes {
            let got = point_read(&io, &mut stmt, id);
            assert_eq!(got.as_ref(), oracle.get(&id), "{shape}: id {id}");
            hits += usize::from(got.is_some());
        }
        assert!(hits >= oracle.len(), "{shape}: every live key read back");
    }
}

/// Do: one writer appends ascending batches (splitting leaves and inner pages) while three
/// readers each read 20,000 keys at or below the last committed key. Expect: every read returns
/// the key's exact `val`, never a miss or another row (`AC-NS.2.1`, `AC-NS.2.4`).
#[test]
fn point_reads_stay_exact_while_a_writer_splits_pages() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db) = open_kv_db(dir.path());
    let writer = connect(&db);
    insert_all(&writer, &(1..=500).collect::<Vec<_>>());
    let committed = Arc::new(AtomicI64::new(500));
    let start = Arc::new(Barrier::new(4));
    let readers: Vec<_> = (0..3u64)
        .map(|seed| {
            let (db, io) = (db.clone(), io.clone());
            let (committed, start) = (committed.clone(), start.clone());
            std::thread::spawn(move || {
                let conn = connect(&db);
                let mut stmt = conn.prepare("SELECT id, val FROM kv WHERE id = ?").unwrap();
                let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ (seed + 1);
                start.wait();
                for _ in 0..20_000 {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    let top = committed.load(Ordering::Acquire);
                    let id = 1 + (state % top as u64) as i64;
                    assert_eq!(point_read(&io, &mut stmt, id), Some(val_of(id)), "id {id}");
                }
            })
        })
        .collect();
    start.wait();
    let mut next = 501i64;
    while !readers.iter().all(|r| r.is_finished()) && next < 60_000 {
        let batch: Vec<i64> = (next..next + 250).collect();
        insert_all(&writer, &batch);
        next += 250;
        committed.store(next - 1, Ordering::Release);
    }
    for reader in readers {
        reader.join().unwrap();
    }
}
