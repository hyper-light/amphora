//! Regression tests (`AC-T1.1.1`, `AC-T1.4.4`): [`Files::open`] pins its database directory
//! identity at open time so lazy `File::Spill` and `File::Redo` channels (and durable commits)
//! never drift to a different working directory after `chdir` (or, on Unix, after renaming the
//! opened database directory).
//!
//! Lives in its own integration test binary and serializes `std::env::set_current_dir` behind a
//! process-wide mutex with RAII restoration so process-global cwd changes never race with parallel
//! tests.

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

use amphora_engine::storage::versioned::blink::{Comparator, Descender};
use amphora_engine::storage::versioned::disk::{Disk, File, Files};
use amphora_engine::storage::versioned::durable::Database;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

static CWD_LOCK: Mutex<()> = Mutex::new(());

struct CwdGuard {
    _lock: MutexGuard<'static, ()>,
    initial: PathBuf,
}

impl CwdGuard {
    fn lock() -> Self {
        let lock = CWD_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let initial = std::env::current_dir().unwrap();
        Self {
            _lock: lock,
            initial,
        }
    }

    fn chdir(&self, dir: &Path) {
        std::env::set_current_dir(dir).unwrap();
    }
}

impl Drop for CwdGuard {
    fn drop(&mut self) {
        let _ = std::env::set_current_dir(&self.initial);
    }
}

fn byte_order() -> Comparator {
    Box::new(|a, b| a.cmp(b))
}

fn assert_relative_file_identity(file: File, name: &str) {
    let fixture = tempfile::tempdir().unwrap();
    let a = fixture.path().join("a");
    let b = fixture.path().join("b");
    fs::create_dir_all(a.join("db")).unwrap();
    fs::create_dir_all(b.join("db")).unwrap();

    let (write, len, read, bytes) = {
        let cwd = CwdGuard::lock();
        cwd.chdir(&a);
        let db = Files::open(Path::new("db"), 1).unwrap();
        cwd.chdir(&b);
        let write = db.write_sync(file, 0, b"one");
        let len = db.len(file);
        let mut bytes = [0u8; 3];
        let read = db.read_at(file, 0, &mut bytes);
        (write, len, read, bytes)
    };

    let original = fs::read(a.join("db").join(name)).unwrap_or_default();
    let other = fs::read(b.join("db").join(name)).unwrap_or_default();
    assert!(write.is_ok(), "{name}: write failed: {write:?}");
    assert_eq!(original, b"one", "{name}: bytes missing from original dir");
    assert!(
        other.is_empty(),
        "{name}: bytes leaked into new cwd dir: {other:?}"
    );
    assert_eq!(len.unwrap(), 3);
    assert_eq!(read.unwrap(), 3);
    assert_eq!(&bytes, b"one");
}

/// Do: open `Files::open("db", 1)` from `a/`, `chdir` to `b/`, then write/sync/read `File::Spill`.
/// Expect: writes land in `a/db/spill`, `b/db/spill` stays empty, and `len`/`read_at` match.
#[test]
fn relative_open_keeps_spill_in_its_original_database() {
    assert_relative_file_identity(File::Spill, "spill");
}

/// Do: open `Files::open("db", 1)` from `a/`, `chdir` to `b/`, then write/sync/read `File::Redo`.
/// Expect: writes land in `a/db/redo-0-0`, `b/db/redo-0-0` stays empty, and `len`/`read_at` match.
#[test]
fn relative_open_keeps_redo_in_its_original_database() {
    assert_relative_file_identity(File::Redo { lane: 0, turn: 0 }, "redo-0-0");
}

/// Do: open a durable [`Database`] via relative `Files::open("db", 1)` in `a/`, `chdir` to `b/`,
/// commit a durable row, close, and reopen `a/db`. Expect: committed row survives reopen intact.
#[test]
fn relative_database_preserves_durable_commit_across_reopen() {
    let fixture = tempfile::tempdir().unwrap();
    let a = fixture.path().join("a");
    let b = fixture.path().join("b");
    fs::create_dir_all(a.join("db")).unwrap();
    fs::create_dir_all(b.join("db")).unwrap();

    {
        let cwd = CwdGuard::lock();
        let mut d = Descender::new();
        cwd.chdir(&a);
        let files = Arc::new(Files::open(Path::new("db"), 1).unwrap());
        let db = Database::open(files, 32, 1, byte_order).unwrap();
        cwd.chdir(&b);
        let mut tx = db.begin().unwrap();
        db.put(&mut d, &mut tx, 0, b"key", b"saved").unwrap();
        let _acknowledged = db.commit(tx, &mut d, db.lane(), true).unwrap();
        drop(db);
    }

    let files = Arc::new(Files::open(&a.join("db"), 1).unwrap());
    let reopened = Database::open(files, 32, 1, byte_order).unwrap();
    let snapshot = reopened.snapshot().unwrap();
    let rows = reopened
        .scan(&mut Descender::new(), &snapshot, 0, None, 2)
        .unwrap();
    reopened.close_snapshot(snapshot);
    assert_eq!(rows, vec![(b"key".to_vec(), b"saved".to_vec())]);
}

/// Do (Unix): open `Files::open(orig, 1)` + [`Database::open`], rename `orig` to `moved` BEFORE
/// any `File::Spill` or `File::Redo` write occurs, then spill + commit durably and reopen `moved`.
/// Expect: open-fd / open-dir-inode identity keeps all lazy spill and redo writes inside `moved`.
#[cfg(unix)]
#[test]
fn unix_directory_rename_preserves_spill_redo_and_durable_commits() {
    let fixture = tempfile::tempdir().unwrap();
    let orig = fixture.path().join("orig");
    let moved = fixture.path().join("moved");
    fs::create_dir_all(&orig).unwrap();

    let files = Arc::new(Files::open(&orig, 1).unwrap());
    let disk: Arc<dyn Disk> = files.clone();
    let db = Database::open(disk, 32, 1, byte_order).unwrap();

    fs::rename(&orig, &moved).unwrap();

    files.write_sync(File::Spill, 0, b"spilled").unwrap();
    let mut spill_buf = [0u8; 7];
    assert_eq!(files.len(File::Spill).unwrap(), 7);
    assert_eq!(files.read_at(File::Spill, 0, &mut spill_buf).unwrap(), 7);
    assert_eq!(&spill_buf, b"spilled");

    let mut d = Descender::new();
    let mut tx = db.begin().unwrap();
    db.put(&mut d, &mut tx, 0, b"renamed_key", b"durable_val")
        .unwrap();
    let _ack = db.commit(tx, &mut d, db.lane(), true).unwrap();
    drop(db);
    drop(files);

    assert!(!orig.exists());
    assert_eq!(fs::read(moved.join("spill")).unwrap(), b"spilled");

    let reopened_files = Arc::new(Files::open(&moved, 1).unwrap());
    let reopened = Database::open(reopened_files, 32, 1, byte_order).unwrap();
    let snapshot = reopened.snapshot().unwrap();
    let rows = reopened
        .scan(&mut Descender::new(), &snapshot, 0, None, 2)
        .unwrap();
    reopened.close_snapshot(snapshot);
    assert_eq!(
        rows,
        vec![(b"renamed_key".to_vec(), b"durable_val".to_vec())]
    );
}
