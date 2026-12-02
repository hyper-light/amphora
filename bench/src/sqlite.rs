//! How the benches set up a SQLite connection, one place for K0 (`vanilla.rs`), the suite
//! (`suite_db.rs`) and `--query` (`query.rs`), so each target is the same database in each:
//! - `sqlite`: as durable as Amphora (below), its memory SQLite's defaults;
//! - `sqlite-tuned`: as durable, its page cache and memory map given what Amphora's own process
//!   pool takes of this machine's memory ([`Budget::amphoras`]), so neither side is held back by a
//!   default the other doesn't have.

use std::fmt;
use std::time::Duration;

/// Which memory settings a SQLite target runs with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Memory {
    /// SQLite's defaults (`sqlite`).
    Defaults,
    /// [`Budget::amphoras`] (`sqlite-tuned`).
    Amphoras,
}

/// A setting SQLite didn't take. A pragma that sets answers `SQLITE_OK` whether or not it took
/// (an in-memory database keeps `journal_mode = memory`: sqlite.org/pragma.html#pragma_journal_mode),
/// so each is read back and refused here rather than run without.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    /// A wait past `sqlite3_busy_timeout`'s argument, a C `int` of milliseconds.
    BusyTimeout(Duration),
    /// `journal_mode` answered with this mode, not WAL.
    JournalMode(String),
    /// `synchronous` read back as this level, not FULL ([`SYNCHRONOUS_FULL`]).
    Synchronous(i64),
    /// `fullfsync` read back as this, not ON (1).
    #[cfg(target_os = "macos")]
    FullFsync(i64),
    /// `mmap_size` answered with more than was asked.
    MmapSize { asked: i64, took: i64 },
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BusyTimeout(wait) => write!(
                f,
                "a busy timeout of {wait:?} is past SQLite's (a C int of milliseconds)"
            ),
            Self::JournalMode(mode) => write!(f, "SQLite kept journal_mode {mode}, not WAL"),
            Self::Synchronous(level) => {
                write!(
                    f,
                    "SQLite kept synchronous {level}, not FULL ({SYNCHRONOUS_FULL})"
                )
            }
            #[cfg(target_os = "macos")]
            Self::FullFsync(on) => write!(f, "SQLite kept fullfsync {on}, not ON (1)"),
            Self::MmapSize { asked, took } => {
                write!(f, "SQLite took mmap_size {took} for {asked} asked")
            }
        }
    }
}

impl std::error::Error for Refused {}

/// `synchronous = FULL`'s level (sqlite.org/pragma.html#pragma_synchronous: "FULL (2)").
const SYNCHRONOUS_FULL: i64 = 2;

/// Sets up a connection: WAL with a sync at every commit (`synchronous = FULL`), on macOS through
/// `F_FULLFSYNC` (`fullfsync`), as Amphora syncs (crates/engine/io/unix.rs): macOS's `fsync` leaves
/// the data in the drive's cache (fsync(2): "use the F_FULLFSYNC fcntl"), and `fullfsync`, a
/// connection's own flag, covers its checkpoints too (sqlite.org/pragma.html#pragma_fullfsync).
/// `busy_timeout` is armed before any pragma: the switch to WAL commits a write of the database's
/// header (SQLite's `OP_JournalMode` calls `sqlite3BtreeSetVersion`), which takes the exclusive
/// lock, so another connection's lock makes it wait as every later statement does, not fail at
/// once with `SQLITE_BUSY` (`configure_waits_out_a_lock_held_across_its_pragmas`).
pub fn configure(
    c: &rusqlite::Connection,
    memory: Memory,
    busy_timeout: Duration,
) -> anyhow::Result<()> {
    crate::vanilla::require_sqlite_version()?;
    // rusqlite's `busy_timeout` panics (`expect("too big")`, rusqlite 0.40 src/busy.rs) on a wait
    // SQLite's `int` of milliseconds can't hold.
    if i32::try_from(busy_timeout.as_millis()).is_err() {
        anyhow::bail!(Refused::BusyTimeout(busy_timeout));
    }
    c.busy_timeout(busy_timeout)?;
    // Before WAL, so the switch's own commit syncs through it.
    #[cfg(target_os = "macos")]
    {
        c.pragma_update(None, "fullfsync", true)?;
        let on: i64 = c.query_row("PRAGMA fullfsync", [], |r| r.get(0))?;
        if on != 1 {
            anyhow::bail!(Refused::FullFsync(on));
        }
    }
    let mode: String = c.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        anyhow::bail!(Refused::JournalMode(mode));
    }
    c.pragma_update(None, "synchronous", SYNCHRONOUS_FULL)?;
    let level: i64 = c.query_row("PRAGMA synchronous", [], |r| r.get(0))?;
    if level != SYNCHRONOUS_FULL {
        anyhow::bail!(Refused::Synchronous(level));
    }
    if memory == Memory::Amphoras {
        let page_bytes: i64 = c.query_row("PRAGMA page_size", [], |r| r.get(0))?;
        Budget::amphoras(page_bytes)?.apply(c)?;
    }
    Ok(())
}

/// A SQLite connection's memory: its page cache and its memory map.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Budget {
    /// `PRAGMA cache_size`'s argument: negative, a size in KiB (sqlite.org/pragma.html#pragma_cache_size),
    /// at most `i32::MAX` of them, the pragma's argument being a C `int` (`sqlite3Atoi`).
    pub cache_size: i64,
    /// `PRAGMA mmap_size`'s argument, in bytes; SQLite caps it at its build's `SQLITE_MAX_MMAP_SIZE`
    /// (sqlite.org/pragma.html#pragma_mmap_size) and answers with what it took.
    pub mmap_bytes: i64,
}

/// What a negative `cache_size` counts in (sqlite.org/pragma.html#pragma_cache_size).
const KIB: i64 = 1024;

impl Budget {
    /// The bytes of `pages` of `page_bytes` each, as a cache size and a memory map.
    pub fn of_pages(pages: usize, page_bytes: i64) -> anyhow::Result<Self> {
        let bytes = i64::try_from(pages)?
            .checked_mul(page_bytes)
            .filter(|&b| b > 0)
            .ok_or_else(|| {
                anyhow::anyhow!("{pages} pages of {page_bytes} bytes isn't a SQLite budget")
            })?;
        // At least one KiB: `-0` is `0`, which counts pages (sqlite.org/pragma.html#pragma_cache_size).
        let kib = (bytes / KIB).max(1);
        Ok(Self {
            cache_size: -i64::from(i32::try_from(kib).unwrap_or(i32::MAX)),
            mmap_bytes: bytes,
        })
    }

    /// The pages Amphora's process pool keeps at most on this machine
    /// (`amphora::db::default_pages` of the memory `amphora::memory::limit` says this process may
    /// use), at this database's page size: the same budget, derived the same way, for SQLite.
    pub fn amphoras(page_bytes: i64) -> anyhow::Result<Self> {
        Self::of_pages(
            amphora::db::default_pages(amphora::memory::limit()),
            page_bytes,
        )
    }

    pub fn apply(&self, c: &rusqlite::Connection) -> anyhow::Result<()> {
        c.pragma_update(None, "cache_size", self.cache_size)?;
        let mapped: i64 =
            c.pragma_update_and_check(None, "mmap_size", self.mmap_bytes, |r| r.get(0))?;
        if !(0..=self.mmap_bytes).contains(&mapped) {
            anyhow::bail!(Refused::MmapSize {
                asked: self.mmap_bytes,
                took: mapped
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pragma(c: &rusqlite::Connection, name: &str) -> rusqlite::types::Value {
        c.query_row(&format!("PRAGMA {name}"), [], |r| r.get(0))
            .unwrap()
    }

    fn connection(memory: Memory) -> (tempfile::TempDir, rusqlite::Connection) {
        let dir = tempfile::tempdir().unwrap();
        let c = rusqlite::Connection::open(dir.path().join("db")).unwrap();
        configure(&c, memory, crate::suite_db::WAIT).unwrap();
        (dir, c)
    }

    fn refusal(result: anyhow::Result<()>) -> Refused {
        result.unwrap_err().downcast::<Refused>().unwrap()
    }

    use rusqlite::types::Value::{Integer, Text};

    /// `sqlite-tuned` keeps `sqlite`'s durability: WAL, `synchronous = FULL`, macOS `fullfsync`.
    #[test]
    fn both_targets_commit_durably() {
        for memory in [Memory::Defaults, Memory::Amphoras] {
            let (_dir, c) = connection(memory);
            assert_eq!(pragma(&c, "journal_mode"), Text("wal".into()));
            assert_eq!(pragma(&c, "synchronous"), Integer(2), "FULL");
            assert_eq!(
                pragma(&c, "fullfsync"),
                Integer(i64::from(cfg!(target_os = "macos")))
            );
        }
    }

    /// Hand-worked: 4,096 pages of 4,096 bytes are 16 MiB: a 16,384 KiB cache and a 16 MiB map,
    /// which the connection takes as asked (16 MiB is under any `SQLITE_MAX_MMAP_SIZE`).
    #[test]
    fn a_budget_sets_the_cache_in_kib_and_the_map_in_bytes() {
        let budget = Budget::of_pages(4096, 4096).unwrap();
        assert_eq!(
            budget,
            Budget {
                cache_size: -16_384,
                mmap_bytes: 16_777_216
            }
        );
        let (_dir, c) = connection(Memory::Defaults);
        budget.apply(&c).unwrap();
        assert_eq!(pragma(&c, "cache_size"), Integer(-16_384));
        assert_eq!(pragma(&c, "mmap_size"), Integer(16_777_216));
        // Past a C int of KiB, the cache keeps the most SQLite reads (2^31 - 1 KiB).
        let huge = Budget::of_pages(1 << 31, 4096).unwrap();
        assert_eq!(huge.cache_size, -2_147_483_647);
        assert!(Budget::of_pages(0, 4096).is_err());
        assert!(Budget::of_pages(usize::MAX, 4096).is_err());
    }

    /// Hand-worked: one page of 512 bytes (SQLite's smallest) is under a KiB, still a size: -1 KiB,
    /// never 0 (no size) nor positive (pages).
    #[test]
    fn a_budget_under_a_kib_is_still_a_size_in_kib() {
        assert_eq!(
            Budget::of_pages(1, 512).unwrap(),
            Budget {
                cache_size: -1,
                mmap_bytes: 512
            }
        );
    }

    /// An in-memory database answers `journal_mode = WAL` with `memory` and `SQLITE_OK`: refused,
    /// never run as if it were WAL.
    #[test]
    fn a_database_that_keeps_another_journal_mode_is_refused() {
        for memory in [Memory::Defaults, Memory::Amphoras] {
            let c = rusqlite::Connection::open_in_memory().unwrap();
            assert_eq!(
                refusal(configure(&c, memory, crate::suite_db::WAIT)),
                Refused::JournalMode("memory".into())
            );
        }
    }

    /// A wait past `sqlite3_busy_timeout`'s `int` of milliseconds is refused, not handed to
    /// rusqlite (which panics on it); the longest it holds is taken.
    #[test]
    fn a_busy_timeout_sqlite_cannot_hold_is_refused() {
        let longest = Duration::from_millis(u64::try_from(i32::MAX).unwrap());
        let (_dir, c) = connection(Memory::Defaults);
        configure(&c, Memory::Defaults, longest).unwrap();
        assert_eq!(pragma(&c, "busy_timeout"), Integer(i64::from(i32::MAX)));
        for past in [longest + Duration::from_millis(1), Duration::MAX] {
            assert_eq!(
                refusal(configure(&c, Memory::Defaults, past)),
                Refused::BusyTimeout(past)
            );
        }
    }

    /// `configure` waits out another connection's lock instead of failing at once with
    /// `SQLITE_BUSY`: a reader holds its shared lock while `configure` switches a rollback-journal
    /// database to WAL, whose commit takes the exclusive lock. The reader lets go only once
    /// `configure` is seen waiting (holding `PENDING`, so a third connection's read is refused).
    /// SQLite gives no event for a connection entering its busy wait, so the test checks for that
    /// lock until it holds or `configure` returns, waiting on no clock.
    #[test]
    fn configure_waits_out_a_lock_held_across_its_pragmas() {
        for memory in [Memory::Defaults, Memory::Amphoras] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let reader = rusqlite::Connection::open(&path).unwrap();
            reader.execute_batch("CREATE TABLE t(x); BEGIN;").unwrap();
            let _: i64 = reader
                .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
                .unwrap();
            let (done_tx, done) = std::sync::mpsc::channel();
            let configuring = std::thread::spawn({
                let path = path.clone();
                move || {
                    let c = rusqlite::Connection::open(&path).unwrap();
                    done_tx
                        .send(configure(&c, memory, crate::suite_db::WAIT))
                        .unwrap();
                    c
                }
            });
            let probe = rusqlite::Connection::open(&path).unwrap();
            loop {
                if let Ok(result) = done.try_recv() {
                    panic!("configure ended while the lock was held: {result:?}");
                }
                match probe.query_row("SELECT count(*) FROM sqlite_master", [], |r| {
                    r.get::<_, i64>(0)
                }) {
                    Err(e) if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) => {
                        break;
                    }
                    other => {
                        other.unwrap();
                        std::thread::yield_now();
                    }
                }
            }
            reader.execute_batch("COMMIT").unwrap();
            done.recv().unwrap().unwrap();
            let c = configuring.join().unwrap();
            assert_eq!(pragma(&c, "journal_mode"), Text("wal".into()));
        }
    }

    /// `sqlite-tuned` takes Amphora's pool's bytes on this machine: its cache is within a page of
    /// `amphora::db::pool_bytes` (Amphora's own figure for the pool's bytes, apart from
    /// `default_pages`) wherever that pool is past its 16 MiB floor, and its map is no more than it.
    #[test]
    fn the_tuned_target_takes_the_bytes_amphoras_pool_takes() {
        let (_dir, c) = connection(Memory::Amphoras);
        let Integer(page_bytes) = pragma(&c, "page_size") else {
            panic!("page_size")
        };
        let Integer(cache_size) = pragma(&c, "cache_size") else {
            panic!("cache_size")
        };
        let Integer(mmap) = pragma(&c, "mmap_size") else {
            panic!("mmap_size")
        };
        assert!(cache_size < 0, "a size in KiB, not pages");
        let cache_bytes = -cache_size * 1024;
        // The cache holds at most a C int of KiB (`Budget::cache_size`).
        let pool = i64::try_from(amphora::db::pool_bytes(amphora::memory::limit()))
            .unwrap()
            .min(i64::from(i32::MAX) * KIB);
        if pool >= 16 << 20 {
            assert!(
                (pool - page_bytes..=pool).contains(&cache_bytes),
                "cache {cache_bytes} bytes, Amphora's pool {pool}"
            );
        }
        assert!(mmap > 0 && mmap <= cache_bytes.max(pool), "mmap {mmap}");
        // A cache bigger than SQLite's default (-2000 KiB) on any machine Amphora's floor applies to.
        assert!(cache_size < -2000);
    }
}
