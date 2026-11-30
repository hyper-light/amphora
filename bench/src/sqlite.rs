//! How the benches set up a SQLite connection, one place for K0 (`vanilla.rs`) and the suite
//! (`suite_db.rs`), so each target is the same database in both:
//! - `sqlite`: as durable as Amphora (below), its memory SQLite's defaults;
//! - `sqlite-tuned`: as durable, its page cache and memory map given what Amphora's own process
//!   pool takes of this machine's memory ([`Budget::amphoras`]), so neither side is held back by a
//!   default the other doesn't have.

/// Which memory settings a SQLite target runs with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Memory {
    /// SQLite's defaults (`sqlite`).
    Defaults,
    /// [`Budget::amphoras`] (`sqlite-tuned`).
    Amphoras,
}

/// Sets up a connection: WAL with a sync at every commit (`synchronous = FULL`), on macOS through
/// `F_FULLFSYNC` (`fullfsync`), as Amphora syncs (crates/engine/io/unix.rs): macOS's `fsync` leaves
/// the data in the drive's cache (fsync(2): "use the F_FULLFSYNC fcntl"), and `fullfsync`, a
/// connection's own flag, covers its checkpoints too (sqlite.org/pragma.html#pragma_fullfsync).
pub fn configure(c: &rusqlite::Connection, memory: Memory) -> anyhow::Result<()> {
    c.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;")?;
    #[cfg(target_os = "macos")]
    c.execute_batch("PRAGMA fullfsync = ON;")?;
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
        let kib = bytes.checked_div(KIB).unwrap_or(0);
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
            anyhow::bail!(
                "SQLite took mmap_size {mapped} for {} asked",
                self.mmap_bytes
            );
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
        configure(&c, memory).unwrap();
        (dir, c)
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
        let pool = i64::try_from(amphora::db::pool_bytes(amphora::memory::limit())).unwrap();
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
