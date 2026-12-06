//! Amphora: the versioned storage's files on Linux through io_uring (Amphora's
//! `docs/design/engine.md`, decision 11; `docs/CONCURRENCY_DESIGN_PT2.md` Item 6.2): delegates
//! directly to [`Files`] backed by [`super::io_ring::LinuxUringBackend`] (registered fixed slab
//! banks, registered file descriptors, per-lane ring channels, and `IOSQE_IO_LINK` write+fsync
//! submissions) while refusing to open (`LimboError::IoBackendUnavailable`) whenever the kernel
//! denies native `io_uring`.

use super::disk::{Disk, File, Files};
use super::io_ring::{BarrierCounts, FileSyncSnapshot};
use crate::error::LimboError;
use crate::Result;

/// A database's files in a directory, requiring native Linux `io_uring` via [`Files`] and
/// [`super::io_ring::IoRingBackend`].
pub struct Uring {
    files: Files,
}

impl Uring {
    /// Opens the files in `dir` ([`Files::open`]) backed by registered-buffer `io_uring` channels;
    /// refused (`LimboError::IoBackendUnavailable`) where the kernel offers no `io_uring` (before
    /// 5.1, seccomp-denied, or `kernel.io_uring_disabled`).
    pub fn open(dir: &std::path::Path, lanes: usize) -> Result<Self> {
        let files = Files::open(dir, lanes)?;
        let caps = files.capabilities();
        if !caps.native_ring {
            let reason = caps
                .fallback_reason
                .unwrap_or("linux io_uring backend unavailable");
            return Err(LimboError::IoBackendUnavailable(reason.into()));
        }
        Ok(Self { files })
    }

    /// Snapshot of `file`'s current durability state (`metadata_dirty`,
    /// `has_prior_unflushed_writes`, `durable_len`).
    pub fn file_sync_state(&self, file: File) -> Result<FileSyncSnapshot> {
        self.files.file_sync_state(file)
    }

    /// Completed durability barrier counts on the channel owning `file`.
    pub fn barrier_counts(&self, file: File) -> Result<BarrierCounts> {
        self.files.barrier_counts(file)
    }
}

impl Disk for Uring {
    fn lanes(&self) -> usize {
        self.files.lanes()
    }

    fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.files.read_at(file, offset, buf)
    }

    fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.files.write_at(file, offset, data)
    }

    fn reads_runs(&self) -> bool {
        self.files.reads_runs()
    }

    fn read_run(&self, file: File, offset: u64, bufs: &mut [&mut [u8]]) -> Result<usize> {
        self.files.read_run(file, offset, bufs)
    }

    fn sync(&self, file: File) -> Result<()> {
        self.files.sync(file)
    }

    fn len(&self, file: File) -> Result<u64> {
        self.files.len(file)
    }

    fn truncate(&self, file: File, len: u64) -> Result<()> {
        self.files.truncate(file, len)
    }

    fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.files.write_sync(file, offset, data)
    }

    fn write_vectored_sync(&self, file: File, offset: u64, slices: &[&[u8]]) -> Result<()> {
        self.files.write_vectored_sync(file, offset, slices)
    }

    fn preallocate(&self, file: File, min_end: u64) -> Result<()> {
        self.files.preallocate(file, min_end)
    }

    fn preallocate_materialized(&self, file: File, target_len: u64) -> Result<()> {
        self.files.preallocate_materialized(file, target_len)
    }

    fn write_sync_in_place(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.files.write_sync_in_place(file, offset, data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::versioned::memory;
    use crate::storage::versioned::page::PAGE_SIZE;

    /// Do: write and flush a lane's record through the ring, then through the portable path at
    /// its end, and read the file back. Expect: both writes, in place (decision 11).
    #[test]
    fn a_write_and_its_flush_in_one_submission_land_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let d = match Uring::open(dir.path(), 2) {
            Ok(d) => d,
            // A kernel that denies io_uring (a container's seccomp) refuses it, typed.
            Err(LimboError::IoBackendUnavailable(_)) => return,
            Err(e) => panic!("{e}"),
        };
        let lane = File::Redo { lane: 1, turn: 0 };
        d.write_sync(lane, 0, b"first").unwrap();
        d.files.write_sync(lane, 5, b"second").unwrap();
        d.write_sync(lane, 11, &vec![7u8; 70_000]).unwrap();
        let mut buf = vec![0u8; 11 + 70_000];
        assert_eq!(d.read_at(lane, 0, &mut buf).unwrap(), buf.len());
        assert_eq!(&buf[..11], b"firstsecond");
        assert!(buf[11..].iter().all(|&b| b == 7));
    }

    /// Do: preallocate_materialized + write_sync_in_place through `Uring`, including a prior
    /// unflushed `write_at` on page A before disjoint `write_sync_in_place` on page B (`AC-NS.2.4`,
    /// `T-T1.3.1`).
    /// Expect: clean `metadata_dirty` and `materialized_len` transitions, whole-file barrier when
    /// page A is unflushed, executed `InPlaceDataSync` (or counted fallback if the host kernel
    /// refuses `RWF_DSYNC`) once clean, and exact readback of both pages.
    #[test]
    fn preallocate_materialized_and_in_place_overwrite_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let d = match Uring::open(dir.path(), 1) {
            Ok(d) => d,
            Err(LimboError::IoBackendUnavailable(_)) => return,
            Err(e) => panic!("{e}"),
        };
        let page = memory::os_page_size().unwrap_or(PAGE_SIZE).max(PAGE_SIZE);
        let lane = File::Redo { lane: 0, turn: 0 };
        d.preallocate_materialized(lane, (page * 4) as u64).unwrap();
        let st = d.file_sync_state(lane).unwrap();
        assert!(!st.metadata_dirty);
        assert!(!st.has_prior_unflushed_writes);
        assert_eq!(st.durable_len, (page * 4) as u64);
        assert_eq!(st.materialized_len, (page * 4) as u64);

        let page_a = vec![0xAAu8; page];
        let page_b = vec![0xBBu8; page];
        let page_c = vec![0xCCu8; page];
        d.write_at(lane, 0, &page_a).unwrap();
        assert!(d.file_sync_state(lane).unwrap().has_prior_unflushed_writes);
        d.write_sync_in_place(lane, page as u64, &page_b).unwrap();
        assert!(!d.file_sync_state(lane).unwrap().has_prior_unflushed_writes);
        let c1 = d.barrier_counts(lane).unwrap();
        assert_eq!(c1.in_place_data_sync, 0);
        assert_eq!(c1.whole_file_data, 1);

        d.write_sync_in_place(lane, (page * 2) as u64, &page_c)
            .unwrap();
        let c2 = d.barrier_counts(lane).unwrap();
        assert_eq!(c2.total(), 3);
        assert!(
            (c2.in_place_data_sync == 1 && c2.fallbacks == 0)
                || (c2.in_place_data_sync == 0 && c2.fallbacks == 1 && c2.whole_file_data == 2),
            "expected executed InPlaceDataSync or counted fallback, got {c2:?}"
        );

        let mut got = vec![0u8; page * 3];
        assert_eq!(d.read_at(lane, 0, &mut got).unwrap(), page * 3);
        assert_eq!(&got[..page], &page_a[..]);
        assert_eq!(&got[page..page * 2], &page_b[..]);
        assert_eq!(&got[page * 2..], &page_c[..]);
    }
}
