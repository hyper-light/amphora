//! Amphora: the versioned storage's files on Linux through io_uring (Amphora's
//! `docs/design/engine.md`, decision 11; `docs/CONCURRENCY_DESIGN_PT2.md` Item 6.2): delegates
//! directly to [`Files`] backed by [`super::io_ring::LinuxUringBackend`] (registered fixed slab
//! banks, registered file descriptors, per-lane ring channels, and `IOSQE_IO_LINK` write+fsync
//! submissions) while refusing to open (`LimboError::IoBackendUnavailable`) whenever the kernel
//! denies native `io_uring`.

use super::disk::{Disk, File, Files};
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

    fn preallocate(&self, file: File, min_end: u64) -> Result<()> {
        self.files.preallocate(file, min_end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
