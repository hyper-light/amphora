//! Exhaustive deterministic behavioral tests for `storage::versioned::io_ring`
//! (`docs/CONCURRENCY_DESIGN_PT2.md` Item 6.2; `S6.2.1`, `S6.2.2`, `S6.2.3`, zero-alloc hot path).

use amphora_engine::storage::machine_profile::MachineProfile;
use amphora_engine::storage::versioned::disk::{Disk, File as DiskFile, Files, Simulated};
use amphora_engine::storage::versioned::io_ring::{
    is_linux_rwf_dsync_unsupported, is_windows_min_metadata_unsupported, open_backend,
    open_backend_with_probe, open_ring_file, select_windows_flush_mode, BarrierKind,
    CompletionWake, EventBellWake, FaultStage, FileSyncState, IoCompletion, IoRingBackend,
    IoRingConfig, IoRingError, NativeProbeFailure, PosixRingBackend, ProbeOverride,
    RegisteredSlice, SimulatedIoRing, SlabBankRegistry, SyncMode, WakeKind, WriteStreamHint,
    LOGICAL_SECTOR_BYTES, WIN_FILE_FLUSH_DEFAULT, WIN_FILE_FLUSH_MIN_METADATA,
};
use amphora_engine::storage::versioned::memory;
use amphora_engine::storage::versioned::page::PAGE_SIZE;
use amphora_engine::LimboError;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
#[cfg(target_os = "macos")]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};

struct CountingAllocator;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOC_COUNT: Cell<u64> = const { Cell::new(0) };
}

// SAFETY: Delegates directly to `System`; thread-local cells are const-initialized with no
// destructors and never allocate.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = COUNTING.try_with(|enabled| {
            if enabled.get() {
                let _ = ALLOC_COUNT.try_with(|count| count.set(count.get() + 1));
            }
        });
        // SAFETY: Same contract as `GlobalAlloc::alloc`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` was returned by `System.alloc(layout)` above.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAllocator = CountingAllocator;

fn count_allocations(work: impl FnOnce()) -> u64 {
    ALLOC_COUNT.with(|c| c.set(0));
    COUNTING.with(|on| on.set(true));
    work();
    COUNTING.with(|on| on.set(false));
    ALLOC_COUNT.with(Cell::get)
}

/// Independent page format used by the crash-recovery oracle:
/// `[magic: 4B][page_id: 4B][version: 8B][crc32c: 4B][payload: PAGE_SIZE - 20]`
const TEST_PAGE_MAGIC: u32 = 0x414D_5036;
const PAGE_HEADER_BYTES: usize = 20;

fn encode_oracle_record<const N: usize>(page_id: u32, version: u64, seed: u64) -> [u8; N] {
    let mut page = [0u8; N];
    page[0..4].copy_from_slice(&TEST_PAGE_MAGIC.to_le_bytes());
    page[4..8].copy_from_slice(&page_id.to_le_bytes());
    page[8..16].copy_from_slice(&version.to_le_bytes());
    let mut state = seed
        ^ (u64::from(page_id).wrapping_mul(0x9E37_79B9_7F4A_7C15))
        ^ version.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let mut off = PAGE_HEADER_BYTES;
    while off < N {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let bytes = state.to_le_bytes();
        let take = (N - off).min(bytes.len());
        page[off..off + take].copy_from_slice(&bytes[..take]);
        off += take;
    }
    let crc = crc32c::crc32c_append(crc32c::crc32c(&page[0..16]), &page[PAGE_HEADER_BYTES..]);
    page[16..20].copy_from_slice(&crc.to_le_bytes());
    page
}

fn encode_oracle_page(page_id: u32, version: u64, seed: u64) -> [u8; PAGE_SIZE] {
    encode_oracle_record::<PAGE_SIZE>(page_id, version, seed)
}

/// Validates an encoded oracle record; returns `Some((page_id, version))` iff magic and CRC32C match.
fn decode_oracle_record(page: &[u8], expected_len: usize) -> Option<(u32, u64)> {
    if page.len() != expected_len || expected_len < PAGE_HEADER_BYTES {
        return None;
    }
    let magic = u32::from_le_bytes(page[0..4].try_into().ok()?);
    if magic != TEST_PAGE_MAGIC {
        return None;
    }
    let page_id = u32::from_le_bytes(page[4..8].try_into().ok()?);
    let version = u64::from_le_bytes(page[8..16].try_into().ok()?);
    let stored_crc = u32::from_le_bytes(page[16..20].try_into().ok()?);
    let crc = crc32c::crc32c_append(crc32c::crc32c(&page[0..16]), &page[PAGE_HEADER_BYTES..]);
    if crc != stored_crc {
        return None;
    }
    Some((page_id, version))
}

#[cfg(target_os = "macos")]
fn fill_pattern(buf: &mut [u8], tag: u64) {
    let mut x = tag | 1;
    for chunk in buf.chunks_mut(8) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let bytes = x.to_le_bytes();
        chunk.copy_from_slice(&bytes[..chunk.len()]);
    }
}

/// S6.2.1: Simulated Linux seccomp (`ENOSYS`, `EPERM`) and pre-Win11 Windows (`WindowsProcMissing`,
/// `ERROR_NOT_SUPPORTED`) probe failures fall back automatically to the portable durable backend
/// with typed `capabilities().fallback_reason`, zero errors/panics, and identical ACID durability.
#[test]
fn s6_2_1_seccomp_and_pre_win11_probe_failures_fall_back_cleanly_with_acid_durability() {
    let failures = [
        NativeProbeFailure::LinuxEnosys,
        NativeProbeFailure::LinuxEperm,
        NativeProbeFailure::WindowsProcMissing,
        NativeProbeFailure::WindowsNotSupported,
    ];

    for (case_idx, failure) in failures.iter().copied().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join(format!("redo-{case_idx}.log"));
        let file = open_ring_file(&file_path, true).unwrap();
        let cfg = IoRingConfig::for_host(8, 4, 2).unwrap();

        let mut backend =
            open_backend_with_probe(vec![file], cfg, None, ProbeOverride::ForceFailure(failure))
                .expect("probe failure must fall back cleanly instead of returning Err");

        let caps = backend.capabilities();
        assert!(
            !caps.native_ring,
            "fallback must report native_ring = false"
        );
        assert!(
            !caps.registered_buffers,
            "fallback must report registered_buffers = false"
        );
        assert!(!caps.fdp_hints, "fallback must report fdp_hints = false");
        assert_eq!(
            caps.fallback_reason,
            Some(failure.fallback_reason()),
            "typed fallback_reason must match the injected probe failure"
        );

        let bank = backend.register_slab_bank(cfg.alignment_bytes * 2).unwrap();
        let page0 = encode_oracle_page(0, 42 + case_idx as u64, 0xCAFE_BABE);
        backend
            .slab_registry()
            .write_bytes(bank, 0, &page0)
            .unwrap();

        backend
            .submit_write_and_sync(
                100 + case_idx as u32,
                0,
                RegisteredSlice {
                    file_idx: 0,
                    buf_idx: bank,
                    buf_offset: 0,
                    len: PAGE_SIZE as u32,
                },
                WriteStreamHint::VirtualLogAppend,
                true,
            )
            .unwrap();
        let mut cq = [IoCompletion::ok(0, 0); 4];
        let n = backend.flush_and_wait(1, &mut cq).unwrap();
        assert_eq!(n, 1);
        assert_eq!(
            cq[0],
            IoCompletion::ok(100 + case_idx as u32, PAGE_SIZE as u32)
        );

        // Read back through the fallback backend into a separate offset in the same bank.
        backend
            .submit_read(
                200 + case_idx as u32,
                0,
                RegisteredSlice {
                    file_idx: 0,
                    buf_idx: bank,
                    buf_offset: PAGE_SIZE as u32,
                    len: PAGE_SIZE as u32,
                },
            )
            .unwrap();
        let n = backend.flush_and_wait(1, &mut cq).unwrap();
        assert_eq!(n, 1);
        assert_eq!(
            cq[0],
            IoCompletion::ok(200 + case_idx as u32, PAGE_SIZE as u32)
        );
        let mut read_back = [0u8; PAGE_SIZE];
        backend
            .slab_registry()
            .read_bytes(bank, PAGE_SIZE as u32, &mut read_back)
            .unwrap();
        assert_eq!(read_back, page0);

        // Independent file reopen oracle proves bytes actually landed durably on disk.
        drop(backend);
        let mut reopened = std::fs::File::open(&file_path).unwrap();
        let mut disk_bytes = Vec::new();
        reopened.read_to_end(&mut disk_bytes).unwrap();
        assert_eq!(disk_bytes.as_slice(), page0.as_slice());

        // Simulator fallback parity: identical ACID durability after power cut.
        let mut sim = SimulatedIoRing::open_with_probe(
            2,
            cfg,
            700 + case_idx as u64,
            None,
            ProbeOverride::ForceFailure(failure),
        )
        .unwrap();
        assert_eq!(
            sim.capabilities().fallback_reason,
            Some(failure.fallback_reason())
        );
        let sim_bank = sim.register_slab_bank(cfg.alignment_bytes * 2).unwrap();
        sim.slab_registry()
            .write_bytes(sim_bank, 0, &page0)
            .unwrap();
        sim.submit_write_and_sync(
            1,
            0,
            RegisteredSlice {
                file_idx: 0,
                buf_idx: sim_bank,
                buf_offset: 0,
                len: PAGE_SIZE as u32,
            },
            WriteStreamHint::VirtualLogAppend,
            true,
        )
        .unwrap();
        let n = sim.flush_and_wait(1, &mut cq).unwrap();
        assert_eq!(n, 1);
        assert!(cq[0].is_ok());

        // Write an UNSYNCED page to file 1, then power-cut; file 0's synced commit must survive.
        let page1 = encode_oracle_page(1, 99, 0xDEAD_BEEF);
        sim.slab_registry()
            .write_bytes(sim_bank, PAGE_SIZE as u32, &page1)
            .unwrap();
        sim.submit_write_and_sync(
            2,
            0,
            RegisteredSlice {
                file_idx: 1,
                buf_idx: sim_bank,
                buf_offset: PAGE_SIZE as u32,
                len: PAGE_SIZE as u32,
            },
            WriteStreamHint::BufferSpill,
            false,
        )
        .unwrap();
        let _ = sim.flush_and_wait(1, &mut cq).unwrap();
        sim.power_cut().unwrap();
        let durable0 = sim.durable_image(0).unwrap();
        assert_eq!(durable0, page0.as_slice());
    }
}

/// S6.2.2 (Simulator): 10,000 deterministic crash-injection seeds sweeping every submission,
/// pre-sync write, sync barrier, and completion-delivery boundary on a double-buffered CRC32C
/// append-log + page-image protocol (`docs/CONCURRENCY_DESIGN_PT2.md` §6.2; covers the
/// deterministic simulator only — real OS hard power-off harnesses are not yet wired to
/// `IoRingBackend`). Verifies 0 lost acknowledged commits and 0 corrupt pages, with non-vacuity
/// checks proving torn writes, all 4 fault stages, and all 3 FDP stream hints actually executed.
#[test]
fn s6_2_2_simulator_crash_injection_10000_seeds_zero_lost_commits_zero_corrupt_pages() {
    // 4 logical sectors (2 KiB) per slot so every write spans multiple 512 B torn-write boundaries
    // while keeping all 10,000 deterministic debug-mode crash seeds well under 5 seconds.
    const CRASH_SLOT_BYTES: usize = LOGICAL_SECTOR_BYTES * 4;

    let stages = [
        FaultStage::Submission,
        FaultStage::WriteBeforeSync,
        FaultStage::SyncBarrier,
        FaultStage::CompletionDelivery,
    ];
    let hints = [
        WriteStreamHint::VirtualLogAppend,
        WriteStreamHint::BufferSpill,
        WriteStreamHint::CheckpointImage,
    ];

    let mut stage_hits = [0u64; 4];
    let mut total_acked_commits = 0u64;
    let mut total_torn_writes = 0u64;
    let mut total_stream_writes = [0u64; 3];
    let mut total_syncs = 0u64;
    let cfg = IoRingConfig {
        queue_depth: 16,
        max_slab_banks: 4,
        max_files: 3,
        alignment_bytes: LOGICAL_SECTOR_BYTES,
        sync_mode: SyncMode::FullDurability,
        nocache: false,
        enable_fdp_hints: true,
    };
    cfg.validate().unwrap();

    // 10,000 deterministic simulator seeds matching `CONCURRENCY_DESIGN_PT2.md` §6.2.
    for seed in 1u64..=10_000 {
        let stage_idx = usize::try_from(seed % 4).unwrap();
        let stage = stages[stage_idx];
        let mut sim = SimulatedIoRing::open(3, cfg, seed, None).unwrap();
        let bank = sim.register_slab_bank(CRASH_SLOT_BYTES).unwrap();

        // Append-only versioned slots in file 0 (VirtualLog) and file 2 (CheckpointImage),
        // plus ephemeral spills in file 1 (BufferSpill). Each commit appends to its own slot
        // offset so a torn unacknowledged write to slot `k` can never overwrite acknowledged slot `< k`.
        let mut acked: BTreeMap<u32, (u64, [u8; CRASH_SLOT_BYTES])> = BTreeMap::new();
        let crash_op = (seed % 5) + 2; // Crash somewhere between op 2 and op 6
        sim.inject_fault_after(crash_op, stage);

        let mut fault_observed = false;
        let mut cq = [IoCompletion::ok(0, 0); 8];

        for step in 0u32..12 {
            let hint = hints[usize::try_from(step % 3).unwrap()];
            let file_idx = u16::try_from(hint.index()).unwrap();
            let version = u64::from(step) + 1;
            let page = encode_oracle_record::<CRASH_SLOT_BYTES>(step, version, seed);
            sim.slab_registry().write_bytes(bank, 0, &page).unwrap();

            let file_off = u64::from(step) * (CRASH_SLOT_BYTES as u64);
            let sync = !matches!(hint, WriteStreamHint::BufferSpill);

            match sim.submit_write_and_sync(
                step + 1,
                file_off,
                RegisteredSlice {
                    file_idx,
                    buf_idx: bank,
                    buf_offset: 0,
                    len: CRASH_SLOT_BYTES as u32,
                },
                hint,
                sync,
            ) {
                Ok(()) => {}
                Err(_) => {
                    fault_observed = true;
                    break;
                }
            }

            let n = sim.flush_and_wait(1, &mut cq).unwrap();
            assert_eq!(n, 1);
            if let Some(err) = cq[0].err {
                assert_eq!(err, IoRingError::FaultInjected { stage });
                fault_observed = true;
                break;
            }
            assert_eq!(cq[0].bytes, CRASH_SLOT_BYTES as u32);
            if sync {
                acked.insert(step, (version, page));
                total_acked_commits += 1;
            }
        }

        assert!(
            fault_observed,
            "seed {seed} must trigger injected fault at {stage:?}"
        );
        stage_hits[stage_idx] += 1;

        // Simulate abrupt power loss and reopen.
        sim.power_cut().unwrap();
        total_torn_writes += sim.torn_write_count();
        total_syncs += sim.sync_count();
        for (i, h) in hints.iter().enumerate() {
            total_stream_writes[i] += sim.stream_write_count(*h);
        }

        // Verify EVERY acknowledged commit survived 100% intact with zero corruption.
        for (&step, (expected_ver, expected_page)) in &acked {
            let hint = hints[usize::try_from(step % 3).unwrap()];
            let file_idx = u16::try_from(hint.index()).unwrap();
            let file_off = u64::from(step) * (CRASH_SLOT_BYTES as u64);
            let img = sim.durable_image(file_idx).unwrap();
            let start = usize::try_from(file_off).unwrap();
            let end = start + CRASH_SLOT_BYTES;
            assert!(
                img.len() >= end,
                "seed {seed}: acknowledged commit step {step} truncated (len {} < {end})",
                img.len()
            );
            let slice = &img[start..end];
            assert_eq!(
                slice,
                expected_page.as_slice(),
                "seed {seed}: acknowledged commit step {step} bytes differ after power cut"
            );
            assert_eq!(
                decode_oracle_record(slice, CRASH_SLOT_BYTES),
                Some((step, *expected_ver)),
                "seed {seed}: acknowledged commit step {step} failed CRC32C"
            );
        }

        // Verify unacknowledged slots in synced files (0 and 2) are either zero-filled,
        // rejected cleanly by CRC32C (torn), or a valid intact write (CompletionDelivery / whole).
        for &file_idx in &[0u16, 2u16] {
            let img = sim.durable_image(file_idx).unwrap();
            for step in 0u32..12 {
                if acked.contains_key(&step) {
                    continue;
                }
                let start = usize::try_from(u64::from(step) * (CRASH_SLOT_BYTES as u64)).unwrap();
                let end = start + CRASH_SLOT_BYTES;
                if img.len() < end {
                    continue;
                }
                let slot = &img[start..end];
                if let Some((pid, ver)) = decode_oracle_record(slot, CRASH_SLOT_BYTES) {
                    assert_eq!(pid, step);
                    assert_eq!(ver, u64::from(step) + 1);
                    let expected = encode_oracle_record::<CRASH_SLOT_BYTES>(step, ver, seed);
                    assert_eq!(
                        slot,
                        expected.as_slice(),
                        "seed {seed}: CRC32C passed on mismatched page!"
                    );
                }
            }
        }
    }

    assert!(
        total_acked_commits > 10_000,
        "must acknowledge real commits across seeds"
    );
    assert!(
        total_torn_writes > 0,
        "non-vacuity: power cuts must produce torn writes"
    );
    assert!(total_syncs > 10_000, "non-vacuity: sync barriers must run");
    for (idx, hits) in stage_hits.iter().enumerate() {
        assert_eq!(
            *hits, 2_500,
            "each fault stage must fire 2,500 times (stage {idx})"
        );
    }
    for (idx, count) in total_stream_writes.iter().enumerate() {
        assert!(*count > 0, "FDP stream hint {idx} must record writes");
    }
}

/// S6.2.2 (Real macOS arm64 file backend): exercises 16 KiB-aligned registered buffers,
/// `F_FULLFSYNC`, `F_BARRIERFSYNC`, configurable `F_NOCACHE`, and real `kqueue` `EVFILT_USER`
/// completion wakeup on a `tempfile::TempDir`, verified against an independent `std::fs::File`
/// readback oracle.
#[cfg(target_os = "macos")]
#[test]
fn s6_2_2_macos_arm64_real_file_fullfsync_nocache_and_kqueue_evfilt_user_roundtrip() {
    use amphora_engine::storage::versioned::io_ring::MacOsRingBackend;

    let host_page = memory::os_page_size().expect("macOS arm64 must report OS page size");
    #[cfg(target_arch = "aarch64")]
    assert_eq!(host_page, 16_384, "Apple Silicon page size must be 16 KiB");

    for &(sync_mode, nocache) in &[
        (SyncMode::FullDurability, false),
        (SyncMode::FullDurability, true),
        (SyncMode::Barrier, false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let p0 = dir.path().join("data.bin");
        let p1 = dir.path().join("redo.bin");
        let f0 = open_ring_file(&p0, true).unwrap();
        let f1 = open_ring_file(&p1, true).unwrap();

        let cfg = IoRingConfig::for_host(16, 8, 4)
            .unwrap()
            .with_sync_mode(sync_mode)
            .with_nocache(nocache);
        assert_eq!(cfg.alignment_bytes, host_page);

        let mut ring = MacOsRingBackend::open(vec![f0, f1], cfg, None).unwrap();
        let caps = ring.capabilities();
        assert!(caps.native_ring);
        assert!(caps.registered_buffers);
        assert_eq!(caps.fallback_reason, None);
        assert_eq!(ring.wake().kind(), WakeKind::MacOsKqueueUser);

        let bank0 = ring.register_slab_bank(host_page * 2).unwrap();
        let addr0 = ring.slab_registry().bank_base_addr(bank0).unwrap();
        assert_eq!(
            addr0 % host_page,
            0,
            "macOS registered slab bank must be {host_page}-byte aligned"
        );

        let mut payload0 = vec![0u8; host_page];
        let mut payload1 = vec![0u8; PAGE_SIZE * 2];
        fill_pattern(&mut payload0, 0xA110_C001);
        fill_pattern(&mut payload1, 0xB220_D002);

        ring.slab_registry()
            .write_bytes(bank0, 0, &payload0)
            .unwrap();
        ring.slab_registry()
            .write_bytes(bank0, host_page as u32, &payload1)
            .unwrap();

        ring.submit_write_and_sync(
            11,
            0,
            RegisteredSlice {
                file_idx: 0,
                buf_idx: bank0,
                buf_offset: 0,
                len: payload0.len() as u32,
            },
            WriteStreamHint::CheckpointImage,
            true,
        )
        .unwrap();
        ring.submit_write_and_sync(
            22,
            0,
            RegisteredSlice {
                file_idx: 1,
                buf_idx: bank0,
                buf_offset: host_page as u32,
                len: payload1.len() as u32,
            },
            WriteStreamHint::VirtualLogAppend,
            true,
        )
        .unwrap();

        let mut completions = [IoCompletion::ok(0, 0); 4];
        let mut seen = BTreeMap::new();
        while seen.len() < 2 {
            let n = ring
                .flush_and_wait(2 - seen.len(), &mut completions)
                .unwrap();
            for c in &completions[..n] {
                assert!(c.is_ok(), "unexpected error completion: {c:?}");
                seen.insert(c.token, c.bytes);
            }
        }
        assert_eq!(seen.get(&11), Some(&(payload0.len() as u32)));
        assert_eq!(seen.get(&22), Some(&(payload1.len() as u32)));
        assert!(
            ring.wake().epoch() >= 2,
            "EVFILT_USER wake epoch must advance on async completions"
        );

        // Read both files back via the ring into a fresh bank.
        let bank1 = ring.register_slab_bank(host_page * 2).unwrap();
        ring.submit_read(
            33,
            0,
            RegisteredSlice {
                file_idx: 0,
                buf_idx: bank1,
                buf_offset: 0,
                len: payload0.len() as u32,
            },
        )
        .unwrap();
        ring.submit_read(
            44,
            0,
            RegisteredSlice {
                file_idx: 1,
                buf_idx: bank1,
                buf_offset: host_page as u32,
                len: payload1.len() as u32,
            },
        )
        .unwrap();

        let mut read_seen = BTreeMap::new();
        while read_seen.len() < 2 {
            let n = ring
                .flush_and_wait(2 - read_seen.len(), &mut completions)
                .unwrap();
            for c in &completions[..n] {
                assert!(c.is_ok(), "unexpected read error: {c:?}");
                read_seen.insert(c.token, c.bytes);
            }
        }
        assert_eq!(read_seen.get(&33), Some(&(payload0.len() as u32)));
        assert_eq!(read_seen.get(&44), Some(&(payload1.len() as u32)));

        let mut got0 = vec![0u8; payload0.len()];
        let mut got1 = vec![0u8; payload1.len()];
        ring.slab_registry()
            .read_bytes(bank1, 0, &mut got0)
            .unwrap();
        ring.slab_registry()
            .read_bytes(bank1, host_page as u32, &mut got1)
            .unwrap();
        assert_eq!(got0, payload0);
        assert_eq!(got1, payload1);

        drop(ring);

        // Independent file readback proves durability outside the ring.
        let mut disk0 = Vec::new();
        std::fs::File::open(&p0)
            .unwrap()
            .read_to_end(&mut disk0)
            .unwrap();
        assert_eq!(disk0, payload0);
        let mut disk1 = Vec::new();
        std::fs::File::open(&p1)
            .unwrap()
            .read_to_end(&mut disk1)
            .unwrap();
        assert_eq!(disk1, payload1);
    }
}

/// S6.2.3: Dynamically register slab banks 1..=4 WHILE bank 0 has active in-flight reads/writes.
/// Verifies bank 0's address never relocates, zero corruption occurs, zero completions stall,
/// and all new banks 1..=4 execute valid I/O immediately (tested on both `SimulatedIoRing` and
/// the real host backend).
#[test]
fn s6_2_3_dynamic_slab_bank_growth_under_inflight_io() {
    // Part A: Deterministic simulator with guaranteed staged in-flight bank 0 ops.
    {
        let cfg = IoRingConfig::for_host(32, 5, 5).unwrap();
        let mut sim = SimulatedIoRing::open(5, cfg, 9_001, None).unwrap();
        let bank0 = sim.register_slab_bank(cfg.alignment_bytes * 2).unwrap();
        assert_eq!(bank0, 0);

        let bank0_addr_before = sim.slab_registry().bank_base_addr(bank0).unwrap();
        assert_eq!(bank0_addr_before % cfg.alignment_bytes, 0);

        // Pre-seed file 0 with a known page so bank 0 can have both read and write in flight.
        let initial_page = encode_oracle_page(0, 1, 111);
        sim.slab_registry()
            .write_bytes(bank0, 0, &initial_page)
            .unwrap();
        sim.submit_write_and_sync(
            1,
            0,
            RegisteredSlice {
                file_idx: 0,
                buf_idx: bank0,
                buf_offset: 0,
                len: PAGE_SIZE as u32,
            },
            WriteStreamHint::CheckpointImage,
            true,
        )
        .unwrap();
        let mut cq = [IoCompletion::ok(0, 0); 16];
        assert_eq!(sim.flush_and_wait(1, &mut cq).unwrap(), 1);

        // Submit new bank 0 write (slot 0 -> file 0 offset PAGE_SIZE) + bank 0 read (file 0 offset 0 -> buf_offset PAGE_SIZE)
        // and stage them in-flight WITHOUT completing yet!
        let bank0_write_page = encode_oracle_page(10, 2, 222);
        sim.slab_registry()
            .write_bytes(bank0, 0, &bank0_write_page)
            .unwrap();
        sim.submit_write_and_sync(
            100,
            PAGE_SIZE as u64,
            RegisteredSlice {
                file_idx: 0,
                buf_idx: bank0,
                buf_offset: 0,
                len: PAGE_SIZE as u32,
            },
            WriteStreamHint::VirtualLogAppend,
            true,
        )
        .unwrap();
        sim.submit_read(
            101,
            0,
            RegisteredSlice {
                file_idx: 0,
                buf_idx: bank0,
                buf_offset: PAGE_SIZE as u32,
                len: PAGE_SIZE as u32,
            },
        )
        .unwrap();

        let staged = sim.stage_in_flight();
        assert_eq!(staged, 2);
        assert_eq!(
            sim.slab_registry().in_flight_ops(bank0),
            2,
            "bank 0 must have 2 ops actively in flight during bank 1..=4 registration"
        );

        // Dynamically register banks 1..=4 WHILE bank 0 has 2 ops in flight!
        let mut expected_new_banks = Vec::new();
        for new_idx in 1u16..=4 {
            let assigned = sim.register_slab_bank(cfg.alignment_bytes).unwrap();
            assert_eq!(assigned, new_idx);
            let addr = sim.slab_registry().bank_base_addr(assigned).unwrap();
            assert_eq!(addr % cfg.alignment_bytes, 0);
            assert_eq!(
                sim.slab_registry().bank_base_addr(bank0).unwrap(),
                bank0_addr_before,
                "registering bank {new_idx} must never relocate bank 0"
            );

            let page = encode_oracle_page(u32::from(new_idx), 7, 300 + u64::from(new_idx));
            sim.slab_registry().write_bytes(assigned, 0, &page).unwrap();
            sim.submit_write_and_sync(
                200 + u32::from(new_idx),
                0,
                RegisteredSlice {
                    file_idx: new_idx,
                    buf_idx: assigned,
                    buf_offset: 0,
                    len: PAGE_SIZE as u32,
                },
                WriteStreamHint::CheckpointImage,
                true,
            )
            .unwrap();
            expected_new_banks.push((new_idx, page));
        }

        // Capacity bound: 6th bank (max_slab_banks == 5) must be refused typed without disturbing in-flight ops.
        let overflow = sim.register_slab_bank(cfg.alignment_bytes);
        assert!(overflow.is_err());

        // Drain ALL 6 completions (2 from bank 0 + 4 from banks 1..=4); zero stalls, zero errors.
        let mut completed_tokens = BTreeSet::new();
        while completed_tokens.len() < 6 {
            let n = sim
                .flush_and_wait(6 - completed_tokens.len(), &mut cq)
                .unwrap();
            assert!(n > 0);
            for c in &cq[..n] {
                assert!(
                    c.is_ok(),
                    "unexpected error on token {}: {:?}",
                    c.token,
                    c.err
                );
                assert_eq!(c.bytes, PAGE_SIZE as u32);
                assert!(completed_tokens.insert(c.token));
            }
        }
        assert_eq!(
            completed_tokens,
            BTreeSet::from([100, 101, 201, 202, 203, 204])
        );
        assert_eq!(sim.slab_registry().in_flight_ops(bank0), 0);

        // Verify bank 0 read & write results and all banks 1..=4 durable images.
        let mut read_buf = [0u8; PAGE_SIZE];
        sim.slab_registry()
            .read_bytes(bank0, PAGE_SIZE as u32, &mut read_buf)
            .unwrap();
        assert_eq!(read_buf, initial_page);
        let file0 = sim.durable_image(0).unwrap();
        assert_eq!(
            &file0[PAGE_SIZE..PAGE_SIZE * 2],
            bank0_write_page.as_slice()
        );
        for (idx, expected) in expected_new_banks {
            assert_eq!(sim.durable_image(idx).unwrap(), expected.as_slice());
        }
    }

    // Part B: Real host backend (MacOsRingBackend on macOS arm64; native/POSIX elsewhere).
    {
        let dir = tempfile::tempdir().unwrap();
        let files: Vec<std::fs::File> = (0..5)
            .map(|i| open_ring_file(&dir.path().join(format!("bank-{i}.dat")), true).unwrap())
            .collect();
        let cfg = IoRingConfig::for_host(32, 5, 5).unwrap();
        let mut backend = open_backend(files, cfg, None).unwrap();

        let bank0 = backend.register_slab_bank(cfg.alignment_bytes * 2).unwrap();
        let bank0_addr = backend.slab_registry().bank_base_addr(bank0).unwrap();

        let p0 = encode_oracle_page(0, 11, 555);
        backend.slab_registry().write_bytes(bank0, 0, &p0).unwrap();
        backend
            .submit_write_and_sync(
                10,
                0,
                RegisteredSlice {
                    file_idx: 0,
                    buf_idx: bank0,
                    buf_offset: 0,
                    len: PAGE_SIZE as u32,
                },
                WriteStreamHint::VirtualLogAppend,
                true,
            )
            .unwrap();
        // Flush submission without waiting so bank 0 I/O is dispatched to the OS/worker immediately.
        let mut cq = [IoCompletion::ok(0, 0); 16];
        let mut done = BTreeSet::new();
        let early = backend.flush_and_wait(0, &mut cq).unwrap();
        for c in &cq[..early] {
            assert!(c.is_ok());
            done.insert(c.token);
        }

        // Submit more bank 0 writes + dynamically register banks 1..=4 right alongside.
        let p0_b = encode_oracle_page(1, 12, 556);
        backend
            .slab_registry()
            .write_bytes(bank0, PAGE_SIZE as u32, &p0_b)
            .unwrap();
        backend
            .submit_write_and_sync(
                11,
                PAGE_SIZE as u64,
                RegisteredSlice {
                    file_idx: 0,
                    buf_idx: bank0,
                    buf_offset: PAGE_SIZE as u32,
                    len: PAGE_SIZE as u32,
                },
                WriteStreamHint::VirtualLogAppend,
                true,
            )
            .unwrap();

        let mut expected_pages = Vec::new();
        for idx in 1u16..=4 {
            let new_bank = backend.register_slab_bank(cfg.alignment_bytes).unwrap();
            assert_eq!(new_bank, idx);
            assert_eq!(
                backend.slab_registry().bank_base_addr(bank0).unwrap(),
                bank0_addr
            );
            let page = encode_oracle_page(u32::from(idx), 20, 777 + u64::from(idx));
            backend
                .slab_registry()
                .write_bytes(new_bank, 0, &page)
                .unwrap();
            backend
                .submit_write_and_sync(
                    20 + u32::from(idx),
                    0,
                    RegisteredSlice {
                        file_idx: idx,
                        buf_idx: new_bank,
                        buf_offset: 0,
                        len: PAGE_SIZE as u32,
                    },
                    WriteStreamHint::CheckpointImage,
                    true,
                )
                .unwrap();
            expected_pages.push((idx, page));
        }

        while done.len() < 6 {
            let n = backend.flush_and_wait(6 - done.len(), &mut cq).unwrap();
            assert!(n > 0);
            for c in &cq[..n] {
                assert!(c.is_ok(), "unexpected error: {c:?}");
                assert_eq!(c.bytes, PAGE_SIZE as u32);
                assert!(done.insert(c.token));
            }
        }
        assert_eq!(done, BTreeSet::from([10, 11, 21, 22, 23, 24]));

        // Read back through independent std::fs::File handles.
        drop(backend);
        let mut f0_bytes = Vec::new();
        std::fs::File::open(dir.path().join("bank-0.dat"))
            .unwrap()
            .read_to_end(&mut f0_bytes)
            .unwrap();
        assert_eq!(&f0_bytes[..PAGE_SIZE], p0.as_slice());
        assert_eq!(&f0_bytes[PAGE_SIZE..PAGE_SIZE * 2], p0_b.as_slice());
        for (idx, expected) in expected_pages {
            let mut bytes = Vec::new();
            std::fs::File::open(dir.path().join(format!("bank-{idx}.dat")))
                .unwrap()
                .read_to_end(&mut bytes)
                .unwrap();
            assert_eq!(bytes.as_slice(), expected.as_slice());
        }
    }
}

/// Zero-alloc steady-state hot path verification:
/// `submit_read`, `submit_write_and_sync`, and `flush_and_wait` must execute **0** heap
/// allocations across `SimulatedIoRing`, `PosixRingBackend`, and the native host backend.
#[test]
fn hot_path_submit_and_flush_performs_zero_heap_allocations() {
    fn assert_zero_alloc_steady_state(label: &str, backend: &mut dyn IoRingBackend) {
        let align = backend.slab_registry().alignment_bytes();
        let bank = backend.register_slab_bank(align * 2).unwrap();
        let page = encode_oracle_page(7, 1, 0x1234_5678);
        backend.slab_registry().write_bytes(bank, 0, &page).unwrap();

        let write_slice = RegisteredSlice {
            file_idx: 0,
            buf_idx: bank,
            buf_offset: 0,
            len: PAGE_SIZE as u32,
        };
        let read_slice = RegisteredSlice {
            file_idx: 0,
            buf_idx: bank,
            buf_offset: PAGE_SIZE as u32,
            len: PAGE_SIZE as u32,
        };
        let mut cq = [IoCompletion::ok(0, 0); 4];

        // Warmup round-trip so the backing file is already sized to PAGE_SIZE.
        backend
            .submit_write_and_sync(1, 0, write_slice, WriteStreamHint::VirtualLogAppend, true)
            .unwrap();
        assert_eq!(backend.flush_and_wait(1, &mut cq).unwrap(), 1);
        assert!(cq[0].is_ok());
        backend.submit_read(2, 0, read_slice).unwrap();
        assert_eq!(backend.flush_and_wait(1, &mut cq).unwrap(), 1);
        assert!(cq[0].is_ok());

        let allocs = count_allocations(|| {
            for iter in 0u32..64 {
                backend
                    .submit_write_and_sync(
                        1000 + iter * 2,
                        0,
                        write_slice,
                        WriteStreamHint::VirtualLogAppend,
                        true,
                    )
                    .unwrap();
                let n = backend.flush_and_wait(1, &mut cq).unwrap();
                assert_eq!(n, 1);
                assert!(cq[0].is_ok());

                backend.submit_read(1001 + iter * 2, 0, read_slice).unwrap();
                let n = backend.flush_and_wait(1, &mut cq).unwrap();
                assert_eq!(n, 1);
                assert!(cq[0].is_ok());
            }
        });
        assert_eq!(
            allocs, 0,
            "{label}: steady-state submit/flush hot path must perform 0 heap allocations, got {allocs}"
        );
    }

    let cfg = IoRingConfig::for_host(8, 2, 2).unwrap();

    // 1. SimulatedIoRing
    let mut sim = SimulatedIoRing::open(1, cfg, 42, None).unwrap();
    assert_zero_alloc_steady_state("SimulatedIoRing", &mut sim);

    // 2. PosixRingBackend
    let dir_posix = tempfile::tempdir().unwrap();
    let f_posix = open_ring_file(&dir_posix.path().join("posix.dat"), true).unwrap();
    let mut posix = PosixRingBackend::open(vec![f_posix], cfg, None, None).unwrap();
    assert_zero_alloc_steady_state("PosixRingBackend", &mut posix);

    // 3. Native host backend (MacOsRingBackend on macOS arm64)
    let dir_native = tempfile::tempdir().unwrap();
    let f_native = open_ring_file(&dir_native.path().join("native.dat"), true).unwrap();
    let mut native = open_backend(vec![f_native], cfg, None).unwrap();
    assert_zero_alloc_steady_state("NativeHostBackend", native.as_mut());
}

/// Boundary validation, memory-budget enforcement, queue backpressure, and event-driven wakeups.
#[test]
fn boundary_validation_budget_backpressure_and_event_driven_wakes() {
    // Config validation refuses zero bounds and non-power-of-two alignments.
    let bad_queue = IoRingConfig {
        queue_depth: 0,
        max_slab_banks: 2,
        max_files: 2,
        alignment_bytes: PAGE_SIZE,
        sync_mode: SyncMode::FullDurability,
        nocache: false,
        enable_fdp_hints: false,
    };
    assert!(bad_queue.validate().is_err());

    let bad_align = IoRingConfig {
        queue_depth: 4,
        max_slab_banks: 2,
        max_files: 2,
        alignment_bytes: 3000,
        sync_mode: SyncMode::FullDurability,
        nocache: false,
        enable_fdp_hints: false,
    };
    assert!(bad_align.validate().is_err());

    // MachineProfile constructor derives host alignment cleanly and defaults FDP hints off.
    let profile = MachineProfile::current().unwrap();
    let prof_cfg = IoRingConfig::for_machine(&profile, 4, 2, 2).unwrap();
    assert_eq!(prof_cfg.alignment_bytes, profile.os_page_bytes);
    assert!(!prof_cfg.enable_fdp_hints);
    assert!(prof_cfg.with_fdp_hints(true).enable_fdp_hints);
    assert!(prof_cfg.validate().is_ok());

    // Memory budget integration: exceeding capped memory source returns typed LimboError::MemoryBudget,
    // and dropping the registry gives back 100% of held bytes.
    let budget = memory::capped(u64::try_from(prof_cfg.alignment_bytes * 3).unwrap());
    {
        let reg =
            SlabBankRegistry::new(4, prof_cfg.alignment_bytes, Some(Arc::clone(&budget))).unwrap();
        let b0 = reg.register_bank(prof_cfg.alignment_bytes).unwrap();
        assert_eq!(b0, 0);
        let too_big = reg.register_bank(prof_cfg.alignment_bytes * 4);
        assert!(matches!(too_big, Err(LimboError::MemoryBudget(_))));
    }
    assert_eq!(
        budget.room().unwrap(),
        u64::try_from(prof_cfg.alignment_bytes * 3).unwrap(),
        "dropping SlabBankRegistry must return 100% of budgeted bytes"
    );

    // Invalid file_idx, invalid buf_idx, out-of-bounds slice, offset overflow, and QueueFull.
    let cfg = IoRingConfig::for_host(2, 2, 1).unwrap();
    let mut sim = SimulatedIoRing::open(1, cfg, 7, None).unwrap();
    let bank0 = sim.register_slab_bank(cfg.alignment_bytes).unwrap();

    let bad_file = sim.submit_read(
        1,
        0,
        RegisteredSlice {
            file_idx: 5,
            buf_idx: bank0,
            buf_offset: 0,
            len: LOGICAL_SECTOR_BYTES as u32,
        },
    );
    assert!(bad_file.is_err());

    let bad_bank = sim.submit_read(
        2,
        0,
        RegisteredSlice {
            file_idx: 0,
            buf_idx: 1,
            buf_offset: 0,
            len: LOGICAL_SECTOR_BYTES as u32,
        },
    );
    assert!(bad_bank.is_err());

    let oob_slice = sim.submit_read(
        3,
        0,
        RegisteredSlice {
            file_idx: 0,
            buf_idx: bank0,
            buf_offset: cfg.alignment_bytes as u32,
            len: 1,
        },
    );
    assert!(oob_slice.is_err());

    let offset_overflow = sim.submit_read(
        4,
        u64::MAX - 16,
        RegisteredSlice {
            file_idx: 0,
            buf_idx: bank0,
            buf_offset: 0,
            len: 64,
        },
    );
    assert!(matches!(offset_overflow, Err(LimboError::IntegerOverflow)));

    // QueueFull backpressure at queue_depth == 2, then clean recovery after flush.
    let valid = RegisteredSlice {
        file_idx: 0,
        buf_idx: bank0,
        buf_offset: 0,
        len: LOGICAL_SECTOR_BYTES as u32,
    };
    sim.submit_write_and_sync(10, 0, valid, WriteStreamHint::VirtualLogAppend, true)
        .unwrap();
    sim.submit_write_and_sync(11, 512, valid, WriteStreamHint::VirtualLogAppend, true)
        .unwrap();
    let full = sim.submit_write_and_sync(12, 1024, valid, WriteStreamHint::VirtualLogAppend, true);
    assert!(full.is_err());

    // Asking for min_complete > in_flight must clamp and never deadlock.
    let mut cq = [IoCompletion::ok(0, 0); 8];
    assert_eq!(sim.flush_and_wait(100, &mut cq).unwrap(), 2);
    assert!(cq[0].is_ok() && cq[1].is_ok());

    // Event-driven CompletionWake cross-thread wakeup test (EventBellWake + macOS KqueueUserWake).
    let bell = Arc::new(EventBellWake::new());
    assert_eq!(bell.kind(), WakeKind::EventBell);
    let ready = Arc::new(Barrier::new(2));
    let woken = Arc::new(AtomicBool::new(false));
    let bell_w = Arc::clone(&bell);
    let ready_w = Arc::clone(&ready);
    let woken_w = Arc::clone(&woken);
    let seen = bell.epoch();
    let t = std::thread::spawn(move || {
        ready_w.wait();
        let next = bell_w.wait_since(seen).unwrap();
        assert!(next > seen);
        woken_w.store(true, Ordering::Release);
    });
    ready.wait();
    let new_epoch = bell.wake();
    assert!(new_epoch > seen);
    t.join().unwrap();
    assert!(woken.load(Ordering::Acquire));

    #[cfg(target_os = "macos")]
    {
        use amphora_engine::storage::versioned::io_ring::KqueueUserWake;
        let kq = Arc::new(KqueueUserWake::new().unwrap());
        assert_eq!(kq.kind(), WakeKind::MacOsKqueueUser);
        let rounds = 8usize;
        let done_rounds = Arc::new(AtomicUsize::new(0));
        let kq_w = Arc::clone(&kq);
        let done_w = Arc::clone(&done_rounds);
        let barrier = Arc::new(Barrier::new(2));
        let b_w = Arc::clone(&barrier);
        let worker = std::thread::spawn(move || {
            let mut ep = kq_w.epoch();
            b_w.wait();
            for _ in 0..rounds {
                ep = kq_w.wait_since(ep).unwrap();
                done_w.fetch_add(1, Ordering::AcqRel);
            }
        });
        barrier.wait();
        for expected in 1..=rounds {
            if expected == 1 {
                while kq.kqueue_waits() == 0 {
                    std::thread::yield_now();
                }
            }
            kq.wake();
            while done_rounds.load(Ordering::Acquire) < expected {
                std::thread::yield_now();
            }
        }
        worker.join().unwrap();
        assert_eq!(done_rounds.load(Ordering::Acquire), rounds);
        assert!(
            kq.kqueue_waits() >= 1 && kq.kqueue_triggers() >= 1,
            "KqueueUserWake must genuinely block in kevent and wake via EVFILT_USER NOTE_TRIGGER"
        );
        assert!(
            kq.epoch() >= rounds as u64,
            "kqueue wake epoch must advance across all rounds"
        );
    }
}

/// Bounded `ready` queue invariant (`CLAUDE.md §2`): calling `flush_and_wait(0, &mut [])` moves
/// completions into `ready` without delivering them to the caller; admitting further operations
/// must still be refused until the caller drains `ready`, preventing unbounded growth or hot-path
/// `VecDeque` reallocation.
#[test]
fn ready_queue_backpressure_refuses_unbounded_growth_when_completions_uncollected() {
    fn assert_ready_bounded(label: &str, backend: &mut dyn IoRingBackend) {
        let align = backend.slab_registry().alignment_bytes();
        let bank = backend.register_slab_bank(align).unwrap();
        let page = encode_oracle_page(9, 1, 0x55AA_1234);
        backend.slab_registry().write_bytes(bank, 0, &page).unwrap();

        let slice = RegisteredSlice {
            file_idx: 0,
            buf_idx: bank,
            buf_offset: 0,
            len: LOGICAL_SECTOR_BYTES as u32,
        };

        // Fill the queue to `queue_depth == 2`.
        backend
            .submit_write_and_sync(1, 0, slice, WriteStreamHint::VirtualLogAppend, true)
            .unwrap();
        backend
            .submit_write_and_sync(2, 512, slice, WriteStreamHint::VirtualLogAppend, true)
            .unwrap();

        // Flush with an empty output slice so completions are queued in `ready` (not popped).
        let flushed = backend.flush_and_wait(0, &mut []).unwrap();
        assert_eq!(flushed, 0, "{label}: empty out slice must return 0");

        // Both write and read admission must still refuse with exact `QueueFull` while
        // `in_flight + ready.len() == queue_depth`.
        let expected_queue_full = IoRingError::QueueFull { capacity: 2 }.to_string();
        let write_full =
            backend.submit_write_and_sync(3, 1024, slice, WriteStreamHint::VirtualLogAppend, true);
        assert!(
            matches!(
                write_full,
                Err(LimboError::InternalError(ref msg)) if msg == &expected_queue_full
            ),
            "{label}: write must be refused with QueueFull while ready/in_flight occupy all queue_depth slots, got {write_full:?}"
        );
        let read_full = backend.submit_read(4, 0, slice);
        assert!(
            matches!(
                read_full,
                Err(LimboError::InternalError(ref msg)) if msg == &expected_queue_full
            ),
            "{label}: read must be refused with QueueFull while ready/in_flight occupy all queue_depth slots, got {read_full:?}"
        );

        // Drain one completion; exactly one slot opens and the next op is admitted cleanly.
        let mut one = [IoCompletion::ok(0, 0); 1];
        assert_eq!(backend.flush_and_wait(1, &mut one).unwrap(), 1);
        assert!(one[0].is_ok());

        backend.submit_read(5, 0, slice).unwrap();
        let read_full_again = backend.submit_read(6, 0, slice);
        assert!(
            matches!(
                read_full_again,
                Err(LimboError::InternalError(ref msg)) if msg == &expected_queue_full
            ),
            "{label}: queue must return QueueFull again after filling the freed slot, got {read_full_again:?}"
        );

        // Drain remaining 2 completions cleanly.
        let mut rest = [IoCompletion::ok(0, 0); 4];
        let mut got = 0usize;
        while got < 2 {
            let n = backend.flush_and_wait(2 - got, &mut rest[got..]).unwrap();
            assert!(n > 0);
            for c in &rest[got..got + n] {
                assert!(c.is_ok(), "{label}: unexpected error: {c:?}");
            }
            got += n;
        }
        assert_eq!(got, 2);
    }

    let cfg = IoRingConfig::for_host(2, 2, 1).unwrap();

    let mut sim = SimulatedIoRing::open(1, cfg, 77, None).unwrap();
    assert_ready_bounded("SimulatedIoRing", &mut sim);

    let dir_posix = tempfile::tempdir().unwrap();
    let f_posix = open_ring_file(&dir_posix.path().join("posix-ready.dat"), true).unwrap();
    let mut posix = PosixRingBackend::open(vec![f_posix], cfg, None, None).unwrap();
    assert_ready_bounded("PosixRingBackend", &mut posix);

    let dir_native = tempfile::tempdir().unwrap();
    let f_native = open_ring_file(&dir_native.path().join("native-ready.dat"), true).unwrap();
    let mut native = open_backend(vec![f_native], cfg, None).unwrap();
    assert_ready_bounded("NativeHostBackend", native.as_mut());
}

/// FDP placement hints are opt-in (`enable_fdp_hints = false` by default) so non-FDP block devices
/// receive `write_stream(0)` instead of `-EINVAL`, and fallback backends always report
/// `fdp_hints = false` even when requested.
#[test]
fn fdp_hints_opt_in_controls_capabilities_and_stays_false_on_fallback() {
    let default_cfg = IoRingConfig::for_host(4, 2, 1).unwrap();
    assert!(!default_cfg.enable_fdp_hints);

    let sim_default = SimulatedIoRing::open(1, default_cfg, 1, None).unwrap();
    assert!(
        !sim_default.capabilities().fdp_hints,
        "default config must report fdp_hints = false until explicitly enabled"
    );

    let fdp_cfg = default_cfg.with_fdp_hints(true);
    assert!(fdp_cfg.enable_fdp_hints);

    let sim_fdp = SimulatedIoRing::open(1, fdp_cfg, 2, None).unwrap();
    assert!(
        sim_fdp.capabilities().fdp_hints,
        "explicit enable_fdp_hints = true must activate fdp_hints on capable ring"
    );

    let sim_fallback = SimulatedIoRing::open_with_probe(
        1,
        fdp_cfg,
        3,
        None,
        ProbeOverride::ForceFailure(NativeProbeFailure::LinuxEnosys),
    )
    .unwrap();
    assert!(
        !sim_fallback.capabilities().fdp_hints,
        "fallback backend must always report fdp_hints = false even when requested"
    );
}

/// P4 (`take_scratch_budget`): `PosixRingBackend::open` and `fit_scratch` both share one
/// idle-credit reclaim helper so opening or growing scratch under a tight `Capped` budget
/// reclaims peer idle credits once, refuses typed `MemoryBudget` when truly full, skips
/// redundant global sweeps when `Source::reclaims_on_refusal() == true`, and returns 100% of
/// charged bytes on drop (`CLAUDE.md §2`, `T-T1.3.1`).
#[test]
fn w2_3a_take_scratch_budget_reclaims_idle_credits_on_open_and_fit_scratch() {
    use amphora_engine::storage::versioned::memory::Source as _;
    use std::sync::atomic::AtomicU64;

    struct SelfReclaimingSource {
        inner: Arc<memory::Capped>,
    }

    impl memory::Source for SelfReclaimingSource {
        fn take(&self, what: &'static str, bytes: u64) -> amphora_engine::Result<()> {
            self.inner.take(what, bytes)
        }
        fn give(&self, bytes: u64) {
            self.inner.give(bytes);
        }
        fn room(&self) -> amphora_engine::Result<u64> {
            self.inner.room()
        }
        fn reclaims_on_refusal(&self) -> bool {
            true
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let cfg = IoRingConfig::for_host(8, 2, 1).unwrap();
    let align = u64::try_from(cfg.alignment_bytes).unwrap();

    // Part A: `PosixRingBackend::open` under a tight budget whose sole `align` bytes sit in a
    // peer idle-credit reclaimer must reclaim them and succeed cleanly.
    {
        let budget = Arc::new(memory::Capped::new(align));
        budget.take("peer idle credit", align).unwrap();
        let idle = Arc::new(AtomicU64::new(align));
        let reclaim_calls = Arc::new(AtomicU64::new(0));
        let b_cb = Arc::clone(&budget);
        let idle_cb = Arc::clone(&idle);
        let calls_cb = Arc::clone(&reclaim_calls);
        let _guard = memory::register_reclaimer(Arc::new(move || {
            calls_cb.fetch_add(1, Ordering::AcqRel);
            let freed = idle_cb.swap(0, Ordering::AcqRel);
            if freed > 0 {
                b_cb.give(freed);
            }
            freed
        }));

        let file = open_ring_file(&dir.path().join("reclaim-open.dat"), true).unwrap();
        let src: Arc<dyn memory::Source> = budget.clone();
        let posix = PosixRingBackend::open(vec![file], cfg, Some(src), None)
            .expect("open must reclaim idle credits instead of refusing MemoryBudget");
        assert!(
            reclaim_calls.load(Ordering::Acquire) >= 1,
            "open must invoke global idle-credit reclaim on initial refusal"
        );
        assert_eq!(idle.load(Ordering::Acquire), 0);
        assert_eq!(budget.held(), align);
        drop(posix);
        assert_eq!(budget.held(), 0);
    }

    // Part B: When held bytes are NOT reclaimable, `PosixRingBackend::open` returns typed
    // `MemoryBudget` and leaves the budget unchanged.
    {
        let budget = Arc::new(memory::Capped::new(align));
        budget.take("live non-reclaimable hold", align).unwrap();
        let file = open_ring_file(&dir.path().join("full-open.dat"), true).unwrap();
        let src: Arc<dyn memory::Source> = budget.clone();
        let res = PosixRingBackend::open(vec![file], cfg, Some(src), None);
        assert!(
            matches!(res, Err(LimboError::MemoryBudget(_))),
            "non-reclaimable full budget must return typed MemoryBudget, got {:?}",
            res.err()
        );
        assert_eq!(budget.held(), align);
        budget.give(align);
        assert_eq!(budget.held(), 0);
    }

    // Part C: `fit_scratch` reclaims peer idle credits to grow scratch in one shot and gives
    // back the old scratch charge cleanly.
    {
        let slice_len = cfg.alignment_bytes * 2;
        let slice_u64 = u64::try_from(slice_len).unwrap();
        // Exact peak budget during growth:
        // bank (slice_len + align) + old scratch (align) + new scratch (slice_len) = 2*slice_len + 2*align.
        let limit = slice_u64 * 2 + align * 2;
        let budget = Arc::new(memory::Capped::new(limit));
        let file = open_ring_file(&dir.path().join("reclaim-fit.dat"), true).unwrap();
        let src: Arc<dyn memory::Source> = budget.clone();
        let mut posix = PosixRingBackend::open(vec![file], cfg, Some(src), None).unwrap();
        let bank = posix.register_slab_bank(slice_len).unwrap();
        // Park the remaining `slice_u64` bytes as reclaimable idle credit.
        budget.take("peer idle credit", slice_u64).unwrap();
        assert_eq!(budget.room().unwrap(), 0);
        let idle = Arc::new(AtomicU64::new(slice_u64));
        let b_cb = Arc::clone(&budget);
        let idle_cb = Arc::clone(&idle);
        let _guard = memory::register_reclaimer(Arc::new(move || {
            let freed = idle_cb.swap(0, Ordering::AcqRel);
            if freed > 0 {
                b_cb.give(freed);
            }
            freed
        }));

        let payload: Vec<u8> = (0..slice_len).map(|i| (i * 31 + 7) as u8).collect();
        posix
            .slab_registry()
            .write_bytes(bank, 0, &payload)
            .unwrap();
        let whole = RegisteredSlice {
            file_idx: 0,
            buf_idx: bank,
            buf_offset: 0,
            len: u32::try_from(slice_len).unwrap(),
        };
        posix
            .submit_write_and_sync(1, 0, whole, WriteStreamHint::VirtualLogAppend, true)
            .unwrap();
        let mut cq = [IoCompletion::ok(0, 0); 2];
        assert_eq!(posix.flush_and_wait(1, &mut cq).unwrap(), 1);
        assert_eq!(
            cq[0],
            IoCompletion::ok(1, u32::try_from(slice_len).unwrap())
        );
        assert_eq!(
            idle.load(Ordering::Acquire),
            0,
            "fit_scratch must reclaim idle credit to grow scratch"
        );
        // After growth, old `align` scratch charge was returned: held = bank (slice + align) + new scratch (slice).
        assert_eq!(budget.held(), slice_u64 * 2 + align);
        drop(posix);
        assert_eq!(budget.held(), 0);
    }

    // Part D: `Source::reclaims_on_refusal() == true` skips redundant global sweeps in `open`.
    {
        let inner = Arc::new(memory::Capped::new(align));
        inner.take("full", align).unwrap();
        let source: Arc<dyn memory::Source> = Arc::new(SelfReclaimingSource {
            inner: Arc::clone(&inner),
        });
        let sweeps = Arc::new(AtomicU64::new(0));
        let sweeps_cb = Arc::clone(&sweeps);
        let _guard = memory::register_reclaimer(Arc::new(move || {
            sweeps_cb.fetch_add(1, Ordering::AcqRel);
            0
        }));
        let file = open_ring_file(&dir.path().join("self-reclaim.dat"), true).unwrap();
        let res = PosixRingBackend::open(vec![file], cfg, Some(source), None);
        assert!(matches!(res, Err(LimboError::MemoryBudget(_))));
        assert_eq!(
            sweeps.load(Ordering::Acquire),
            0,
            "reclaims_on_refusal() == true must skip redundant global reclaim sweep"
        );
        inner.give(align);
    }
}

/// W2-3A: `metadata_dirty` starts `true` after create/open/extend/preallocate, forces a full
/// metadata barrier on the first sync, clears ONLY after the barrier succeeds (stays `true` on
/// injected sync failure), and re-sets immediately on growth, truncate, power cut, or reopen
/// (`CLAUDE.md §12`, `T-T1.3.1`, `T-T1.4.1`).
#[test]
fn w2_3a_metadata_dirty_lifecycle_fault_persistence_and_growth_truncate_reset() {
    let page = memory::os_page_size().unwrap_or(PAGE_SIZE).max(PAGE_SIZE);
    let page_u64 = u64::try_from(page).unwrap();

    // Part A: Deterministic `Simulated` disk with injected `SyncBarrier` failure.
    {
        let sim = Simulated::new(42, 2).unwrap();
        let redo = DiskFile::Redo { lane: 0, turn: 0 };

        // 1. Fresh file starts `metadata_dirty == true`, `durable_len == 0`.
        let s0 = sim.file_sync_state(redo).unwrap();
        assert!(s0.metadata_dirty);
        assert!(!s0.has_prior_unflushed_writes);
        assert_eq!(s0.durable_len, 0);

        // 2. Inject a SyncBarrier fault during `preallocate_materialized`: must fail typed and
        // leave `metadata_dirty == true` and `durable_len == 0`!
        sim.inject_fault_after(0, FaultStage::SyncBarrier);
        let err = sim.preallocate_materialized(redo, page_u64 * 4);
        assert!(
            err.is_err(),
            "injected SyncBarrier fault must fail preallocate_materialized"
        );
        let s_failed = sim.file_sync_state(redo).unwrap();
        assert!(
            s_failed.metadata_dirty,
            "metadata_dirty must STAY true when sync barrier fails"
        );
        assert_eq!(
            s_failed.durable_len, 0,
            "durable_len must NOT advance when sync barrier fails"
        );
        assert_eq!(sim.barrier_counts().full_metadata, 0);
        sim.clear_fault();

        // 3. Disarm fault and recover via `power_cut` + fresh `preallocate_materialized`:
        // first barrier MUST be `FullMetadata`, clearing `metadata_dirty` ONLY after success.
        sim.power_cut().unwrap();
        assert!(sim.file_sync_state(redo).unwrap().metadata_dirty);
        sim.preallocate_materialized(redo, page_u64 * 4).unwrap();
        let s_mat = sim.file_sync_state(redo).unwrap();
        assert!(!s_mat.metadata_dirty);
        assert!(!s_mat.has_prior_unflushed_writes);
        assert_eq!(s_mat.durable_len, page_u64 * 4);
        assert_eq!(sim.barrier_counts().full_metadata, 1);
        assert_eq!(sim.barrier_counts().in_place_data_sync, 0);

        // 4. In-bounds overwrite when clean takes `InPlaceDataSync`.
        let p0 = encode_oracle_page(0, 1, 0x1111);
        sim.write_sync_in_place(redo, 0, &p0).unwrap();
        assert_eq!(sim.barrier_counts().in_place_data_sync, 1);
        assert_eq!(sim.barrier_counts().full_metadata, 1);

        // 5. Empty write when clean must NOT use range-only `InPlaceDataSync`; uses `WholeFileData`.
        sim.write_sync_in_place(redo, 0, &[]).unwrap();
        assert_eq!(sim.barrier_counts().whole_file_data, 1);
        assert_eq!(sim.barrier_counts().in_place_data_sync, 1);

        // 6. Injected `SyncBarrier` failure on a growth write keeps `metadata_dirty == true`.
        let p_grow = encode_oracle_page(4, 2, 0x2222);
        sim.inject_fault_after(0, FaultStage::SyncBarrier);
        assert!(sim
            .write_sync_in_place(redo, page_u64 * 4, &p_grow)
            .is_err());
        let s_grow_fail = sim.file_sync_state(redo).unwrap();
        assert!(
            s_grow_fail.metadata_dirty,
            "growth past durable_len must set metadata_dirty and keep it true on sync failure"
        );
        assert!(
            s_grow_fail.has_prior_unflushed_writes,
            "failed write+sync must mark has_prior_unflushed_writes"
        );
        assert_eq!(s_grow_fail.durable_len, page_u64 * 4);
        sim.clear_fault();

        // Next sync MUST still fire `FullMetadata` (not `InPlaceDataSync`) to settle growth.
        sim.power_cut().unwrap();
        let before_full = sim.barrier_counts().full_metadata;
        sim.write_sync_in_place(redo, page_u64 * 4, &p_grow)
            .unwrap();
        assert_eq!(sim.barrier_counts().full_metadata, before_full + 1);
        let s_grown = sim.file_sync_state(redo).unwrap();
        assert!(!s_grown.metadata_dirty);
        assert!(!s_grown.has_prior_unflushed_writes);
        assert!(s_grown.durable_len >= page_u64 * 4 + PAGE_SIZE as u64);

        // 7. `truncate` immediately re-sets `metadata_dirty = true` and clamps `durable_len`.
        sim.truncate(redo, page_u64 * 2).unwrap();
        let s_trunc = sim.file_sync_state(redo).unwrap();
        assert!(s_trunc.metadata_dirty);
        assert_eq!(s_trunc.durable_len, page_u64 * 2);
        let full_before_trunc_sync = sim.barrier_counts().full_metadata;
        let in_place_before_trunc_sync = sim.barrier_counts().in_place_data_sync;
        sim.write_sync_in_place(redo, 0, &p0).unwrap();
        assert_eq!(
            sim.barrier_counts().full_metadata,
            full_before_trunc_sync + 1,
            "first write after truncate must execute FullMetadata barrier"
        );
        assert_eq!(
            sim.barrier_counts().in_place_data_sync,
            in_place_before_trunc_sync
        );
        assert!(!sim.file_sync_state(redo).unwrap().metadata_dirty);

        // 8. `preallocate` re-sets `metadata_dirty = true` and forces `FullMetadata` on next sync.
        sim.preallocate(redo, page_u64 * 6).unwrap();
        assert!(sim.file_sync_state(redo).unwrap().metadata_dirty);
        let full_before_prealloc_sync = sim.barrier_counts().full_metadata;
        sim.sync(redo).unwrap();
        assert_eq!(
            sim.barrier_counts().full_metadata,
            full_before_prealloc_sync + 1
        );
        assert!(!sim.file_sync_state(redo).unwrap().metadata_dirty);
    }

    // Part B: Real OS `Files` verifies identical `metadata_dirty` transitions and reopen reset.
    {
        let dir = tempfile::tempdir().unwrap();
        let redo = DiskFile::Redo { lane: 0, turn: 0 };
        let p0 = encode_oracle_page(10, 1, 0xAAAA);
        let p1 = encode_oracle_page(11, 2, 0xBBBB);
        {
            let files = Files::open(dir.path(), 1).unwrap();
            assert!(files.file_sync_state(redo).unwrap().metadata_dirty);

            // Sparse `preallocate` keeps `metadata_dirty = true` and `materialized_len == 0`.
            files.preallocate(redo, page_u64 * 2).unwrap();
            let st_pre = files.file_sync_state(redo).unwrap();
            assert!(st_pre.metadata_dirty);
            assert_eq!(st_pre.materialized_len, 0);
            files.write_sync_in_place(redo, 0, &p0).unwrap();
            let st_after_first = files.file_sync_state(redo).unwrap();
            assert!(!st_after_first.metadata_dirty);
            assert_eq!(st_after_first.materialized_len, 0);
            assert_eq!(files.barrier_counts(redo).unwrap().full_metadata, 1);

            // Sparse region is NOT materialized yet -> `in_place_data_sync` stays 0.
            files
                .write_sync_in_place(redo, PAGE_SIZE as u64, &p1)
                .unwrap();
            assert_eq!(files.barrier_counts(redo).unwrap().in_place_data_sync, 0);

            // Materialize explicitly, then in-place overwrite inside `materialized_len`.
            files.preallocate_materialized(redo, page_u64 * 2).unwrap();
            assert_eq!(
                files.file_sync_state(redo).unwrap().materialized_len,
                page_u64 * 2
            );
            let before_in_place = files.barrier_counts(redo).unwrap();
            files
                .write_sync_in_place(redo, PAGE_SIZE as u64, &p1)
                .unwrap();
            let after_in_place = files.barrier_counts(redo).unwrap();
            assert_eq!(after_in_place.total(), before_in_place.total() + 1);
            #[cfg(target_os = "macos")]
            {
                assert_eq!(
                    after_in_place.full_metadata,
                    before_in_place.full_metadata + 1
                );
                assert_eq!(after_in_place.in_place_data_sync, 0);
            }
            #[cfg(not(target_os = "macos"))]
            assert_eq!(
                (after_in_place.in_place_data_sync - before_in_place.in_place_data_sync)
                    + (after_in_place.fallbacks - before_in_place.fallbacks),
                1
            );

            // Truncate immediately re-sets `metadata_dirty` and clamps `materialized_len`.
            files.truncate(redo, page_u64).unwrap();
            let st_trunc = files.file_sync_state(redo).unwrap();
            assert!(st_trunc.metadata_dirty);
            assert_eq!(st_trunc.materialized_len, page_u64);
            let full_before_trunc_sync = files.barrier_counts(redo).unwrap().full_metadata;
            files.sync(redo).unwrap();
            assert!(!files.file_sync_state(redo).unwrap().metadata_dirty);
            assert_eq!(
                files.barrier_counts(redo).unwrap().full_metadata,
                full_before_trunc_sync + 1
            );
        }

        // Reopen starts fresh with `metadata_dirty = true` and `materialized_len = 0`.
        let reopened = Files::open(dir.path(), 1).unwrap();
        let st_reopen = reopened.file_sync_state(redo).unwrap();
        assert!(st_reopen.metadata_dirty);
        assert_eq!(st_reopen.materialized_len, 0);
        reopened.write_sync_in_place(redo, 0, &p0).unwrap();
        assert_eq!(reopened.barrier_counts(redo).unwrap().full_metadata, 1);
        assert_eq!(reopened.barrier_counts(redo).unwrap().in_place_data_sync, 0);
        assert!(!reopened.file_sync_state(redo).unwrap().metadata_dirty);
        assert_eq!(reopened.file_sync_state(redo).unwrap().materialized_len, 0);
        // Still unmaterialized after reopen -> refuses `InPlaceDataSync`.
        reopened.write_sync_in_place(redo, 0, &p1).unwrap();
        assert_eq!(reopened.barrier_counts(redo).unwrap().in_place_data_sync, 0);
        let mut back = [0u8; PAGE_SIZE];
        assert_eq!(reopened.read_at(redo, 0, &mut back).unwrap(), PAGE_SIZE);
        assert_eq!(back, p1);
    }
}

/// W2-3A (Critical Linux `pwritev2(2)` `RWF_DSYNC` contract): writing page A via non-sync
/// `write_at`, then disjoint page B via `write_sync_in_place`, MUST fire a whole-file barrier
/// (NEVER range-only `RWF_DSYNC`) so page A is durable too across power cuts (`T-T1.3.1`).
#[test]
fn w2_3a_prior_unflushed_write_at_forces_whole_file_barrier_not_range_only_dsync() {
    let page = memory::os_page_size().unwrap_or(PAGE_SIZE).max(PAGE_SIZE);
    let page_u64 = u64::try_from(page).unwrap();

    // Non-vacuity control: prove `SimulatedIoRing` genuinely models range-only `InPlaceDataSync`
    // (if a buggy caller skipped `has_prior_unflushed_writes` and sent `InPlaceDataSync` for page B
    // while page A was unflushed, power cuts DO drop/tear page A while keeping page B!).
    {
        let cfg = IoRingConfig::for_host(4, 2, 1).unwrap();
        let mut lost_page_a = 0usize;
        for seed in 1u64..=32 {
            let mut sim_ring = SimulatedIoRing::open(1, cfg, seed, None).unwrap();
            let bank = sim_ring.register_slab_bank(PAGE_SIZE * 2).unwrap();
            let zeros = vec![0u8; PAGE_SIZE * 2];
            sim_ring
                .slab_registry()
                .write_bytes(bank, 0, &zeros)
                .unwrap();
            let mut cq = [IoCompletion::ok(0, 0); 2];
            sim_ring
                .submit_write_with_barrier(
                    1,
                    0,
                    RegisteredSlice {
                        file_idx: 0,
                        buf_idx: bank,
                        buf_offset: 0,
                        len: (PAGE_SIZE * 2) as u32,
                    },
                    WriteStreamHint::VirtualLogAppend,
                    Some(BarrierKind::FullMetadata),
                )
                .unwrap();
            assert_eq!(sim_ring.flush_and_wait(1, &mut cq).unwrap(), 1);

            let page_a = encode_oracle_page(1, 1, seed);
            let page_b = encode_oracle_page(2, 2, seed);
            sim_ring
                .slab_registry()
                .write_bytes(bank, 0, &page_a)
                .unwrap();
            sim_ring
                .slab_registry()
                .write_bytes(bank, PAGE_SIZE as u32, &page_b)
                .unwrap();
            // Unsynced write of page A at offset 0.
            sim_ring
                .submit_write_with_barrier(
                    2,
                    0,
                    RegisteredSlice {
                        file_idx: 0,
                        buf_idx: bank,
                        buf_offset: 0,
                        len: PAGE_SIZE as u32,
                    },
                    WriteStreamHint::VirtualLogAppend,
                    None,
                )
                .unwrap();
            assert_eq!(sim_ring.flush_and_wait(1, &mut cq).unwrap(), 1);
            // Range-only `InPlaceDataSync` on disjoint page B at offset PAGE_SIZE.
            sim_ring
                .submit_write_with_barrier(
                    3,
                    PAGE_SIZE as u64,
                    RegisteredSlice {
                        file_idx: 0,
                        buf_idx: bank,
                        buf_offset: PAGE_SIZE as u32,
                        len: PAGE_SIZE as u32,
                    },
                    WriteStreamHint::VirtualLogAppend,
                    Some(BarrierKind::InPlaceDataSync),
                )
                .unwrap();
            assert_eq!(sim_ring.flush_and_wait(1, &mut cq).unwrap(), 1);
            sim_ring.power_cut().unwrap();
            let img = sim_ring.durable_image(0).unwrap();
            assert_eq!(&img[PAGE_SIZE..PAGE_SIZE * 2], page_b.as_slice());
            if &img[..PAGE_SIZE] != page_a.as_slice() {
                lost_page_a += 1;
            }
        }
        assert!(
            lost_page_a > 0,
            "non-vacuity: range-only InPlaceDataSync must lose unsynced page A on power cuts"
        );
    }

    // Production test on `Simulated` across 32 deterministic power-cut seeds:
    // `write_at(page A)` + `write_sync_in_place(page B)` MUST trigger `WholeFileData` (NEVER
    // range-only `InPlaceDataSync`), making BOTH page A and page B 100% durable!
    for seed in 1u64..=32 {
        let sim = Simulated::new(seed, 1).unwrap();
        let redo = DiskFile::Redo { lane: 0, turn: 0 };
        sim.preallocate_materialized(redo, page_u64 * 4).unwrap();
        assert!(!sim.file_sync_state(redo).unwrap().metadata_dirty);
        assert!(
            !sim.file_sync_state(redo)
                .unwrap()
                .has_prior_unflushed_writes
        );

        let page_a = encode_oracle_page(10, 1, seed);
        let page_b = encode_oracle_page(20, 2, seed);
        let page_c = encode_oracle_page(30, 3, seed);

        sim.write_at(redo, 0, &page_a).unwrap();
        let st_after_a = sim.file_sync_state(redo).unwrap();
        assert!(!st_after_a.metadata_dirty);
        assert!(st_after_a.has_prior_unflushed_writes);

        let counts_before = sim.barrier_counts();
        sim.write_sync_in_place(redo, page_u64, &page_b).unwrap();
        let counts_after_b = sim.barrier_counts();
        assert_eq!(
            counts_after_b.whole_file_data,
            counts_before.whole_file_data + 1,
            "seed {seed}: prior unflushed write_at must force WholeFileData barrier"
        );
        assert_eq!(
            counts_after_b.in_place_data_sync, counts_before.in_place_data_sync,
            "seed {seed}: must NOT use range-only InPlaceDataSync while page A is unflushed"
        );
        assert!(
            !sim.file_sync_state(redo)
                .unwrap()
                .has_prior_unflushed_writes,
            "whole-file barrier must clear has_prior_unflushed_writes"
        );

        // Now that both flags are clear, page C uses `InPlaceDataSync`.
        sim.write_sync_in_place(redo, page_u64 * 2, &page_c)
            .unwrap();
        assert_eq!(
            sim.barrier_counts().in_place_data_sync,
            counts_after_b.in_place_data_sync + 1
        );

        sim.power_cut().unwrap();
        let mut got_a = [0u8; PAGE_SIZE];
        let mut got_b = [0u8; PAGE_SIZE];
        let mut got_c = [0u8; PAGE_SIZE];
        assert_eq!(sim.read_at(redo, 0, &mut got_a).unwrap(), PAGE_SIZE);
        assert_eq!(sim.read_at(redo, page_u64, &mut got_b).unwrap(), PAGE_SIZE);
        assert_eq!(
            sim.read_at(redo, page_u64 * 2, &mut got_c).unwrap(),
            PAGE_SIZE
        );
        assert_eq!(got_a, page_a, "seed {seed}: page A lost after power cut!");
        assert_eq!(got_b, page_b, "seed {seed}: page B lost after power cut!");
        assert_eq!(got_c, page_c, "seed {seed}: page C lost after power cut!");
    }

    // Production test on real OS `Files` with independent reopen readback.
    {
        let dir = tempfile::tempdir().unwrap();
        let redo = DiskFile::Redo { lane: 0, turn: 0 };
        let page_a = encode_oracle_page(101, 1, 0xCAFE);
        let page_b = encode_oracle_page(102, 2, 0xBEEF);
        {
            let files = Files::open(dir.path(), 1).unwrap();
            files.preallocate_materialized(redo, page_u64 * 3).unwrap();
            files.write_at(redo, 0, &page_a).unwrap();
            assert!(
                files
                    .file_sync_state(redo)
                    .unwrap()
                    .has_prior_unflushed_writes
            );
            files.write_sync_in_place(redo, page_u64, &page_b).unwrap();
            let counts = files.barrier_counts(redo).unwrap();
            assert_eq!(counts.total(), 2);
            assert_eq!(counts.in_place_data_sync, 0);
            #[cfg(target_os = "macos")]
            assert_eq!(counts.full_metadata, 2);
            #[cfg(target_os = "linux")]
            {
                assert_eq!(counts.full_metadata, 1);
                assert_eq!(counts.whole_file_data, 1);
            }
            assert!(
                !files
                    .file_sync_state(redo)
                    .unwrap()
                    .has_prior_unflushed_writes
            );
        }
        let reopened = Files::open(dir.path(), 1).unwrap();
        let mut got_a = [0u8; PAGE_SIZE];
        let mut got_b = [0u8; PAGE_SIZE];
        assert_eq!(reopened.read_at(redo, 0, &mut got_a).unwrap(), PAGE_SIZE);
        assert_eq!(
            reopened.read_at(redo, page_u64, &mut got_b).unwrap(),
            PAGE_SIZE
        );
        assert_eq!(got_a, page_a);
        assert_eq!(got_b, page_b);
    }
}

/// W2-3A: `preallocate_materialized` aligns up to host OS page size, zero-materializes without
/// clobbering existing bytes, is idempotent once materialized+clean, and `write_sync_in_place`
/// passes full CRC32C readback across reopen with zero steady-state heap allocations.
#[test]
fn w2_3a_preallocate_materialized_preserves_existing_data_aligns_pages_and_survives_reopen() {
    let page = memory::os_page_size().unwrap_or(PAGE_SIZE).max(PAGE_SIZE);
    let page_u64 = u64::try_from(page).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let redo = DiskFile::Redo { lane: 0, turn: 0 };

    let prefix = b"existing-unaligned-prefix-bytes-that-must-survive";
    let expected_aligned = page_u64 * 3;
    let unaligned_target = page_u64 * 2 + 137;
    let slot0 = encode_oracle_page(0, 10, 0x1010);
    let slot1 = encode_oracle_page(1, 11, 0x2020);
    let slot2 = encode_oracle_page(2, 12, 0x3030);

    {
        let files = Files::open(dir.path(), 1).unwrap();
        // Write unaligned existing prefix before materializing.
        files.write_at(redo, 0, prefix).unwrap();
        files
            .preallocate_materialized(redo, unaligned_target)
            .unwrap();

        let len = files.len(redo).unwrap();
        assert_eq!(
            len, expected_aligned,
            "preallocate_materialized must align target_len up to host OS page size ({page} B)"
        );
        assert_eq!(len % page_u64, 0);
        let st = files.file_sync_state(redo).unwrap();
        assert!(!st.metadata_dirty);
        assert!(!st.has_prior_unflushed_writes);
        assert_eq!(st.durable_len, expected_aligned);
        assert_eq!(st.materialized_len, expected_aligned);

        // Verify existing prefix survived untouched and [prefix.len()..expected_aligned) is zeroed.
        let mut whole = vec![0xFFu8; usize::try_from(expected_aligned).unwrap()];
        assert_eq!(files.read_at(redo, 0, &mut whole).unwrap(), whole.len());
        assert_eq!(&whole[..prefix.len()], prefix);
        assert!(
            whole[prefix.len()..].iter().all(|&b| b == 0),
            "materialized tail must be zero-filled"
        );

        // Idempotence (`safe-to-rerun`): repeat call with same/smaller target does 0 extra barriers.
        let before = files.barrier_counts(redo).unwrap();
        files
            .preallocate_materialized(redo, unaligned_target)
            .unwrap();
        files.preallocate_materialized(redo, page_u64).unwrap();
        assert_eq!(files.barrier_counts(redo).unwrap(), before);

        // In-place overwrites across all 3 aligned slots.
        files.write_sync_in_place(redo, 0, &slot0).unwrap();
        files.write_sync_in_place(redo, page_u64, &slot1).unwrap();
        files
            .write_sync_in_place(redo, page_u64 * 2, &slot2)
            .unwrap();
        let after_slots = files.barrier_counts(redo).unwrap();
        assert_eq!(after_slots.total(), 4);
        #[cfg(target_os = "macos")]
        {
            assert_eq!(after_slots.full_metadata, 4);
            assert_eq!(after_slots.in_place_data_sync, 0);
        }
        #[cfg(not(target_os = "macos"))]
        assert_eq!(after_slots.in_place_data_sync + after_slots.fallbacks, 3);

        // Steady-state `write_sync_in_place` allocates 0 heap bytes.
        let allocs = count_allocations(|| {
            for iter in 0u64..8 {
                let off = (iter % 3) * page_u64;
                files.write_sync_in_place(redo, off, &slot0).unwrap();
            }
        });
        assert_eq!(
            allocs, 0,
            "steady-state Files::write_sync_in_place must perform 0 heap allocations, got {allocs}"
        );

        // Restore distinct slots for reopen verification.
        files.write_sync_in_place(redo, 0, &slot0).unwrap();
        files.write_sync_in_place(redo, page_u64, &slot1).unwrap();
        files
            .write_sync_in_place(redo, page_u64 * 2, &slot2)
            .unwrap();
    }

    // Independent `std::fs::File` readback oracle + fresh `Files::open`.
    let raw_bytes = std::fs::read(dir.path().join("redo-0-0")).unwrap();
    assert_eq!(raw_bytes.len(), usize::try_from(expected_aligned).unwrap());
    assert_eq!(
        decode_oracle_record(&raw_bytes[..PAGE_SIZE], PAGE_SIZE),
        Some((0, 10))
    );
    assert_eq!(
        decode_oracle_record(&raw_bytes[page..page + PAGE_SIZE], PAGE_SIZE),
        Some((1, 11))
    );
    assert_eq!(
        decode_oracle_record(&raw_bytes[page * 2..page * 2 + PAGE_SIZE], PAGE_SIZE),
        Some((2, 12))
    );
}

/// W2-3A: Cross-platform Windows `FILE_FLUSH_MIN_METADATA` / `FILE_FLUSH_DEFAULT` selector and
/// Linux `RWF_DSYNC` fallback predicate invariants (tested directly on every host OS).
#[test]
fn w2_3a_windows_flush_mode_and_linux_dsync_fallback_policy() {
    // Windows `IORING_OP_FLUSH`: `FILE_FLUSH_MIN_METADATA` ONLY when `!metadata_dirty` and supported.
    assert_eq!(
        select_windows_flush_mode(BarrierKind::FullMetadata, true),
        WIN_FILE_FLUSH_DEFAULT
    );
    assert_eq!(
        select_windows_flush_mode(BarrierKind::FullMetadata, false),
        WIN_FILE_FLUSH_DEFAULT
    );
    assert_eq!(
        select_windows_flush_mode(BarrierKind::WholeFileData, true),
        WIN_FILE_FLUSH_MIN_METADATA
    );
    assert_eq!(
        select_windows_flush_mode(BarrierKind::InPlaceDataSync, true),
        WIN_FILE_FLUSH_MIN_METADATA
    );
    assert_eq!(
        select_windows_flush_mode(BarrierKind::WholeFileData, false),
        WIN_FILE_FLUSH_DEFAULT
    );
    assert_eq!(
        select_windows_flush_mode(BarrierKind::InPlaceDataSync, false),
        WIN_FILE_FLUSH_DEFAULT
    );

    // Runtime fallback HRESULT / Win32 error matching.
    assert!(is_windows_min_metadata_unsupported(i32::from_ne_bytes(
        0x8000_4001u32.to_ne_bytes()
    ))); // E_NOTIMPL
    assert!(is_windows_min_metadata_unsupported(i32::from_ne_bytes(
        0x8007_0032u32.to_ne_bytes()
    ))); // HRESULT_FROM_WIN32(ERROR_NOT_SUPPORTED)
    assert!(is_windows_min_metadata_unsupported(50)); // ERROR_NOT_SUPPORTED
    assert!(is_windows_min_metadata_unsupported(i32::from_ne_bytes(
        0x8046_0001u32.to_ne_bytes()
    ))); // IORING_E_REQUIRED_FLAG_NOT_SUPPORTED
    assert!(!is_windows_min_metadata_unsupported(i32::from_ne_bytes(
        0x8007_0070u32.to_ne_bytes()
    ))); // ERROR_DISK_FULL must NOT silently fall back
    assert!(!is_windows_min_metadata_unsupported(0)); // S_OK

    // Linux `RWF_DSYNC` fallback errnos.
    assert!(is_linux_rwf_dsync_unsupported(95)); // EOPNOTSUPP
    assert!(is_linux_rwf_dsync_unsupported(22)); // EINVAL
    assert!(is_linux_rwf_dsync_unsupported(38)); // ENOSYS
    assert!(!is_linux_rwf_dsync_unsupported(5)); // EIO must propagate
    assert!(!is_linux_rwf_dsync_unsupported(28)); // ENOSPC must propagate

    // Direct `FileSyncState` epoch-guard invariant: concurrent metadata mutation during an
    // in-flight `FullMetadata` barrier prevents stale completion from clearing `metadata_dirty`.
    let state = FileSyncState::new_opened(0);
    let (kind, tok, _end) = state.plan_write_sync(0, 4096).unwrap();
    assert_eq!(kind, BarrierKind::FullMetadata);
    state.record_truncate(1024);
    state.on_barrier_succeeded(kind, tok);
    assert!(
        state.is_metadata_dirty(),
        "stale barrier completion must not clear metadata_dirty after concurrent truncate"
    );
    assert_eq!(state.durable_len(), 0);
}

/// W2-3A-R2: `Disk::write_sync` MUST ALWAYS use whole-file barriers (never `InPlaceDataSync`),
/// even after `preallocate` or `preallocate_materialized`, so existing redo callers never enter
/// range-only `RWF_DSYNC` or Windows `FILE_FLUSH_MIN_METADATA` beyond NTFS VDL (`AC-NS.2.4`,
/// `T-T1.3.1`).
#[test]
fn w2_3a_r2_sparse_preallocate_and_write_sync_never_use_in_place_data_sync() {
    let page = memory::os_page_size().unwrap_or(PAGE_SIZE).max(PAGE_SIZE);
    let page_u64 = u64::try_from(page).unwrap();
    let p0 = encode_oracle_page(1, 1, 0xA001);
    let p1 = encode_oracle_page(2, 2, 0xA002);

    // Part A: `Simulated` — even after `preallocate_materialized`, `write_sync` must use
    // `WholeFileData`, NEVER `InPlaceDataSync`.
    let sim = Simulated::new(101, 1).unwrap();
    let redo = DiskFile::Redo { lane: 0, turn: 0 };
    sim.preallocate_materialized(redo, page_u64 * 4).unwrap();
    let before = sim.barrier_counts();
    sim.write_sync(redo, 0, &p0).unwrap();
    sim.write_sync(redo, page_u64, &p1).unwrap();
    let after = sim.barrier_counts();
    assert_eq!(
        after.in_place_data_sync, before.in_place_data_sync,
        "write_sync must NEVER execute InPlaceDataSync"
    );
    assert_eq!(
        after.whole_file_data,
        before.whole_file_data + 2,
        "write_sync on clean file must execute WholeFileData"
    );

    // Part B: Direct `FileSyncState` sparse `preallocate` + `write_sync` sequence matching
    // `redo.rs`: flush #0 executes `FullMetadata`, flush #1 MUST NOT execute `InPlaceDataSync`.
    let state = FileSyncState::new_opened(0);
    state.record_preallocate(page_u64 * 4);
    let (k0, t0, e0) = state.plan_write_sync(0, PAGE_SIZE).unwrap();
    assert_eq!(k0, BarrierKind::FullMetadata);
    state.finish_written_range(e0);
    state.on_barrier_succeeded(k0, t0);
    assert_eq!(state.materialized_len(), 0);
    let (k1, _t1, _e1) = state.plan_write_sync(PAGE_SIZE as u64, PAGE_SIZE).unwrap();
    assert_ne!(
        k1,
        BarrierKind::InPlaceDataSync,
        "sparse preallocate + write_sync must NEVER select InPlaceDataSync"
    );

    // Part C: Windows NTFS Valid Data Length (VDL) guard (`enforce_vdl_materialization = true`):
    // before `preallocate_materialized`, BOTH `write_sync`, `write_sync_in_place`, and `sync`
    // MUST force `FullMetadata` (`WIN_FILE_FLUSH_DEFAULT`), never `FILE_FLUSH_MIN_METADATA`.
    let (wk_sync, _, _) = state
        .plan_write_sync_for_platform(PAGE_SIZE as u64, PAGE_SIZE, false, true)
        .unwrap();
    assert_eq!(wk_sync, BarrierKind::FullMetadata);
    assert_eq!(
        select_windows_flush_mode(wk_sync, true),
        WIN_FILE_FLUSH_DEFAULT
    );
    let (wk_ip, _, _) = state
        .plan_write_sync_for_platform(PAGE_SIZE as u64, PAGE_SIZE, true, true)
        .unwrap();
    assert_eq!(wk_ip, BarrierKind::FullMetadata);
    let (wk_standalone, _) = state.plan_sync_for_platform(true);
    assert_eq!(wk_standalone, BarrierKind::FullMetadata);

    // Once materialized through `page_u64 * 4` and synced `FullMetadata`, Windows admits
    // `InPlaceDataSync` -> `WIN_FILE_FLUSH_MIN_METADATA` within `materialized_len` ONLY.
    state.record_materialized_range(page_u64 * 4);
    let mat_tok = state.plan_full_metadata_barrier(page_u64 * 4);
    state.on_barrier_succeeded(BarrierKind::FullMetadata, mat_tok);
    assert_eq!(state.materialized_len(), page_u64 * 4);
    let (wk_ip_after, _, _) = state
        .plan_write_sync_for_platform(PAGE_SIZE as u64, PAGE_SIZE, true, true)
        .unwrap();
    assert_eq!(wk_ip_after, BarrierKind::InPlaceDataSync);
    assert_eq!(
        select_windows_flush_mode(wk_ip_after, true),
        WIN_FILE_FLUSH_MIN_METADATA
    );
    // And standard `write_sync` STILL never picks `InPlaceDataSync` even after materialization.
    let (wk_ws_after, _, _) = state
        .plan_write_sync_for_platform(PAGE_SIZE as u64, PAGE_SIZE, false, true)
        .unwrap();
    assert_eq!(wk_ws_after, BarrierKind::WholeFileData);
}

/// W2-3A-R2: Sparse `preallocate` leaves OS holes; calling `preallocate_materialized` on a file
/// with sparse holes (including a reopened sparse file) MUST physically allocate every block
/// (`st_blocks * 512 >= aligned_target` on Unix) while preserving existing prefix bytes
/// (`AC-NS.2.4`, `T-T1.3.1`).
#[test]
fn w2_3a_r2_preallocate_materialized_physically_fills_sparse_holes_and_reopened_files() {
    let page = memory::os_page_size().unwrap_or(PAGE_SIZE).max(PAGE_SIZE);
    let page_u64 = u64::try_from(page).unwrap();
    let target = page_u64 * 16;
    let redo = DiskFile::Redo { lane: 0, turn: 0 };
    let prefix = b"must-survive-sparse-hole-materialization-intact!";

    // Case 1: In-process sparse `preallocate` -> `preallocate_materialized`.
    {
        let dir = tempfile::tempdir().unwrap();
        let files = Files::open(dir.path(), 1).unwrap();
        files.write_at(redo, 0, prefix).unwrap();
        files.preallocate(redo, target).unwrap();
        files.preallocate_materialized(redo, target).unwrap();

        let path = dir.path().join("redo-0-0");
        let meta = std::fs::metadata(&path).unwrap();
        assert!(meta.len() >= target);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let allocated_bytes = meta.blocks().saturating_mul(512);
            assert!(
                allocated_bytes >= target,
                "sparse preallocate + preallocate_materialized must physically allocate >= {target} B, got {allocated_bytes} B (st_blocks={})",
                meta.blocks()
            );
        }
        let mut head = vec![0u8; prefix.len()];
        assert_eq!(files.read_at(redo, 0, &mut head).unwrap(), prefix.len());
        assert_eq!(head.as_slice(), prefix);
    }

    // Case 2: Reopened sparse file (created with sparse `set_len` in an earlier process).
    {
        let dir = tempfile::tempdir().unwrap();
        {
            let files = Files::open(dir.path(), 1).unwrap();
            files.write_at(redo, 0, prefix).unwrap();
            files.preallocate(redo, target).unwrap();
            files.sync(redo).unwrap();
        }
        let reopened = Files::open(dir.path(), 1).unwrap();
        assert_eq!(
            reopened.file_sync_state(redo).unwrap().materialized_len,
            0,
            "reopened sparse file must start with materialized_len == 0"
        );
        reopened.preallocate_materialized(redo, target).unwrap();
        assert_eq!(
            reopened.file_sync_state(redo).unwrap().materialized_len,
            target
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let meta = std::fs::metadata(dir.path().join("redo-0-0")).unwrap();
            let allocated_bytes = meta.blocks().saturating_mul(512);
            assert!(
                allocated_bytes >= target,
                "reopened sparse file + preallocate_materialized must physically allocate >= {target} B, got {allocated_bytes} B (st_blocks={})",
                meta.blocks()
            );
        }
        let mut head = vec![0u8; prefix.len()];
        assert_eq!(reopened.read_at(redo, 0, &mut head).unwrap(), prefix.len());
        assert_eq!(head.as_slice(), prefix);
    }
}

/// W2-3A-R2: A reopened sparse file MUST NOT admit `InPlaceDataSync` even after its first
/// `FullMetadata` barrier completes, until `preallocate_materialized` has materialized it
/// (`AC-NS.2.4`, `T-T1.3.1`).
#[test]
fn w2_3a_r2_reopened_sparse_file_refuses_in_place_sync_until_materialized() {
    let page = memory::os_page_size().unwrap_or(PAGE_SIZE).max(PAGE_SIZE);
    let page_u64 = u64::try_from(page).unwrap();
    let p0 = encode_oracle_page(1, 1, 0xB001);
    let p1 = encode_oracle_page(2, 2, 0xB002);

    // On `Simulated`, after `power_cut` resets file open state (`new_opened`), `materialized_len`
    // starts at 0 so `write_sync_in_place` must NOT select `InPlaceDataSync` after the first
    // `FullMetadata` sync until `preallocate_materialized` runs.
    let sim = Simulated::new(202, 1).unwrap();
    let redo = DiskFile::Redo { lane: 0, turn: 0 };
    sim.preallocate_materialized(redo, page_u64 * 4).unwrap();
    sim.power_cut().unwrap();

    let c0 = sim.barrier_counts();
    sim.write_sync_in_place(redo, 0, &p0).unwrap();
    let c1 = sim.barrier_counts();
    assert_eq!(c1.full_metadata, c0.full_metadata + 1);
    assert_eq!(c1.in_place_data_sync, c0.in_place_data_sync);

    // Second write after reopen WITHOUT `preallocate_materialized`: MUST NOT use InPlaceDataSync!
    sim.write_sync_in_place(redo, page_u64, &p1).unwrap();
    let c2 = sim.barrier_counts();
    assert_eq!(
        c2.in_place_data_sync, c1.in_place_data_sync,
        "reopened file must NOT admit InPlaceDataSync until preallocate_materialized runs"
    );

    // Now run `preallocate_materialized`: subsequent `write_sync_in_place` admits `InPlaceDataSync`.
    sim.preallocate_materialized(redo, page_u64 * 4).unwrap();
    let c3 = sim.barrier_counts();
    sim.write_sync_in_place(redo, page_u64 * 2, &p1).unwrap();
    let c4 = sim.barrier_counts();
    assert_eq!(c4.in_place_data_sync, c3.in_place_data_sync + 1);
}

/// W2-3A-R2: `barrier_counts` records the barrier ACTUALLY EXECUTED by the OS backend (not the
/// planned barrier): on macOS every real `Files` barrier runs `F_FULLFSYNC` (`FullMetadata`), so
/// `in_place_data_sync` on macOS `Files` must remain `0` while `full_metadata` counts every sync
/// (`AC-NS.2.4`, `T-T1.3.1`).
#[test]
fn w2_3a_r2_barrier_counts_record_executed_barriers_not_planned() {
    let page = memory::os_page_size().unwrap_or(PAGE_SIZE).max(PAGE_SIZE);
    let page_u64 = u64::try_from(page).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let files = Files::open(dir.path(), 1).unwrap();
    let redo = DiskFile::Redo { lane: 0, turn: 0 };
    let p0 = encode_oracle_page(1, 1, 0xC001);

    files.preallocate_materialized(redo, page_u64 * 2).unwrap();
    files.write_sync_in_place(redo, 0, &p0).unwrap();
    let counts = files.barrier_counts(redo).unwrap();
    assert_eq!(counts.total(), 2);
    #[cfg(target_os = "macos")]
    {
        assert_eq!(
            counts.full_metadata, 2,
            "macOS executes F_FULLFSYNC for every barrier; barrier_counts must record executed FullMetadata"
        );
        assert_eq!(
            counts.in_place_data_sync, 0,
            "macOS never executes range-only InPlaceDataSync; must not report planned kind as executed"
        );
    }

    // Multi-chunk `write_sync_in_place` promotes to `WholeFileData` and increments `fallbacks`.
    let sim = Simulated::new(303, 1).unwrap();
    let big_len = (16 * 1024 * 1024usize).max(page * 256);
    let target_u64 = u64::try_from(big_len).unwrap();
    sim.preallocate_materialized(redo, target_u64).unwrap();
    let before = sim.barrier_counts();
    let big_payload = vec![0x5Au8; big_len];
    sim.write_sync_in_place(redo, 0, &big_payload).unwrap();
    let after = sim.barrier_counts();
    assert_eq!(after.total(), before.total() + 1);
    assert_eq!(
        after.in_place_data_sync, before.in_place_data_sync,
        "multi-chunk write_sync_in_place must promote out of range-only InPlaceDataSync"
    );
    assert_eq!(after.whole_file_data, before.whole_file_data + 1);
    assert_eq!(
        after.fallbacks,
        before.fallbacks + 1,
        "multi-chunk promotion must increment explicit fallback counter"
    );
}

/// T-T1.3.1, AC-NS.2.1 (REV-W2-3A-R2 P4): a `write_at` past NTFS Valid Data Length that has not
/// finished (in flight or failed part-way, so `pending_len` never rose) still forces Windows'
/// standalone sync to `FullMetadata`; `FILE_FLUSH_MIN_METADATA` would leave those bytes past VDL.
/// Do: materialize 4096 bytes, make 16384 bytes durable by an explicit metadata barrier, begin an
/// unflushed write over `[8192, 12288)` that never finishes. Expect: `FullMetadata` under the VDL
/// guard, `WholeFileData` without it, and the guard released only by a barrier covering the write.
#[test]
fn vdl_guard_counts_unfinished_writes_past_materialized_len() {
    let state = FileSyncState::new_opened(0);
    state.record_materialized_range(4096);
    let token = state.plan_full_metadata_barrier(16384);
    state.on_barrier_succeeded(BarrierKind::FullMetadata, token);
    let snap = state.snapshot();
    assert!(!snap.metadata_dirty);
    assert_eq!(snap.durable_len, 16384);
    assert_eq!(snap.materialized_len, 4096);

    assert_eq!(state.begin_unflushed_write(8192, 4096), Ok(12288));
    assert!(
        !state.is_metadata_dirty(),
        "a write inside durable_len leaves metadata clean"
    );
    let (windows, token) = state.plan_sync_for_platform(true);
    assert_eq!(windows, BarrierKind::FullMetadata);
    let (posix, _) = state.plan_sync_for_platform(false);
    assert_eq!(posix, BarrierKind::WholeFileData);

    state.on_barrier_succeeded(windows, token);
    assert!(!state.has_prior_unflushed_writes());
    let (after, _) = state.plan_sync_for_platform(true);
    assert_eq!(
        after,
        BarrierKind::WholeFileData,
        "once a barrier covered the write, nothing unflushed lies past VDL"
    );

    assert_eq!(state.begin_unflushed_write(8192, 4096), Ok(12288));
    state.record_truncate(4096);
    let token = state.plan_full_metadata_barrier(4096);
    state.on_barrier_succeeded(BarrierKind::FullMetadata, token);
    let (truncated, _) = state.plan_sync_for_platform(true);
    assert_eq!(
        truncated,
        BarrierKind::WholeFileData,
        "a truncate below the write drops its bytes, and with them the guard"
    );
}

/// REV-W2-3B1 P2 #2, T-T1.3.1, AC-NS.2.1: with a clean 8 KiB materialized file, plan a write+sync
/// of 8..12 KiB (past the materialized and durable length), let a sync planned beside it
/// succeed after the write+sync fails; expect the next Windows-guarded sync to be
/// `FullMetadata`, never `WholeFileData` (`FILE_FLUSH_MIN_METADATA` past Valid Data Length).
#[test]
fn a_failed_write_sync_past_the_materialized_length_forces_full_metadata() {
    let state = FileSyncState::new_opened(0);
    state.record_materialized_range(8192);
    let t0 = state.plan_full_metadata_barrier(8192);
    state.on_barrier_succeeded(BarrierKind::FullMetadata, t0);
    let snap = state.snapshot();
    assert!(!snap.metadata_dirty);
    assert_eq!((snap.durable_len, snap.materialized_len), (8192, 8192));

    let (planned, _, end) = state
        .plan_write_sync_for_platform(8192, 4096, false, true)
        .unwrap();
    assert_eq!((planned, end), (BarrierKind::FullMetadata, 12_288));
    let (beside, token) = state.plan_sync_for_platform(true);
    assert_eq!(beside, BarrierKind::FullMetadata);
    state.record_write_sync_failed(end);
    state.on_barrier_succeeded(beside, token);

    let (next, _) = state.plan_sync_for_platform(true);
    assert_eq!(next, BarrierKind::FullMetadata);
    assert!(state.has_prior_unflushed_writes());
}

/// REV-W2-3B1 P2 #2, T-T1.3.1: one thread begins writes all ending at the same offset while
/// another plans and completes whole-file syncs until 10,000 of them have had such a write
/// finish beginning before their success was recorded; expect the file to keep unflushed writes
/// after each of those (a sync's success never clears a newer write of the same end).
#[test]
fn a_finished_sync_never_clears_a_same_end_write_begun_after_it_was_planned() {
    use std::sync::atomic::AtomicU64;

    struct StopOnDrop<'a>(&'a AtomicBool);
    impl Drop for StopOnDrop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    let state = FileSyncState::new_opened(0);
    state.record_materialized_range(1 << 20);
    let t0 = state.plan_full_metadata_barrier(1 << 20);
    state.on_barrier_succeeded(BarrierKind::FullMetadata, t0);
    let started = AtomicU64::new(0);
    let done = AtomicU64::new(0);
    let stop = AtomicBool::new(false);
    let mut checked = 0u64;
    let mut cleared_at: Option<u64> = None;
    std::thread::scope(|scope| {
        let _stop_main = StopOnDrop(&stop);
        scope.spawn(|| {
            let _stop_writer = StopOnDrop(&stop);
            while !stop.load(Ordering::Acquire) {
                started.fetch_add(1, Ordering::SeqCst);
                state.begin_unflushed_write(0, 4096).unwrap();
                done.fetch_add(1, Ordering::SeqCst);
            }
        });
        while checked < 10_000 && !stop.load(Ordering::Acquire) {
            let (kind, token) = state.plan_sync_for_platform(false);
            let began_before = started.load(Ordering::SeqCst);
            state.on_barrier_succeeded(kind, token);
            if done.load(Ordering::SeqCst) > began_before {
                checked += 1;
                if !state.has_prior_unflushed_writes() {
                    cleared_at = Some(checked);
                    stop.store(true, Ordering::Release);
                    break;
                }
            }
        }
        stop.store(true, Ordering::Release);
    });
    assert_eq!(cleared_at, None, "a sync planned before a write cleared it");
    assert_eq!(
        checked, 10_000,
        "writer stopped before 10,000 checked syncs"
    );
}
