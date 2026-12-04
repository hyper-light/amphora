//! Exhaustive deterministic behavioral tests for `storage::versioned::io_ring`
//! (`docs/CONCURRENCY_DESIGN_PT2.md` Item 6.2; `S6.2.1`, `S6.2.2`, `S6.2.3`, zero-alloc hot path).

use amphora_engine::storage::machine_profile::MachineProfile;
use amphora_engine::storage::versioned::io_ring::{
    open_backend, open_backend_with_probe, open_ring_file, CompletionWake, EventBellWake,
    FaultStage, IoCompletion, IoRingBackend, IoRingConfig, IoRingError, NativeProbeFailure,
    PosixRingBackend, ProbeOverride, RegisteredSlice, SimulatedIoRing, SlabBankRegistry, SyncMode,
    WakeKind, WriteStreamHint, LOGICAL_SECTOR_BYTES,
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
