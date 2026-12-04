//! Behavioral tests for Phase 1 Item 1.3 (`docs/CONCURRENCY_DESIGN.md`):
//! inline 8-byte `VersionHandle`, safe-Rust segmented `UndoSlabBank`, Steam interval compaction,
//! and LeanStore `GraveyardIndex`.

use amphora_engine::storage::versioned::memory::{Capped, Source};
use amphora_engine::storage::versioned::undo_slab::{
    GraveyardIndex, UndoPayload, UndoSlabBank, UndoSlabConfig, VersionHandle, RECORD_HEADER_BYTES,
    SEGMENT_HEADER_BYTES, UNDO_FLAG_DELTA, UNDO_FLAG_REMOVED,
};
use amphora_engine::LimboError;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};

/// Independent deterministic byte oracle for versioned row payloads.
fn expected_row_bytes(key_id: u64, version: u64, len: usize) -> Vec<u8> {
    let mut state = key_id
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(version.wrapping_mul(0xBF58_476D_1CE4_E5B9))
        ^ 0x94D0_49BB_1331_11EB;
    let mut out = Vec::with_capacity(len);
    for idx in 0..len {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        let mixed = state.wrapping_mul(0x2545_F491_4F6C_DD1D);
        let byte = ((mixed >> 56) as u8).wrapping_add((idx & 0xFF) as u8);
        out.push(byte);
    }
    out
}

fn format_key(i: u32) -> Vec<u8> {
    format!("key_{i:06}").into_bytes()
}

/// S1.3.1: Multi-version snapshot fidelity across 100 overwrites with snapshots pinned at
/// versions 1, 17, 50, 83, and 100, before and after Steam interval compaction recycles
/// intermediate segments, followed by full reclamation to 0 bytes.
#[test]
fn s1_3_1_multi_version_snapshot_fidelity_and_steam_compaction() {
    let payload_len = 96usize;
    let record_size = RECORD_HEADER_BYTES + payload_len;
    // Size each segment to hold ~4 records so 100 overwrites span 25 distinct segments.
    let segment_bytes = SEGMENT_HEADER_BYTES + record_size * 4;
    let mut bank = UndoSlabBank::with_config(UndoSlabConfig {
        worker_count: 4,
        segment_bytes,
        budget_bytes: 1024 * 1024,
    })
    .expect("valid UndoSlabConfig must construct bank");

    let mut head = VersionHandle::NONE;
    for version in 1u64..=100 {
        let payload = expected_row_bytes(42, version, payload_len);
        let flags = if version % 10 == 0 {
            UNDO_FLAG_DELTA
        } else {
            0
        };
        head = bank
            .append(0, version, head, flags, &payload)
            .expect("append within budget must succeed");
    }

    assert_eq!(bank.live_records(), 100);
    assert!(
        bank.live_segments() >= 25,
        "100 overwrites across 4-record segments must span >= 25 segments, got {}",
        bank.live_segments()
    );
    let pre_compact_bytes = bank.allocated_bytes();
    assert!(pre_compact_bytes >= (25 * segment_bytes) as u64);

    // Pre-compaction verification across all pinned snapshots plus edge timestamps.
    assert!(
        bank.resolve_as_of(head, 0)
            .expect("pre-birth lookup must not error")
            .is_none(),
        "ts=0 precedes version 1"
    );
    for &snap_ts in &[1u64, 17, 50, 83, 99, 100] {
        let delta = bank
            .resolve_as_of(head, snap_ts)
            .expect("resolve_as_of must succeed")
            .expect("version must exist");
        assert_eq!(delta.commit_ts, snap_ts);
        let expected = expected_row_bytes(42, snap_ts, payload_len);
        assert!(delta.payload.eq_bytes(&expected));
        assert_eq!(delta.is_delta(), snap_ts % 10 == 0);
        assert!(!delta.is_removed());
    }

    // Pass unsorted open snapshots with duplicates to verify boundary normalization.
    let pinned_snaps = [83u64, 17, 100, 1, 50, 17, 83];
    let mut heads = [head];
    let stats = bank
        .compact_for_snapshots(&pinned_snaps, &mut heads)
        .expect("Steam compaction must succeed");
    head = heads[0];

    assert_eq!(stats.records_kept, 5);
    assert_eq!(stats.records_dropped, 95);
    assert!(stats.segments_reclaimed >= 25);
    assert!(stats.bytes_reclaimed >= pre_compact_bytes);
    assert_eq!(bank.live_records(), 5);
    assert!(
        bank.allocated_bytes() < pre_compact_bytes / 5,
        "compacted bytes ({}) must drop dramatically below pre-compaction bytes ({})",
        bank.allocated_bytes(),
        pre_compact_bytes
    );

    // Verify all 5 pinned snapshots concurrently with zero locks and exact byte-for-byte oracle.
    let bank_ref = &bank;
    std::thread::scope(|scope| {
        for &snap_ts in &[1u64, 17, 50, 83, 100] {
            scope.spawn(move || {
                let expected = expected_row_bytes(42, snap_ts, payload_len);
                for _ in 0..64 {
                    let delta = bank_ref
                        .resolve_as_of(head, snap_ts)
                        .expect("concurrent compacted read must succeed")
                        .expect("pinned snapshot must remain readable");
                    assert_eq!(delta.commit_ts, snap_ts);
                    assert_eq!(delta.is_delta(), snap_ts % 10 == 0);
                    // Compacted segments are sealed immutable byte slices.
                    let slice = delta
                        .payload
                        .as_slice()
                        .expect("compacted segment must expose zero-copy sealed slice");
                    assert_eq!(slice, expected.as_slice());
                }
            });
        }
    });

    // Chain length after compaction must be exactly 5 with zero dangling handles.
    assert_eq!(
        bank.validate_chain(head)
            .expect("compacted chain must validate cleanly"),
        5
    );

    // Closing all snapshots reclaims every byte back to 0.
    let reclaimed = bank.reclaim(u64::MAX);
    assert!(reclaimed.segments_reclaimed >= 1);
    assert_eq!(bank.allocated_bytes(), 0);
    assert_eq!(bank.live_segments(), 0);
    assert_eq!(bank.live_records(), 0);
}

/// S1.3.2: Graveyard mass-delete isolation:
/// Insert 50k rows, open S_old, delete 45k rows moving tombstones to GraveyardIndex;
/// verify S_new skips Graveyard (`needs_graveyard == false`) and sees exact 5k rows while
/// S_old sees exact 50k rows (both point lookups and ordered range scans), and pruning
/// after S_old closes drops Graveyard back to 0 bytes and resets `graveyard_max_ts == 0`.
#[test]
fn s1_3_2_graveyard_mass_delete_isolation_and_zero_byte_prune() {
    const TOTAL_ROWS: u32 = 50_000;
    const INSERT_TS: u64 = 10;
    const DELETE_TS: u64 = 20;

    let source = Arc::new(Capped::new(64 * 1024 * 1024));
    let source_dyn: Arc<dyn Source> = source.clone();

    let mut bank = UndoSlabBank::with_source(2, 64 * 1024, source_dyn.clone())
        .expect("bank with shared source must construct");
    let graveyard = GraveyardIndex::with_source(source_dyn);

    // Primary ordered table representing the hot B-link leaf cells.
    let mut primary: BTreeMap<Vec<u8>, (u64, Vec<u8>)> = BTreeMap::new();
    for i in 0..TOTAL_ROWS {
        primary.insert(
            format_key(i),
            (INSERT_TS, expected_row_bytes(u64::from(i), 1, 24)),
        );
    }
    assert_eq!(primary.len(), TOTAL_ROWS as usize);
    assert!(!graveyard.needs_graveyard(INSERT_TS));
    assert_eq!(graveyard.graveyard_max_ts(), 0);

    // Open S_old at INSERT_TS = 10.
    let s_old = INSERT_TS;

    // Delete 45,000 rows (all rows where i % 10 != 0), moving tombstones to GraveyardIndex
    // and physically removing them from the hot primary table.
    let mut deleted_count = 0usize;
    {
        let mut worker = bank.acquire_worker(0).expect("acquire worker 0");
        for i in 0..TOTAL_ROWS {
            if i % 10 != 0 {
                let key = format_key(i);
                let (created_ts, old_val) = primary.remove(&key).expect("row exists in primary");
                let prev_handle = worker
                    .append(created_ts, VersionHandle::NONE, 0, &old_val)
                    .expect("append pre-delete undo record");
                graveyard
                    .move_tombstone_to_graveyard(&key, DELETE_TS, prev_handle)
                    .expect("move tombstone to graveyard");
                deleted_count += 1;
            }
        }
    }

    assert_eq!(deleted_count, 45_000);
    assert_eq!(primary.len(), 5_000);
    assert_eq!(graveyard.tombstone_count(), 45_000);
    assert_eq!(graveyard.key_count(), 45_000);
    assert_eq!(graveyard.graveyard_max_ts(), DELETE_TS);
    assert!(graveyard.allocated_bytes() > 0);

    // S_new opens at DELETE_TS (and S_newer at DELETE_TS + 5): both skip Graveyard completely.
    for &s_new in &[DELETE_TS, DELETE_TS + 5] {
        assert!(
            !graveyard.needs_graveyard(s_new),
            "S_new ({s_new}) must skip Graveyard with 1 atomic load"
        );
        assert!(
            graveyard.lookup_as_of(&format_key(1), s_new).is_none(),
            "S_new must see None on deleted key"
        );
        let gy_scan = graveyard
            .scan_as_of(.., s_new)
            .expect("fast-path scan_as_of must succeed");
        assert!(gy_scan.is_empty(), "S_new must scan 0 graveyard rows");
        // Hot primary scan sees exact 5,000 surviving rows without touching Graveyard.
        let visible_new: Vec<u32> = primary
            .iter()
            .filter(|(_, (ts, _))| *ts <= s_new)
            .enumerate()
            .map(|(idx, (k, (_, v)))| {
                let expected_i = (idx as u32) * 10;
                assert_eq!(k.as_slice(), format_key(expected_i).as_slice());
                assert_eq!(
                    v.as_slice(),
                    expected_row_bytes(u64::from(expected_i), 1, 24).as_slice()
                );
                expected_i
            })
            .collect();
        assert_eq!(visible_new.len(), 5_000);
    }

    // S_old (snap_ts = 10) MUST consult Graveyard and see all 50,000 rows identically.
    assert!(graveyard.needs_graveyard(s_old));

    // Point lookups on both surviving and deleted rows under S_old.
    for &sample_i in &[0u32, 1, 7, 10, 12_345, 49_990, 49_999] {
        let key = format_key(sample_i);
        let expected = expected_row_bytes(u64::from(sample_i), 1, 24);
        if let Some((_, val)) = primary.get(&key) {
            assert_eq!(sample_i % 10, 0);
            assert_eq!(val.as_slice(), expected.as_slice());
        } else {
            assert_ne!(sample_i % 10, 0);
            let entry = graveyard
                .lookup_as_of(&key, s_old)
                .expect("deleted row must be visible to S_old in Graveyard");
            assert_eq!(entry.delete_ts, DELETE_TS);
            let delta = bank
                .resolve_as_of(entry.prev_handle, s_old)
                .expect("undo lookup must succeed")
                .expect("pre-delete version must be visible");
            assert_eq!(delta.commit_ts, INSERT_TS);
            assert!(delta.payload.eq_bytes(&expected));
        }
    }

    // Ordered range merge under S_old: primary + Graveyard == exact 50,000 rows in order.
    let gy_all = graveyard
        .scan_as_of(.., s_old)
        .expect("S_old full graveyard scan must succeed");
    assert_eq!(gy_all.len(), 45_000);

    let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = primary
        .iter()
        .map(|(k, (_, v))| (k.clone(), v.clone()))
        .collect();
    for (k, entry) in &gy_all {
        let delta = bank
            .resolve_as_of(entry.prev_handle, s_old)
            .expect("resolve undo delta")
            .expect("delta visible to S_old");
        let prev = merged.insert(k.clone(), delta.payload.to_vec().expect("to_vec"));
        assert!(prev.is_none(), "primary and graveyard must be disjoint");
    }
    assert_eq!(merged.len(), TOTAL_ROWS as usize);
    for (idx, (k, v)) in merged.iter().enumerate() {
        assert_eq!(k.as_slice(), format_key(idx as u32).as_slice());
        assert_eq!(
            v.as_slice(),
            expected_row_bytes(idx as u64, 1, 24).as_slice()
        );
    }

    // Bounded sub-range scan on Graveyard: keys [1000..2000) has 900 deleted rows.
    let lo = format_key(1_000);
    let hi = format_key(2_000);
    let sub_range = graveyard
        .scan_as_of(lo.as_slice()..hi.as_slice(), s_old)
        .expect("sub-range scan must succeed");
    assert_eq!(sub_range.len(), 900);
    assert_eq!(sub_range[0].0, format_key(1_001));
    assert_eq!(sub_range[899].0, format_key(1_999));

    // Zero-allocation visitor scan matches exact count.
    let mut visited = 0usize;
    let visit_count = graveyard
        .visit_as_of(lo.as_slice()..hi.as_slice(), s_old, |key, entry| {
            assert_eq!(key, sub_range[visited].0.as_slice());
            assert_eq!(entry, sub_range[visited].1);
            visited += 1;
            Ok(())
        })
        .expect("visit_as_of must succeed");
    assert_eq!(visit_count, 900);
    assert_eq!(visited, 900);

    // Pruning while S_old is still open (low_watermark = 10) must retain all 45k tombstones.
    let keep_stats = graveyard.prune_below(s_old);
    assert_eq!(keep_stats.tombstones_pruned, 0);
    assert_eq!(keep_stats.keys_pruned, 0);
    assert_eq!(keep_stats.bytes_reclaimed, 0);
    assert_eq!(graveyard.tombstone_count(), 45_000);
    assert_eq!(graveyard.graveyard_max_ts(), DELETE_TS);

    // Close S_old: low_watermark advances to DELETE_TS -> Graveyard drops to 0 bytes!
    let prune_stats = graveyard.prune_below(DELETE_TS);
    assert_eq!(prune_stats.tombstones_pruned, 45_000);
    assert_eq!(prune_stats.keys_pruned, 45_000);
    assert!(prune_stats.bytes_reclaimed > 0);
    assert!(graveyard.is_empty());
    assert_eq!(graveyard.tombstone_count(), 0);
    assert_eq!(graveyard.key_count(), 0);
    assert_eq!(graveyard.allocated_bytes(), 0);
    assert_eq!(graveyard.graveyard_max_ts(), 0);
    assert!(!graveyard.needs_graveyard(0));
    assert!(!graveyard.needs_graveyard(s_old));

    // Reclaim UndoSlabBank segments as well -> shared Source returns to exact 0 bytes.
    let bank_reclaim = bank.reclaim(DELETE_TS);
    assert!(bank_reclaim.segments_reclaimed > 0);
    assert_eq!(bank.allocated_bytes(), 0);
    assert_eq!(source.held(), 0);
}

/// S1.3.3: Corruption and boundary checks:
/// Out-of-range VersionHandle, worker >= 4096, segment >= 2^20, truncated/misaligned undo
/// record, dangling reclaimed handle, cycles, non-monotonic chains, and invalid inputs all
/// return typed errors and never panic or produce dangling handles.
#[test]
fn s1_3_3_corruption_and_boundary_checks_return_typed_errors() {
    // 1. VersionHandle packing/unpacking boundaries.
    assert!(VersionHandle::NONE.is_none());
    assert!(!VersionHandle::NONE.is_some());
    assert_eq!(VersionHandle::NONE.to_raw(), 0);
    assert_eq!(VersionHandle::NONE.unpack(), None);

    assert!(matches!(
        VersionHandle::pack(0, 0, 0),
        Err(LimboError::InvalidArgument(_))
    ));
    let min_valid = VersionHandle::pack(0, 0, 1).expect("(0, 0, 1) must pack");
    assert!(min_valid.is_some());
    assert_eq!(min_valid.unpack(), Some((0, 0, 1)));

    let max_valid = VersionHandle::pack(4095, (1 << 20) - 1, u32::MAX)
        .expect("max 12b worker, 20b segment, 32b offset must pack");
    assert_eq!(
        max_valid.unpack(),
        Some((4095, (1 << 20) - 1, u32::MAX as usize))
    );

    assert!(matches!(
        VersionHandle::pack(4096, 0, 8),
        Err(LimboError::IntegerOverflow)
    ));
    assert!(matches!(
        VersionHandle::pack(u16::MAX, 0, 8),
        Err(LimboError::IntegerOverflow)
    ));
    assert!(matches!(
        VersionHandle::pack(0, 1 << 20, 8),
        Err(LimboError::IntegerOverflow)
    ));
    assert!(matches!(
        VersionHandle::pack(0, u32::MAX, 8),
        Err(LimboError::IntegerOverflow)
    ));

    // 2. Bank construction & append boundary rejections.
    assert!(matches!(
        UndoSlabBank::new(0, 64 * 1024),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        UndoSlabBank::new(4097, 64 * 1024),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        UndoSlabBank::with_config(UndoSlabConfig {
            worker_count: 1,
            segment_bytes: SEGMENT_HEADER_BYTES + RECORD_HEADER_BYTES - 1,
            budget_bytes: 64 * 1024,
        }),
        Err(LimboError::InvalidArgument(_))
    ));

    let mut bank = UndoSlabBank::with_config(UndoSlabConfig {
        worker_count: 2,
        segment_bytes: 4096,
        budget_bytes: 256 * 1024,
    })
    .expect("valid bank");

    assert!(matches!(
        bank.append(2, 1, VersionHandle::NONE, 0, b"bad worker"),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        bank.append(0, 1, VersionHandle::NONE, 0x04, b"bad flag bit"),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        bank.append(0, 1, VersionHandle::NONE, 0xFF, b"all flags"),
        Err(LimboError::InvalidArgument(_))
    ));

    // 3. Valid record + corrupt/truncated/misaligned handle lookups.
    let payload = b"0123456789abcdef0123456789abcdef";
    let h1 = bank
        .append(0, 10, VersionHandle::NONE, 0, payload)
        .expect("append valid record");
    let (w, s, off) = h1.unpack().expect("valid handle unpacks");
    assert_eq!((w, s, off), (0, 0, SEGMENT_HEADER_BYTES));

    // NONE handle on get() -> Corrupt.
    assert!(matches!(
        bank.get(VersionHandle::NONE),
        Err(LimboError::Corrupt(_))
    ));
    // Out-of-range worker (worker >= worker_count and worker = 4095).
    for &bad_worker in &[2u16, 4095] {
        let bad_h = VersionHandle::pack(bad_worker, 0, SEGMENT_HEADER_BYTES as u32).unwrap();
        assert!(matches!(bank.get(bad_h), Err(LimboError::Corrupt(_))));
    }
    // Unallocated / out-of-range segment.
    for &bad_seg in &[1u32, 100, (1 << 20) - 1] {
        let bad_h = VersionHandle::pack(0, bad_seg, SEGMENT_HEADER_BYTES as u32).unwrap();
        assert!(matches!(bank.get(bad_h), Err(LimboError::Corrupt(_))));
    }
    // Offset inside segment header (< SEGMENT_HEADER_BYTES).
    for &bad_off in &[1u32, 4, (SEGMENT_HEADER_BYTES - 1) as u32] {
        let bad_h = VersionHandle::pack(0, 0, bad_off).unwrap();
        assert!(matches!(bank.get(bad_h), Err(LimboError::Corrupt(_))));
    }
    // Misaligned offset inside the record's payload (caught by magic/header_tag).
    let mid_payload_off = (SEGMENT_HEADER_BYTES + RECORD_HEADER_BYTES + 4) as u32;
    let misaligned_h = VersionHandle::pack(0, 0, mid_payload_off).unwrap();
    assert!(matches!(
        bank.get(misaligned_h),
        Err(LimboError::Corrupt(_))
    ));
    // Truncated record header near committed_len.
    let committed = SEGMENT_HEADER_BYTES + RECORD_HEADER_BYTES + payload.len();
    let truncated_h = VersionHandle::pack(0, 0, (committed - 8) as u32).unwrap();
    assert!(matches!(bank.get(truncated_h), Err(LimboError::Corrupt(_))));
    // Offset past segment end / u32::MAX.
    let far_h = VersionHandle::pack(0, 0, u32::MAX).unwrap();
    assert!(matches!(bank.get(far_h), Err(LimboError::Corrupt(_))));

    // 4. Chain walk catches self-loop cycles, non-monotonic timestamps, and dangling prev.
    let self_loop_offset = committed as u32;
    let self_handle_guess = VersionHandle::pack(0, 0, self_loop_offset).unwrap();
    let self_loop = bank
        .append(0, 20, self_handle_guess, 0, b"loop")
        .expect("append self-referencing record");
    assert_eq!(self_loop, self_handle_guess);
    assert!(matches!(
        bank.resolve_as_of(self_loop, 5),
        Err(LimboError::Corrupt(_))
    ));
    assert!(matches!(
        bank.validate_chain(self_loop),
        Err(LimboError::Corrupt(_))
    ));

    // Non-monotonic timestamp chain: newer record claims ts=5 while prev has ts=10.
    let inverted = bank
        .append(0, 5, h1, 0, b"inverted")
        .expect("append inverted ts record");
    assert!(matches!(
        bank.resolve_as_of(inverted, 1),
        Err(LimboError::Corrupt(_))
    ));
    assert!(matches!(
        bank.validate_chain(inverted),
        Err(LimboError::Corrupt(_))
    ));

    // Dangling prev inside a chain.
    let dangling_prev = VersionHandle::pack(0, 999, SEGMENT_HEADER_BYTES as u32).unwrap();
    let broken_chain = bank
        .append(0, 30, dangling_prev, 0, b"dangling")
        .expect("append record with dangling prev");
    assert!(matches!(
        bank.resolve_as_of(broken_chain, 10),
        Err(LimboError::Corrupt(_))
    ));

    // Compaction with any corrupt head must refuse cleanly WITHOUT corrupting valid heads.
    let valid_head = bank
        .append(1, 15, VersionHandle::NONE, 0, b"intact")
        .expect("append valid record on worker 1");
    let mut mixed_heads = [valid_head, broken_chain];
    assert!(matches!(
        bank.compact_for_snapshots(&[15], &mut mixed_heads),
        Err(LimboError::Corrupt(_))
    ));
    assert_eq!(mixed_heads[0], valid_head);
    let still_intact = bank
        .resolve_as_of(valid_head, 15)
        .expect("valid head must stay readable after failed compaction")
        .expect("record must still exist");
    assert!(still_intact.payload.eq_bytes(b"intact"));

    // 5. Reclaimed handle returns typed Corrupt error (never panics, never stale bytes).
    bank.reclaim(u64::MAX);
    assert!(matches!(bank.get(h1), Err(LimboError::Corrupt(_))));
    assert!(matches!(bank.get(valid_head), Err(LimboError::Corrupt(_))));

    // 6. Graveyard boundary: delete_ts == 0 and inverted scan ranges must refuse cleanly.
    let graveyard = GraveyardIndex::new(64 * 1024);
    assert!(matches!(
        graveyard.move_tombstone_to_graveyard(b"k", 0, VersionHandle::NONE),
        Err(LimboError::InvalidArgument(_))
    ));
    graveyard
        .move_tombstone_to_graveyard(b"m", 10, VersionHandle::NONE)
        .unwrap();
    assert!(matches!(
        graveyard.scan_as_of(b"z".as_slice()..b"a".as_slice(), 1),
        Err(LimboError::InvalidArgument(_))
    ));
    let empty_open = graveyard
        .scan_as_of(
            (
                std::ops::Bound::Excluded(b"m".as_slice()),
                std::ops::Bound::Excluded(b"m".as_slice()),
            ),
            1,
        )
        .expect("empty open interval (m, m) must not panic");
    assert!(empty_open.is_empty());
}

/// S1.3.4: Large-row 512 KiB overflow versioning across 10 concurrent snapshots with exact
/// byte-for-byte integrity and strict `LimboError::MemoryBudget` enforcement.
#[test]
fn s1_3_4_large_512kib_overflow_versioning_concurrent_snapshots_and_budget() {
    const PAYLOAD_BYTES: usize = 512 * 1024;
    const SNAPSHOTS: usize = 10;

    let per_overflow_seg = (SEGMENT_HEADER_BYTES + RECORD_HEADER_BYTES + PAYLOAD_BYTES) as u64;
    let exact_budget = per_overflow_seg * (SNAPSHOTS as u64);

    let source = Arc::new(Capped::new(exact_budget));
    let source_dyn: Arc<dyn Source> = source.clone();

    // Small base segment size (4 KiB) forces every 512 KiB row onto exact-fit overflow segments.
    let mut bank =
        UndoSlabBank::with_source(4, 4096, source_dyn).expect("bank with exact overflow budget");

    let mut head = VersionHandle::NONE;
    for v in 1u64..=(SNAPSHOTS as u64) {
        let row = expected_row_bytes(777, v, PAYLOAD_BYTES);
        let worker = (v % 4) as u16;
        head = bank
            .append(worker, v, head, 0, &row)
            .expect("10 overflow versions must fit exact budget");
    }

    assert_eq!(bank.live_segments(), SNAPSHOTS);
    assert_eq!(bank.live_records(), SNAPSHOTS as u64);
    assert_eq!(bank.allocated_bytes(), exact_budget);
    assert_eq!(source.held(), exact_budget);

    // 11th 512 KiB version MUST fail cleanly with LimboError::MemoryBudget and mutate nothing.
    let eleventh = expected_row_bytes(777, 11, PAYLOAD_BYTES);
    let refused = bank.append(0, 11, head, 0, &eleventh);
    match refused {
        Err(LimboError::MemoryBudget(full)) => {
            assert_eq!(full.asked, per_overflow_seg);
            assert_eq!(full.held, exact_budget);
            assert_eq!(full.limit, exact_budget);
        }
        other => panic!("expected LimboError::MemoryBudget, got {other:?}"),
    }
    assert_eq!(bank.live_segments(), SNAPSHOTS);
    assert_eq!(bank.allocated_bytes(), exact_budget);
    assert_eq!(source.held(), exact_budget);

    // 10 concurrent snapshot reader threads verify exact 512 KiB byte-for-byte integrity.
    let bank_ref = &bank;
    let barrier = Barrier::new(SNAPSHOTS);
    let barrier_ref = &barrier;
    std::thread::scope(|scope| {
        for snap_ts in 1u64..=(SNAPSHOTS as u64) {
            scope.spawn(move || {
                let expected = expected_row_bytes(777, snap_ts, PAYLOAD_BYTES);
                barrier_ref.wait();
                for _ in 0..8 {
                    let delta = bank_ref
                        .resolve_as_of(head, snap_ts)
                        .expect("concurrent 512 KiB read must succeed")
                        .expect("snapshot version must exist");
                    assert_eq!(delta.commit_ts, snap_ts);
                    // Overflow segments are published immutable Sealed slices (0 copies!).
                    let slice = delta
                        .payload
                        .as_slice()
                        .expect("overflow segment must expose zero-copy Sealed &[u8]");
                    assert_eq!(slice.len(), PAYLOAD_BYTES);
                    assert_eq!(slice, expected.as_slice());
                }
            });
        }
    });

    // Tight-budget compaction refusal must preserve all 10 heads & bytes with zero leaks.
    let mut full_heads = [head];
    assert!(matches!(
        bank.compact_for_snapshots(&[1, 5, 10], &mut full_heads),
        Err(LimboError::MemoryBudget(_))
    ));
    assert_eq!(full_heads[0], head);
    assert_eq!(bank.allocated_bytes(), exact_budget);
    assert_eq!(source.held(), exact_budget);
    assert_eq!(bank.validate_chain(head).unwrap(), SNAPSHOTS);

    // Full reclaim drops all 10 overflow segments and restores source budget to 0 bytes.
    let stats = bank.reclaim(SNAPSHOTS as u64);
    assert_eq!(stats.segments_reclaimed, SNAPSHOTS);
    assert_eq!(stats.bytes_reclaimed, exact_budget);
    assert_eq!(bank.allocated_bytes(), 0);
    assert_eq!(source.held(), 0);
}

/// Concurrent multi-worker active-segment appends while concurrent reader threads read earlier
/// offsets from the SAME active segment, plus structural single-writer `Busy` enforcement.
#[test]
fn concurrent_active_segment_appends_and_reads_plus_worker_busy() {
    const WORKERS: usize = 4;
    const RECORDS_PER_WORKER: usize = 512;
    const PAYLOAD_LEN: usize = 48;

    let bank = UndoSlabBank::with_config(UndoSlabConfig {
        worker_count: WORKERS,
        // 8 KiB active segments hold ~100 records each, exercising both intra-segment concurrent
        // appends+reads AND segment rollover!
        segment_bytes: 8192,
        budget_bytes: 16 * 1024 * 1024,
    })
    .expect("construct concurrent bank");

    // Structural single-writer exclusion on the same worker lane (no mutex, no prose rule).
    {
        let _held = bank.acquire_worker(0).expect("first acquire succeeds");
        assert!(matches!(bank.acquire_worker(0), Err(LimboError::Busy)));
        assert!(matches!(
            bank.append(0, 1, VersionHandle::NONE, 0, b"contended"),
            Err(LimboError::Busy)
        ));
    }
    // Re-acquiring after drop succeeds immediately.
    let _reacquired = bank.acquire_worker(0).expect("re-acquire after drop");
    drop(_reacquired);

    // Per-worker published head handles shared lock-free with concurrent readers.
    let published_heads: Vec<AtomicU64> = (0..WORKERS).map(|_| AtomicU64::new(0)).collect();
    let finished_writers = AtomicU64::new(0);
    let bank_ref = &bank;
    let heads_ref = &published_heads;
    let done_ref = &finished_writers;

    std::thread::scope(|scope| {
        for (w, head_slot) in heads_ref.iter().enumerate() {
            scope.spawn(move || {
                let mut writer = bank_ref.acquire_worker(w as u16).expect("acquire lane");
                let mut prev = VersionHandle::NONE;
                for step in 1u64..=(RECORDS_PER_WORKER as u64) {
                    let payload = expected_row_bytes(w as u64, step, PAYLOAD_LEN);
                    let handle = writer
                        .append(step, prev, 0, &payload)
                        .expect("concurrent worker append");
                    head_slot.store(handle.to_raw(), Ordering::Release);
                    prev = handle;
                }
                done_ref.fetch_add(1, Ordering::Release);
            });
        }

        // Concurrent readers continuously read from active segments while writers append.
        for (r, head_slot) in heads_ref.iter().enumerate() {
            scope.spawn(move || {
                let mut verified_reads = 0usize;
                loop {
                    let raw = head_slot.load(Ordering::Acquire);
                    if raw != 0 {
                        let head = VersionHandle::from_raw(raw);
                        let delta = bank_ref
                            .get(head)
                            .expect("published active handle must decode cleanly");
                        let ts = delta.commit_ts;
                        let expected = expected_row_bytes(r as u64, ts, PAYLOAD_LEN);
                        assert!(
                            delta.payload.eq_bytes(&expected),
                            "torn read detected on worker {r} ts={ts}"
                        );
                        // Also walk back one link if present.
                        if delta.prev.is_some() {
                            let prev_delta = bank_ref
                                .get(delta.prev)
                                .expect("previous link in active segment must decode cleanly");
                            assert_eq!(prev_delta.commit_ts, ts - 1);
                            let expected_prev = expected_row_bytes(r as u64, ts - 1, PAYLOAD_LEN);
                            assert!(prev_delta.payload.eq_bytes(&expected_prev));
                        }
                        verified_reads += 1;
                    }
                    if done_ref.load(Ordering::Acquire) == WORKERS as u64 && verified_reads > 0 {
                        break;
                    }
                    std::thread::yield_now();
                }
            });
        }
    });

    // Final exhaustive chain verification across all 4 workers.
    for (w, head_slot) in published_heads.iter().enumerate() {
        let head = VersionHandle::from_raw(head_slot.load(Ordering::Acquire));
        assert_eq!(
            bank.validate_chain(head)
                .expect("final chain must validate cleanly"),
            RECORDS_PER_WORKER
        );
        for &snap in &[1u64, 128, 256, 512] {
            let delta = bank
                .resolve_as_of(head, snap)
                .expect("resolve")
                .expect("exists");
            assert_eq!(delta.commit_ts, snap);
            assert!(delta
                .payload
                .eq_bytes(&expected_row_bytes(w as u64, snap, PAYLOAD_LEN)));
        }
    }
}

/// Proves Steam compaction bounds undo memory to O(rows_touched * open_snapshots), NOT
/// O(total_updates), and verifies O(1) segment reclamation respects segment min/max timestamps.
#[test]
fn steam_compaction_memory_scales_with_snapshots_not_total_updates() {
    fn run_workload(updates_per_key: u64) -> (u64, u64) {
        const KEYS: usize = 20;
        const PAYLOAD_LEN: usize = 64;
        let mut bank = UndoSlabBank::with_config(UndoSlabConfig {
            worker_count: 2,
            segment_bytes: 4096,
            budget_bytes: 32 * 1024 * 1024,
        })
        .expect("bank");

        let mut heads = [VersionHandle::NONE; KEYS];
        let mut ts = 0u64;
        for round in 1..=updates_per_key {
            for (k, head) in heads.iter_mut().enumerate() {
                ts += 1;
                let payload = expected_row_bytes(k as u64, round, PAYLOAD_LEN);
                *head = bank
                    .append((k % 2) as u16, ts, *head, 0, &payload)
                    .expect("append");
            }
        }

        // Pin exactly 2 snapshots (at 25% and 75% of the update history).
        let snap_a = (updates_per_key / 4) * (KEYS as u64);
        let snap_b = ((updates_per_key * 3) / 4) * (KEYS as u64);
        let stats = bank
            .compact_for_snapshots(&[snap_a, snap_b], &mut heads)
            .expect("compact");
        assert_eq!(stats.records_kept, (KEYS * 2) as u64);
        assert_eq!(bank.live_records(), (KEYS * 2) as u64);

        // Verify exact historical bytes for every key at both snapshots.
        for (k, &head) in heads.iter().enumerate() {
            let da = bank.resolve_as_of(head, snap_a).unwrap().unwrap();
            assert!(da.payload.eq_bytes(&expected_row_bytes(
                k as u64,
                updates_per_key / 4,
                PAYLOAD_LEN
            )));
            let db = bank.resolve_as_of(head, snap_b).unwrap().unwrap();
            assert!(db.payload.eq_bytes(&expected_row_bytes(
                k as u64,
                (updates_per_key * 3) / 4,
                PAYLOAD_LEN
            )));
        }

        (bank.live_records(), bank.allocated_bytes())
    }

    let (records_100, bytes_100) = run_workload(100);
    let (records_1000, bytes_1000) = run_workload(1_000);
    assert_eq!(records_100, 40);
    assert_eq!(records_1000, 40);
    // 10x more updates produces IDENTICAL compacted memory footprint!
    assert_eq!(bytes_100, bytes_1000);

    // Also verify O(1) segment reclamation inspects segment min/max timestamps accurately.
    let mut bank = UndoSlabBank::with_config(UndoSlabConfig {
        worker_count: 1,
        segment_bytes: SEGMENT_HEADER_BYTES + (RECORD_HEADER_BYTES + 32) * 2,
        budget_bytes: 1024 * 1024,
    })
    .expect("bank");

    let mut head = VersionHandle::NONE;
    for ts in 1u64..=6 {
        head = bank
            .append(0, ts, head, 0, &expected_row_bytes(1, ts, 32))
            .unwrap();
    }
    // 6 records across 3 segments: seg 0 = [1, 2], seg 1 = [3, 4], seg 2 = [5, 6].
    let m0 = bank.segment_meta(0, 0).expect("seg 0");
    let m1 = bank.segment_meta(0, 1).expect("seg 1");
    let m2 = bank.segment_meta(0, 2).expect("seg 2");
    assert_eq!(
        (m0.min_commit_ts, m0.max_commit_ts, m0.record_count),
        (1, 2, 2)
    );
    assert_eq!(
        (m1.min_commit_ts, m1.max_commit_ts, m1.record_count),
        (3, 4, 2)
    );
    assert_eq!(
        (m2.min_commit_ts, m2.max_commit_ts, m2.record_count),
        (5, 6, 2)
    );
    assert!(m0.is_sealed);
    assert!(m1.is_sealed);
    assert!(!m2.is_sealed);

    // Reclaiming at low_watermark = 3 drops ONLY seg 0 (max_ts = 2 <= 3), keeping seg 1 & seg 2.
    let r1 = bank.reclaim(3);
    assert_eq!(r1.segments_reclaimed, 1);
    assert_eq!(r1.records_reclaimed, 2);
    assert!(bank.segment_meta(0, 0).is_none());
    assert!(bank.segment_meta(0, 1).is_some());
    assert!(bank.segment_meta(0, 2).is_some());

    // Reclaiming at low_watermark = 6 drops both remaining segments (including active seg 2) -> 0 B.
    let r2 = bank.reclaim(6);
    assert_eq!(r2.segments_reclaimed, 2);
    assert_eq!(bank.allocated_bytes(), 0);
    assert_eq!(bank.live_segments(), 0);
}

/// Tests GraveyardIndex delete -> re-insert -> delete-again multi-tombstone lifecycle,
/// budget refusal without partial state mutation, handle rewriting across compaction, and
/// zero-leak `Drop` cleanup on a shared `Source`.
#[test]
fn graveyard_multi_delete_reinsert_lifecycle_budget_and_drop_cleanup() {
    let source = Arc::new(Capped::new(1024 * 1024));
    let source_dyn: Arc<dyn Source> = source.clone();

    {
        let mut bank = UndoSlabBank::with_source(1, 4096, source_dyn.clone()).unwrap();
        let graveyard = GraveyardIndex::with_source(source_dyn.clone());

        // Key "alpha": inserted v1 @ ts=1, deleted @ ts=2, re-inserted v3 @ ts=3, deleted @ ts=4.
        let h_v1 = bank
            .append(0, 1, VersionHandle::NONE, 0, b"v1-alpha")
            .unwrap();
        graveyard
            .move_tombstone_to_graveyard(b"alpha", 2, h_v1)
            .unwrap();
        let h_v3 = bank
            .append(0, 3, VersionHandle::NONE, 0, b"v3-alpha")
            .unwrap();
        graveyard
            .move_tombstone_to_graveyard(b"alpha", 4, h_v3)
            .unwrap();

        // Idempotent re-move at same delete_ts does not duplicate entries.
        graveyard
            .move_tombstone_to_graveyard(b"alpha", 4, h_v3)
            .unwrap();
        assert_eq!(graveyard.key_count(), 1);
        assert_eq!(graveyard.tombstone_count(), 2);
        assert_eq!(graveyard.graveyard_max_ts(), 4);

        // Snapshot 1 sees tombstone delete_ts=2 -> resolves to v1-alpha.
        let e1 = graveyard.lookup_as_of(b"alpha", 1).expect("ts=1 visible");
        assert_eq!(e1.delete_ts, 2);
        assert!(bank
            .resolve_as_of(e1.prev_handle, 1)
            .unwrap()
            .unwrap()
            .payload
            .eq_bytes(b"v1-alpha"));

        // Snapshot 2: deleted at ts=2, re-inserted at ts=3 -> graveyard returns delete_ts=4
        // whose prev_handle has commit_ts=3 > 2, so resolve_as_of returns None (absent at ts=2).
        let e2 = graveyard
            .lookup_as_of(b"alpha", 2)
            .expect("ts=2 checks next");
        assert_eq!(e2.delete_ts, 4);
        assert!(bank.resolve_as_of(e2.prev_handle, 2).unwrap().is_none());

        // Snapshot 3 sees tombstone delete_ts=4 -> resolves to v3-alpha.
        let e3 = graveyard.lookup_as_of(b"alpha", 3).expect("ts=3 visible");
        assert_eq!(e3.delete_ts, 4);
        assert!(bank
            .resolve_as_of(e3.prev_handle, 3)
            .unwrap()
            .unwrap()
            .payload
            .eq_bytes(b"v3-alpha"));

        // Snapshot 4 skips graveyard completely (needs_graveyard == false).
        assert!(!graveyard.needs_graveyard(4));
        assert!(graveyard.lookup_as_of(b"alpha", 4).is_none());

        // Partial prune at low_watermark = 2 removes ONLY delete_ts=2, preserving delete_ts=4.
        let p1 = graveyard.prune_below(2);
        assert_eq!(p1.tombstones_pruned, 1);
        assert_eq!(p1.keys_pruned, 0);
        assert_eq!(graveyard.tombstone_count(), 1);
        assert_eq!(graveyard.graveyard_max_ts(), 4);

        // Rewrite graveyard handles during Steam compaction -> zero dangling handles.
        let mut heads = [h_v3];
        bank.compact_for_snapshots(&[3], &mut heads).unwrap();
        let rewritten = graveyard
            .rewrite_handles(|h| {
                assert_eq!(h, h_v3);
                Ok(heads[0])
            })
            .unwrap();
        assert_eq!(rewritten, 1);
        let after_compact = graveyard.lookup_as_of(b"alpha", 3).unwrap();
        assert_eq!(after_compact.prev_handle, heads[0]);
        assert!(bank
            .resolve_as_of(after_compact.prev_handle, 3)
            .unwrap()
            .unwrap()
            .payload
            .eq_bytes(b"v3-alpha"));

        // Drop bank and graveyard WITHOUT explicit reclaim/prune: Source must still return to 0!
        assert!(source.held() > 0);
    }
    assert_eq!(
        source.held(),
        0,
        "dropping UndoSlabBank and GraveyardIndex must release 100% of Source bytes"
    );

    // Graveyard strict MemoryBudget enforcement.
    let tiny = GraveyardIndex::new(32);
    let big_key = vec![b'x'; 128];
    assert!(matches!(
        tiny.move_tombstone_to_graveyard(&big_key, 10, VersionHandle::NONE),
        Err(LimboError::MemoryBudget(_))
    ));
    assert!(tiny.is_empty());
    assert_eq!(tiny.graveyard_max_ts(), 0);
    assert_eq!(tiny.allocated_bytes(), 0);
}

/// Tests empty payloads and all valid flag combinations across both active and sealed segments.
#[test]
fn empty_payload_and_flags_round_trip() {
    let mut bank = UndoSlabBank::new(1, 1024 * 1024).unwrap();
    let h1 = bank
        .append(0, 1, VersionHandle::NONE, UNDO_FLAG_REMOVED, &[])
        .unwrap();
    let h2 = bank
        .append(0, 2, h1, UNDO_FLAG_REMOVED | UNDO_FLAG_DELTA, &[])
        .unwrap();
    let h3 = bank
        .append(0, 3, h2, UNDO_FLAG_DELTA, b"non-empty")
        .unwrap();

    let d1 = bank.get(h1).unwrap();
    assert!(d1.is_removed());
    assert!(!d1.is_delta());
    assert!(d1.payload.is_empty());
    assert!(d1.payload.eq_bytes(&[]));
    assert!(matches!(d1.payload, UndoPayload::Active(_)));

    let d2 = bank.get(h2).unwrap();
    assert!(d2.is_removed());
    assert!(d2.is_delta());
    assert!(d2.payload.is_empty());

    let mut heads = [h3];
    bank.compact_for_snapshots(&[1, 2, 3], &mut heads).unwrap();
    let c1 = bank.resolve_as_of(heads[0], 1).unwrap().unwrap();
    assert!(c1.is_removed());
    assert!(!c1.is_delta());
    assert_eq!(c1.payload.as_slice(), Some(&[][..]));

    let c2 = bank.resolve_as_of(heads[0], 2).unwrap().unwrap();
    assert!(c2.is_removed());
    assert!(c2.is_delta());
    assert_eq!(c2.payload.as_slice(), Some(&[][..]));

    let c3 = bank.resolve_as_of(heads[0], 3).unwrap().unwrap();
    assert!(!c3.is_removed());
    assert!(c3.is_delta());
    assert_eq!(c3.payload.as_slice(), Some(&b"non-empty"[..]));
}

/// Tests empty/pre-birth snapshot compaction to 0 bytes, `seal_active`, `UndoPayload` helpers
/// (`get`, `copy_to_slice`, `InvalidBlobSize`, `Active == Sealed`), and concurrent Graveyard
/// lookups/scans alongside moves and prunes.
#[test]
fn compaction_empty_snaps_payload_helpers_and_concurrent_graveyard() {
    let mut bank = UndoSlabBank::new(2, 1024 * 1024).unwrap();
    let h_active = {
        let mut w = bank.acquire_worker(0).unwrap();
        let h = w
            .append(10, VersionHandle::NONE, 0, b"payload-xyz")
            .unwrap();
        w.seal_active();
        assert!(bank.segment_meta(0, 0).unwrap().is_sealed);
        h
    };
    let active_delta = bank.get(h_active).unwrap();
    assert_eq!(active_delta.payload.get(0), Some(b'p'));
    assert_eq!(active_delta.payload.get(10), Some(b'z'));
    assert_eq!(active_delta.payload.get(11), None);

    let mut exact_buf = [0u8; 11];
    active_delta.payload.copy_to_slice(&mut exact_buf).unwrap();
    assert_eq!(&exact_buf, b"payload-xyz");
    let mut wrong_buf = [0u8; 4];
    assert!(matches!(
        active_delta.payload.copy_to_slice(&mut wrong_buf),
        Err(LimboError::InvalidBlobSize(11))
    ));

    // Compacting with a snapshot pinning ts=10 produces a Sealed payload equal to Active.
    let mut heads = [h_active];
    bank.compact_for_snapshots(&[10], &mut heads).unwrap();
    let sealed_delta = bank.get(heads[0]).unwrap();
    assert_eq!(sealed_delta.payload, b"payload-xyz".as_slice());

    // Compacting with pre-birth snapshot ts=5 (before ts=10) clears head and drops to 0 bytes.
    let stats_pre = bank.compact_for_snapshots(&[5], &mut heads).unwrap();
    assert_eq!(heads[0], VersionHandle::NONE);
    assert_eq!(stats_pre.records_kept, 0);
    assert_eq!(stats_pre.records_dropped, 1);
    assert_eq!(bank.allocated_bytes(), 0);
    assert_eq!(bank.live_segments(), 0);

    // Compacting with empty open_snaps drops all segments to 0 bytes.
    let h2 = bank
        .append(1, 20, VersionHandle::NONE, 0, b"ephemeral")
        .unwrap();
    let mut heads2 = [h2];
    let stats_empty = bank.compact_for_snapshots(&[], &mut heads2).unwrap();
    assert_eq!(heads2[0], VersionHandle::NONE);
    assert_eq!(stats_empty.records_kept, 0);
    assert_eq!(bank.allocated_bytes(), 0);

    // Concurrent GraveyardIndex readers (fast-path & cold-path) alongside moves and prunes.
    let graveyard = GraveyardIndex::new(8 * 1024 * 1024);
    let gy_ref = &graveyard;
    let barrier = Barrier::new(4);
    let barrier_ref = &barrier;
    std::thread::scope(|scope| {
        scope.spawn(move || {
            barrier_ref.wait();
            for i in 0u32..500 {
                let k = format_key(i);
                let h = VersionHandle::pack(0, 0, (SEGMENT_HEADER_BYTES as u32) + i + 1).unwrap();
                gy_ref.move_tombstone_to_graveyard(&k, 20, h).unwrap();
            }
        });
        scope.spawn(move || {
            barrier_ref.wait();
            for i in 0u32..500 {
                let k = format_key(i);
                // Hot-path snapshot at ts=25 always skips Graveyard.
                assert!(!gy_ref.needs_graveyard(25));
                assert!(gy_ref.lookup_as_of(&k, 25).is_none());
            }
        });
        scope.spawn(move || {
            barrier_ref.wait();
            for i in 0u32..500 {
                let k = format_key(i);
                if let Some(entry) = gy_ref.lookup_as_of(&k, 10) {
                    assert_eq!(entry.delete_ts, 20);
                }
            }
        });
        scope.spawn(move || {
            barrier_ref.wait();
            for _ in 0..32 {
                // Pruning below ts=10 retains all delete_ts=20 tombstones safely.
                let pruned = gy_ref.prune_below(10);
                assert_eq!(pruned.tombstones_pruned, 0);
            }
        });
    });
    assert_eq!(graveyard.tombstone_count(), 500);
    assert_eq!(graveyard.graveyard_max_ts(), 20);
    let final_prune = graveyard.prune_below(20);
    assert_eq!(final_prune.tombstones_pruned, 500);
    assert_eq!(graveyard.allocated_bytes(), 0);
    assert_eq!(graveyard.graveyard_max_ts(), 0);
}
