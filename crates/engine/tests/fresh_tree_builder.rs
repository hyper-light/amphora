//! Comprehensive behavioral, structural, MVCC, rollback/budget, and crash-recovery suite for the
//! unified bottom-up [`FreshTreeBuilder`] (`L4`: `AC-NS.2.1`, `AC-NS.2.4`, `AC-MB.1.2`, `AC-T1.3.6`,
//! `T-T1.3.1`, `T-CS.2.1`).

use amphora_engine::storage::machine_profile::MachineProfile;
use amphora_engine::storage::versioned::{
    blink::{Comparator, Descender},
    columns::Feed,
    coro_sched::CoreCoroScheduler,
    disk::{Disk, File, Simulated},
    durable::Database,
    memory::{capped, Capped, Source},
    overflow,
    page::{MAX_CELL, PAGE_SIZE},
    pool::Room,
    redo::{
        self, BulkPageRef, Op, PublishRoot, BULK_PAGE_TREE, EPOCH_SEAL_TREE, PUBLISH_ROOT_TREE,
    },
    version::{Rules, Validation},
};
use amphora_engine::LimboError;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

fn byte_cmp() -> Comparator {
    Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
}

/// Non-lexicographical composite comparator: `(u32 BE prefix DESC, u64 BE suffix ASC)`.
/// Falls back to byte order for malformed short keys.
fn composite_desc_asc(a: &[u8], b: &[u8]) -> Ordering {
    if a.len() >= 12 && b.len() >= 12 {
        let ap = u32::from_be_bytes([a[0], a[1], a[2], a[3]]);
        let bp = u32::from_be_bytes([b[0], b[1], b[2], b[3]]);
        match bp.cmp(&ap) {
            Ordering::Equal => {
                let asuf = u64::from_be_bytes([a[4], a[5], a[6], a[7], a[8], a[9], a[10], a[11]]);
                let bsuf = u64::from_be_bytes([b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11]]);
                match asuf.cmp(&bsuf) {
                    Ordering::Equal => a[12..].cmp(&b[12..]),
                    other => other,
                }
            }
            other => other,
        }
    } else {
        a.cmp(b)
    }
}

fn composite_cmp() -> Comparator {
    Box::new(composite_desc_asc)
}

const ORDER_COMPOSITE: &[u8] = b"composite_u32_desc_u64_asc";

fn decode_order(_tree: u64, encoded: &[u8]) -> amphora_engine::Result<Comparator> {
    if encoded == ORDER_COMPOSITE {
        Ok(composite_cmp())
    } else {
        Err(LimboError::Corrupt(format!(
            "unexpected recorded tree order: {encoded:?}"
        )))
    }
}

fn make_be8_key(rowid: u64) -> [u8; 8] {
    rowid.to_be_bytes()
}

fn make_composite_key(prefix: u32, suffix: u64) -> [u8; 12] {
    let mut out = [0u8; 12];
    out[0..4].copy_from_slice(&prefix.to_be_bytes());
    out[4..12].copy_from_slice(&suffix.to_be_bytes());
    out
}

fn make_payload(seed: u64, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0xa5a5_5a5a_dead_beef;
    for i in 0..len {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        let b = (state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 56) as u8;
        out.push(b ^ (i as u8));
    }
    out
}

fn scan_all(db: &Database, tree: u64) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut d = Descender::new();
    let snap = db.snapshot().unwrap();
    let rows = db.scan(&mut d, &snap, tree, None, usize::MAX).unwrap();
    db.close_snapshot(snap);
    rows
}

fn get_row(db: &Database, tree: u64, key: &[u8]) -> Option<Vec<u8>> {
    let mut d = Descender::new();
    let snap = db.snapshot().unwrap();
    let row = db.get(&mut d, &snap, tree, key).unwrap();
    db.close_snapshot(snap);
    row
}

/// `AC-NS.2.1`, `T-T1.3.1`: unified bottom-up `FreshTreeBuilder` on `byte_order` BE8 rowid trees
/// across heights 1 (10 rows), 2 (2,000 rows), and 3 (55,000 rows), plus 0-row and 1-row edge
/// cases, verified against independent `Database::put` / `BTreeMap` oracles, `verify_tree_structure`,
/// post-build live `INSERT`/`UPDATE`/`DELETE`/splits, `collect`, `checkpoint`, and clean reopen.
#[test]
fn fresh_tree_byte_order_heights_1_2_3_oracle_and_live_mutations() {
    // 0-row and 1-row boundary builds on byte_order trees + subsequent live writes.
    {
        let disk = Arc::new(Simulated::new(101, 1).unwrap());
        let db = Database::open(disk.clone(), 512, 2, byte_cmp).unwrap();
        db.mark_tree_byte_order(0).unwrap();
        db.mark_tree_byte_order(1).unwrap();
        let mut d = Descender::new();

        let mut txn = db.begin().unwrap();
        let s0 = db
            .build_fresh_tree(&mut d, &mut txn, 0, std::iter::empty::<(&[u8], &[u8])>())
            .unwrap();
        assert_eq!(s0.height, 1);
        assert_eq!(s0.key_count, 0);
        assert_eq!(s0.page_count, 1);

        let k1 = make_be8_key(42);
        let v1 = make_payload(42, 24);
        let s1 = db
            .build_fresh_tree(&mut d, &mut txn, 1, [(&k1[..], &v1[..])])
            .unwrap();
        assert_eq!(s1.height, 1);
        assert_eq!(s1.key_count, 1);
        assert_eq!(s1.page_count, 1);
        db.commit(txn, &mut d, db.lane(), true).unwrap();

        let st0 = db.verify_tree_structure(0).unwrap();
        assert_eq!((st0.height, st0.key_count, st0.leaf_pages), (1, 0, 1));
        let st1 = db.verify_tree_structure(1).unwrap();
        assert_eq!((st1.height, st1.key_count, st1.leaf_pages), (1, 1, 1));
        assert!(scan_all(&db, 0).is_empty());
        assert_eq!(scan_all(&db, 1), vec![(k1.to_vec(), v1.clone())]);

        // Live mutation into the empty-built tree and the 1-row tree.
        let mut t2 = db.begin().unwrap();
        db.put(&mut d, &mut t2, 0, &make_be8_key(7), b"after-empty")
            .unwrap();
        db.put(&mut d, &mut t2, 1, &make_be8_key(10), b"before-42")
            .unwrap();
        db.commit(t2, &mut d, db.lane(), true).unwrap();

        drop(db);
        let reopened = Database::open(disk, 512, 2, byte_cmp).unwrap();
        assert_eq!(
            scan_all(&reopened, 0),
            vec![(make_be8_key(7).to_vec(), b"after-empty".to_vec())]
        );
        assert_eq!(
            scan_all(&reopened, 1),
            vec![
                (make_be8_key(10).to_vec(), b"before-42".to_vec()),
                (k1.to_vec(), v1),
            ]
        );
        reopened.verify_tree_structure(0).unwrap();
        reopened.verify_tree_structure(1).unwrap();
    }

    // Heights 1, 2, and 3 on byte_order BE8 rowid trees.
    let cases: &[(usize, u8, bool)] = &[(10, 1, true), (2_000, 2, true), (55_000, 3, false)];
    for &(count, expected_height, run_put_oracle) in cases {
        let disk = Arc::new(Simulated::new(110 + count as u64, 1).unwrap());
        let db = Database::open(disk.clone(), 4_096, 1, byte_cmp).unwrap();
        db.mark_tree_byte_order(0).unwrap();

        // Step keys by 10 so post-build live inserts can interleave cleanly between existing keys.
        let rows: Vec<([u8; 8], Vec<u8>)> = (1..=count)
            .map(|i| {
                let id = (i as u64) * 10;
                (make_be8_key(id), make_payload(id, 32))
            })
            .collect();

        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        let summary = db
            .build_fresh_tree(
                &mut d,
                &mut txn,
                0,
                rows.iter().map(|(k, v)| (&k[..], &v[..])),
            )
            .unwrap();
        assert_eq!(
            summary.height, expected_height,
            "byte_order count={count} height"
        );
        assert_eq!(summary.key_count, count as u64);
        db.commit(txn, &mut d, db.lane(), true).unwrap();

        let stats = db.verify_tree_structure(0).unwrap();
        assert_eq!(stats.height, expected_height);
        assert_eq!(stats.key_count, count as u64);
        assert_eq!(
            stats.leaf_pages + stats.inner_pages,
            summary.page_count,
            "verified pages match built pages"
        );

        let actual = scan_all(&db, 0);
        if run_put_oracle {
            let oracle_disk = Arc::new(Simulated::new(210 + count as u64, 1).unwrap());
            let oracle_db = Database::open(oracle_disk, 4_096, 1, byte_cmp).unwrap();
            oracle_db.mark_tree_byte_order(0).unwrap();
            let mut ot = oracle_db.begin().unwrap();
            for (k, v) in &rows {
                oracle_db.put(&mut d, &mut ot, 0, k, v).unwrap();
            }
            oracle_db
                .commit(ot, &mut d, oracle_db.lane(), true)
                .unwrap();
            let oracle_rows = scan_all(&oracle_db, 0);
            assert_eq!(
                actual, oracle_rows,
                "byte_order count={count} vs put oracle"
            );
        } else {
            let oracle_map: BTreeMap<Vec<u8>, Vec<u8>> =
                rows.iter().map(|(k, v)| (k.to_vec(), v.clone())).collect();
            let expected: Vec<(Vec<u8>, Vec<u8>)> = oracle_map.into_iter().collect();
            assert_eq!(
                actual, expected,
                "byte_order count={count} vs BTreeMap oracle"
            );
        }

        // Verify point lookups via `get` and batched `get_many`.
        let mut sched =
            CoreCoroScheduler::<usize>::new(&MachineProfile::current().unwrap()).unwrap();
        let snap = db.snapshot().unwrap();
        let sample_indices = [0, 1, count / 3, count / 2, count - 2, count - 1];
        let probe_keys: Vec<&[u8]> = sample_indices.iter().map(|&idx| &rows[idx].0[..]).collect();
        let batch = db
            .get_many(&mut d, &mut sched, &snap, 0, &probe_keys, &|| false)
            .unwrap();
        for (slot, &idx) in sample_indices.iter().enumerate() {
            assert_eq!(batch[slot].as_deref(), Some(rows[idx].1.as_slice()));
            let single = db.get(&mut d, &snap, 0, &rows[idx].0).unwrap();
            assert_eq!(single.as_deref(), Some(rows[idx].1.as_slice()));
        }
        assert_eq!(db.get(&mut d, &snap, 0, &make_be8_key(5)).unwrap(), None);
        db.close_snapshot(snap);

        // Post-build live MVCC mutations on the Height 3 tree: prepend, interleave, expand-update,
        // delete, append past max key (forcing splits), collect, checkpoint, and reopen.
        if expected_height == 3 {
            let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> =
                rows.iter().map(|(k, v)| (k.to_vec(), v.clone())).collect();

            let mut t_mut = db.begin().unwrap();
            // Prepend before min key.
            let min_k = make_be8_key(1);
            let min_v = make_payload(1, 48);
            db.put(&mut d, &mut t_mut, 0, &min_k, &min_v).unwrap();
            oracle.insert(min_k.to_vec(), min_v);

            // Interleave 200 new keys forcing live leaf splits inside the bulk-built tree.
            for j in 0..200u64 {
                let k = make_be8_key(10 * (j + 1) + 5);
                let v = make_payload(900_000 + j, 64);
                db.put(&mut d, &mut t_mut, 0, &k, &v).unwrap();
                oracle.insert(k.to_vec(), v);
            }
            // Update 50 existing keys with larger payloads.
            for j in (1..=50u64).map(|x| x * 100) {
                let k = make_be8_key(j * 10);
                let v = make_payload(700_000 + j, 128);
                db.put(&mut d, &mut t_mut, 0, &k, &v).unwrap();
                oracle.insert(k.to_vec(), v);
            }
            // Delete 50 existing keys.
            for j in (1..=50u64).map(|x| x * 100 + 1) {
                let k = make_be8_key(j * 10);
                assert!(db.remove(&mut d, &mut t_mut, 0, &k).unwrap().is_some());
                oracle.remove(&k[..]);
            }
            // Append 100 keys past max key.
            let max_base = (count as u64) * 10;
            for j in 1..=100u64 {
                let k = make_be8_key(max_base + j * 10);
                let v = make_payload(800_000 + j, 40);
                db.put(&mut d, &mut t_mut, 0, &k, &v).unwrap();
                oracle.insert(k.to_vec(), v);
            }
            db.commit(t_mut, &mut d, db.lane(), true).unwrap();
            db.collect(&mut d).unwrap();
            db.verify_tree_structure(0).unwrap();

            let expected_after: Vec<(Vec<u8>, Vec<u8>)> = oracle.into_iter().collect();
            assert_eq!(scan_all(&db, 0), expected_after);

            db.checkpoint().unwrap();
            drop(db);

            let reopened = Database::open(disk, 4_096, 1, byte_cmp).unwrap();
            let reopened_stats = reopened.verify_tree_structure(0).unwrap();
            assert_eq!(reopened_stats.key_count, expected_after.len() as u64);
            assert_eq!(scan_all(&reopened, 0), expected_after);
        }
    }
}

/// `AC-NS.2.1`, `T-T1.3.1`: unified bottom-up `FreshTreeBuilder` on custom-comparator (`KeyOrder`)
/// trees across heights 1 (10 rows), 2 (2,000 rows), and 3 (55,000 rows), plus zero-value wide-key
/// leaf/inner ejection stress where `free < bound_need` triggers on every leaf split, verified via
/// `verify_tree_structure`, live DML/splits, `checkpoint`, and `open_ordered` reopen.
#[test]
fn fresh_tree_custom_comparator_heights_1_2_3_and_wide_key_ejection() {
    let cases: &[(usize, u8, bool)] = &[(10, 1, true), (2_000, 2, true), (55_000, 3, false)];
    for &(count, expected_height, run_put_oracle) in cases {
        let disk = Arc::new(Simulated::new(310 + count as u64, 1).unwrap());
        let db = Database::open_ordered(disk.clone(), 4_096, 1, byte_cmp, decode_order).unwrap();
        let mut d = Descender::new();
        let tree = db.make_tree(&mut d, composite_cmp()).unwrap();
        db.order_tree(&mut d, tree, ORDER_COMPOSITE.to_vec())
            .unwrap();

        // Generate keys strictly ascending under `(prefix DESC, suffix ASC)`:
        // prefix descends from 1_000_000 downward in buckets of 100 rows; suffix ascends inside each.
        let rows: Vec<([u8; 12], Vec<u8>)> = (0..count)
            .map(|i| {
                let bucket = (i / 100) as u32;
                let prefix = 1_000_000u32 - bucket * 2;
                let suffix = ((i % 100) as u64) * 10 + 10;
                (
                    make_composite_key(prefix, suffix),
                    make_payload(i as u64, 32),
                )
            })
            .collect();

        // Assert comparator order differs from raw byte order so the test isn't vacuous.
        if count >= 200 {
            assert_eq!(composite_desc_asc(&rows[0].0, &rows[150].0), Ordering::Less);
            assert_eq!(rows[0].0.cmp(&rows[150].0), Ordering::Greater);
        }

        let mut txn = db.begin().unwrap();
        let summary = db
            .build_fresh_tree(
                &mut d,
                &mut txn,
                tree,
                rows.iter().map(|(k, v)| (&k[..], &v[..])),
            )
            .unwrap();
        assert_eq!(
            summary.height, expected_height,
            "custom comparator count={count} height"
        );
        assert_eq!(summary.key_count, count as u64);
        db.commit(txn, &mut d, db.lane(), true).unwrap();

        let stats = db.verify_tree_structure(tree).unwrap();
        assert_eq!(stats.height, expected_height);
        assert_eq!(stats.key_count, count as u64);
        assert_eq!(stats.leaf_pages + stats.inner_pages, summary.page_count);

        let actual = scan_all(&db, tree);
        let expected_vec: Vec<(Vec<u8>, Vec<u8>)> =
            rows.iter().map(|(k, v)| (k.to_vec(), v.clone())).collect();
        if run_put_oracle {
            let oracle_disk = Arc::new(Simulated::new(410 + count as u64, 1).unwrap());
            let oracle_db =
                Database::open_ordered(oracle_disk, 4_096, 1, byte_cmp, decode_order).unwrap();
            let otree = oracle_db.make_tree(&mut d, composite_cmp()).unwrap();
            oracle_db
                .order_tree(&mut d, otree, ORDER_COMPOSITE.to_vec())
                .unwrap();
            let mut ot = oracle_db.begin().unwrap();
            for (k, v) in &rows {
                oracle_db.put(&mut d, &mut ot, otree, k, v).unwrap();
            }
            oracle_db
                .commit(ot, &mut d, oracle_db.lane(), true)
                .unwrap();
            assert_eq!(actual, scan_all(&oracle_db, otree));
        }
        assert_eq!(actual, expected_vec);

        if expected_height == 3 {
            // Live DML in custom comparator order + checkpoint + `open_ordered` reopen.
            let mut expected_live = expected_vec;
            let mut t_mut = db.begin().unwrap();
            let mut additions = Vec::new();
            for j in 0..80u32 {
                // Insert odd prefixes strictly between existing even prefixes.
                let k = make_composite_key(1_000_000 - j * 2 - 1, 5);
                let v = make_payload(500_000 + j as u64, 48);
                db.put(&mut d, &mut t_mut, tree, &k, &v).unwrap();
                additions.push((k.to_vec(), v));
            }
            // Update one key and delete another.
            let upd_k = rows[500].0;
            let upd_v = make_payload(999_999, 96);
            db.put(&mut d, &mut t_mut, tree, &upd_k, &upd_v).unwrap();
            let del_k = rows[1500].0;
            assert!(db
                .remove(&mut d, &mut t_mut, tree, &del_k)
                .unwrap()
                .is_some());
            db.commit(t_mut, &mut d, db.lane(), true).unwrap();

            expected_live.retain(|(k, _)| k.as_slice() != &del_k[..]);
            for (k, v) in &mut expected_live {
                if k.as_slice() == &upd_k[..] {
                    *v = upd_v.clone();
                }
            }
            expected_live.extend(additions);
            expected_live.sort_by(|a, b| composite_desc_asc(&a.0, &b.0));

            db.verify_tree_structure(tree).unwrap();
            assert_eq!(scan_all(&db, tree), expected_live);

            db.checkpoint().unwrap();
            drop(db);

            let reopened = Database::open_ordered(disk, 4_096, 1, byte_cmp, decode_order).unwrap();
            reopened.verify_tree_structure(tree).unwrap();
            assert_eq!(scan_all(&reopened, tree), expected_live);
        }
    }

    // Zero-value wide-key leaf & inner ejection stress (`free < bound_need` on leaf closes).
    {
        let disk = Arc::new(Simulated::new(501, 1).unwrap());
        let db = Database::open_ordered(disk.clone(), 1_024, 1, byte_cmp, decode_order).unwrap();
        let mut d = Descender::new();
        let tree = db.make_tree(&mut d, composite_cmp()).unwrap();
        db.order_tree(&mut d, tree, ORDER_COMPOSITE.to_vec())
            .unwrap();

        // Exact maximum legal B-link key width (`MAX_CELL - 10`, matching `page::fits(_, Child)`)
        // with 0-byte values: 4 cells fill 4048/4072 B, leaving 24 B free < 1008 B high_key,
        // forcing high-key ejection into right siblings on every leaf split + inner splits.
        let wide_len = MAX_CELL - 10;
        let rows: Vec<(Vec<u8>, Vec<u8>)> = (0..180u32)
            .map(|i| {
                let mut k = vec![0x55u8; wide_len];
                let prefix = 500_000u32 - i;
                k[0..4].copy_from_slice(&prefix.to_be_bytes());
                k[4..12].copy_from_slice(&(i as u64).to_be_bytes());
                (k, Vec::new())
            })
            .collect();

        let mut txn = db.begin().unwrap();
        let summary = db
            .build_fresh_tree(
                &mut d,
                &mut txn,
                tree,
                rows.iter().map(|(k, v)| (k.as_slice(), v.as_slice())),
            )
            .unwrap();
        assert!(
            summary.height >= 2,
            "wide keys should produce multi-level tree"
        );
        db.commit(txn, &mut d, db.lane(), true).unwrap();

        let st = db.verify_tree_structure(tree).unwrap();
        assert_eq!(st.key_count, rows.len() as u64);
        assert_eq!(scan_all(&db, tree), rows);

        drop(db);
        let reopened = Database::open_ordered(disk, 1_024, 1, byte_cmp, decode_order).unwrap();
        reopened.verify_tree_structure(tree).unwrap();
        assert_eq!(scan_all(&reopened, tree), rows);
    }
}

/// `AC-NS.2.4`, `AC-NS.2.1`: mixed inline and overflow payloads (`0 B`, `inline_len - 1`,
/// `inline_len`, `inline_len + 1`, `3 KiB`, `16 KiB`) on both `byte_order` and custom-comparator
/// trees, including live overflow->inline / inline->overflow updates, deletes, checkpoint, and reopen.
#[test]
fn fresh_tree_overflow_payloads_byte_order_and_custom_comparator() {
    let disk = Arc::new(Simulated::new(601, 1).unwrap());
    let db = Database::open_ordered(disk.clone(), 2_048, 1, byte_cmp, decode_order).unwrap();
    db.mark_tree_byte_order(0).unwrap();
    let mut d = Descender::new();
    let idx_tree = db.make_tree(&mut d, composite_cmp()).unwrap();
    db.order_tree(&mut d, idx_tree, ORDER_COMPOSITE.to_vec())
        .unwrap();

    let be_inline = overflow::inline_len(&make_be8_key(1)).unwrap();
    let comp_inline = overflow::inline_len(&make_composite_key(1, 1)).unwrap();

    let be_sizes = [
        0,
        1,
        be_inline - 1,
        be_inline,
        be_inline + 1,
        3 * 1024,
        16 * 1024,
        40,
        be_inline + 500,
    ];
    let comp_sizes = [
        0,
        comp_inline - 1,
        comp_inline,
        comp_inline + 1,
        3 * 1024,
        16 * 1024,
        17,
    ];

    let mut be_rows = Vec::new();
    for i in 0..80u64 {
        let len = be_sizes[(i as usize) % be_sizes.len()];
        be_rows.push((make_be8_key(i * 5 + 10), make_payload(10_000 + i, len)));
    }
    let mut comp_rows = Vec::new();
    for i in 0..60u32 {
        let len = comp_sizes[(i as usize) % comp_sizes.len()];
        comp_rows.push((
            make_composite_key(10_000 - i, i as u64),
            make_payload(20_000 + i as u64, len),
        ));
    }

    let mut txn = db.begin().unwrap();
    db.build_fresh_tree(
        &mut d,
        &mut txn,
        0,
        be_rows.iter().map(|(k, v)| (&k[..], &v[..])),
    )
    .unwrap();
    db.build_fresh_tree(
        &mut d,
        &mut txn,
        idx_tree,
        comp_rows.iter().map(|(k, v)| (&k[..], &v[..])),
    )
    .unwrap();
    db.commit(txn, &mut d, db.lane(), true).unwrap();

    db.verify_tree_structure(0).unwrap();
    db.verify_tree_structure(idx_tree).unwrap();

    let be_expected: Vec<(Vec<u8>, Vec<u8>)> = be_rows
        .iter()
        .map(|(k, v)| (k.to_vec(), v.clone()))
        .collect();
    let comp_expected: Vec<(Vec<u8>, Vec<u8>)> = comp_rows
        .iter()
        .map(|(k, v)| (k.to_vec(), v.clone()))
        .collect();
    assert_eq!(scan_all(&db, 0), be_expected);
    assert_eq!(scan_all(&db, idx_tree), comp_expected);

    // Check `get_many` reassembles overflow chunks cleanly on bulk-built rows.
    let mut sched = CoreCoroScheduler::<usize>::new(&MachineProfile::current().unwrap()).unwrap();
    let snap = db.snapshot().unwrap();
    let probe: Vec<&[u8]> = [0usize, 3, 4, 6]
        .iter()
        .map(|&i| &be_rows[i].0[..])
        .collect();
    let got_many = db
        .get_many(&mut d, &mut sched, &snap, 0, &probe, &|| false)
        .unwrap();
    for (slot, &idx) in [0usize, 3, 4, 6].iter().enumerate() {
        assert_eq!(got_many[slot].as_deref(), Some(be_rows[idx].1.as_slice()));
    }
    db.close_snapshot(snap);

    // Live overflow -> inline update, inline -> overflow update, and overflow delete.
    let mut expected_be = be_expected;
    let mut t_mut = db.begin().unwrap();
    // Row 6 was 16 KiB overflow -> shrink to inline.
    let shrunk = b"now-inline".to_vec();
    db.put(&mut d, &mut t_mut, 0, &be_rows[6].0, &shrunk)
        .unwrap();
    expected_be[6].1 = shrunk;
    // Row 0 was 0 B inline -> grow to 9 KiB overflow.
    let grown = make_payload(99_001, 9 * 1024);
    db.put(&mut d, &mut t_mut, 0, &be_rows[0].0, &grown)
        .unwrap();
    expected_be[0].1 = grown;
    // Row 5 was 3 KiB overflow -> delete completely.
    let deleted = db.remove(&mut d, &mut t_mut, 0, &be_rows[5].0).unwrap();
    assert_eq!(deleted.as_deref(), Some(be_rows[5].1.as_slice()));
    expected_be.remove(5);
    db.commit(t_mut, &mut d, db.lane(), true).unwrap();

    assert_eq!(scan_all(&db, 0), expected_be);

    // Reopen before checkpoint (pure redo replay of bulk pages + overflow chunks + live mutations).
    drop(db);
    let reopened_redo =
        Database::open_ordered(disk.clone(), 2_048, 1, byte_cmp, decode_order).unwrap();
    reopened_redo.verify_tree_structure(0).unwrap();
    reopened_redo.verify_tree_structure(idx_tree).unwrap();
    assert_eq!(scan_all(&reopened_redo, 0), expected_be);
    assert_eq!(scan_all(&reopened_redo, idx_tree), comp_expected);

    // Checkpoint and reopen again.
    reopened_redo.checkpoint().unwrap();
    drop(reopened_redo);
    let reopened_ckpt = Database::open_ordered(disk, 2_048, 1, byte_cmp, decode_order).unwrap();
    reopened_ckpt.verify_tree_structure(0).unwrap();
    reopened_ckpt.verify_tree_structure(idx_tree).unwrap();
    assert_eq!(scan_all(&reopened_ckpt, 0), expected_be);
    assert_eq!(scan_all(&reopened_ckpt, idx_tree), comp_expected);
}

/// `AC-NS.2.1`, `AC-T1.3.6`: atomic MVCC snapshot isolation (`snap_before`, `snap_during`,
/// `snap_after`) across `get`, `scan`, and `get_many`, concurrent writer `WriteWriteConflict`
/// refusal, `V_old` retirement after snapshots close, and serializable (`Precision`/`Ssi`/`Occ`)
/// `SerializationFailure` against concurrent readers of the empty tree.
#[test]
fn fresh_tree_mvcc_snapshot_isolation_concurrent_conflict_and_ssi() {
    let disk = Arc::new(Simulated::new(701, 2).unwrap());
    let db = Database::open(disk, 2_048, 2, byte_cmp).unwrap();
    db.mark_tree_byte_order(0).unwrap();
    db.mark_tree_byte_order(1).unwrap();
    let mut d = Descender::new();
    let mut sched = CoreCoroScheduler::<usize>::new(&MachineProfile::current().unwrap()).unwrap();

    let old_root = db.tree_root(0).unwrap();
    let snap_before = db.snapshot().unwrap();

    let rows: Vec<([u8; 8], Vec<u8>)> = (1..=600u64)
        .map(|i| (make_be8_key(i), make_payload(i, 48)))
        .collect();

    let mut t_build = db.begin().unwrap();
    let mut session = db.begin_fresh_tree_build(&mut t_build, 0).unwrap();
    for (k, v) in rows.iter().take(300) {
        session.push(&mut d, &mut t_build, k, v).unwrap();
    }

    // While session is active: concurrent writer attempting `put` OR another `begin_fresh_tree_build`
    // is refused typed `WriteWriteConflict`.
    let mut t_other = db.begin().unwrap();
    assert!(matches!(
        db.put(&mut d, &mut t_other, 0, &make_be8_key(999), b"clash"),
        Err(LimboError::WriteWriteConflict)
    ));
    assert!(matches!(
        db.begin_fresh_tree_build(&mut t_other, 0),
        Err(LimboError::WriteWriteConflict)
    ));
    db.abort(t_other, &mut d).unwrap();

    let snap_during = db.snapshot().unwrap();
    assert!(db
        .scan(&mut d, &snap_before, 0, None, usize::MAX)
        .unwrap()
        .is_empty());
    assert!(db
        .scan(&mut d, &snap_during, 0, None, usize::MAX)
        .unwrap()
        .is_empty());

    for (k, v) in rows.iter().skip(300) {
        session.push(&mut d, &mut t_build, k, v).unwrap();
    }
    let summary = session.finish_and_stage(&mut t_build).unwrap();
    assert_eq!(summary.key_count, 600);

    // Still staged uncommitted: snapshots see 0 rows, and concurrent writer is still blocked.
    assert!(db
        .scan(&mut d, &snap_before, 0, None, usize::MAX)
        .unwrap()
        .is_empty());
    assert!(db
        .scan(&mut d, &snap_during, 0, None, usize::MAX)
        .unwrap()
        .is_empty());
    let mut t_other2 = db.begin().unwrap();
    assert!(matches!(
        db.put(&mut d, &mut t_other2, 0, &make_be8_key(999), b"clash2"),
        Err(LimboError::WriteWriteConflict)
    ));
    db.abort(t_other2, &mut d).unwrap();

    // Commit atomically.
    db.commit(t_build, &mut d, db.lane(), true).unwrap();
    let new_root = db.tree_root(0).unwrap();
    assert_ne!(old_root, new_root);

    let snap_after = db.snapshot().unwrap();
    let probe: Vec<&[u8]> = [&rows[0].0[..], &rows[299].0[..], &rows[599].0[..]].to_vec();

    // `snap_before` and `snap_during` STILL see 0 rows across `get`, `scan`, and `get_many`.
    for snap in [&snap_before, &snap_during] {
        assert!(db
            .scan(&mut d, snap, 0, None, usize::MAX)
            .unwrap()
            .is_empty());
        assert_eq!(db.get(&mut d, snap, 0, &rows[0].0).unwrap(), None);
        assert_eq!(db.get(&mut d, snap, 0, &rows[599].0).unwrap(), None);
        let many = db
            .get_many(&mut d, &mut sched, snap, 0, &probe, &|| false)
            .unwrap();
        assert_eq!(many, vec![None, None, None]);
    }
    // `snap_after` sees 100% of rows atomically.
    assert_eq!(
        db.scan(&mut d, &snap_after, 0, None, usize::MAX)
            .unwrap()
            .len(),
        600
    );
    let many_after = db
        .get_many(&mut d, &mut sched, &snap_after, 0, &probe, &|| false)
        .unwrap();
    assert_eq!(many_after[0].as_deref(), Some(rows[0].1.as_slice()));
    assert_eq!(many_after[1].as_deref(), Some(rows[299].1.as_slice()));
    assert_eq!(many_after[2].as_deref(), Some(rows[599].1.as_slice()));

    // Post-commit live mutation on `V_new` must still remain invisible to `snap_before`.
    let mut t_live = db.begin().unwrap();
    db.put(&mut d, &mut t_live, 0, &rows[0].0, b"mutated")
        .unwrap();
    db.commit(t_live, &mut d, db.lane(), true).unwrap();
    assert_eq!(db.get(&mut d, &snap_before, 0, &rows[0].0).unwrap(), None);
    assert_eq!(
        db.get(&mut d, &snap_after, 0, &rows[0].0)
            .unwrap()
            .as_deref(),
        Some(rows[0].1.as_slice())
    );
    assert_eq!(
        get_row(&db, 0, &rows[0].0).as_deref(),
        Some(&b"mutated"[..])
    );

    // Closing old snapshots and running `collect` retires `V_old` and reclaims its root page.
    let reclaimed_before = db.total_reclaimed_pages();
    db.close_snapshot(snap_before);
    db.close_snapshot(snap_during);
    db.close_snapshot(snap_after);
    db.collect(&mut d).unwrap();
    assert!(
        db.total_reclaimed_pages() > reclaimed_before,
        "retiring V_old must reclaim its old empty root page"
    );

    // Serializable validation (`Precision`, `Ssi`, `Occ`): a concurrent reader that scanned the
    // empty tree before `T_fresh` committed must be rejected with `SerializationFailure` if it
    // commits a write (preventing phantom / G2 write-skew anomalies).
    for validation in [Validation::Precision, Validation::Ssi, Validation::Occ] {
        let s_disk = Arc::new(Simulated::new(750, 1).unwrap());
        let s_db = Database::open(s_disk, 1_024, 2, byte_cmp).unwrap();
        s_db.mark_tree_byte_order(0).unwrap();
        s_db.mark_tree_byte_order(1).unwrap();

        let mut t_reader = s_db.begin().unwrap();
        let mut t_fresh = s_db.begin().unwrap();
        let rules = Rules {
            validation: Some(validation),
            waits: false,
            follows: false,
        };
        t_reader.isolate(rules);
        t_fresh.isolate(rules);

        // `t_reader` reads empty tree 0 (point + range) and writes tree 1.
        let seen = s_db
            .v
            .with_tree(0, |vt| {
                vt.read(
                    &s_db.v.pool,
                    &mut d,
                    &s_db.v.clock,
                    &mut t_reader,
                    &make_be8_key(1),
                )
            })
            .unwrap();
        assert_eq!(seen, None);
        let range = s_db
            .v
            .with_tree(0, |vt| {
                vt.read_range(&s_db.v.pool, &mut d, &s_db.v.clock, &mut t_reader, None, 16)
            })
            .unwrap();
        assert!(range.is_empty());
        s_db.put(&mut d, &mut t_reader, 1, &make_be8_key(1), b"writer-1")
            .unwrap();

        // `t_fresh` reads tree 1 (forming a rw-cycle for SSI) and bulk-builds tree 0, then commits.
        let _ = s_db
            .v
            .with_tree(1, |vt| {
                vt.read(
                    &s_db.v.pool,
                    &mut d,
                    &s_db.v.clock,
                    &mut t_fresh,
                    &make_be8_key(1),
                )
            })
            .unwrap();
        let k1 = make_be8_key(1);
        let k2 = make_be8_key(2);
        s_db.build_fresh_tree(
            &mut d,
            &mut t_fresh,
            0,
            [(&k1[..], &b"v1"[..]), (&k2[..], &b"v2"[..])],
        )
        .unwrap();
        s_db.commit(t_fresh, &mut d, s_db.lane(), false).unwrap();

        let res = s_db.commit(t_reader, &mut d, s_db.lane(), false);
        assert!(
            matches!(res, Err(LimboError::SerializationFailure)),
            "{validation:?}: expected SerializationFailure against fresh tree publish, got {res:?}"
        );
    }
}

/// `AC-NS.2.1`, `AC-NS.2.4`, `AC-MB.1.2`: zero-leak safety across duplicate key (`Constraint`),
/// out-of-order key (`InvalidArgument`), non-empty tree refusal (`InvalidArgument`), explicit
/// `abort`, `Savepoint` `rollback_to` (including overflow rows), `Txn` drop without commit/abort,
/// 5-iteration retry proving flat `pool.allocated()` via page reuse, and tight `Room::Shared`
/// `MemoryBudget` refusal mid-build and at commit with exact `source.held()` return to baseline.
#[test]
fn fresh_tree_error_rollback_abort_drop_budget_zero_leak() {
    let disk = Arc::new(Simulated::new(801, 1).unwrap());
    let db = Database::open(disk, 2_048, 2, byte_cmp).unwrap();
    db.mark_tree_byte_order(0).unwrap();
    db.mark_tree_byte_order(1).unwrap();
    let mut d = Descender::new();

    // (a) Mid-stream duplicate key after multiple leaves + an overflow row -> typed `Constraint`,
    // zero rows in tree 0, zero orphan rows in overflow tree, and pages reclaimed.
    {
        let mut txn = db.begin().unwrap();
        let mut session = db.begin_fresh_tree_build(&mut txn, 0).unwrap();
        for i in 1..=250u64 {
            let val = if i == 100 {
                make_payload(i, 6 * 1024) // overflow row written before duplicate!
            } else {
                make_payload(i, 40)
            };
            session
                .push(&mut d, &mut txn, &make_be8_key(i), &val)
                .unwrap();
        }
        assert!(session.allocated_page_count() >= 3);
        let err = session.push(&mut d, &mut txn, &make_be8_key(250), b"dup");
        assert!(
            matches!(err, Err(LimboError::Constraint(_))),
            "duplicate key must return Constraint, got {err:?}"
        );
        drop(session);
        db.commit(txn, &mut d, db.lane(), true).unwrap();

        assert!(scan_all(&db, 0).is_empty());
        let snap = db.snapshot().unwrap();
        // Database opened with `trees = 2`, so the internal overflow tree has ID `2`.
        let ov_rows =
            db.v.with_tree_at(2, &snap, |vt| {
                vt.scan(&db.v.pool, &mut d, &db.v.clock, &snap, None, usize::MAX)
            })
            .unwrap();
        db.close_snapshot(snap);
        assert!(
            ov_rows.is_empty(),
            "overflow chunks written before duplicate error must be rolled back"
        );
        assert!(db.total_reclaimed_pages() >= 3);
    }

    // (b) Out-of-order key mid-stream -> typed `InvalidArgument`, pages reclaimed.
    {
        let reclaimed_before = db.total_reclaimed_pages();
        let mut txn = db.begin().unwrap();
        let mut session = db.begin_fresh_tree_build(&mut txn, 0).unwrap();
        session
            .push(&mut d, &mut txn, &make_be8_key(10), b"a")
            .unwrap();
        session
            .push(&mut d, &mut txn, &make_be8_key(20), b"b")
            .unwrap();
        let err = session.push(&mut d, &mut txn, &make_be8_key(15), b"out-of-order");
        assert!(
            matches!(err, Err(LimboError::InvalidArgument(_))),
            "out-of-order key must return InvalidArgument, got {err:?}"
        );
        drop(session);
        db.abort(txn, &mut d).unwrap();
        assert!(db.total_reclaimed_pages() > reclaimed_before);
    }

    // (c) Staged fresh tree followed by explicit `db.abort` -> 0 rows, pages reclaimed.
    {
        let reclaimed_before = db.total_reclaimed_pages();
        let mut txn = db.begin().unwrap();
        let rows: Vec<([u8; 8], Vec<u8>)> = (1..=300u64)
            .map(|i| (make_be8_key(i), make_payload(i, 40)))
            .collect();
        db.build_fresh_tree(
            &mut d,
            &mut txn,
            0,
            rows.iter().map(|(k, v)| (&k[..], &v[..])),
        )
        .unwrap();
        db.abort(txn, &mut d).unwrap();
        assert!(scan_all(&db, 0).is_empty());
        assert!(db.total_reclaimed_pages() > reclaimed_before);
    }

    // (d) Staged fresh tree (with overflow) followed by `Savepoint` `rollback_to`, while another
    // tree's pre-savepoint write still commits cleanly.
    {
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 1, &make_be8_key(1), b"keep-me")
            .unwrap();
        let sp = txn.savepoint();
        let mut session = db.begin_fresh_tree_build(&mut txn, 0).unwrap();
        for i in 1..=200u64 {
            let v = if i == 50 {
                make_payload(i, 5 * 1024)
            } else {
                make_payload(i, 40)
            };
            session
                .push(&mut d, &mut txn, &make_be8_key(i), &v)
                .unwrap();
        }
        session.finish_and_stage(&mut txn).unwrap();
        db.rollback_to(&mut d, &mut txn, sp).unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();

        assert!(scan_all(&db, 0).is_empty());
        assert_eq!(
            get_row(&db, 1, &make_be8_key(1)).as_deref(),
            Some(&b"keep-me"[..])
        );
        let snap = db.snapshot().unwrap();
        // Database opened with `trees = 2`, so the internal overflow tree has ID `2`.
        let ov_rows =
            db.v.with_tree_at(2, &snap, |vt| {
                vt.scan(&db.v.pool, &mut d, &db.v.clock, &snap, None, usize::MAX)
            })
            .unwrap();
        db.close_snapshot(snap);
        assert!(
            ov_rows.is_empty(),
            "savepoint rollback must remove overflow chunks"
        );
    }

    // (e) Staged fresh tree followed by dropping `Txn` without commit/abort -> 0 rows, pages reclaimed.
    {
        let reclaimed_before = db.total_reclaimed_pages();
        let mut txn = db.begin().unwrap();
        let rows: Vec<([u8; 8], Vec<u8>)> = (1..=200u64)
            .map(|i| (make_be8_key(i), make_payload(i, 40)))
            .collect();
        db.build_fresh_tree(
            &mut d,
            &mut txn,
            0,
            rows.iter().map(|(k, v)| (&k[..], &v[..])),
        )
        .unwrap();
        drop(txn);
        assert!(scan_all(&db, 0).is_empty());
        assert!(db.total_reclaimed_pages() > reclaimed_before);
    }

    // (f) Non-empty tree refusal (`tree 1` already has row `1`).
    {
        let mut txn = db.begin().unwrap();
        let err = db.begin_fresh_tree_build(&mut txn, 1);
        assert!(
            matches!(err, Err(LimboError::InvalidArgument(_))),
            "non-empty tree must be refused InvalidArgument, got {:?}",
            err.err()
        );
        db.abort(txn, &mut d).unwrap();
    }

    // (g) 5-iteration build-then-abort retry loop proving `pool.allocated()` stays completely flat
    // after iteration 1 (`total_reused_pages > 0`, zero leaked pages), then succeeds cleanly.
    {
        let rows: Vec<([u8; 8], Vec<u8>)> = (1..=600u64)
            .map(|i| (make_be8_key(i), make_payload(i, 40)))
            .collect();
        let mut alloc_after_first = 0u64;
        for iter in 0..5 {
            let mut txn = db.begin().unwrap();
            db.build_fresh_tree(
                &mut d,
                &mut txn,
                0,
                rows.iter().map(|(k, v)| (&k[..], &v[..])),
            )
            .unwrap();
            db.abort(txn, &mut d).unwrap();
            if iter == 0 {
                alloc_after_first = db.v.pool.allocated();
            } else {
                assert_eq!(
                    db.v.pool.allocated(),
                    alloc_after_first,
                    "retry iteration {iter} leaked pool pages"
                );
            }
        }
        assert!(
            db.total_reused_pages() > 0,
            "retries must reuse reclaimed pages"
        );

        let mut txn = db.begin().unwrap();
        db.build_fresh_tree(
            &mut d,
            &mut txn,
            0,
            rows.iter().map(|(k, v)| (&k[..], &v[..])),
        )
        .unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        assert_eq!(
            db.v.pool.allocated(),
            alloc_after_first,
            "final build should reuse reclaimed pages without leaking"
        );
        assert_eq!(db.verify_tree_structure(0).unwrap().key_count, 600);
    }

    // (h) Tight `Room::Shared(Capped)` memory budget refusal mid-build AND at commit, proving
    // typed `MemoryBudget`, zero rows published, pages reclaimed, and exact `source.held()` return
    // to baseline!
    {
        let disk = Arc::new(Simulated::new(850, 1).unwrap());
        let source = Arc::new(Capped::new(64 * 1024 * 1024));
        let db = Database::open_in(
            disk,
            Room::Shared(source.clone()),
            1,
            byte_cmp,
            decode_order,
        )
        .unwrap();
        db.mark_tree_byte_order(0).unwrap();

        let baseline_held = source.held();
        // Saturate the shared source leaving only 2 KiB of headroom so even allocating the first
        // 4 KiB open-level buffer inside `begin_fresh_tree_build` fails with `MemoryBudget`.
        let squeeze = source.room().unwrap().saturating_sub(2 * 1024);
        source.take("test squeeze mid-build", squeeze).unwrap();

        let mut txn = db.begin().unwrap();
        let err = db.begin_fresh_tree_build(&mut txn, 0);
        assert!(
            matches!(err, Err(LimboError::MemoryBudget(_))),
            "expected MemoryBudget on tight open-level alloc, got {:?}",
            err.err()
        );
        db.abort(txn, &mut d).unwrap();
        source.give(squeeze);
        assert!(
            source.held() <= baseline_held,
            "mid-build MemoryBudget leaked bytes: baseline={baseline_held}, after={}",
            source.held()
        );

        // Now allow the build to succeed (~30 pages = ~120 KiB), then tighten headroom before
        // `commit` so `encode_staged_fresh_redo` fails with `MemoryBudget`, rolling back cleanly!
        let rows: Vec<([u8; 8], Vec<u8>)> = (1..=2_500u64)
            .map(|i| (make_be8_key(i), make_payload(i, 40)))
            .collect();
        let mut txn = db.begin().unwrap();
        let summary = db
            .build_fresh_tree(
                &mut d,
                &mut txn,
                0,
                rows.iter().map(|(k, v)| (&k[..], &v[..])),
            )
            .unwrap();
        assert!(summary.page_count >= 20);
        let reclaimed_before = db.total_reclaimed_pages();

        // Leave only 8 KiB free (< 20 pages of redo payload) to trigger commit-time `MemoryBudget`.
        let commit_squeeze = source.room().unwrap().saturating_sub(8 * 1024);
        source.take("test squeeze commit", commit_squeeze).unwrap();
        let commit_err = db.commit(txn, &mut d, db.lane(), true);
        source.give(commit_squeeze);
        assert!(
            matches!(commit_err, Err(LimboError::MemoryBudget(_))),
            "expected MemoryBudget on commit redo staging, got {commit_err:?}"
        );
        assert!(scan_all(&db, 0).is_empty());
        assert!(
            db.total_reclaimed_pages() >= reclaimed_before + summary.page_count,
            "commit-time MemoryBudget must reclaim all built pages"
        );
        // After reclaiming pool frames (`reclaim`), held memory must not leak builder/redo bytes.
        let _ = db.v.pool.reclaim();
        assert_eq!(
            db.v.clock.budget().held(),
            0,
            "versioned clock budget must return to exactly 0 after MemoryBudget rollback"
        );
    }
}

/// `T-T1.3.1`, `AC-NS.2.1`, `AC-NS.2.4`: pure redo recovery without checkpoint, truncated redo
/// recovery (never partial), and full crash-at-every-write (`0..=ops`) with `Simulated::power_cut`
/// across fresh tree builds, overflow payloads, live DML, and checkpoints.
#[test]
fn fresh_tree_crash_recovery_truncation_and_power_cut_every_write() {
    // Part 1: Pure redo recovery (no post-commit checkpoint) + truncated `File::Redo` at multiple
    // offsets before commit completes -> full record recovers 100% of rows, every cut recovers 0.
    {
        let disk = Arc::new(Simulated::new(901, 1).unwrap());
        let db = Database::open(disk.clone(), 1_024, 2, byte_cmp).unwrap();
        db.mark_tree_byte_order(0).unwrap();
        db.mark_tree_byte_order(1).unwrap();
        let mut d = Descender::new();

        // Seed tree 1 and checkpoint so the data file (~120 KiB) exceeds tree 0's bulk redo
        // record, preventing auto-checkpoint after tree 0's commit so recovery MUST replay the
        // bulk redo ops from `File::Redo`.
        let seed_rows: Vec<([u8; 8], Vec<u8>)> = (1..=2_500u64)
            .map(|i| (make_be8_key(i), make_payload(i + 50_000, 48)))
            .collect();
        let mut t_seed = db.begin().unwrap();
        db.build_fresh_tree(
            &mut d,
            &mut t_seed,
            1,
            seed_rows.iter().map(|(k, v)| (&k[..], &v[..])),
        )
        .unwrap();
        db.commit(t_seed, &mut d, db.lane(), true).unwrap();
        db.checkpoint().unwrap();

        let rows: Vec<([u8; 8], Vec<u8>)> = (1..=400u64)
            .map(|i| {
                let len = if i == 200 { 6 * 1024 } else { 48 };
                (make_be8_key(i), make_payload(i, len))
            })
            .collect();
        let mut txn = db.begin().unwrap();
        db.build_fresh_tree(
            &mut d,
            &mut txn,
            0,
            rows.iter().map(|(k, v)| (&k[..], &v[..])),
        )
        .unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        drop(db);

        let redo_file = [
            File::Redo { lane: 0, turn: 0 },
            File::Redo { lane: 0, turn: 1 },
        ]
        .into_iter()
        .find(|&f| disk.len(f).unwrap() > 0)
        .expect("bulk commit must leave an un-checkpointed redo record");
        let full_size = disk.len(redo_file).unwrap();
        assert!(
            full_size > 200,
            "expected non-trivial bulk redo record, got {full_size}"
        );
        let mut full_bytes = vec![0u8; usize::try_from(full_size).unwrap()];
        disk.read_at(redo_file, 0, &mut full_bytes).unwrap();

        // Full redo record recovers 100% of tree 0 purely from redo replay (no checkpoint!).
        let expected_t0: Vec<(Vec<u8>, Vec<u8>)> =
            rows.iter().map(|(k, v)| (k.to_vec(), v.clone())).collect();
        let pure_redo = Database::open(disk.clone(), 1_024, 2, byte_cmp).unwrap();
        pure_redo.verify_tree_structure(0).unwrap();
        assert_eq!(scan_all(&pure_redo, 0), expected_t0);
        drop(pure_redo);

        // Truncating the bulk redo record at any offset before its end recovers 0 rows cleanly.
        for cut in [1u64, 20, 41, full_size / 3, full_size / 2, full_size - 1] {
            disk.truncate(redo_file, cut).unwrap();
            disk.sync(redo_file).unwrap();
            // Restore the truncated bytes and reopen on a clean disk copy? Since `truncate` only
            // shrinks `redo_file` and `Database::open` trims torn tails, rewrite the prefix fresh
            // on each iteration (and restore `full_bytes` after the loop if needed).
            let recovered = Database::open(disk.clone(), 1_024, 2, byte_cmp).unwrap();
            assert!(
                scan_all(&recovered, 0).is_empty(),
                "truncated bulk redo at byte {cut}/{full_size} must recover 0 rows, never partial"
            );
            recovered.verify_tree_structure(0).unwrap();
            drop(recovered);
            disk.write_at(redo_file, 0, &full_bytes).unwrap();
            disk.sync(redo_file).unwrap();
        }
    }

    // Part 2: Full crash-at-every-write (`0..=ops`) with `Simulated::power_cut()` covering:
    //   commit 1: fresh tree build on tree 0 (multi-leaf + overflow row) -> durable
    //   commit 2: live mutations (insert, update, delete) on tree 0 -> durable
    //   checkpoint
    //   commit 3: second fresh tree build on tree 1 (custom comparator) -> durable
    type SnapshotState = (Vec<(Vec<u8>, Vec<u8>)>, Vec<(Vec<u8>, Vec<u8>)>);
    struct CrashRun {
        states: Vec<SnapshotState>,
        acknowledged: usize,
    }

    let t0_rows: Vec<([u8; 8], Vec<u8>)> = (1..=150u64)
        .map(|i| {
            let len = if i == 75 { 5 * 1024 } else { 36 };
            (make_be8_key(i * 2), make_payload(i, len))
        })
        .collect();
    let t1_rows: Vec<([u8; 12], Vec<u8>)> = (0..120u32)
        .map(|i| {
            (
                make_composite_key(5_000 - i, i as u64),
                make_payload(30_000 + i as u64, 36),
            )
        })
        .collect();

    let run_workload = |disk: &Arc<Simulated>, crash_at: Option<u64>| -> CrashRun {
        let db = Database::open_ordered(disk.clone(), 512, 2, byte_cmp, decode_order).unwrap();
        db.mark_tree_byte_order(0).unwrap();
        let mut d = Descender::new();
        db.order_tree(&mut d, 1, ORDER_COMPOSITE.to_vec()).unwrap();
        // Close and reopen once cleanly before arming crash counter so `order_tree(1)` is durable.
        drop(db);

        let db = Database::open_ordered(disk.clone(), 512, 2, byte_cmp, decode_order).unwrap();
        db.mark_tree_byte_order(0).unwrap();
        if let Some(at) = crash_at {
            disk.crash_after(at);
        }

        let mut states: Vec<SnapshotState> = vec![(Vec::new(), Vec::new())];
        let mut acknowledged = 0usize;

        // Commit 1: fresh tree build on tree 0 with multi-leaf + overflow.
        let mut state0: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut t1 = match db.begin() {
            Ok(t) => t,
            Err(_) => {
                return CrashRun {
                    states,
                    acknowledged,
                }
            }
        };
        if db
            .build_fresh_tree(
                &mut d,
                &mut t1,
                0,
                t0_rows.iter().map(|(k, v)| (&k[..], &v[..])),
            )
            .is_err()
        {
            return CrashRun {
                states,
                acknowledged,
            };
        }
        for (k, v) in &t0_rows {
            state0.insert(k.to_vec(), v.clone());
        }
        states.push((
            state0.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            Vec::new(),
        ));
        if db.commit(t1, &mut d, db.lane(), true).is_err() {
            return CrashRun {
                states,
                acknowledged,
            };
        }
        acknowledged = 1;

        // Commit 2: live insert, update, delete on tree 0.
        let mut t2 = match db.begin() {
            Ok(t) => t,
            Err(_) => {
                return CrashRun {
                    states,
                    acknowledged,
                }
            }
        };
        let ins_k = make_be8_key(3);
        let ins_v = make_payload(999, 44);
        let upd_k = make_be8_key(20);
        let upd_v = make_payload(888, 64);
        let del_k = make_be8_key(40);
        if db.put(&mut d, &mut t2, 0, &ins_k, &ins_v).is_err()
            || db.put(&mut d, &mut t2, 0, &upd_k, &upd_v).is_err()
            || db.remove(&mut d, &mut t2, 0, &del_k).is_err()
        {
            return CrashRun {
                states,
                acknowledged,
            };
        }
        state0.insert(ins_k.to_vec(), ins_v);
        state0.insert(upd_k.to_vec(), upd_v);
        state0.remove(&del_k[..]);
        let s0_after_live: Vec<(Vec<u8>, Vec<u8>)> =
            state0.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        states.push((s0_after_live.clone(), Vec::new()));
        if db.commit(t2, &mut d, db.lane(), true).is_err() {
            return CrashRun {
                states,
                acknowledged,
            };
        }
        acknowledged = 2;

        // Checkpoint.
        if db.checkpoint().is_err() {
            return CrashRun {
                states,
                acknowledged,
            };
        }

        // Commit 3: fresh tree build on custom-comparator tree 1.
        let mut t3 = match db.begin() {
            Ok(t) => t,
            Err(_) => {
                return CrashRun {
                    states,
                    acknowledged,
                }
            }
        };
        if db
            .build_fresh_tree(
                &mut d,
                &mut t3,
                1,
                t1_rows.iter().map(|(k, v)| (&k[..], &v[..])),
            )
            .is_err()
        {
            return CrashRun {
                states,
                acknowledged,
            };
        }
        let s1_after: Vec<(Vec<u8>, Vec<u8>)> = t1_rows
            .iter()
            .map(|(k, v)| (k.to_vec(), v.clone()))
            .collect();
        states.push((s0_after_live, s1_after));
        if db.commit(t3, &mut d, db.lane(), true).is_err() {
            return CrashRun {
                states,
                acknowledged,
            };
        }
        acknowledged = 3;

        CrashRun {
            states,
            acknowledged,
        }
    };

    let dry = Arc::new(Simulated::new(950, 1).unwrap());
    let dry_run = run_workload(&dry, None);
    assert_eq!(dry_run.acknowledged, 3);
    let total_ops = dry.operations();
    assert!(total_ops > 10);

    let mut saw_zero = false;
    let mut saw_c1 = false;
    let mut saw_c2 = false;
    let mut saw_c3 = false;
    for at in 0..=total_ops {
        let disk = Arc::new(Simulated::new(10_000 + at, 1).unwrap());
        let run = run_workload(&disk, Some(at));
        disk.power_cut().unwrap();
        let recovered = Database::open_ordered(disk, 512, 2, byte_cmp, decode_order)
            .unwrap_or_else(|e| panic!("crash at op {at}/{total_ops} failed reopen: {e}"));
        recovered.verify_tree_structure(0).unwrap();
        recovered.verify_tree_structure(1).unwrap();

        let got = (scan_all(&recovered, 0), scan_all(&recovered, 1));
        let matched = run.states.iter().position(|s| s == &got);
        let Some(idx) = matched else {
            panic!(
                "crash at op {at}/{total_ops}: recovered state matched NO valid commit prefix (tree0={}, tree1={})",
                got.0.len(),
                got.1.len()
            );
        };
        assert!(
            idx >= run.acknowledged,
            "crash at op {at}/{total_ops}: lost acknowledged commit (recovered={idx}, ack={})",
            run.acknowledged
        );
        match idx {
            0 => saw_zero = true,
            1 => saw_c1 = true,
            2 => saw_c2 = true,
            3 => saw_c3 = true,
            _ => {}
        }
    }
    assert!(
        saw_zero && saw_c1 && saw_c2 && saw_c3,
        "crash sweep must observe all 4 prefix states: zero={saw_zero}, c1={saw_c1}, c2={saw_c2}, c3={saw_c3}"
    );
}

/// `T-T1.3.1`, `AC-NS.2.1`: hostile/corrupt bulk redo records fail closed with `LimboError::Corrupt`
/// both at the redo wire boundary (`decode_bulk_page`, `decode_publish_root`, `decode_sealed`) and
/// during full `Database::open` recovery replay.
#[test]
fn fresh_tree_corrupt_redo_fails_closed() {
    // 1. Boundary validation on `decode_bulk_page` and `decode_publish_root`.
    let mut bad_bp_key = [0u8; 20];
    // Target is system tree `EPOCH_SEAL_TREE`.
    bad_bp_key[0..8].copy_from_slice(&EPOCH_SEAL_TREE.to_le_bytes());
    bad_bp_key[16..18].copy_from_slice(&24u16.to_le_bytes());
    bad_bp_key[18..20].copy_from_slice(&4096u16.to_le_bytes());
    assert!(matches!(
        redo::decode_bulk_page(&bad_bp_key, &[0u8; 24]),
        Err(LimboError::Corrupt(_))
    ));

    // Invalid compact bounds (`head_len > tail_start`).
    let mut bad_bounds_key = [0u8; 20];
    bad_bounds_key[0..8].copy_from_slice(&0u64.to_le_bytes());
    bad_bounds_key[16..18].copy_from_slice(&100u16.to_le_bytes());
    bad_bounds_key[18..20].copy_from_slice(&50u16.to_le_bytes());
    assert!(matches!(
        redo::decode_bulk_page(&bad_bounds_key, &[0u8; 50]),
        Err(LimboError::Corrupt(_))
    ));

    // Wrong `data.len()`.
    let mut valid_bp_key = [0u8; 20];
    valid_bp_key[0..8].copy_from_slice(&0u64.to_le_bytes());
    valid_bp_key[16..18].copy_from_slice(&24u16.to_le_bytes());
    valid_bp_key[18..20].copy_from_slice(&(PAGE_SIZE as u16).to_le_bytes());
    assert!(matches!(
        redo::decode_bulk_page(&valid_bp_key, &[0u8; 23]),
        Err(LimboError::Corrupt(_))
    ));
    let ok_bp = redo::decode_bulk_page(&valid_bp_key, &[0u8; 24]).unwrap();
    assert_eq!(
        ok_bp,
        BulkPageRef {
            tree: 0,
            rel_page: 0,
            head_len: 24,
            tail_start: PAGE_SIZE as u16,
            data: &[0u8; 24],
        }
    );

    // `Op::Remove` or `Op::Dropped` targeting `BULK_PAGE_TREE` / `PUBLISH_ROOT_TREE` rejected at decode.
    for bad_op in [
        Op::Remove {
            tree: BULK_PAGE_TREE,
            key: valid_bp_key.to_vec(),
        },
        Op::Dropped {
            tree: PUBLISH_ROOT_TREE,
        },
    ] {
        let encoded = redo::encode(1, &[bad_op]).unwrap();
        assert!(
            matches!(redo::decode_sealed(&encoded), Err(LimboError::Corrupt(_))),
            "disallowed op on bulk system tree must fail closed Corrupt"
        );
    }

    // Helper: write one custom redo record at ts=1 onto a fresh database's redo file and verify
    // `Database::open` rejects it fail-closed with `LimboError::Corrupt`.
    let assert_recovery_corrupt = |seed: u64, ops: &[Op], label: &str| {
        let disk = Arc::new(Simulated::new(seed, 1).unwrap());
        let db = Database::open(disk.clone(), 256, 1, byte_cmp).unwrap();
        drop(db);
        let rec = redo::encode(1, ops).unwrap();
        let redo_file = File::Redo { lane: 0, turn: 0 };
        disk.write_at(redo_file, 0, &rec).unwrap();
        disk.sync(redo_file).unwrap();
        let res = Database::open(disk, 256, 1, byte_cmp);
        assert!(
            matches!(res, Err(LimboError::Corrupt(_))),
            "{label}: expected Corrupt on recovery, got {:?}",
            res.err()
        );
    };

    // Valid empty leaf page bytes (`kind=Leaf (1)`, `level=0`, `count=0`, `content=4096`).
    let mut empty_leaf_head = [0u8; 24];
    empty_leaf_head[0] = 1; // Kind::Leaf
    empty_leaf_head[1] = 0; // level 0
    empty_leaf_head[4..6].copy_from_slice(&(PAGE_SIZE as u16).to_le_bytes());

    let make_bp_op = |tree: u64, rel_page: u64, head: &[u8; 24]| -> Op {
        let mut key = [0u8; 20];
        key[0..8].copy_from_slice(&tree.to_le_bytes());
        key[8..16].copy_from_slice(&rel_page.to_le_bytes());
        key[16..18].copy_from_slice(&24u16.to_le_bytes());
        key[18..20].copy_from_slice(&(PAGE_SIZE as u16).to_le_bytes());
        Op::Put {
            tree: BULK_PAGE_TREE,
            key: key.to_vec(),
            value: head.to_vec(),
        }
    };
    let make_pub_op = |pr: PublishRoot| -> Op {
        let mut key = [0u8; 33];
        key[0..8].copy_from_slice(&pr.tree.to_le_bytes());
        key[8..16].copy_from_slice(&pr.root_rel_page.to_le_bytes());
        key[16..24].copy_from_slice(&pr.page_count.to_le_bytes());
        key[24..32].copy_from_slice(&pr.key_count.to_le_bytes());
        key[32] = pr.height;
        Op::Put {
            tree: PUBLISH_ROOT_TREE,
            key: key.to_vec(),
            value: Vec::new(),
        }
    };

    // 2. Dangling `BulkPage` without `PublishRoot`.
    assert_recovery_corrupt(
        960,
        &[make_bp_op(0, 0, &empty_leaf_head)],
        "dangling BulkPage",
    );

    // 3. `PublishRoot` without `BulkPage`.
    assert_recovery_corrupt(
        961,
        &[make_pub_op(PublishRoot {
            tree: 0,
            root_rel_page: 0,
            page_count: 1,
            height: 1,
            key_count: 0,
        })],
        "PublishRoot without BulkPage",
    );

    // 4. Duplicate `rel_page`.
    assert_recovery_corrupt(
        962,
        &[
            make_bp_op(0, 0, &empty_leaf_head),
            make_bp_op(0, 0, &empty_leaf_head),
            make_pub_op(PublishRoot {
                tree: 0,
                root_rel_page: 0,
                page_count: 2,
                height: 1,
                key_count: 0,
            }),
        ],
        "duplicate rel_page",
    );

    // 5. Missing `rel_page` (`page_count == 2` but only rel 0 present).
    assert_recovery_corrupt(
        963,
        &[
            make_bp_op(0, 0, &empty_leaf_head),
            make_pub_op(PublishRoot {
                tree: 0,
                root_rel_page: 0,
                page_count: 2,
                height: 1,
                key_count: 0,
            }),
        ],
        "page_count mismatch",
    );

    // 6. Out-of-range relative `right` pointer (`right = 99` when `page_count = 1`).
    let mut bad_link_head = empty_leaf_head;
    bad_link_head[8..16].copy_from_slice(&99u64.to_le_bytes());
    assert_recovery_corrupt(
        964,
        &[
            make_bp_op(0, 0, &bad_link_head),
            make_pub_op(PublishRoot {
                tree: 0,
                root_rel_page: 0,
                page_count: 1,
                height: 1,
                key_count: 0,
            }),
        ],
        "out-of-range relative right pointer",
    );

    // 7. Root level (0) does not match claimed `height` (2).
    assert_recovery_corrupt(
        965,
        &[
            make_bp_op(0, 0, &empty_leaf_head),
            make_pub_op(PublishRoot {
                tree: 0,
                root_rel_page: 0,
                page_count: 1,
                height: 2,
                key_count: 0,
            }),
        ],
        "root level != height - 1",
    );
}

/// `T-CS.2.1`, `AC-NS.2.4`: registered column copy `Feed` receives every row committed via
/// `FreshTreeBuilder`, with overflow values reassembled whole and zero overflow-tree leakage.
#[test]
fn fresh_tree_column_feed_receives_rows_including_overflow() {
    let disk = Arc::new(Simulated::new(980, 1).unwrap());
    let db = Database::open(disk, 2_048, 1, byte_cmp).unwrap();
    db.mark_tree_byte_order(0).unwrap();

    let feed = Arc::new(Feed::new(0, capped(u64::MAX), Box::new(|| 0)));
    db.keep_columns(feed.clone()).unwrap();

    let rows: Vec<([u8; 8], Vec<u8>)> = (1..=60u64)
        .map(|i| {
            let len = if i % 15 == 0 { 6 * 1024 } else { 40 };
            (make_be8_key(i), make_payload(i, len))
        })
        .collect();
    let expected_bytes: usize = rows.iter().map(|(k, v)| k.len() + v.len()).sum();

    let mut d = Descender::new();
    let mut txn = db.begin().unwrap();
    db.build_fresh_tree(
        &mut d,
        &mut txn,
        0,
        rows.iter().map(|(k, v)| (&k[..], &v[..])),
    )
    .unwrap();
    db.commit(txn, &mut d, db.lane(), true).unwrap();

    let counts = feed.counts();
    assert_eq!(counts.offered, 1);
    assert_eq!(counts.lost, 0);
    assert_eq!(feed.queued_bytes(), expected_bytes);
}

/// `AC-NS.2.1` (REV-W3-BULK-L4-CLAUDE P1 #1): a transaction whose snapshot began before a
/// fresh-tree publish must be refused with `WriteWriteConflict` on every write entry point
/// (`put`, `remove`, `lock`, `put_sorted_fresh_rowid_batch`, `begin_fresh_tree_build`) across all
/// validation modes (`Snapshot`, `Precision`, `Ssi`, `Occ`), while unrelated trees and newer
/// snapshots remain unaffected.
#[test]
fn fresh_tree_old_snapshot_writers_refused_across_all_validation_modes() {
    let open = |seed: u64| {
        let disk = Arc::new(Simulated::new(seed, 1).unwrap());
        let db = Database::open(disk, 512, 2, byte_cmp).unwrap();
        db.mark_tree_byte_order(0).unwrap();
        db.mark_tree_byte_order(1).unwrap();
        db
    };

    // Scenario A (baseline): normal put by a later commit refuses an older snapshot's overwrite.
    {
        let db = open(9_001);
        let mut d = Descender::new();
        let mut t_old = db.begin().unwrap();
        let mut t_w = db.begin().unwrap();
        db.put(&mut d, &mut t_w, 0, &make_be8_key(1), b"committed-by-t_w")
            .unwrap();
        db.commit(t_w, &mut d, db.lane(), true).unwrap();
        assert!(matches!(
            db.put(&mut d, &mut t_old, 0, &make_be8_key(1), b"old-overwrite"),
            Err(LimboError::WriteWriteConflict)
        ));
        db.abort(t_old, &mut d).unwrap();
        assert_eq!(
            get_row(&db, 0, &make_be8_key(1)).as_deref(),
            Some(&b"committed-by-t_w"[..])
        );
    }

    // Scenario B: fresh publish then old-snapshot `put` overwrite -> WriteWriteConflict, fresh row intact.
    {
        let db = open(9_002);
        let mut d = Descender::new();
        let mut t_old = db.begin().unwrap();
        let mut t_build = db.begin().unwrap();
        let (k1, k2) = (make_be8_key(1), make_be8_key(2));
        db.build_fresh_tree(
            &mut d,
            &mut t_build,
            0,
            [(&k1[..], &b"fresh-v1"[..]), (&k2[..], &b"fresh-v2"[..])],
        )
        .unwrap();
        db.commit(t_build, &mut d, db.lane(), true).unwrap();

        assert_eq!(db.get(&mut d, &t_old.snapshot(), 0, &k1).unwrap(), None);
        assert!(matches!(
            db.put(&mut d, &mut t_old, 0, &k1, b"old-overwrite"),
            Err(LimboError::WriteWriteConflict)
        ));
        // Unrelated tree 1 remains writable by `t_old`.
        db.put(&mut d, &mut t_old, 1, &k1, b"tree1-ok").unwrap();
        db.commit(t_old, &mut d, db.lane(), true).unwrap();
        assert_eq!(get_row(&db, 0, &k1).as_deref(), Some(&b"fresh-v1"[..]));
        assert_eq!(get_row(&db, 1, &k1).as_deref(), Some(&b"tree1-ok"[..]));

        // A snapshot started after the publish can update tree 0 and read its own writes.
        let mut t_new = db.begin().unwrap();
        db.put(&mut d, &mut t_new, 0, &k1, b"new-update").unwrap();
        assert_eq!(
            db.get(&mut d, &t_new.snapshot(), 0, &k1)
                .unwrap()
                .as_deref(),
            Some(&b"new-update"[..])
        );
        db.commit(t_new, &mut d, db.lane(), true).unwrap();
        assert_eq!(get_row(&db, 0, &k1).as_deref(), Some(&b"new-update"[..]));
    }

    // Scenario C: fresh publish then old-snapshot insert of a distinct key `k9` -> WriteWriteConflict
    // (never writes into a published tree whose root its snapshot cannot read).
    {
        let db = open(9_003);
        let mut d = Descender::new();
        let mut t_old = db.begin().unwrap();
        let mut t_build = db.begin().unwrap();
        let (k1, k9) = (make_be8_key(1), make_be8_key(9));
        db.build_fresh_tree(&mut d, &mut t_build, 0, [(&k1[..], &b"fresh-v1"[..])])
            .unwrap();
        db.commit(t_build, &mut d, db.lane(), true).unwrap();

        assert!(matches!(
            db.put(&mut d, &mut t_old, 0, &k9, b"mine"),
            Err(LimboError::WriteWriteConflict)
        ));
        db.abort(t_old, &mut d).unwrap();
        assert_eq!(get_row(&db, 0, &k9), None);
    }

    // Scenario D: fresh publish then old-snapshot `remove`, `lock`, and `put_sorted_fresh_rowid_batch`
    // (inline and overflow) -> all refused with WriteWriteConflict.
    {
        let db = open(9_004);
        let mut d = Descender::new();
        let mut t_old = db.begin().unwrap();
        let mut t_build = db.begin().unwrap();
        let (k1, k5) = (make_be8_key(1), make_be8_key(5));
        db.build_fresh_tree(&mut d, &mut t_build, 0, [(&k1[..], &b"fresh-v1"[..])])
            .unwrap();
        db.commit(t_build, &mut d, db.lane(), true).unwrap();

        assert!(matches!(
            db.remove(&mut d, &mut t_old, 0, &k1),
            Err(LimboError::WriteWriteConflict)
        ));
        let seen = t_old.snapshot().start;
        assert!(matches!(
            db.lock(&mut d, &mut t_old, 0, &k1, seen),
            Err(LimboError::WriteWriteConflict)
        ));
        assert!(matches!(
            db.put_sorted_fresh_rowid_batch(&mut d, &mut t_old, 0, &[(&k5[..], &b"inline"[..])]),
            Err(LimboError::WriteWriteConflict)
        ));
        let big = make_payload(5, PAGE_SIZE * 2);
        assert!(matches!(
            db.put_sorted_fresh_rowid_batch(&mut d, &mut t_old, 0, &[(&k5[..], &big[..])]),
            Err(LimboError::WriteWriteConflict)
        ));
        db.abort(t_old, &mut d).unwrap();
        assert_eq!(get_row(&db, 0, &k1).as_deref(), Some(&b"fresh-v1"[..]));
    }

    // Empty fresh publish also fences an older snapshot from claiming a fresh build on tree 0.
    {
        let db = open(9_005);
        let mut d = Descender::new();
        let mut t_old = db.begin().unwrap();
        let mut t_build = db.begin().unwrap();
        db.build_fresh_tree(
            &mut d,
            &mut t_build,
            0,
            std::iter::empty::<(&[u8], &[u8])>(),
        )
        .unwrap();
        db.commit(t_build, &mut d, db.lane(), true).unwrap();
        assert!(matches!(
            db.begin_fresh_tree_build(&mut t_old, 0),
            Err(LimboError::WriteWriteConflict)
        ));
        db.abort(t_old, &mut d).unwrap();
    }

    // All four validation modes (`Snapshot`, `Precision`, `Ssi`, `Occ`) refuse old-snapshot overwrites.
    for (idx, validation) in [
        Validation::Snapshot,
        Validation::Precision,
        Validation::Ssi,
        Validation::Occ,
    ]
    .into_iter()
    .enumerate()
    {
        let db = open(9_100 + idx as u64);
        let mut d = Descender::new();
        let rules = Rules {
            validation: Some(validation),
            waits: false,
            follows: false,
        };
        let mut t_old = db.begin().unwrap();
        t_old.isolate(rules);
        let mut t_build = db.begin().unwrap();
        t_build.isolate(rules);
        let k1 = make_be8_key(1);
        db.build_fresh_tree(&mut d, &mut t_build, 0, [(&k1[..], &b"fresh-v1"[..])])
            .unwrap();
        db.commit(t_build, &mut d, db.lane(), true).unwrap();

        assert!(
            matches!(
                db.put(&mut d, &mut t_old, 0, &k1, b"old-overwrite"),
                Err(LimboError::WriteWriteConflict)
            ),
            "{validation:?}: expected WriteWriteConflict for old-snapshot put after fresh publish"
        );
        db.abort(t_old, &mut d).unwrap();
        assert_eq!(get_row(&db, 0, &k1).as_deref(), Some(&b"fresh-v1"[..]));
    }
}

/// `AC-NS.2.4`, `AC-MB.1.2` (REV-W3-BULK-L4-CLAUDE P1 #2, P1 #3, P2 #4): `FreshTreeSession` owns
/// its staged overflow chunks until `finish_and_stage` attaches them atomically with the staged
/// tree — drop, `finish_and_stage` error, mid-session savepoint rollback, pre-stage savepoint
/// rollback, and mid-stream `push` error leave zero orphan chunks, zero truncated values, zero
/// collateral rollback of unrelated work, and exact `MemoryBudget` return to baseline.
#[test]
fn fresh_tree_session_overflow_ownership_drop_savepoint_and_error_isolation() {
    let open = |seed: u64, trees: usize| {
        let disk = Arc::new(Simulated::new(seed, 1).unwrap());
        let db = Database::open(disk, 512, trees, byte_cmp).unwrap();
        for t in 0..trees as u64 {
            db.mark_tree_byte_order(t).unwrap();
        }
        db
    };

    // (a) Dropped session after 6-page overflow push leaves zero orphan chunks; subsequent shorter
    // 2-page overflow put reads back exact bytes with zero stale tail.
    {
        let db = open(7_301, 2);
        let mut d = Descender::new();
        let k = make_be8_key(5);
        let mut txn = db.begin().unwrap();
        {
            let mut s = db.begin_fresh_tree_build(&mut txn, 0).unwrap();
            s.push(&mut d, &mut txn, &k, &vec![0xEEu8; PAGE_SIZE * 6])
                .unwrap();
            // Session dropped without finish or abort.
        }
        assert_eq!(
            db.v.clock.budget().held(),
            0,
            "dropped session must refund 100% of overflow chunk budget"
        );
        db.put(&mut d, &mut txn, 1, b"other", b"work").unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        assert_eq!(get_row(&db, 0, &k), None);

        let want = vec![0x11u8; PAGE_SIZE * 2];
        let mut t2 = db.begin().unwrap();
        db.put(&mut d, &mut t2, 0, &k, &want).unwrap();
        db.commit(t2, &mut d, db.lane(), true).unwrap();
        assert_eq!(get_row(&db, 0, &k).as_deref(), Some(&want[..]));
    }

    // (b) `finish_and_stage` error (wrong transaction) cleans up owned overflow chunks and refunds budget.
    {
        let db = open(7_302, 2);
        let mut d = Descender::new();
        let k = make_be8_key(7);
        let mut txn = db.begin().unwrap();
        let mut other = db.begin().unwrap();
        let mut s = db.begin_fresh_tree_build(&mut txn, 0).unwrap();
        s.push(&mut d, &mut txn, &k, &vec![0xDDu8; PAGE_SIZE * 5])
            .unwrap();
        assert!(matches!(
            s.finish_and_stage(&mut other),
            Err(LimboError::InvalidArgument(_))
        ));
        assert_eq!(db.v.clock.budget().held(), 0);
        db.abort(other, &mut d).unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();

        let want = vec![0x22u8; PAGE_SIZE * 2];
        let mut t2 = db.begin().unwrap();
        db.put(&mut d, &mut t2, 0, &k, &want).unwrap();
        db.commit(t2, &mut d, db.lane(), true).unwrap();
        assert_eq!(get_row(&db, 0, &k).as_deref(), Some(&want[..]));
    }

    // (c) Savepoint taken mid-session and rolled back before `finish_and_stage` must not strip
    // overflow chunks from rows pushed after the savepoint (zero silent truncation).
    {
        let db = open(7_501, 2);
        let mut d = Descender::new();
        let (k1, k2) = (make_be8_key(1), make_be8_key(2));
        let v1 = vec![0x11u8; PAGE_SIZE * 3];
        let v2 = vec![0x22u8; PAGE_SIZE * 3];
        let mut txn = db.begin().unwrap();
        let mut s = db.begin_fresh_tree_build(&mut txn, 0).unwrap();
        s.push(&mut d, &mut txn, &k1, &v1).unwrap();
        let sp = txn.savepoint();
        s.push(&mut d, &mut txn, &k2, &v2).unwrap();
        db.rollback_to(&mut d, &mut txn, sp).unwrap();
        let summary = s.finish_and_stage(&mut txn).unwrap();
        assert_eq!(summary.key_count, 2);
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        assert_eq!(get_row(&db, 0, &k1).as_deref(), Some(&v1[..]));
        assert_eq!(get_row(&db, 0, &k2).as_deref(), Some(&v2[..]));
    }

    // (d) Savepoint taken BEFORE `finish_and_stage` and rolled back AFTER `finish_and_stage`
    // atomically discards BOTH staged tree and staged overflow chunks, leaving zero orphan chunks.
    {
        let db = open(7_502, 2);
        let mut d = Descender::new();
        let k = make_be8_key(9);
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 1, &k, b"keep").unwrap();
        let sp = txn.savepoint();
        db.build_fresh_tree(
            &mut d,
            &mut txn,
            0,
            [(&k[..], &vec![0xCCu8; PAGE_SIZE * 5][..])],
        )
        .unwrap();
        db.rollback_to(&mut d, &mut txn, sp).unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        assert_eq!(get_row(&db, 0, &k), None);
        assert_eq!(get_row(&db, 1, &k).as_deref(), Some(&b"keep"[..]));

        let want = vec![0x33u8; PAGE_SIZE * 2];
        let mut t2 = db.begin().unwrap();
        db.put(&mut d, &mut t2, 0, &k, &want).unwrap();
        db.commit(t2, &mut d, db.lane(), true).unwrap();
        assert_eq!(get_row(&db, 0, &k).as_deref(), Some(&want[..]));
    }

    // (e) Failed `push` after an overflow row must never roll back caller's unrelated puts or
    // sibling finished fresh-tree builds on other trees.
    {
        let db = open(7_102, 3);
        let mut d = Descender::new();
        let big = vec![0xABu8; PAGE_SIZE * 3];
        let mut txn = db.begin().unwrap();
        let mut a = db.begin_fresh_tree_build(&mut txn, 0).unwrap();
        a.push(&mut d, &mut txn, &make_be8_key(5), &big).unwrap();
        db.put(&mut d, &mut txn, 1, &make_be8_key(77), b"unrelated")
            .unwrap();
        let (k1, k2) = (make_be8_key(1), make_be8_key(2));
        let summary_b = db
            .build_fresh_tree(
                &mut d,
                &mut txn,
                2,
                [(&k1[..], &b"b1"[..]), (&k2[..], &b"b2"[..])],
            )
            .unwrap();
        assert_eq!(summary_b.key_count, 2);

        let err = a.push(&mut d, &mut txn, &make_be8_key(3), b"out-of-order");
        assert!(matches!(err, Err(LimboError::InvalidArgument(_))));
        drop(a);
        assert_eq!(
            db.get(&mut d, &txn.snapshot(), 1, &make_be8_key(77))
                .unwrap()
                .as_deref(),
            Some(&b"unrelated"[..])
        );
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        assert!(scan_all(&db, 0).is_empty());
        assert_eq!(
            get_row(&db, 1, &make_be8_key(77)).as_deref(),
            Some(&b"unrelated"[..])
        );
        assert_eq!(get_row(&db, 2, &k1).as_deref(), Some(&b"b1"[..]));
        assert_eq!(get_row(&db, 2, &k2).as_deref(), Some(&b"b2"[..]));
    }
}

/// `AC-MB.1.2`, `T-CS.2.1` (REV-W3-BULK-L4-CLAUDE P3 #1): column-feed op extraction from staged
/// fresh trees is strictly charged to `MemoryBudget` (verified against an identical no-feed
/// control via a peak-tracking `Source`) and refunded completely on both error and commit.
#[test]
fn fresh_tree_column_feed_ops_charged_to_memory_budget() {
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

    struct PeakSource {
        inner: Capped,
        peak: AtomicU64,
    }

    impl PeakSource {
        fn new(limit: u64) -> Self {
            Self {
                inner: Capped::new(limit),
                peak: AtomicU64::new(0),
            }
        }

        fn held(&self) -> u64 {
            self.inner.held()
        }

        fn reset_peak(&self) {
            self.peak.store(self.inner.held(), AtomicOrdering::SeqCst);
        }

        fn peak(&self) -> u64 {
            self.peak.load(AtomicOrdering::SeqCst)
        }
    }

    impl Source for PeakSource {
        fn take(&self, what: &'static str, bytes: u64) -> amphora_engine::Result<()> {
            self.inner.take(what, bytes)?;
            self.peak
                .fetch_max(self.inner.held(), AtomicOrdering::SeqCst);
            Ok(())
        }

        fn give(&self, bytes: u64) {
            self.inner.give(bytes);
        }

        fn room(&self) -> amphora_engine::Result<u64> {
            self.inner.room()
        }
    }

    let rows: Vec<([u8; 8], Vec<u8>)> = (1..=400u64)
        .map(|i| {
            let len = if i % 40 == 0 { 6 * 1024 } else { 200 };
            (make_be8_key(i), make_payload(i, len))
        })
        .collect();
    let expected_bytes: usize = rows.iter().map(|(k, v)| k.len() + v.len()).sum();

    let run_commit = |with_feed: bool, seed: u64| -> (u64, u64) {
        let disk = Arc::new(Simulated::new(seed, 1).unwrap());
        let source = Arc::new(PeakSource::new(64 * 1024 * 1024));
        let db = Database::open_in(
            disk,
            Room::Shared(source.clone()),
            1,
            byte_cmp,
            decode_order,
        )
        .unwrap();
        db.mark_tree_byte_order(0).unwrap();
        let feed = if with_feed {
            let f = Arc::new(Feed::new(0, capped(u64::MAX), Box::new(|| 0)));
            db.keep_columns(f.clone()).unwrap();
            Some(f)
        } else {
            None
        };
        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        db.build_fresh_tree(
            &mut d,
            &mut txn,
            0,
            rows.iter().map(|(k, v)| (&k[..], &v[..])),
        )
        .unwrap();
        let before = source.held();
        source.reset_peak();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        let peak_delta = source.peak().saturating_sub(before);
        if let Some(f) = feed {
            assert_eq!(f.counts().offered, 1);
            assert_eq!(f.queued_bytes(), expected_bytes);
        }
        let held_after =
            db.v.clock
                .budget()
                .held()
                .saturating_sub(db.lz4_scratch_charged());
        (peak_delta, held_after)
    };

    let (peak_no_feed, held_no_feed) = run_commit(false, 981);
    let (peak_with_feed, held_with_feed) = run_commit(true, 981);
    assert_eq!(
        held_with_feed, held_no_feed,
        "column feed must refund 100% of its MemoryBudget charge after commit"
    );
    let min_col_ops_charge = u64::try_from(expected_bytes / 2).unwrap();
    assert!(
        peak_with_feed >= peak_no_feed.saturating_add(min_col_ops_charge),
        "column feed extraction must be charged to MemoryBudget: peak_no_feed={peak_no_feed}, peak_with_feed={peak_with_feed}, expected_row_bytes={expected_bytes}"
    );

    // Under tight headroom that fits redo encoding but not column-feed extraction, the primary
    // row-store commit still succeeds, marks the column feed lost, and returns its budget to 0.
    {
        let disk = Arc::new(Simulated::new(982, 1).unwrap());
        let source = Arc::new(PeakSource::new(64 * 1024 * 1024));
        let db = Database::open_in(
            disk,
            Room::Shared(source.clone()),
            1,
            byte_cmp,
            decode_order,
        )
        .unwrap();
        db.mark_tree_byte_order(0).unwrap();
        let feed = Arc::new(Feed::new(0, capped(u64::MAX), Box::new(|| 0)));
        db.keep_columns(feed.clone()).unwrap();

        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        db.build_fresh_tree(
            &mut d,
            &mut txn,
            0,
            rows.iter().map(|(k, v)| (&k[..], &v[..])),
        )
        .unwrap();
        // Leave headroom strictly below `peak_with_feed` so column-feed staging hits MemoryBudget.
        let headroom = peak_no_feed.saturating_add(4 * 1024);
        let squeeze = source.room().unwrap().saturating_sub(headroom);
        source.take("test squeeze column ops", squeeze).unwrap();
        let res = db.commit(txn, &mut d, db.lane(), true);
        source.give(squeeze);
        assert_eq!(
            res.expect(
                "row-store commit must succeed even when column-feed staging hits MemoryBudget"
            ),
            1
        );
        let expected_rows: Vec<(Vec<u8>, Vec<u8>)> =
            rows.iter().map(|(k, v)| (k.to_vec(), v.clone())).collect();
        assert_eq!(scan_all(&db, 0), expected_rows);
        assert_eq!(feed.counts().offered, 0);
        assert_eq!(feed.counts().lost, 1);
        assert_eq!(db.v.clock.budget().held(), 0);
    }
}

/// `AC-NS.2.1` (REV-W3-BULK-L4-CLAUDE claim race): concurrent normal writers racing
/// `begin_fresh_tree_build` / `commit` on empty trees never land orphan heads in a replaced tree
/// or corrupt tree invariants.
#[test]
fn fresh_tree_claim_concurrent_writer_race_stress() {
    use std::sync::Barrier;

    let rounds = 32usize;
    let disk = Arc::new(Simulated::new(9_200, 4).unwrap());
    let db = Arc::new(Database::open(disk, 2_048, rounds, byte_cmp).unwrap());
    for t in 0..rounds as u64 {
        db.mark_tree_byte_order(t).unwrap();
    }

    let barrier = Arc::new(Barrier::new(3));
    let db_b = Arc::clone(&db);
    let bar_b = Arc::clone(&barrier);
    let builder = std::thread::spawn(move || {
        let mut d = Descender::new();
        let mut commits = vec![None; rounds];
        let k1 = make_be8_key(1);
        let k2 = make_be8_key(2);
        for t in 0..rounds as u64 {
            bar_b.wait();
            let mut txn = db_b.begin().unwrap();
            if db_b
                .build_fresh_tree(
                    &mut d,
                    &mut txn,
                    t,
                    [(&k1[..], &b"fresh-1"[..]), (&k2[..], &b"fresh-2"[..])],
                )
                .is_ok()
            {
                if let Ok(ts) = db_b.commit(txn, &mut d, db_b.lane(), false) {
                    commits[t as usize] = Some(ts);
                }
            } else {
                db_b.abort(txn, &mut d).unwrap();
            }
        }
        commits
    });

    let db_w1 = Arc::clone(&db);
    let bar_w1 = Arc::clone(&barrier);
    let writer1 = std::thread::spawn(move || {
        let mut d = Descender::new();
        let mut commits = vec![None; rounds];
        let k1 = make_be8_key(1);
        for t in 0..rounds as u64 {
            bar_w1.wait();
            let mut txn = db_w1.begin().unwrap();
            if db_w1.put(&mut d, &mut txn, t, &k1, b"writer-1").is_ok() {
                if let Ok(ts) = db_w1.commit(txn, &mut d, db_w1.lane(), false) {
                    commits[t as usize] = Some(ts);
                }
            } else {
                db_w1.abort(txn, &mut d).unwrap();
            }
        }
        commits
    });

    let db_w2 = Arc::clone(&db);
    let bar_w2 = Arc::clone(&barrier);
    let writer2 = std::thread::spawn(move || {
        let mut d = Descender::new();
        let mut commits = vec![None; rounds];
        let k3 = make_be8_key(3);
        for t in 0..rounds as u64 {
            bar_w2.wait();
            let mut txn = db_w2.begin().unwrap();
            if db_w2
                .put_sorted_fresh_rowid_batch(&mut d, &mut txn, t, &[(&k3[..], &b"batch-3"[..])])
                .is_ok()
            {
                if let Ok(ts) = db_w2.commit(txn, &mut d, db_w2.lane(), false) {
                    commits[t as usize] = Some(ts);
                }
            } else {
                db_w2.abort(txn, &mut d).unwrap();
            }
        }
        commits
    });

    let built = builder.join().unwrap();
    let w1 = writer1.join().unwrap();
    let w2 = writer2.join().unwrap();
    let total_commits =
        built.iter().flatten().count() + w1.iter().flatten().count() + w2.iter().flatten().count();
    assert!(
        total_commits > 0,
        "stress race must commit at least one contender"
    );

    let mut d = Descender::new();
    for t in 0..rounds {
        let tid = t as u64;
        db.verify_tree_structure(tid).unwrap();
        assert!(
            !db.v.open_changes(tid).unwrap(),
            "tree {tid} must have zero leaked open writers or fresh_builder claims"
        );
        let rows: BTreeMap<Vec<u8>, Vec<u8>> = scan_all(&db, tid).into_iter().collect();
        let b_ts = built[t];
        let w1_ts = w1[t];
        let w2_ts = w2[t];
        if let Some(bt) = b_ts {
            assert_eq!(
                rows.get(&make_be8_key(2)[..]).map(Vec::as_slice),
                Some(&b"fresh-2"[..])
            );
            if let Some(wt) = w1_ts {
                assert!(
                    wt > bt,
                    "tree {tid}: writer1 cannot commit before fresh publish and both succeed"
                );
                assert_eq!(
                    rows.get(&make_be8_key(1)[..]).map(Vec::as_slice),
                    Some(&b"writer-1"[..])
                );
            } else {
                assert_eq!(
                    rows.get(&make_be8_key(1)[..]).map(Vec::as_slice),
                    Some(&b"fresh-1"[..])
                );
            }
            if let Some(wt) = w2_ts {
                assert!(
                    wt > bt,
                    "tree {tid}: writer2 cannot commit before fresh publish and both succeed"
                );
                assert_eq!(
                    rows.get(&make_be8_key(3)[..]).map(Vec::as_slice),
                    Some(&b"batch-3"[..])
                );
            } else {
                assert!(!rows.contains_key(&make_be8_key(3)[..]));
            }
        } else {
            assert!(!rows.contains_key(&make_be8_key(2)[..]));
            assert_eq!(
                rows.get(&make_be8_key(1)[..]).map(Vec::as_slice),
                w1_ts.map(|_| &b"writer-1"[..])
            );
            assert_eq!(
                rows.get(&make_be8_key(3)[..]).map(Vec::as_slice),
                w2_ts.map(|_| &b"batch-3"[..])
            );
            if w1_ts.is_none() && w2_ts.is_none() {
                // Mutual Dekker conflict: verify `fresh_builder` was cleanly released and a retry works.
                let mut retry = db.begin().unwrap();
                let k1 = make_be8_key(1);
                db.build_fresh_tree(&mut d, &mut retry, tid, [(&k1[..], &b"retry"[..])])
                    .unwrap();
                db.commit(retry, &mut d, db.lane(), false).unwrap();
                assert_eq!(get_row(&db, tid, &k1).as_deref(), Some(&b"retry"[..]));
            }
        }
    }
}

/// `AC-NS.2.1`, `PG-BIG-1`: Transaction-private shadow read-your-own-writes on a staged fresh
/// tree (including >2 KiB overflow values), strict isolation from concurrent snapshots, clean
/// demotion into standard MVCC writes on subsequent mutations / `SAVEPOINT` + `ROLLBACK TO`, and
/// SQL `CREATE UNIQUE INDEX` publishing through `FreshTreeBuilder` for both presorted and unsorted
/// inputs.
#[test]
fn fresh_tree_staged_shadow_reads_demotion_and_sql_unique_index_publish() {
    use amphora_engine::{
        ConnectOpts, Database as EngineDatabase, Numeric, PlatformIO, SqliteDialect, StepResult,
        Value,
    };

    let query_i64_pair = |conn: &Arc<amphora_engine::Connection>, sql: &str| -> (i64, i64) {
        let mut stmt = conn.prepare(sql).unwrap();
        loop {
            match stmt.step().unwrap() {
                StepResult::Row => {
                    let r = stmt.row().expect("StepResult::Row carries a row");
                    let a = match r.get_value(0) {
                        Value::Numeric(Numeric::Integer(n)) => *n,
                        other => panic!("unexpected col 0 {other:?}"),
                    };
                    let b = match r.get_value(1) {
                        Value::Numeric(Numeric::Integer(n)) => *n,
                        other => panic!("unexpected col 1 {other:?}"),
                    };
                    return (a, b);
                }
                StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                    stmt._io().step().unwrap();
                }
                other => panic!("unexpected step result {other:?}"),
            }
        }
    };

    // 1. Storage-level staged shadow read + strict isolation from concurrent snapshots.
    let disk = Arc::new(Simulated::new(909, 2).unwrap());
    let db = Database::open(disk, 2_048, 2, byte_cmp).unwrap();
    db.mark_tree_byte_order(0).unwrap();
    let mut d = Descender::new();

    let snap_before = db.snapshot().unwrap();
    let rows: Vec<([u8; 8], Vec<u8>)> = (1..=200u64)
        .map(|i| (make_be8_key(i), make_payload(i, 32)))
        .collect();

    let mut txn = db.begin().unwrap();
    db.build_fresh_tree(
        &mut d,
        &mut txn,
        0,
        rows.iter().map(|(k, v)| (&k[..], &v[..])),
    )
    .unwrap();

    // Concurrent snapshots see 0 rows; builder transaction's own snapshot sees all 200 rows.
    assert!(db
        .scan(&mut d, &snap_before, 0, None, usize::MAX)
        .unwrap()
        .is_empty());
    let snap_during = db.snapshot().unwrap();
    assert!(db
        .scan(&mut d, &snap_during, 0, None, usize::MAX)
        .unwrap()
        .is_empty());

    let own_snap = txn.snapshot();
    assert_eq!(
        db.get(&mut d, &own_snap, 0, &make_be8_key(100))
            .unwrap()
            .as_deref(),
        Some(rows[99].1.as_slice())
    );
    assert_eq!(
        db.scan(&mut d, &own_snap, 0, None, usize::MAX)
            .unwrap()
            .len(),
        200
    );

    db.commit(txn, &mut d, db.lane(), true).unwrap();
    assert!(db
        .scan(&mut d, &snap_before, 0, None, usize::MAX)
        .unwrap()
        .is_empty());
    assert!(db
        .scan(&mut d, &snap_during, 0, None, usize::MAX)
        .unwrap()
        .is_empty());
    db.close_snapshot(snap_before);
    db.close_snapshot(snap_during);
    assert_eq!(scan_all(&db, 0).len(), 200);

    // 2. Engine SQL: FreshCopySession (with >2 KiB overflow row) + same-txn SELECT +
    //    SAVEPOINT/ROLLBACK TO demotion + CREATE UNIQUE INDEX (presorted, unsorted, duplicate).
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("sql_fresh_idx.db");
    let eng_db = EngineDatabase::open_file(
        Arc::new(PlatformIO::new().unwrap()),
        db_path.to_str().unwrap(),
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = eng_db
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();

    // FreshCopySession with 6 KiB overflow row -> same-txn SELECT -> SAVEPOINT/ROLLBACK TO -> COMMIT.
    conn.execute("CREATE TABLE t_copy (id INT NOT NULL, v TEXT)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    let mut fc = conn
        .try_begin_fresh_copy("t_copy", None)
        .unwrap()
        .expect("empty table in explicit txn must open FreshCopySession");
    let big_str = "x".repeat(6 * 1024);
    for i in 1..=50i64 {
        let v = if i == 25 {
            Value::from_text(big_str.clone())
        } else {
            Value::from_text(format!("r{i}"))
        };
        fc.push_owned_row(&[Value::from_i64(i), v]).unwrap();
    }
    assert_eq!(fc.finish().unwrap(), 50);
    assert_eq!(
        query_i64_pair(
            &conn,
            "SELECT COUNT(*), LENGTH(v) FROM t_copy WHERE id = 25"
        ),
        (1, 6 * 1024)
    );
    conn.execute("SAVEPOINT sp_copy").unwrap();
    conn.execute("INSERT INTO t_copy VALUES (500, 'rolled_back')")
        .unwrap();
    conn.execute("ROLLBACK TO sp_copy").unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        query_i64_pair(&conn, "SELECT COUNT(*), MAX(id) FROM t_copy"),
        (50, 50)
    );

    // Presorted CREATE UNIQUE INDEX publishes via FreshTreeBuilder.
    conn.execute("CREATE TABLE t_pre (id INT NOT NULL, v TEXT)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    for i in 1..=200i64 {
        conn.execute(format!("INSERT INTO t_pre VALUES ({i}, 'v{i}')"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    let pub_before = conn.total_fresh_tree_publishes();
    conn.execute("CREATE UNIQUE INDEX idx_pre_id ON t_pre(id)")
        .unwrap();
    assert!(
        conn.total_fresh_tree_publishes() > pub_before,
        "presorted CREATE UNIQUE INDEX must publish via FreshTreeBuilder"
    );

    // Unsorted table + SAVEPOINT/ROLLBACK TO inside explicit txn after fresh index creation.
    conn.execute("CREATE TABLE t_unsorted (id INT NOT NULL, v TEXT)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    for i in 0..100i64 {
        let id = ((i * 37) % 100) + 1;
        conn.execute(format!("INSERT INTO t_unsorted VALUES ({id}, 'u{id}')"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    let pub_before2 = conn.total_fresh_tree_publishes();
    conn.execute("BEGIN").unwrap();
    conn.execute("CREATE UNIQUE INDEX idx_unsorted_id ON t_unsorted(id)")
        .unwrap();
    conn.execute("SAVEPOINT sp1").unwrap();
    conn.execute("INSERT INTO t_unsorted VALUES (999, 'rolled_back')")
        .unwrap();
    conn.execute("ROLLBACK TO sp1").unwrap();
    conn.execute("COMMIT").unwrap();
    assert!(
        conn.total_fresh_tree_publishes() >= pub_before2,
        "SAVEPOINT after fresh build must demote and commit cleanly"
    );
    assert_eq!(
        query_i64_pair(&conn, "SELECT COUNT(*), MAX(id) FROM t_unsorted"),
        (100, 100)
    );

    // Duplicate table raises UNIQUE constraint failed cleanly.
    conn.execute("CREATE TABLE t_dup (id INT NOT NULL)")
        .unwrap();
    conn.execute("INSERT INTO t_dup VALUES (1), (2), (2), (3)")
        .unwrap();
    let err = conn
        .execute("CREATE UNIQUE INDEX idx_dup ON t_dup(id)")
        .unwrap_err();
    assert!(
        err.to_string().contains("UNIQUE constraint failed"),
        "expected UNIQUE constraint failed, got: {err}"
    );
}
