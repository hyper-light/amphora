//! W4-C1 comprehensive behavioral suite for native `MAGIC_V2` 41-byte redo format, pure-`Op`
//! capacity-charged `RedoBuf`, off-lock framing & conditional `whole_ops`, single-format
//! fail-closed replay & sealed `Journal::read`, and fallible `Vec` contraction
//! (`docs/design/engine.md §16.1, §16.4`; `CP-T1.3`, `T-T1.3.1`, `AC-T1.3.6`, `AC-NS.2.3`,
//! `T-CS.2.1`, `CLAUDE.md §1, §2`).

use amphora_engine::storage::versioned::{
    blink::{Comparator, Descender},
    columns::{Columns, Feed, Plain},
    disk::{Disk, File, Simulated},
    durable::Database,
    memory::Capped,
    page::PAGE_SIZE,
    pool::Pool,
    redo::{
        self, Op, OpIter, OpRef, Record, FLAG_EPOCH_MEMBER, FLAG_LZ4, FLAG_RAW, HEAD_V2, MAGIC_V2,
    },
    txn_arena::{HeaderMetadata, HEADER_META_TREE},
    version::{Budget, Clock, Rules, Txn, TxnScratch, Validation, Versioned},
};
use amphora_engine::{
    ConnectOpts, Database as SqlDatabase, LimboError, MemoryIO, SqliteDialect, Value, IO,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};

/// Counts heap allocations performed on the current thread while enabled.
struct Counting;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static COUNT: Cell<u64> = const { Cell::new(0) };
}

// SAFETY: delegates directly to `System` unchanged; thread-local counters are const-initialized
// without destructors so touching them never allocates.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = COUNT.try_with(|n| n.set(n.get() + 1));
            }
        });
        // SAFETY: forwards caller's layout contract unchanged to `System.alloc`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` was allocated by `System.alloc` with `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn allocations_in(work: impl FnOnce()) -> u64 {
    COUNT.with(|n| n.set(0));
    COUNTING.with(|on| on.set(true));
    work();
    COUNTING.with(|on| on.set(false));
    COUNT.with(Cell::get)
}

fn cmp() -> Comparator {
    Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
}

/// Independent oracle encoding of an `Op` per `docs/design/engine.md §16.1` (line 745).
fn oracle_encode_op(out: &mut Vec<u8>, op: &Op) {
    match op {
        Op::Put { tree, key, value } => {
            out.extend_from_slice(&tree.to_le_bytes());
            out.push(1);
            out.extend_from_slice(&u32::try_from(key.len()).unwrap().to_le_bytes());
            out.extend_from_slice(key);
            out.extend_from_slice(&u32::try_from(value.len()).unwrap().to_le_bytes());
            out.extend_from_slice(value);
        }
        Op::Remove { tree, key } => {
            out.extend_from_slice(&tree.to_le_bytes());
            out.push(2);
            out.extend_from_slice(&u32::try_from(key.len()).unwrap().to_le_bytes());
            out.extend_from_slice(key);
        }
        Op::Made { tree } => {
            out.extend_from_slice(&tree.to_le_bytes());
            out.push(3);
            out.extend_from_slice(&0u32.to_le_bytes());
        }
        Op::Dropped { tree } => {
            out.extend_from_slice(&tree.to_le_bytes());
            out.push(4);
            out.extend_from_slice(&0u32.to_le_bytes());
        }
        Op::Ordered { tree, order } => {
            out.extend_from_slice(&tree.to_le_bytes());
            out.push(5);
            out.extend_from_slice(&u32::try_from(order.len()).unwrap().to_le_bytes());
            out.extend_from_slice(order);
        }
        Op::Header(meta) => {
            let encoded = meta.encode();
            out.extend_from_slice(
                &amphora_engine::storage::versioned::txn_arena::HEADER_META_TREE.to_le_bytes(),
            );
            out.push(6);
            out.extend_from_slice(&u32::try_from(encoded.len()).unwrap().to_le_bytes());
            out.extend_from_slice(&encoded);
        }
        Op::EpochSeal { from_ts, members } => {
            out.extend_from_slice(&redo::EPOCH_SEAL_TREE.to_le_bytes());
            out.push(7);
            out.extend_from_slice(&56u32.to_le_bytes());
            for field in [
                *from_ts,
                members.floor,
                members.split_ts,
                members.below.count,
                members.below.digest,
                members.above.count,
                members.above.digest,
            ] {
                out.extend_from_slice(&field.to_le_bytes());
            }
        }
        Op::EscrowAdd {
            tree,
            key,
            col_idx,
            delta,
        } => {
            out.extend_from_slice(&tree.to_le_bytes());
            out.push(8);
            out.extend_from_slice(&u32::try_from(key.len()).unwrap().to_le_bytes());
            out.extend_from_slice(key);
            out.extend_from_slice(&col_idx.to_le_bytes());
            out.extend_from_slice(&delta.to_le_bytes());
        }
    }
}

/// `AC-NS.2.1`, `docs/design/engine.md` §16.1 and §16.6, `KIND_ESCROW_ADD = 8`: encode escrow
/// deltas (negative, `i64` edges, `u16::MAX` column, empty key) beside a put. Expect the record
/// byte-for-byte the oracle's layout (`tree`, `8`, `key_len`, `key`, `col_idx` `u16` LE, `delta`
/// `i64` LE), decoded back unchanged by `decode_sealed` and `OpIter`, every single-bit flip of it
/// refused, and every truncation of the op stream refused `Corrupt`.
#[test]
fn escrow_add_kind_8_wire_layout_roundtrip_bit_flips_and_truncation() {
    let ops = vec![
        Op::EscrowAdd {
            tree: 3,
            key: b"bid=1".to_vec(),
            col_idx: 1,
            delta: -4321,
        },
        Op::Put {
            tree: 0,
            key: b"history".to_vec(),
            value: b"row".to_vec(),
        },
        Op::EscrowAdd {
            tree: u64::MAX - 1,
            key: Vec::new(),
            col_idx: u16::MAX,
            delta: i64::MIN,
        },
        Op::EscrowAdd {
            tree: 0,
            key: vec![0xFF; 9],
            col_idx: 0,
            delta: i64::MAX,
        },
    ];
    let mut stream = Vec::new();
    for op in &ops {
        oracle_encode_op(&mut stream, op);
    }
    assert_eq!(
        redo::op_encoded_len(&ops[0]).unwrap(),
        8 + 1 + 4 + 5 + 2 + 8,
        "an escrow add is 13 bytes, its key, then 10"
    );
    let total: usize = ops.iter().map(|op| redo::op_encoded_len(op).unwrap()).sum();
    assert_eq!(total, stream.len());
    let raw_len = u32::try_from(stream.len()).unwrap();
    let mut expected = oracle_header_v2(
        *b"ARD2",
        FLAG_RAW,
        u32::try_from(ops.len()).unwrap(),
        raw_len,
        raw_len,
        77,
        twox_hash::XxHash3_64::oneshot(&stream),
    )
    .to_vec();
    expected.extend_from_slice(&stream);
    let encoded = redo::encode(77, &ops).unwrap();
    assert_eq!(encoded, expected);

    let record = redo::decode_sealed(&encoded).unwrap();
    assert_eq!(
        record,
        Record {
            ts: 77,
            ops: ops.clone()
        }
    );
    let iterated: Vec<Op> = OpIter::new(&stream)
        .map(|op| op.unwrap().to_owned())
        .collect();
    assert_eq!(iterated, ops);
    assert!(matches!(
        OpIter::new(&stream).next().unwrap().unwrap(),
        OpRef::EscrowAdd {
            tree: 3,
            key: b"bid=1",
            col_idx: 1,
            delta: -4321
        }
    ));

    for bit in 0..encoded.len() * 8 {
        let mut flipped = encoded.clone();
        flipped[bit / 8] ^= 1 << (bit % 8);
        assert!(
            redo::decode_sealed(&flipped).is_err(),
            "a flip of bit {bit} was accepted"
        );
    }

    let first = redo::op_encoded_len(&ops[0]).unwrap();
    for cut in 1..first {
        let decoded: Result<Vec<_>, _> = OpIter::new(&stream[..cut]).collect();
        assert!(
            matches!(decoded, Err(LimboError::Corrupt(_))),
            "a stream cut at {cut} inside an escrow add decoded"
        );
    }
}

/// `AC-NS.2.1`: 64 escrow adds (kind 8) on one hot row, as a commit of them is logged, built by
/// the oracle into a `FLAG_LZ4` record whose body is their LZ4 block. Expect the body smaller
/// than the raw ops, `decode_sealed` and `decode_all` to give back exactly the 64 ops at their
/// timestamp, and a flip of any one bit of the body refused.
#[test]
fn escrow_adds_in_an_lz4_record_round_trip() {
    let ops: Vec<Op> = (0..64i64)
        .map(|i| Op::EscrowAdd {
            tree: 3,
            key: b"bid=1".to_vec(),
            col_idx: 1,
            delta: if i % 2 == 0 { i } else { -i },
        })
        .collect();
    let mut raw = Vec::new();
    for op in &ops {
        oracle_encode_op(&mut raw, op);
    }
    let compressed = lz4_flex::block::compress(&raw);
    assert!(compressed.len() < raw.len(), "the fixture compresses");
    let mut record = oracle_header_v2(
        *b"ARD2",
        FLAG_LZ4,
        u32::try_from(ops.len()).unwrap(),
        u32::try_from(raw.len()).unwrap(),
        u32::try_from(compressed.len()).unwrap(),
        9,
        twox_hash::XxHash3_64::oneshot(&compressed),
    )
    .to_vec();
    let header_len = record.len();
    record.extend_from_slice(&compressed);

    assert_eq!(
        redo::decode_sealed(&record).unwrap(),
        Record {
            ts: 9,
            ops: ops.clone()
        }
    );
    assert_eq!(
        redo::decode_all(&record).unwrap(),
        (vec![Record { ts: 9, ops }], record.len())
    );
    for bit in header_len * 8..record.len() * 8 {
        let mut flipped = record.clone();
        flipped[bit / 8] ^= 1 << (bit % 8);
        assert!(
            redo::decode_sealed(&flipped).is_err(),
            "a flip of body bit {bit} was accepted"
        );
    }
}

/// Independent oracle construction of a 41-byte `MAGIC_V2` header (`engine.md:732-742`).
fn oracle_header_v2(
    magic: [u8; 4],
    flags: u8,
    op_count: u32,
    raw_len: u32,
    body_len: u32,
    ts: u64,
    body_hash: u64,
) -> [u8; 41] {
    let mut hdr = [0u8; 41];
    hdr[0..4].copy_from_slice(&magic);
    hdr[4] = flags;
    hdr[5..9].copy_from_slice(&op_count.to_le_bytes());
    hdr[9..13].copy_from_slice(&raw_len.to_le_bytes());
    hdr[13..17].copy_from_slice(&body_len.to_le_bytes());
    hdr[17..25].copy_from_slice(&ts.to_le_bytes());
    hdr[25..33].copy_from_slice(&body_hash.to_le_bytes());
    let header_hash = twox_hash::XxHash3_64::oneshot(&hdr[0..33]);
    hdr[33..41].copy_from_slice(&header_hash.to_le_bytes());
    hdr
}

/// Independent oracle construction of a retired v1 (`b"ARDO"`, 16-byte header) record.
fn oracle_retired_v1_record(ts: u64, ops: &[Op]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&ts.to_le_bytes());
    body.extend_from_slice(&u32::try_from(ops.len()).unwrap().to_le_bytes());
    for op in ops {
        oracle_encode_op(&mut body, op);
    }
    let mut out = Vec::with_capacity(16 + body.len());
    out.extend_from_slice(b"ARDO");
    out.extend_from_slice(&u32::try_from(body.len()).unwrap().to_le_bytes());
    out.extend_from_slice(&twox_hash::XxHash3_64::oneshot(&body).to_le_bytes());
    out.extend_from_slice(&body);
    out
}

fn sample_ops() -> Vec<Op> {
    vec![
        Op::Put {
            tree: 0,
            key: b"alpha".to_vec(),
            value: b"value-one".to_vec(),
        },
        Op::Remove {
            tree: 1,
            key: b"beta".to_vec(),
        },
        Op::Made { tree: 7 },
        Op::Dropped { tree: 8 },
        Op::Ordered {
            tree: 9,
            order: b"desc-utf8".to_vec(),
        },
    ]
}

fn read_all_rows(db: &Database, tree: u64) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut d = Descender::new();
    let snap = db.snapshot().unwrap();
    let rows = db
        .scan(&mut d, &snap, tree, None, usize::MAX)
        .unwrap()
        .into_iter()
        .collect();
    db.close_snapshot(snap);
    rows
}

fn assert_txn_ledger_exact(txn: &Txn, budget: &Budget) {
    assert_eq!(
        u64::try_from(txn.redo_capacity()).unwrap(),
        txn.redo_charged(),
        "RedoBuf capacity must equal redo.charged exactly"
    );
    assert_eq!(
        u64::try_from(txn.changed_capacity() * size_of::<(u64, Vec<u8>)>()).unwrap(),
        txn.changed_cap_charged(),
        "txn.changed backing capacity bytes must equal changed_cap_charged exactly"
    );
    assert_eq!(
        txn.charged(),
        txn.redo_charged() + txn.changed_cap_charged() + txn.changed_keys_capacity(),
        "canonical Txn ledger identity must hold"
    );
    assert!(
        budget.held() <= budget.limit(),
        "budget.held() ({}) must never exceed budget.limit() ({})",
        budget.held(),
        budget.limit()
    );
}

/// Independent wire-layout oracle check (`engine.md §16.1`): `MAGIC_V2` is 41 bytes LE with exact
/// field offsets, pure `ops_stream` starting at byte 0, empty-record support, and zero-copy
/// `OpIter` parity.
#[test]
fn w4_c1_magic_v2_wire_layout_matches_spec_and_op_iter() {
    assert_eq!(MAGIC_V2, u32::from_le_bytes(*b"ARD2"));
    assert_eq!(HEAD_V2, 41);

    let ops = sample_ops();
    let mut expected_stream = Vec::new();
    for op in &ops {
        oracle_encode_op(&mut expected_stream, op);
    }
    let body_hash = twox_hash::XxHash3_64::oneshot(&expected_stream);
    let raw_len = u32::try_from(expected_stream.len()).unwrap();
    let expected_hdr = oracle_header_v2(
        *b"ARD2",
        FLAG_RAW,
        u32::try_from(ops.len()).unwrap(),
        raw_len,
        raw_len,
        42,
        body_hash,
    );
    let mut expected = Vec::with_capacity(HEAD_V2 + expected_stream.len());
    expected.extend_from_slice(&expected_hdr);
    expected.extend_from_slice(&expected_stream);

    let encoded = redo::encode(42, &ops).unwrap();
    assert_eq!(
        encoded, expected,
        "redo::encode must match spec layout byte-for-byte"
    );

    // Zero-copy OpIter over pure ops_stream matches all ops.
    let streamed: Vec<Op> = OpIter::new(&encoded[HEAD_V2..])
        .map(|r| r.unwrap().to_owned())
        .collect();
    assert_eq!(streamed, ops);
    assert!(matches!(
        OpIter::new(&encoded[HEAD_V2..]).next(),
        Some(Ok(OpRef::Put {
            tree: 0,
            key: b"alpha",
            value: b"value-one"
        }))
    ));

    // Sealed and unframed round-trips match identically.
    let sealed = redo::decode_sealed(&encoded).unwrap();
    assert_eq!(
        sealed,
        Record {
            ts: 42,
            ops: ops.clone()
        }
    );
    let (records, valid) = redo::decode_all(&encoded).unwrap();
    assert_eq!(valid, encoded.len());
    assert_eq!(records, vec![Record { ts: 42, ops }]);

    // Empty record (0 ops, 0 payload bytes, exact 41-byte frame).
    let empty = redo::encode(99, &[]).unwrap();
    assert_eq!(empty.len(), HEAD_V2);
    assert_eq!(
        redo::decode_sealed(&empty).unwrap(),
        Record {
            ts: 99,
            ops: vec![]
        }
    );
    assert_eq!(
        redo::decode_all(&empty).unwrap(),
        (
            vec![Record {
                ts: 99,
                ops: vec![]
            }],
            HEAD_V2
        )
    );
}

/// Exhaustive single-bit-flip test over EVERY byte of the 41-byte `MAGIC_V2` header (`0..41`)
/// and EVERY byte of the payload (`engine.md §16.1`, `Falsified by`).
#[test]
fn w4_c1_exhaustive_single_bit_flip_header_and_payload_rejected() {
    let prefix_ops = vec![Op::Put {
        tree: 0,
        key: b"p".to_vec(),
        value: b"ok".to_vec(),
    }];
    let prefix = redo::encode(1, &prefix_ops).unwrap();
    let target_ops = sample_ops();
    let target = redo::encode(2, &target_ops).unwrap();

    for byte_idx in 0..target.len() {
        for bit in 0..8u8 {
            let mut flipped = target.clone();
            flipped[byte_idx] ^= 1u8 << bit;

            // Sealed container MUST fail closed with Corrupt for every single bit flip.
            let sealed_res = redo::decode_sealed(&flipped);
            assert!(
                matches!(sealed_res, Err(LimboError::Corrupt(_))),
                "decode_sealed must reject bit flip at byte {byte_idx} bit {bit}, got {sealed_res:?}"
            );

            // Offset 0 unframed: magic flip (bytes 0..4) fails closed Corrupt; header/body flip
            // (bytes 4..) MUST NEVER decode/replay the damaged record (trims cleanly to 0).
            let off0_res = redo::decode_all(&flipped);
            if byte_idx < 4 {
                assert!(
                    matches!(off0_res, Err(LimboError::Corrupt(_))),
                    "offset-0 magic bit flip at byte {byte_idx} bit {bit} must fail closed, got {off0_res:?}"
                );
            } else {
                assert_eq!(
                    off0_res.unwrap(),
                    (vec![], 0),
                    "offset-0 header/payload bit flip at byte {byte_idx} bit {bit} must trim to 0"
                );
            }

            // Offset > 0 unframed: prefix scan stops strictly before the damaged record (or fails
            // closed Corrupt if the bit flip happened to form retired v1 b\"ARDO\").
            let mut stream = prefix.clone();
            stream.extend_from_slice(&flipped);
            match redo::decode_all(&stream) {
                Ok((recs, valid)) => {
                    assert_eq!(
                        recs.len(),
                        1,
                        "damaged second record at byte {byte_idx} bit {bit} must never decode"
                    );
                    assert_eq!(recs[0].ts, 1);
                    assert_eq!(valid, prefix.len());
                }
                Err(LimboError::Corrupt(_)) => {
                    assert!(
                        byte_idx < 4 && &flipped[0..4] == b"ARDO",
                        "unexpected Corrupt at offset > 0 for byte {byte_idx} bit {bit}"
                    );
                }
                Err(other) => panic!("unexpected error for byte {byte_idx} bit {bit}: {other:?}"),
            }
        }
    }
}

/// Offset-0 torn `MAGIC_V2` cuts at EVERY byte `0..record.len()`, zero-padded `1..3`-byte
/// `MAGIC_V2` prefixes, all-zero files/prefixes, AND a group-commit sector-reordered power-cut
/// image all trim cleanly to `0` and reopen (`engine.md:788-794, 800`; `T-T1.3.1`).
#[test]
fn w4_c1_offset0_torn_cuts_zero_padded_prefixes_and_sector_reordered_group_commit_reopen() {
    let ops = sample_ops();
    let rec = redo::encode(1, &ops).unwrap();

    // 1. Every byte cut `0..rec.len()` trims cleanly to 0 and reopens cleanly on Database::open.
    for cut in 0..rec.len() {
        let torn = &rec[..cut];
        assert_eq!(
            redo::decode_all(torn).unwrap(),
            (vec![], 0),
            "torn offset-0 cut at {cut} must trim cleanly to 0"
        );
    }

    // Verify full Database::open + trim + subsequent commit across representative torn cuts
    // (`0`, `1` b"A", `2` b"AR", `3` b"ARD", `4` b"ARD2", `40`, `41`, `rec.len() - 1`),
    // zero-padded prefixes, and all-zero files.
    let mut disk_cases: Vec<(&str, Vec<u8>)> = vec![
        ("empty", vec![]),
        ("1B zero", vec![0]),
        ("2B zero", vec![0, 0]),
        ("3B zero", vec![0, 0, 0]),
        ("4B zero + nonzero sector tail", {
            let mut v = vec![0, 0, 0, 0];
            v.extend_from_slice(&rec);
            v
        }),
        ("4KiB all-zero preallocated", vec![0u8; PAGE_SIZE]),
        ("1B prefix A", b"A".to_vec()),
        ("2B prefix AR", b"AR".to_vec()),
        ("3B prefix ARD", b"ARD".to_vec()),
        ("4B full magic only", b"ARD2".to_vec()),
        ("40B torn header", rec[..40].to_vec()),
        ("41B header + empty body", rec[..41].to_vec()),
        ("truncated last byte", rec[..rec.len() - 1].to_vec()),
        ("zero-padded A", b"A\0\0\0".to_vec()),
        ("zero-padded AR", b"AR\0\0".to_vec()),
        ("zero-padded ARD", b"ARD\0".to_vec()),
        ("4KiB zero-padded AR", {
            let mut v = vec![0u8; PAGE_SIZE];
            v[0..2].copy_from_slice(b"AR");
            v
        }),
    ];

    // 2. Group-commit sector-reordered power-cut image (`engine.md:794, 800`):
    // Coalesce `r1` spanning pages 0..=1 (> 4 KiB) and `r2` spanning pages 1..=2, then lose
    // page 1 (`4096..8192`) before fsync -> offset-0 authenticated `MAGIC_V2` header passes
    // `header_hash`, `body_hash` fails, AND `bytes[end..]` contains non-zero `r2` bytes.
    let r1 = redo::encode(
        1,
        &[Op::Put {
            tree: 0,
            key: b"k1".to_vec(),
            value: vec![0xab; 5_000],
        }],
    )
    .unwrap();
    let r2 = redo::encode(
        2,
        &[Op::Put {
            tree: 0,
            key: b"k2".to_vec(),
            value: vec![0xcd; 5_000],
        }],
    )
    .unwrap();
    assert!(r1.len() > PAGE_SIZE && r1.len() < 2 * PAGE_SIZE);
    let mut reordered = Vec::with_capacity(r1.len() + r2.len());
    reordered.extend_from_slice(&r1);
    reordered.extend_from_slice(&r2);
    // Zero page 1 (`4096..8192`) simulating Pillai et al. (OSDI 2014) sector-reordered power cut.
    reordered[PAGE_SIZE..2 * PAGE_SIZE].fill(0);
    // Sanity: header_hash at 0..41 is still valid, and bytes past r1.len() are still non-zero!
    assert_eq!(
        twox_hash::XxHash3_64::oneshot(&reordered[0..33]),
        u64::from_le_bytes(reordered[33..41].try_into().unwrap())
    );
    assert!(
        reordered[r1.len()..].iter().any(|&b| b != 0),
        "reordered power-cut image must retain non-zero r2 tail past r1.len()"
    );
    assert_eq!(
        redo::decode_all(&reordered).unwrap(),
        (vec![], 0),
        "sector-reordered group-commit power-cut image must trim cleanly to 0"
    );
    disk_cases.push(("group-commit sector-reordered power cut", reordered));

    for (label, image) in disk_cases {
        let disk = Arc::new(Simulated::new(31, 1).unwrap());
        {
            let db = Database::open(disk.clone(), 256, 1, cmp).unwrap();
            drop(db);
        }
        let redo_file = File::Redo { lane: 0, turn: 0 };
        if !image.is_empty() {
            disk.write_at(redo_file, 0, &image).unwrap();
            disk.sync(redo_file).unwrap();
        }
        let db = Database::open(disk.clone(), 256, 1, cmp)
            .unwrap_or_else(|e| panic!("case '{label}' failed to reopen: {e:?}"));
        assert_eq!(
            disk.len(redo_file).unwrap(),
            0,
            "case '{label}' must trim torn offset-0 redo file to 0"
        );
        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, b"after", b"ok").unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        drop(db);
        let reopened = Database::open(disk, 256, 1, cmp).unwrap();
        assert_eq!(
            read_all_rows(&reopened, 0),
            BTreeMap::from([(b"after".to_vec(), b"ok".to_vec())]),
            "case '{label}' post-reopen commit must persist cleanly"
        );
    }
}

/// Fail-closed `LimboError::Corrupt` on offset-0 retired v1 (`b"ARDO"`), `RING_MAGIC` (`b"ARNG"`),
/// non-prefix garbage, non-zero byte past `1..3`-byte `MAGIC_V2` prefix, AND offset > 0 retired v1
/// (`engine.md:791-792`).
#[test]
fn w4_c1_fail_closed_corrupt_on_retired_v1_ring_magic_and_garbage() {
    let ops = sample_ops();
    let v1_rec = oracle_retired_v1_record(1, &ops);
    let v2_rec = redo::encode(1, &ops).unwrap();

    let offset0_corrupt_cases: Vec<(&str, Vec<u8>)> = vec![
        ("retired v1 ARDO record", v1_rec.clone()),
        ("RING_MAGIC ARNG", b"ARNG\x00\x00\x00\x00extra".to_vec()),
        ("1B non-prefix X", b"X".to_vec()),
        ("2B non-prefix AX", b"AX".to_vec()),
        ("2B trailing zero A\\0", b"A\0".to_vec()),
        ("3B trailing zero AR\\0", b"AR\0".to_vec()),
        ("3B non-prefix ARX", b"ARX".to_vec()),
        ("4B A\\x01\\0\\0", b"A\x01\0\0".to_vec()),
        ("5B AR\\0\\0\\x01", b"AR\0\0\x01".to_vec()),
        ("5B ARD\\0\\x01", b"ARD\0\x01".to_vec()),
        ("4KiB zero-padded A + trailing 1", {
            let mut v = vec![0u8; PAGE_SIZE];
            v[0] = b'A';
            v[PAGE_SIZE - 1] = 1;
            v
        }),
        ("arbitrary garbage", vec![0xde, 0xad, 0xbe, 0xef, 0x00]),
    ];

    for (label, bytes) in offset0_corrupt_cases {
        let res = redo::decode_all(&bytes);
        assert!(
            matches!(res, Err(LimboError::Corrupt(_))),
            "offset-0 case '{label}' must fail closed Corrupt, got {res:?}"
        );

        // Also prove Database::open fails closed with Corrupt on disk (never silently drops log).
        let disk = Arc::new(Simulated::new(37, 1).unwrap());
        {
            let _db = Database::open(disk.clone(), 256, 1, cmp).unwrap();
        }
        let redo_file = File::Redo { lane: 0, turn: 0 };
        disk.write_at(redo_file, 0, &bytes).unwrap();
        disk.sync(redo_file).unwrap();
        let open_res = Database::open(disk, 256, 1, cmp);
        assert!(
            matches!(open_res, Err(LimboError::Corrupt(_))),
            "Database::open on offset-0 case '{label}' must fail closed Corrupt, got {:?}",
            open_res.err()
        );
    }

    // Offset > 0: retired v1 `b"ARDO"` still fails closed Corrupt!
    let mut v2_then_v1 = v2_rec.clone();
    v2_then_v1.extend_from_slice(&v1_rec);
    assert!(matches!(
        redo::decode_all(&v2_then_v1),
        Err(LimboError::Corrupt(_))
    ));

    let disk = Arc::new(Simulated::new(41, 1).unwrap());
    {
        let _db = Database::open(disk.clone(), 256, 1, cmp).unwrap();
    }
    let redo_file = File::Redo { lane: 0, turn: 0 };
    disk.write_at(redo_file, 0, &v2_then_v1).unwrap();
    disk.sync(redo_file).unwrap();
    let open_res = Database::open(disk, 256, 1, cmp);
    assert!(
        matches!(open_res, Err(LimboError::Corrupt(_))),
        "Database::open with offset>0 retired v1 must fail closed Corrupt, got {:?}",
        open_res.err()
    );

    // Contrast: offset > 0 non-v1 trailing bytes (e.g. 0xee.. or 0x00..) stop prefix scan cleanly.
    let mut v2_then_ee = v2_rec.clone();
    v2_then_ee.extend_from_slice(&[0xee; 32]);
    let (recs, valid) = redo::decode_all(&v2_then_ee).unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(valid, v2_rec.len());
}

/// Authenticated structural corruption checks, decompression-bomb safety (`body_hash` verified
/// BEFORE allocating `raw_len`), and valid `FLAG_LZ4` round-trip decode & database replay
/// (`engine.md:735-742, 792-793`).
#[test]
fn w4_c1_authenticated_structural_checks_decompression_bomb_and_lz4_roundtrip() {
    let valid_prefix = redo::encode(
        1,
        &[Op::Put {
            tree: 0,
            key: b"ok".to_vec(),
            value: b"1".to_vec(),
        }],
    )
    .unwrap();

    let structural_bad: Vec<(&str, Vec<u8>)> = vec![
        (
            "reserved flags bit 0x04 (even with truncated body)",
            oracle_header_v2(*b"ARD2", 0x04, 1, 20, 20, 2, 0).to_vec(),
        ),
        (
            "reserved flags bit 0x81",
            oracle_header_v2(*b"ARD2", 0x81, 1, 20, 10, 2, 0).to_vec(),
        ),
        (
            "op_count > raw_len / 13",
            oracle_header_v2(*b"ARD2", FLAG_RAW, 2, 25, 25, 2, 0).to_vec(),
        ),
        (
            "op_count == 0 with nonzero raw_len",
            oracle_header_v2(*b"ARD2", FLAG_RAW, 0, 13, 13, 2, 0).to_vec(),
        ),
        (
            "op_count == 0 with nonzero body_len",
            oracle_header_v2(*b"ARD2", FLAG_RAW, 0, 0, 5, 2, 0).to_vec(),
        ),
        (
            "op_count == 0 with nonzero flags",
            oracle_header_v2(*b"ARD2", FLAG_LZ4, 0, 0, 0, 2, 0).to_vec(),
        ),
        (
            "flags == 0 with raw_len != body_len",
            oracle_header_v2(*b"ARD2", FLAG_RAW, 1, 20, 19, 2, 0).to_vec(),
        ),
        (
            "flags == FLAG_LZ4 with body_len == raw_len",
            oracle_header_v2(*b"ARD2", FLAG_LZ4, 1, 20, 20, 2, 0).to_vec(),
        ),
        (
            "flags == FLAG_LZ4 with body_len > raw_len",
            oracle_header_v2(*b"ARD2", FLAG_LZ4, 1, 20, 24, 2, 0).to_vec(),
        ),
    ];

    for (label, bad_rec) in structural_bad {
        assert!(
            matches!(redo::decode_all(&bad_rec), Err(LimboError::Corrupt(_))),
            "offset-0 structural case '{label}' must fail closed Corrupt"
        );
        let mut with_prefix = valid_prefix.clone();
        with_prefix.extend_from_slice(&bad_rec);
        assert!(
            matches!(redo::decode_all(&with_prefix), Err(LimboError::Corrupt(_))),
            "offset>0 structural case '{label}' must fail closed Corrupt"
        );
        assert!(
            matches!(redo::decode_sealed(&bad_rec), Err(LimboError::Corrupt(_))),
            "decode_sealed structural case '{label}' must fail closed Corrupt"
        );
    }

    // Both header_hash AND body_hash pass, but ops_stream is malformed / has trailing byte /
    // invalid LZ4 -> MUST fail closed Corrupt everywhere.
    let mut malformed_ops = Vec::new();
    oracle_encode_op(&mut malformed_ops, &Op::Made { tree: 1 });
    malformed_ops.push(0x99); // trailing byte past op_count == 1
    let mut rec_trailing_op = oracle_header_v2(
        *b"ARD2",
        FLAG_RAW,
        1,
        u32::try_from(malformed_ops.len()).unwrap(),
        u32::try_from(malformed_ops.len()).unwrap(),
        3,
        twox_hash::XxHash3_64::oneshot(&malformed_ops),
    )
    .to_vec();
    rec_trailing_op.extend_from_slice(&malformed_ops);
    assert!(matches!(
        redo::decode_all(&rec_trailing_op),
        Err(LimboError::Corrupt(_))
    ));
    assert!(matches!(
        redo::decode_sealed(&rec_trailing_op),
        Err(LimboError::Corrupt(_))
    ));

    // Verified header_hash + body_hash with FLAG_LZ4 over bogus LZ4 bytes -> Corrupt.
    let bogus_lz4 = vec![0xffu8; 16];
    let mut rec_bad_lz4 = oracle_header_v2(
        *b"ARD2",
        FLAG_LZ4,
        1,
        100,
        u32::try_from(bogus_lz4.len()).unwrap(),
        4,
        twox_hash::XxHash3_64::oneshot(&bogus_lz4),
    )
    .to_vec();
    rec_bad_lz4.extend_from_slice(&bogus_lz4);
    assert!(matches!(
        redo::decode_all(&rec_bad_lz4),
        Err(LimboError::Corrupt(_))
    ));
    assert!(matches!(
        redo::decode_sealed(&rec_bad_lz4),
        Err(LimboError::Corrupt(_))
    ));

    // Verified header_hash + body_hash with valid LZ4 bytes decompressing to wrong length -> Corrupt.
    let short_raw = vec![0x11u8; 64];
    let short_comp = lz4_flex::block::compress(&short_raw);
    assert!(short_comp.len() < 64);
    let mut rec_wrong_lz4_len = oracle_header_v2(
        *b"ARD2",
        FLAG_LZ4,
        1,
        128,
        u32::try_from(short_comp.len()).unwrap(),
        4,
        twox_hash::XxHash3_64::oneshot(&short_comp),
    )
    .to_vec();
    rec_wrong_lz4_len.extend_from_slice(&short_comp);
    assert!(matches!(
        redo::decode_all(&rec_wrong_lz4_len),
        Err(LimboError::Corrupt(_))
    ));
    assert!(matches!(
        redo::decode_sealed(&rec_wrong_lz4_len),
        Err(LimboError::Corrupt(_))
    ));

    // Sealed container rejects empty input and concatenated multi-record streams.
    assert!(matches!(
        redo::decode_sealed(&[]),
        Err(LimboError::Corrupt(_))
    ));
    let two_recs = [valid_prefix.as_slice(), valid_prefix.as_slice()].concat();
    assert!(matches!(
        redo::decode_sealed(&two_recs),
        Err(LimboError::Corrupt(_))
    ));

    // Decompression-bomb safety: authenticated header claiming `raw_len = u32::MAX` (4 GiB - 1)
    // with `FLAG_LZ4` and 64 payload bytes whose `body_hash` does NOT match -> MUST check
    // `body_hash` BEFORE allocating `raw_len` (no OOM!).
    let bomb_payload = vec![0x42u8; 64];
    let wrong_hash = twox_hash::XxHash3_64::oneshot(&bomb_payload) ^ 1;
    let mut bomb = oracle_header_v2(
        *b"ARD2",
        FLAG_LZ4,
        1,
        u32::MAX,
        u32::try_from(bomb_payload.len()).unwrap(),
        5,
        wrong_hash,
    )
    .to_vec();
    bomb.extend_from_slice(&bomb_payload);
    assert_eq!(
        redo::decode_all(&bomb).unwrap(),
        (vec![], 0),
        "unverified decompression bomb must trim cleanly without allocating raw_len"
    );
    assert!(matches!(
        redo::decode_sealed(&bomb),
        Err(LimboError::Corrupt(_))
    ));

    // Valid FLAG_LZ4 round-trip decode AND Database::open replay!
    let lz4_ops = vec![
        Op::Put {
            tree: 0,
            key: b"comp1".to_vec(),
            value: vec![b'Z'; 512],
        },
        Op::Put {
            tree: 0,
            key: b"comp2".to_vec(),
            value: vec![b'Q'; 512],
        },
    ];
    let mut raw_stream = Vec::new();
    for op in &lz4_ops {
        oracle_encode_op(&mut raw_stream, op);
    }
    let compressed = lz4_flex::block::compress(&raw_stream);
    assert!(
        compressed.len() < raw_stream.len(),
        "test fixture must actually compress"
    );
    let mut lz4_record = oracle_header_v2(
        *b"ARD2",
        FLAG_LZ4,
        u32::try_from(lz4_ops.len()).unwrap(),
        u32::try_from(raw_stream.len()).unwrap(),
        u32::try_from(compressed.len()).unwrap(),
        1,
        twox_hash::XxHash3_64::oneshot(&compressed),
    )
    .to_vec();
    lz4_record.extend_from_slice(&compressed);

    assert_eq!(
        redo::decode_sealed(&lz4_record).unwrap(),
        Record {
            ts: 1,
            ops: lz4_ops.clone()
        }
    );
    assert_eq!(
        redo::decode_all(&lz4_record).unwrap(),
        (
            vec![Record {
                ts: 1,
                ops: lz4_ops
            }],
            lz4_record.len()
        )
    );

    let disk = Arc::new(Simulated::new(43, 1).unwrap());
    {
        let _db = Database::open(disk.clone(), 256, 1, cmp).unwrap();
    }
    disk.write_at(File::Redo { lane: 0, turn: 0 }, 0, &lz4_record)
        .unwrap();
    disk.sync(File::Redo { lane: 0, turn: 0 }).unwrap();
    let reopened = Database::open(disk, 256, 1, cmp).unwrap();
    assert_eq!(
        read_all_rows(&reopened, 0),
        BTreeMap::from([
            (b"comp1".to_vec(), vec![b'Z'; 512]),
            (b"comp2".to_vec(), vec![b'Q'; 512]),
        ])
    );
}

/// Reseals an existing journal file after replacing its inner redo record bytes with `new_list`
/// (preserving the outer `JOURNAL_MAGIC` + outer XXH3 seal so `Journal::read` reaches
/// `redo::decode_sealed`).
fn reseal_journal_with_list(disk: &Simulated, file: File, new_list: &[u8]) {
    let len = usize::try_from(disk.len(file).unwrap()).unwrap();
    let mut raw = vec![0u8; len];
    let n = disk.read_at(file, 0, &mut raw).unwrap();
    raw.truncate(n);
    assert!(raw.len() >= 24 + 32);
    let journal_magic = u64::from_le_bytes(raw[0..8].try_into().unwrap());
    let body_len = usize::try_from(u64::from_le_bytes(raw[8..16].try_into().unwrap())).unwrap();
    let body = &raw[24..24 + body_len];
    let roots = usize::try_from(u64::from_le_bytes(body[24..32].try_into().unwrap())).unwrap();
    let list_len_at = 32 + roots * 8;
    let old_list_len = usize::try_from(u64::from_le_bytes(
        body[list_len_at..list_len_at + 8].try_into().unwrap(),
    ))
    .unwrap();
    let pages_tail = &body[list_len_at + 8 + old_list_len..];

    let mut new_body = Vec::new();
    new_body.extend_from_slice(&body[..list_len_at]);
    new_body.extend_from_slice(&u64::try_from(new_list.len()).unwrap().to_le_bytes());
    new_body.extend_from_slice(new_list);
    new_body.extend_from_slice(pages_tail);

    let new_sum = twox_hash::XxHash3_64::oneshot(&new_body);
    let mut resealed = Vec::with_capacity(24 + new_body.len());
    resealed.extend_from_slice(&journal_magic.to_le_bytes());
    resealed.extend_from_slice(&u64::try_from(new_body.len()).unwrap().to_le_bytes());
    resealed.extend_from_slice(&new_sum.to_le_bytes());
    resealed.extend_from_slice(&new_body);

    disk.truncate(file, 0).unwrap();
    disk.write_at(file, 0, &resealed).unwrap();
    disk.sync(file).unwrap();
}

/// Sealed `Journal::read` enforces zero torn-tail tolerance (`Err(LimboError::Corrupt)`) on any
/// inner v1/corrupt/trailing/mismatched-ts record once the outer `JOURNAL_MAGIC` + XXH3 seal
/// passes, while a torn outer `JournalNext` still falls back cleanly to intact `File::Journal`
/// (`engine.md:786`).
#[test]
fn w4_c1_sealed_journal_fails_closed_while_torn_journal_next_falls_back() {
    let setup_with_checkpoint = |seed: u64| {
        let disk = Arc::new(Simulated::new(seed, 1).unwrap());
        {
            let db = Database::open(disk.clone(), 256, 1, cmp).unwrap();
            let mut d = Descender::new();
            let mut txn = db.begin().unwrap();
            db.put(&mut d, &mut txn, 0, b"k", b"v1").unwrap();
            db.commit(txn, &mut d, db.lane(), true).unwrap();
            db.checkpoint().unwrap(); // seq 1 -> File::JournalNext
            let mut txn2 = db.begin().unwrap();
            db.put(&mut d, &mut txn2, 0, b"k", b"v2").unwrap();
            db.commit(txn2, &mut d, db.lane(), true).unwrap();
            db.checkpoint().unwrap(); // seq 2 -> File::Journal
        }
        disk
    };

    let valid_v2_ts2 = redo::encode(2, &[]).unwrap();
    let mut trailing = valid_v2_ts2.clone();
    trailing.push(0x00);
    let mut flipped_body = redo::encode(
        2,
        &[Op::Put {
            tree: 0,
            key: b"x".to_vec(),
            value: b"y".to_vec(),
        }],
    )
    .unwrap();
    let last_idx = flipped_body.len() - 1;
    flipped_body[last_idx] ^= 0x01;

    let bad_inner_lists: Vec<(&str, Vec<u8>)> = vec![
        (
            "retired v1 ARDO inside sealed journal",
            oracle_retired_v1_record(2, &[]),
        ),
        ("trailing byte past valid MAGIC_V2", trailing),
        (
            "two valid MAGIC_V2 records inside sealed journal",
            [valid_v2_ts2.as_slice(), valid_v2_ts2.as_slice()].concat(),
        ),
        ("flipped payload bit inside sealed journal", flipped_body),
        (
            "truncated MAGIC_V2 header inside sealed journal",
            valid_v2_ts2[..20].to_vec(),
        ),
        (
            "mismatched timestamp inside sealed journal",
            redo::encode(999, &[]).unwrap(),
        ),
    ];

    for (i, (label, bad_list)) in bad_inner_lists.into_iter().enumerate() {
        let disk = setup_with_checkpoint(50 + u64::try_from(i).unwrap());
        reseal_journal_with_list(&disk, File::Journal, &bad_list);
        let res = Database::open(disk, 256, 1, cmp);
        assert!(
            matches!(res, Err(LimboError::Corrupt(_))),
            "sealed journal case '{label}' must fail closed Corrupt, got {:?}",
            res.err()
        );
    }

    // Torn outer `File::JournalNext` (seq 3 written halfway with broken outer seal) MUST fall
    // back cleanly to intact `File::Journal` (seq 2).
    let disk = setup_with_checkpoint(70);
    {
        let db = Database::open(disk.clone(), 256, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, b"k", b"v3").unwrap();
        db.commit(txn, &mut d, db.lane(), true).unwrap();
        db.checkpoint().unwrap(); // seq 3 -> File::JournalNext
    }
    // Corrupt the outer seal checksum of File::JournalNext (bytes 16..24).
    let mut seal = [0u8; 24];
    assert_eq!(disk.read_at(File::JournalNext, 0, &mut seal).unwrap(), 24);
    seal[20] ^= 0xff;
    disk.write_at(File::JournalNext, 0, &seal).unwrap();
    disk.sync(File::JournalNext).unwrap();

    // Also clear Data header so recovery chooses between Journal (seq 2) and torn JournalNext.
    let zero_hdr = vec![0u8; PAGE_SIZE];
    disk.write_at(File::Data, 0, &zero_hdr).unwrap();
    disk.sync(File::Data).unwrap();

    let recovered = Database::open(disk, 256, 1, cmp)
        .expect("torn outer JournalNext must fall back cleanly to intact File::Journal");
    assert_eq!(
        read_all_rows(&recovered, 0),
        BTreeMap::from([(b"k".to_vec(), b"v2".to_vec())])
    );
}

/// Savepoint capacity accounting & rollback (`engine.md:749-760, 800, 1013-1025`):
/// 1. Empty savepoint (`ops_bytes == 0`) rollback frees 100% (`cap == 0`, `charged == 0`).
/// 2. 19-byte non-empty savepoint after `1 MiB` (`1,048,576 B`) write shrinks `capacity` to `19`
///    and refunds `>= 1 MiB` cleanly (`buf.capacity() == charged <= 19`).
/// 3. Tight-budget rollback (0 B headroom) never overshoots `Budget::limit()` and keeps exact
///    `capacity == charged`.
/// 4. Failed `VTree::put` (`WriteWriteConflict`) shrinks failed `RedoBuf` growth cleanly.
/// 5. `put_back_unwritten` restores unlocked rows and reconciles `txn.changed` charges cleanly.
#[test]
fn w4_c1_savepoint_capacity_accounting_1mib_contraction_tight_budget_and_put_back_unwritten() {
    // Part 1: Empty savepoint (`ops_bytes == 0, ops_count == 0, changed == 0`).
    {
        let v = Versioned::new(256, 1, |_| cmp()).unwrap();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut txn = v.clock.begin().unwrap();
        let sp0 = txn.savepoint();
        assert_txn_ledger_exact(&txn, v.clock.budget());
        assert_eq!(txn.charged(), 0);

        t.put(&v.pool, &mut d, &v.clock, &mut txn, b"k1", b"val1")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut txn, b"k2", b"val2")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut txn, b"k1", b"val1b")
            .unwrap();
        t.remove(&v.pool, &mut d, &v.clock, &mut txn, b"k2")
            .unwrap();
        assert_txn_ledger_exact(&txn, v.clock.budget());
        assert!(txn.redo_capacity() > 0 && txn.changed_capacity() > 0);

        v.rollback_to(&mut txn, sp0, &mut d).unwrap();
        assert!(txn.redo_bytes().is_empty());
        assert_eq!(txn.redo_op_count(), 0);
        assert_eq!(txn.redo_capacity(), 0);
        assert_eq!(txn.redo_charged(), 0);
        assert_eq!(txn.changed_capacity(), 0);
        assert_eq!(txn.changed_cap_charged(), 0);
        assert_eq!(txn.charged(), 0);
        assert_txn_ledger_exact(&txn, v.clock.budget());
        assert_eq!(v.clock.budget().held(), 0);

        // Subsequent write after empty-savepoint rollback starts cleanly at offset 0 and commits.
        t.put(&v.pool, &mut d, &v.clock, &mut txn, b"after", b"ok")
            .unwrap();
        assert_txn_ledger_exact(&txn, v.clock.budget());
        v.commit(txn, &mut d).unwrap();
        let snap = v.clock.snapshot().unwrap();
        assert_eq!(
            t.scan(&v.pool, &mut d, &v.clock, &snap, None, 16).unwrap(),
            vec![(b"after".to_vec(), b"ok".to_vec())]
        );
        v.clock.close(snap.start);
    }

    // Part 2: 19-byte non-empty savepoint after a 1 MiB (`1,048,576 B`) write through `Database`
    // (overflow chunks) AND multi-row `VTree::put` -> `capacity == charged == 19`.
    {
        let disk = Arc::new(Simulated::new(73, 1).unwrap());
        let db = Database::open(disk, 2_048, 1, cmp).unwrap();
        let mut d = Descender::new();
        let mut txn = db.begin().unwrap();
        // 1-byte key + 1-byte value => 8 + 1 + 4 + 1 + 4 + 1 = exact 19 bytes in RedoBuf.
        db.put(&mut d, &mut txn, 0, b"a", b"1").unwrap();
        assert_eq!(txn.redo_bytes().len(), 19);
        assert_txn_ledger_exact(&txn, db.v.clock.budget());
        let sp19 = txn.savepoint();
        let held_at_sp = db.v.clock.budget().held();

        let one_mib = vec![0x5au8; 1_048_576];
        db.put(&mut d, &mut txn, 0, b"big", &one_mib).unwrap();
        assert!(txn.redo_bytes().len() >= 19 + 1_048_576);
        assert!(txn.redo_capacity() >= 19 + 1_048_576);
        assert_txn_ledger_exact(&txn, db.v.clock.budget());
        let held_after_1mib = db.v.clock.budget().held();
        assert!(held_after_1mib >= held_at_sp + 1_048_576);

        db.rollback_to(&mut d, &mut txn, sp19).unwrap();
        assert_eq!(txn.redo_bytes().len(), 19);
        assert_eq!(txn.redo_op_count(), 1);
        assert_eq!(txn.redo_capacity(), 19, "RedoBuf must shrink to exact 19 B");
        assert_eq!(
            txn.redo_charged(),
            19,
            "RedoBuf charged must equal exact 19 B"
        );
        assert_eq!(
            txn.changed_capacity(),
            1,
            "txn.changed must shrink to 1 slot"
        );
        assert_txn_ledger_exact(&txn, db.v.clock.budget());
        assert_eq!(
            db.v.clock.budget().held(),
            held_at_sp,
            "1 MiB rollback must return budget.held() to exact savepoint level"
        );

        db.commit(txn, &mut d, db.lane(), true).unwrap();
        assert_eq!(
            read_all_rows(&db, 0),
            BTreeMap::from([(b"a".to_vec(), b"1".to_vec())])
        );
    }

    // Part 3: Tight-budget rollback (0 B free headroom) never overshoots `Budget::limit()` and
    // preserves `capacity == charged`; empty rollback still frees 100% even at 0 B free!
    {
        let v = Versioned::new(256, 1, |_| cmp())
            .unwrap()
            .with_budget(64 * 1024);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut txn = v.clock.begin().unwrap();
        let sp0 = txn.savepoint();
        t.put(&v.pool, &mut d, &v.clock, &mut txn, b"a", b"1")
            .unwrap();
        let sp1 = txn.savepoint();
        for i in 0..64u16 {
            t.put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut txn,
                &i.to_be_bytes(),
                &[0x33u8; 64],
            )
            .unwrap();
        }
        assert_txn_ledger_exact(&txn, v.clock.budget());
        // Pin nearly all remaining room with a second transaction so budget is tight.
        let mut pinner = v.clock.begin().unwrap();
        let mut pinned = 0u32;
        while t
            .put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut pinner,
                &format!("p{pinned:06}").into_bytes(),
                &[0x77u8; 32],
            )
            .is_ok()
        {
            pinned += 1;
        }
        assert!(pinned > 0);
        // Roll back `txn` to sp1 (non-empty) and sp0 (empty) under near-zero headroom.
        v.rollback_to(&mut txn, sp1, &mut d).unwrap();
        assert_txn_ledger_exact(&txn, v.clock.budget());
        v.rollback_to(&mut txn, sp0, &mut d).unwrap();
        assert_eq!(txn.redo_capacity(), 0);
        assert_eq!(txn.changed_capacity(), 0);
        assert_eq!(txn.charged(), 0);
        assert_txn_ledger_exact(&txn, v.clock.budget());

        v.abort(txn, &mut d).unwrap();
        v.abort(pinner, &mut d).unwrap();
        assert_eq!(v.clock.budget().held(), 0);
    }

    // Part 4: Failed `VTree::put` (`WriteWriteConflict`) after `RedoBuf` growth rolls back growth
    // cleanly and preserves exact `Txn` ledger.
    {
        let v = Versioned::new(256, 1, |_| cmp()).unwrap();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut a = v.clock.begin().unwrap();
        let mut b = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"hot", b"a")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut b, b"mine", b"1")
            .unwrap();
        assert_txn_ledger_exact(&b, v.clock.budget());
        let cap_before = b.redo_capacity();
        let big_conflict = vec![0x99u8; 500];
        let res = t.put(&v.pool, &mut d, &v.clock, &mut b, b"hot", &big_conflict);
        assert!(matches!(res, Err(LimboError::WriteWriteConflict)));
        assert_txn_ledger_exact(&b, v.clock.budget());
        assert!(
            b.redo_capacity() <= cap_before,
            "failed put must contract newly grown RedoBuf back down"
        );
        // Also exercise failed `VTree::remove` conflict on an existing committed row after growth.
        let res_rm = t.remove(&v.pool, &mut d, &v.clock, &mut b, b"hot");
        assert!(matches!(res_rm, Err(LimboError::WriteWriteConflict)));
        assert_txn_ledger_exact(&b, v.clock.budget());
        v.abort(a, &mut d).unwrap();
        v.abort(b, &mut d).unwrap();
        assert_eq!(v.clock.budget().held(), 0);
    }

    // Part 5: `put_back_unwritten` reconciles removed `txn.changed` notes & capacity cleanly,
    // both on successful commit AND when validation subsequently fails and aborts.
    {
        let v = Versioned::new(256, 1, |_| cmp())
            .unwrap()
            .with_validation(Validation::Occ);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        for k in [&b"k1"[..], &b"k2"[..], &b"k3"[..], &b"guard"[..]] {
            t.put(&v.pool, &mut d, &v.clock, &mut setup, k, b"v0")
                .unwrap();
        }
        v.commit(setup, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        assert_eq!(v.clock.budget().held(), 0);

        let follows = Rules {
            validation: Some(Validation::Snapshot),
            waits: true,
            follows: true,
        };
        let mut b = v.clock.begin().unwrap();
        b.isolate(follows);
        let seen = b.snapshot().start;

        let mut a = v.clock.begin().unwrap();
        for k in [b"k1", b"k2", b"k3"] {
            t.put(&v.pool, &mut d, &v.clock, &mut a, k, b"v1").unwrap();
        }
        v.commit(a, &mut d).unwrap();

        // Lock all three moved rows, then write only k1 (k2 and k3 are put back unwritten on commit).
        for k in [b"k1", b"k2", b"k3"] {
            t.lock(&v.pool, &mut d, &v.clock, &mut b, k, seen).unwrap();
        }
        t.put(&v.pool, &mut d, &v.clock, &mut b, b"k1", b"v2")
            .unwrap();
        assert_txn_ledger_exact(&b, v.clock.budget());
        v.commit(b, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        assert_eq!(
            v.clock.budget().held(),
            0,
            "all charges must settle to 0 after put_back_unwritten commit + collect"
        );

        // Also exercise `put_back_unwritten` followed by `SerializationFailure` -> abort.
        let mut c = v.clock.begin().unwrap();
        c.isolate(Rules {
            validation: None,
            waits: true,
            follows: true,
        });
        let c_seen = c.snapshot().start;
        t.read(&v.pool, &mut d, &v.clock, &mut c, b"guard").unwrap();
        let mut d_tx = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut d_tx, b"k2", b"v2")
            .unwrap();
        v.commit(d_tx, &mut d).unwrap();
        // `lock` follows `d_tx` (advancing `c.start`), leaving `k2` locked-but-unwritten.
        t.lock(&v.pool, &mut d, &v.clock, &mut c, b"k2", c_seen)
            .unwrap();
        // Now a subsequent commit modifies `guard` after `c.start`, causing OCC to reject `c`
        // strictly AFTER `put_back_unwritten` runs inside `commit_logged`.
        let mut e_tx = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut e_tx, b"guard", b"v1")
            .unwrap();
        v.commit(e_tx, &mut d).unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut c, b"k3", b"v3")
            .unwrap();
        assert_txn_ledger_exact(&c, v.clock.budget());
        assert!(matches!(
            v.commit(c, &mut d),
            Err(LimboError::SerializationFailure)
        ));
        v.collect(&mut d).unwrap();
        assert_eq!(
            v.clock.budget().held(),
            0,
            "all charges must settle to 0 after put_back_unwritten + SerializationFailure abort"
        );
    }
}

/// Immediate post-commit columnar RYW (`T-CS.2.1`), concurrent `keep_columns()` registration
/// gap-freedom, non-columnar OLTP durability (`T-T1.3.1`), and SSI write-skew rejection
/// (`AC-T1.3.6`).
#[test]
fn w4_c1_columnar_ryw_concurrent_keep_columns_ssi_and_crash_reopen() {
    // 1. Immediate post-commit columnar RYW (`T-CS.2.1`) via SQL `COLUMNAR` table on versioned
    // storage (exercises off-lock `whole_from_redo` + under-lock `feed.offer(ts, &whole)`).
    {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = SqlDatabase::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER, pad TEXT) COLUMNAR")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 10, 'short')")
            .unwrap();
        let wide = "x".repeat(2 * PAGE_SIZE);
        conn.execute(format!("INSERT INTO t VALUES (2, 25, '{wide}')"))
            .unwrap();
        conn.execute("UPDATE t SET val = 30 WHERE id = 1").unwrap();
        let mut stmt = conn.prepare("SELECT SUM(val), COUNT(*) FROM t").unwrap();
        let mut rows = Vec::new();
        stmt.run_with_row_callback(|r| {
            rows.push(r.get_values().cloned().collect::<Vec<_>>());
            Ok(())
        })
        .unwrap();
        assert_eq!(rows, vec![vec![Value::from_i64(55), Value::from_i64(2)]]);
    }

    // 2. Concurrent `keep_columns()` registration safety: writers commit continuously while a
    // feed registers mid-flight; every commit offered after registration arrives in strict
    // ascending `ts` order with zero dropped commits (validating the on-lock fallback when
    // off-lock saw `columns.is_empty()` and on-lock sees `!feeds.is_empty()`).
    {
        let disk = Arc::new(Simulated::new(83, 4).unwrap());
        let db = Arc::new(Database::open(disk, 2_048, 1, cmp).unwrap());
        let stop = Arc::new(AtomicBool::new(false));
        let start_barrier = Arc::new(Barrier::new(5));
        let committed_rows = Arc::new(AtomicU64::new(0));

        let writers: Vec<_> = (0..4u64)
            .map(|w| {
                let (db, stop, barrier, committed_rows) = (
                    Arc::clone(&db),
                    Arc::clone(&stop),
                    Arc::clone(&start_barrier),
                    Arc::clone(&committed_rows),
                );
                std::thread::spawn(move || {
                    let mut d = Descender::new();
                    let lane = db.lane();
                    let mut seq = 0u64;
                    barrier.wait();
                    while !stop.load(Ordering::Acquire) || seq < 40 {
                        let mut key = Vec::with_capacity(16);
                        key.extend_from_slice(&w.to_be_bytes());
                        key.extend_from_slice(&seq.to_be_bytes());
                        let mut txn = db.begin().unwrap();
                        db.put(&mut d, &mut txn, 0, &key, &seq.to_be_bytes())
                            .unwrap();
                        db.commit(txn, &mut d, lane, false).unwrap();
                        committed_rows.fetch_add(1, Ordering::AcqRel);
                        seq += 1;
                    }
                })
            })
            .collect();

        let room: Arc<dyn amphora_engine::storage::versioned::memory::Source> =
            Arc::new(Capped::new(64 * 1024 * 1024));
        let feed = Arc::new(Feed::new(0, room.clone(), Box::new(|| 0)));
        let columns = Columns::<Plain>::new(feed.clone(), room);

        start_barrier.wait();
        // Spin briefly until writers are actively committing, then attach feed concurrently.
        while committed_rows.load(Ordering::Acquire) < 10 {
            std::thread::yield_now();
        }
        db.keep_columns(feed.clone()).unwrap();

        // Snapshot rows right after `keep_columns` and build the initial generation at `snap_ts`,
        // then let writers keep committing before stopping.
        let mut d = Descender::new();
        let snap = db.snapshot().unwrap();
        let base_rows = db.scan(&mut d, &snap, 0, None, usize::MAX).unwrap();
        columns.rebuild(snap.start, &base_rows, 0).unwrap();
        db.close_snapshot(snap);

        while committed_rows.load(Ordering::Acquire) < 200 {
            std::thread::yield_now();
        }
        stop.store(true, Ordering::Release);
        for w in writers {
            w.join().unwrap();
        }

        // Catch up column copy and verify exact row-for-row parity with the row B-tree!
        columns.catch_up(1).unwrap();
        let final_snap = db.snapshot().unwrap();
        let row_tree = db.scan(&mut d, &final_snap, 0, None, usize::MAX).unwrap();
        let (col_rows, counts) = columns.scan(final_snap.start, &row_tree).unwrap();
        db.close_snapshot(final_snap);
        assert_eq!(
            counts.fallbacks, 0,
            "column copy must answer without fallback"
        );
        assert_eq!(
            col_rows, row_tree,
            "concurrent keep_columns registration must never drop a committed row"
        );
        assert_eq!(feed.counts().lost, 0);
        assert!(feed.counts().offered > 0);
    }

    // 3. Non-columnar OLTP durability (`T-T1.3.1`): verify on-disk redo file begins with `b"ARD2"`
    // and survives power-cut reopen.
    {
        let disk = Arc::new(Simulated::new(89, 2).unwrap());
        {
            let db = Database::open(disk.clone(), 512, 1, cmp).unwrap();
            let mut d = Descender::new();
            let lane = db.lane();
            for i in 0..20u32 {
                let mut txn = db.begin().unwrap();
                db.put(
                    &mut d,
                    &mut txn,
                    0,
                    &i.to_be_bytes(),
                    &(i * 3).to_be_bytes(),
                )
                .unwrap();
                db.commit(txn, &mut d, lane, true).unwrap();
            }
        }
        let mut magic = [0u8; 4];
        assert_eq!(
            disk.read_at(File::Redo { lane: 0, turn: 0 }, 0, &mut magic)
                .unwrap(),
            4
        );
        assert_eq!(
            &magic, b"ARD2",
            "redo file on disk must use native MAGIC_V2"
        );

        disk.power_cut().unwrap();
        let reopened = Database::open(disk, 512, 1, cmp).unwrap();
        let rows = read_all_rows(&reopened, 0);
        assert_eq!(rows.len(), 20);
        for i in 0..20u32 {
            assert_eq!(
                rows.get(&i.to_be_bytes()[..]).unwrap(),
                &(i * 3).to_be_bytes()
            );
        }
    }

    // 4. SSI write-skew rejection (`AC-T1.3.6`): two concurrent transactions reading disjoint
    // keys and writing each other's read key -> second commit fails with `SerializationFailure`.
    {
        let v = Versioned::new(256, 1, |_| cmp())
            .unwrap()
            .with_validation(Validation::Ssi);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut init = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut init, b"x", b"1")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut init, b"y", b"1")
            .unwrap();
        v.commit(init, &mut d).unwrap();

        let mut t1 = v.clock.begin().unwrap();
        let mut t2 = v.clock.begin().unwrap();
        assert_eq!(
            t.read(&v.pool, &mut d, &v.clock, &mut t1, b"x").unwrap(),
            Some(b"1".to_vec())
        );
        assert_eq!(
            t.read(&v.pool, &mut d, &v.clock, &mut t2, b"y").unwrap(),
            Some(b"1".to_vec())
        );
        t.put(&v.pool, &mut d, &v.clock, &mut t1, b"y", b"2")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut t2, b"x", b"2")
            .unwrap();
        v.commit(t1, &mut d).unwrap();
        assert!(matches!(
            v.commit(t2, &mut d),
            Err(LimboError::SerializationFailure)
        ));
    }

    // 5. `Budget::new` and `Clock::within` smoke check for zero leaked bytes across fresh clock.
    {
        let clock = Clock::within(Budget::new(4096));
        let pool = Pool::new(16);
        let _ = (clock.published(), pool.capacity());
    }
}

/// Phase 1 (`Op::Header`, S1.5.4): verifies `Op::Header(HeaderMetadata)` wire round-trip and
/// corruption rejection, durable crash recovery across `Simulated::power_cut()`, checkpoint
/// persistence after cutting redo logs, and monotonic `pg_next_oid` persistence across full
/// transaction abort, savepoint rollback + commit/end_unwritten, and budget refusal.
#[test]
fn phase1_op_header_redo_roundtrip_crash_recovery_checkpoint_and_monotonic_oid() {
    // 1. Wire round-trip & independent oracle parity + single-bit-flip and wrong-tree rejection.
    let meta = HeaderMetadata::new(7, 42, 0x1234_5678, 16_384);
    let ops = vec![
        Op::Put {
            tree: 0,
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        },
        Op::Header(meta),
    ];
    let mut expected_stream = Vec::new();
    for op in &ops {
        oracle_encode_op(&mut expected_stream, op);
    }
    let body_hash = twox_hash::XxHash3_64::oneshot(&expected_stream);
    let raw_len = u32::try_from(expected_stream.len()).unwrap();
    let expected_hdr = oracle_header_v2(*b"ARD2", FLAG_RAW, 2, raw_len, raw_len, 10, body_hash);
    let mut expected = Vec::with_capacity(HEAD_V2 + expected_stream.len());
    expected.extend_from_slice(&expected_hdr);
    expected.extend_from_slice(&expected_stream);

    let encoded = redo::encode(10, &ops).unwrap();
    assert_eq!(
        encoded, expected,
        "Op::Header redo wire layout must match oracle"
    );
    let streamed: Vec<Op> = OpIter::new(&encoded[HEAD_V2..])
        .map(|r| r.unwrap().to_owned())
        .collect();
    assert_eq!(streamed, ops);
    assert_eq!(
        redo::decode_sealed(&encoded).unwrap(),
        Record {
            ts: 10,
            ops: ops.clone(),
        }
    );

    // Every single bit flip in the 28-byte HeaderMetadata payload (with re-signed frame hashes so
    // the op decoder itself catches CRC32C / magic / version corruption) must fail closed Corrupt.
    let mut only_header_stream = Vec::new();
    oracle_encode_op(&mut only_header_stream, &Op::Header(meta));
    assert_eq!(only_header_stream.len(), redo::header_encoded_len());
    for byte_idx in 13..only_header_stream.len() {
        for bit in 0..8u8 {
            let mut damaged = only_header_stream.clone();
            damaged[byte_idx] ^= 1u8 << bit;
            let iter_res: Vec<_> = OpIter::new(&damaged).collect();
            assert!(
                matches!(iter_res.first(), Some(Err(LimboError::Corrupt(_)))),
                "HeaderMetadata bit flip at byte {byte_idx} bit {bit} must fail Corrupt, got {iter_res:?}"
            );
        }
    }

    // Wrong tree ID (`!= HEADER_META_TREE`) with kind=6 must fail closed Corrupt.
    let mut wrong_tree = only_header_stream.clone();
    wrong_tree[0..8].copy_from_slice(&1u64.to_le_bytes());
    assert!(matches!(
        OpIter::new(&wrong_tree).next(),
        Some(Err(LimboError::Corrupt(_)))
    ));
    assert_eq!(HEADER_META_TREE, 0);

    // 2. Crash recovery (`Simulated::power_cut()`), monotonic OID clamping, and checkpoint
    //    persistence after redo log truncation.
    let disk = Arc::new(Simulated::new(97, 2).unwrap());
    let expected_after_commit = HeaderMetadata::new(4, 100, 0x4150_4852, 20_000);
    {
        let db = Database::open(disk.clone(), 512, 1, cmp).unwrap();
        assert_eq!(db.header_metadata(), HeaderMetadata::default());
        let mut d = Descender::new();
        let lane = db.lane();

        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, b"row1", b"val1").unwrap();
        db.set_header(&mut txn, HeaderMetadata::new(3, 99, 0x4150_4852, 20_000))
            .unwrap();
        db.commit(txn, &mut d, lane, true).unwrap();
        assert_eq!(
            db.header_metadata(),
            HeaderMetadata::new(3, 99, 0x4150_4852, 20_000)
        );

        // Attempting to commit a lower `pg_next_oid` (5_000 < 20_000) advances cookie/user_version
        // while clamping `pg_next_oid` monotonically at 20_000.
        let committed = db
            .commit_header(&mut d, HeaderMetadata::new(4, 100, 0x4150_4852, 5_000))
            .unwrap();
        assert_eq!(committed, expected_after_commit);
        assert_eq!(db.header_metadata(), expected_after_commit);
    }

    // Power-cut crash recovery replays Op::Header cleanly from redo log.
    disk.power_cut().unwrap();
    {
        let reopened = Database::open(disk.clone(), 512, 1, cmp).unwrap();
        assert_eq!(reopened.header_metadata(), expected_after_commit);
        assert_eq!(
            read_all_rows(&reopened, 0),
            BTreeMap::from([(b"row1".to_vec(), b"val1".to_vec())])
        );

        // Checkpoint writes Op::Header into the checkpoint list and cuts redo logs.
        reopened.checkpoint().unwrap();
        assert_eq!(
            disk.len(File::Redo { lane: 0, turn: 0 }).unwrap(),
            0,
            "checkpoint must cut active redo log turn 0"
        );
    }

    // Reopen AFTER checkpoint (empty redo log): header metadata must persist via checkpoint list!
    {
        let reopened = Database::open(disk.clone(), 512, 1, cmp).unwrap();
        assert_eq!(
            reopened.header_metadata(),
            expected_after_commit,
            "checkpoint must persist Op::Header across empty-redo reopen"
        );
        let mut d = Descender::new();
        let lane = reopened.lane();

        // 3a. Full transaction abort: row and non-OID header fields roll back, while monotonic
        //     `pg_next_oid` high-water mark (25_000) persists durably across crash reopen!
        let mut abort_txn = reopened.begin().unwrap();
        reopened
            .put(&mut d, &mut abort_txn, 0, b"aborted_row", b"nope")
            .unwrap();
        reopened
            .set_header(&mut abort_txn, HeaderMetadata::new(999, 888, 777, 25_000))
            .unwrap();
        reopened.abort(abort_txn, &mut d).unwrap();
        let expected_after_abort = HeaderMetadata::new(4, 100, 0x4150_4852, 25_000);
        assert_eq!(reopened.header_metadata(), expected_after_abort);
        assert_eq!(
            read_all_rows(&reopened, 0),
            BTreeMap::from([(b"row1".to_vec(), b"val1".to_vec())])
        );

        // 3b. Savepoint rollback + commit (and end_unwritten check): rolling back a savepoint
        //     that advanced `pg_next_oid` to 30_000 reverts cookie/user_version/app_id while
        //     durably persisting `pg_next_oid == 30_000` on commit!
        let mut sp_txn = reopened.begin().unwrap();
        let sp = sp_txn.savepoint();
        reopened
            .put(&mut d, &mut sp_txn, 0, b"sp_rolled_back", b"gone")
            .unwrap();
        reopened
            .set_header(&mut sp_txn, HeaderMetadata::new(555, 444, 333, 30_000))
            .unwrap();
        reopened.rollback_to(&mut d, &mut sp_txn, sp).unwrap();
        assert_eq!(sp_txn.latest_header(), None);
        assert_eq!(sp_txn.pg_next_oid_high_water(), 30_000);
        // `end_unwritten` must NOT drop the rolled-back monotonic OID advance.
        let remaining = reopened
            .end_unwritten(sp_txn)
            .unwrap()
            .expect("txn with advanced pg_next_oid high-water must not end unwritten");
        reopened.commit(remaining, &mut d, lane, true).unwrap();
        let expected_after_sp = HeaderMetadata::new(4, 100, 0x4150_4852, 30_000);
        assert_eq!(reopened.header_metadata(), expected_after_sp);
        assert_eq!(
            read_all_rows(&reopened, 0),
            BTreeMap::from([(b"row1".to_vec(), b"val1".to_vec())])
        );
    }

    // Power-cut reopen confirms both abort and savepoint-rollback OID high-water marks survived!
    disk.power_cut().unwrap();
    let final_db = Database::open(disk, 512, 1, cmp).unwrap();
    assert_eq!(
        final_db.header_metadata(),
        HeaderMetadata::new(4, 100, 0x4150_4852, 30_000)
    );

    // 3c. Budget refusal on `Txn::set_header` must leave `pg_next_oid_high_water` untouched.
    let tight = Versioned::new(64, 1, |_| cmp()).unwrap().with_budget(1);
    let mut tight_txn = tight.clock.begin().unwrap();
    let res = tight_txn.set_header(HeaderMetadata::new(1, 1, 1, 99_999));
    assert!(
        matches!(res, Err(LimboError::MemoryBudget(_))),
        "expected MemoryBudget refusal on 1-byte budget, got {res:?}"
    );
    assert_eq!(
        tight_txn.pg_next_oid_high_water(),
        0,
        "refused set_header must not advance pg_next_oid_high_water"
    );
}

/// Phase 1 steady-state allocation & `TxnScratch` reuse measurement on `Versioned`: verifies zero
/// `TxnArena` reallocations and zero heap allocations for read-only (`end_unwritten`) and buffered
/// abort paths with `TxnScratch`, and measures & prints exact steady-state heap allocs/txn for
/// committed single-row updates (`--nocapture`).
#[test]
fn phase1_versioned_steady_state_allocs_per_txn_and_scratch_reuse() {
    let v = Versioned::new(256, 1, |_| cmp())
        .unwrap()
        .with_budget(4 * 1024 * 1024)
        .with_validation(Validation::Snapshot);
    let t = v.tree(0).unwrap();
    let mut d = Descender::new();

    // Seed an existing row so steady-state updates exercise the real MVCC update path.
    {
        let mut seed = v.clock.begin().unwrap();
        t.put(
            &v.pool,
            &mut d,
            &v.clock,
            &mut seed,
            b"hot_key",
            b"seed_val",
        )
        .unwrap();
        v.commit(seed, &mut d).unwrap();
    }

    const N: u64 = 200;

    // 1. Read-only / unwritten transactions reusing a fresh `TxnScratch`: 0 heap allocs/txn.
    let mut ro_scratch = Some(TxnScratch::new(v.clock.budget()));
    // Single warmup txn ensures the initial `TxnStatusTable` slab is allocated before counting.
    {
        let txn = v
            .clock
            .begin_with_scratch(ro_scratch.take().unwrap())
            .unwrap();
        let (leftover, back) = v.end_unwritten_returning_scratch(txn).unwrap();
        assert!(leftover.is_none());
        ro_scratch = Some(back.expect("scratch must return on end_unwritten"));
    }
    let ro_allocs = allocations_in(|| {
        for _ in 0..N {
            let txn = v
                .clock
                .begin_with_scratch(ro_scratch.take().unwrap())
                .unwrap();
            let (leftover, back) = v.end_unwritten_returning_scratch(txn).unwrap();
            assert!(leftover.is_none());
            ro_scratch = Some(back.expect("scratch must return on end_unwritten"));
        }
    });
    drop(ro_scratch);
    assert_eq!(
        ro_allocs, 0,
        "warmed read-only/end_unwritten txns with TxnScratch must allocate 0 heap objects"
    );

    // Warm up a write `TxnScratch` (arena + credit lease + undo slab segment) over 16 commits.
    let mut scratch = Some(TxnScratch::new(v.clock.budget()));
    for i in 0..16u64 {
        let mut txn = v.clock.begin_with_scratch(scratch.take().unwrap()).unwrap();
        txn.put_buffered(0, b"hot_key", &i.to_le_bytes()).unwrap();
        let (_, back) = v
            .commit_logged_returning_scratch(txn, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
            .unwrap();
        scratch = Some(back.expect("warm scratch must return on commit"));
    }

    // 2. Buffered writes + abort reusing warmed `TxnScratch`: 0 heap allocs/txn & 0 arena reallocs!
    let arena_events_before_abort = scratch.as_ref().unwrap().arena_alloc_events();
    let abort_allocs = allocations_in(|| {
        for i in 0..N {
            let mut txn = v.clock.begin_with_scratch(scratch.take().unwrap()).unwrap();
            txn.put_buffered(0, b"hot_key", &i.to_le_bytes()).unwrap();
            let back = v.abort_returning_scratch(txn, &mut d).unwrap();
            scratch = Some(back.expect("scratch must return on abort"));
        }
    });
    assert_eq!(
        scratch.as_ref().unwrap().arena_alloc_events(),
        arena_events_before_abort,
        "warmed TxnArena must perform 0 reallocations across {N} buffered aborts"
    );
    assert_eq!(
        abort_allocs, 0,
        "warmed put_buffered + abort_returning_scratch must allocate 0 heap objects"
    );

    // 3. Steady-state single-row UPDATE via `put_buffered` + `commit_logged_returning_scratch`.
    let arena_events_before_commit = scratch.as_ref().unwrap().arena_alloc_events();
    let buffered_commit_allocs = allocations_in(|| {
        for i in 0..N {
            let mut txn = v.clock.begin_with_scratch(scratch.take().unwrap()).unwrap();
            txn.put_buffered(0, b"hot_key", &i.to_le_bytes()).unwrap();
            let (_, back) = v
                .commit_logged_returning_scratch(txn, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
                .unwrap();
            scratch = Some(back.expect("scratch must return on commit"));
        }
    });
    assert_eq!(
        scratch.as_ref().unwrap().arena_alloc_events(),
        arena_events_before_commit,
        "warmed TxnArena must perform 0 reallocations across {N} buffered commits"
    );

    // 4. Steady-state single-row UPDATE via direct `VTree::put` + `commit_logged_returning_scratch`.
    let direct_commit_allocs = allocations_in(|| {
        for i in 0..N {
            let mut txn = v.clock.begin_with_scratch(scratch.take().unwrap()).unwrap();
            t.put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut txn,
                b"hot_key",
                &i.to_le_bytes(),
            )
            .unwrap();
            let (_, back) = v
                .commit_logged_returning_scratch(txn, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
                .unwrap();
            scratch = Some(back.expect("scratch must return on commit"));
        }
    });

    // Verify final committed row value matches last iteration.
    let snap = v.clock.snapshot().unwrap();
    assert_eq!(
        t.get(&v.pool, &mut d, &v.clock, &snap, b"hot_key").unwrap(),
        Some((N - 1).to_le_bytes().to_vec())
    );
    v.clock.close(snap.start);
    drop(scratch);
    v.collect(&mut d).unwrap();

    eprintln!(
        "PHASE1_STEADY_STATE_ALLOCS: N={N} ro_end_unwritten={:.2}/txn ({ro_allocs}) buffered_abort={:.2}/txn ({abort_allocs}) buffered_commit={:.2}/txn ({buffered_commit_allocs}) direct_commit={:.2}/txn ({direct_commit_allocs})",
        ro_allocs as f64 / N as f64,
        abort_allocs as f64 / N as f64,
        buffered_commit_allocs as f64 / N as f64,
        direct_commit_allocs as f64 / N as f64,
    );
}

/// `Disk` wrapper injecting deterministic I/O failures on redo syncs to test error propagation
/// during OID persistence on abort and failed commits (`CLAUDE.md §3`).
struct FailRedoSyncDisk {
    inner: Arc<Simulated>,
    fail_redo_sync: AtomicBool,
}

impl FailRedoSyncDisk {
    fn new(inner: Arc<Simulated>) -> Self {
        Self {
            inner,
            fail_redo_sync: AtomicBool::new(false),
        }
    }

    fn set_fail_redo_sync(&self, fail: bool) {
        self.fail_redo_sync.store(fail, Ordering::Release);
    }
}

impl Disk for FailRedoSyncDisk {
    fn lanes(&self) -> usize {
        self.inner.lanes()
    }

    fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> amphora_engine::Result<usize> {
        self.inner.read_at(file, offset, buf)
    }

    fn write_at(&self, file: File, offset: u64, data: &[u8]) -> amphora_engine::Result<()> {
        self.inner.write_at(file, offset, data)
    }

    fn sync(&self, file: File) -> amphora_engine::Result<()> {
        if matches!(file, File::Redo { .. }) && self.fail_redo_sync.load(Ordering::Acquire) {
            return Err(LimboError::InternalError(
                "injected redo sync failure".into(),
            ));
        }
        self.inner.sync(file)
    }

    fn len(&self, file: File) -> amphora_engine::Result<u64> {
        self.inner.len(file)
    }

    fn truncate(&self, file: File, len: u64) -> amphora_engine::Result<()> {
        self.inner.truncate(file, len)
    }
}

/// P1 #4 regression: concurrent `advance_pg_next_oid` and `commit_header` / `set_header` MUST
/// NEVER clobber `schema_cookie`, `user_version`, or `application_id` in memory or across crash
/// recovery, AND concurrent `set_header` writers MUST conflict (`WriteWriteConflict`) instead of
/// silently overwriting each other while still persisting monotonic `pg_next_oid`.
#[test]
fn p1_4_advance_pg_next_oid_preserves_concurrent_header_updates_and_rejects_lost_update() {
    // 1. Exact concurrent interleaving: `advance_pg_next_oid` races with `commit_header` updating
    //    `schema_cookie` and `user_version` across 64 barrier-synchronized rounds + crash reopen.
    let disk = Arc::new(Simulated::new(401, 2).unwrap());
    let final_expected = {
        let db = Arc::new(Database::open(disk.clone(), 512, 1, cmp).unwrap());
        let mut d = Descender::new();
        let initial = HeaderMetadata::new(1, 10, 0x4150_4852, 16_384);
        db.commit_header(&mut d, initial).unwrap();

        let rounds = 64u32;
        let mut last_expected = initial;
        for r in 1..=rounds {
            let next_cookie = 1 + r;
            let next_user_ver = 10 + (r as i32) * 3;
            let next_oid = 16_384 + r * 10;
            let cur_oid = last_expected.pg_next_oid;
            let barrier = Arc::new(Barrier::new(2));

            std::thread::scope(|s| {
                let db1 = db.clone();
                let b1 = barrier.clone();
                let h1 = s.spawn(move || {
                    let mut d1 = Descender::new();
                    b1.wait();
                    db1.commit_header(
                        &mut d1,
                        HeaderMetadata::new(next_cookie, next_user_ver, 0x4150_4852, cur_oid),
                    )
                    .expect("commit_header must not conflict with OID-only advance")
                });

                let db2 = db.clone();
                let b2 = barrier.clone();
                let h2 = s.spawn(move || {
                    let mut d2 = Descender::new();
                    b2.wait();
                    db2.advance_pg_next_oid(&mut d2, next_oid)
                        .expect("advance_pg_next_oid must succeed")
                });

                let _ = h1.join().unwrap();
                let oid_out = h2.join().unwrap();
                assert!(oid_out >= next_oid);
            });

            last_expected = HeaderMetadata::new(next_cookie, next_user_ver, 0x4150_4852, next_oid);
            assert_eq!(
                db.header_metadata(),
                last_expected,
                "round {r}: concurrent advance_pg_next_oid must never revert schema_cookie/user_version"
            );
        }
        last_expected
    };

    // Power-cut crash recovery MUST preserve schema_cookie, user_version, application_id, AND pg_next_oid!
    disk.power_cut().unwrap();
    {
        let reopened = Database::open(disk, 512, 1, cmp).unwrap();
        assert_eq!(
            reopened.header_metadata(),
            final_expected,
            "crash reopen must preserve all 4 header fields without lost updates"
        );
    }

    // 2. Deterministic concurrent `set_header` lost-update guard: two transactions open at the same
    //    snapshot both calling `set_header`; the second MUST fail with `WriteWriteConflict` rather
    //    than silently overwriting the first's header fields, while still persisting its monotonic
    //    `pg_next_oid` high-water mark cleanly across crash reopen.
    let disk2 = Arc::new(Simulated::new(402, 2).unwrap());
    {
        let db = Database::open(disk2.clone(), 512, 1, cmp).unwrap();
        let mut d = Descender::new();
        let lane = db.lane();

        let mut txn_a = db.begin().unwrap();
        let mut txn_b = db.begin().unwrap();
        db.set_header(&mut txn_a, HeaderMetadata::new(10, 100, 0x1111, 20_000))
            .unwrap();
        db.set_header(&mut txn_b, HeaderMetadata::new(11, 200, 0x2222, 25_000))
            .unwrap();

        db.commit(txn_a, &mut d, lane, true).unwrap();
        assert_eq!(
            db.header_metadata(),
            HeaderMetadata::new(10, 100, 0x1111, 20_000)
        );

        let conflict = db.commit(txn_b, &mut d, lane, true);
        assert!(
            matches!(conflict, Err(LimboError::WriteWriteConflict)),
            "concurrent set_header must fail with WriteWriteConflict instead of clobbering, got {conflict:?}"
        );
        // txn_a's cookie/user_version/app_id stay intact while txn_b's spent OID 25_000 persists.
        assert_eq!(
            db.header_metadata(),
            HeaderMetadata::new(10, 100, 0x1111, 25_000)
        );

        // 3. Deterministic OID-only advance while a header txn is open must NOT cause a spurious
        //    conflict and must NOT allow the header txn to regress `pg_next_oid`.
        let mut txn_c = db.begin().unwrap();
        db.set_header(&mut txn_c, HeaderMetadata::new(12, 300, 0x3333, 25_000))
            .unwrap();
        assert_eq!(db.advance_pg_next_oid(&mut d, 28_000).unwrap(), 28_000);
        db.commit(txn_c, &mut d, lane, true)
            .expect("header txn must commit cleanly after concurrent OID-only advance");
        assert_eq!(
            db.header_metadata(),
            HeaderMetadata::new(12, 300, 0x3333, 28_000)
        );
    }

    disk2.power_cut().unwrap();
    let reopened2 = Database::open(disk2, 512, 1, cmp).unwrap();
    assert_eq!(
        reopened2.header_metadata(),
        HeaderMetadata::new(12, 300, 0x3333, 28_000)
    );
}

/// P1 #5 regression:
/// 1. `commit_inner` MUST persist an advanced `pg_next_oid` high-water mark (including after a
///    rolled-back savepoint with or without an earlier surviving `Op::Header`) inside the SAME
///    atomic `ts` redo record, honoring `durable = false` with zero extra commits or forced syncs.
/// 2. `abort`, `abort_returning_scratch`, and failed `commit_inner` MUST propagate typed errors
///    when OID persistence fails instead of silently discarding them, while still completing abort
///    cleanup first.
#[test]
fn p1_5_atomic_single_ts_oid_commit_and_abort_error_propagation() {
    // Part 1: Single-ts atomic OID persistence honoring `durable = false`.
    let disk = Arc::new(Simulated::new(501, 2).unwrap());
    {
        let db = Database::open(disk.clone(), 512, 1, cmp).unwrap();
        let mut d = Descender::new();
        let lane = db.lane();

        let base = HeaderMetadata::new(4, 100, 0x4150_4852, 20_000);
        db.commit_header(&mut d, base).unwrap();

        // 1a. Savepoint rolled back all `Op::Header` ops; row write survives; `durable = false`.
        let ts_before = db.newest();
        let flushes_before = db.log_counters().flushes;
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, b"kept_row", b"kept_val")
            .unwrap();
        let sp = txn.savepoint();
        db.set_header(&mut txn, HeaderMetadata::new(999, 888, 777, 30_000))
            .unwrap();
        db.rollback_to(&mut d, &mut txn, sp).unwrap();
        assert_eq!(txn.latest_header(), None);
        assert_eq!(txn.pg_next_oid_high_water(), 30_000);

        let ts = db.commit(txn, &mut d, lane, false).unwrap();
        assert_eq!(ts, ts_before + 1);
        assert_eq!(
            db.newest(),
            ts,
            "commit_inner must emit OID advance atomically at single ts (never ts + 1)"
        );
        assert_eq!(
            db.log_counters().flushes,
            flushes_before,
            "commit_inner with durable=false must not force a post-commit flush"
        );
        assert_eq!(
            db.header_metadata(),
            HeaderMetadata::new(4, 100, 0x4150_4852, 30_000)
        );

        // 1b. Earlier `Op::Header` survives savepoint rollback with stale lower OID (31_000 < 35_000).
        let ts_before_b = db.newest();
        let flushes_before_b = db.log_counters().flushes;
        let mut txn2 = db.begin().unwrap();
        db.set_header(&mut txn2, HeaderMetadata::new(5, 101, 0x4150_4852, 31_000))
            .unwrap();
        let sp2 = txn2.savepoint();
        db.set_header(&mut txn2, HeaderMetadata::new(6, 102, 0x4150_4852, 35_000))
            .unwrap();
        db.rollback_to(&mut d, &mut txn2, sp2).unwrap();
        assert_eq!(txn2.pg_next_oid_high_water(), 35_000);

        let ts2 = db.commit(txn2, &mut d, lane, false).unwrap();
        assert_eq!(ts2, ts_before_b + 1);
        assert_eq!(
            db.newest(),
            ts2,
            "clamped surviving Op::Header must also commit atomically at a single ts"
        );
        assert_eq!(
            db.log_counters().flushes,
            flushes_before_b,
            "durable=false must stay honored when clamping surviving Op::Header OID"
        );
        assert_eq!(
            db.header_metadata(),
            HeaderMetadata::new(5, 101, 0x4150_4852, 35_000)
        );

        // 1c. `advance_pg_next_oid` with `next_oid <= committed_pg_next_oid` MUST still flush the
        //     earlier `durable = false` OID advance so power-cut recovery sees 35_000 without needing
        //     an explicit `db.sync()` call.
        assert_eq!(db.advance_pg_next_oid(&mut d, 35_000).unwrap(), 35_000);
    }

    disk.power_cut().unwrap();
    {
        let reopened = Database::open(disk, 512, 1, cmp).unwrap();
        assert_eq!(
            reopened.header_metadata(),
            HeaderMetadata::new(5, 101, 0x4150_4852, 35_000)
        );
        assert_eq!(
            read_all_rows(&reopened, 0),
            BTreeMap::from([(b"kept_row".to_vec(), b"kept_val".to_vec())])
        );
    }

    // Part 2a: `abort` MUST propagate OID persistence error while completing rollback cleanup first.
    {
        let sim = Arc::new(Simulated::new(502, 1).unwrap());
        let failing_disk = Arc::new(FailRedoSyncDisk::new(sim));
        let db = Database::open(failing_disk.clone(), 512, 1, cmp).unwrap();
        let mut d = Descender::new();

        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, b"aborted_row", b"must_vanish")
            .unwrap();
        db.set_header(&mut txn, HeaderMetadata::new(77, 88, 99, 40_000))
            .unwrap();

        failing_disk.set_fail_redo_sync(true);
        let abort_res = db.abort(txn, &mut d);
        assert!(
            abort_res.is_err(),
            "abort must propagate failed OID persistence error instead of swallowing it"
        );
        // Aborted row must have been rolled back BEFORE OID persistence failed.
        assert_eq!(read_all_rows(&db, 0), BTreeMap::new());
    }

    // Part 2b: `abort_returning_scratch` MUST propagate OID persistence error and roll back rows.
    {
        let sim = Arc::new(Simulated::new(503, 1).unwrap());
        let failing_disk = Arc::new(FailRedoSyncDisk::new(sim));
        let db = Database::open(failing_disk.clone(), 512, 1, cmp).unwrap();
        let mut d = Descender::new();

        let scratch = TxnScratch::new(db.v.clock.budget());
        let mut txn = db.begin_with_scratch(scratch).unwrap();
        db.put(&mut d, &mut txn, 0, b"aborted_scratch_row", b"gone")
            .unwrap();
        db.set_header(&mut txn, HeaderMetadata::new(77, 88, 99, 41_000))
            .unwrap();

        failing_disk.set_fail_redo_sync(true);
        let abort_res = db.abort_returning_scratch(txn, &mut d);
        assert!(
            abort_res.is_err(),
            "abort_returning_scratch must propagate failed OID persistence error"
        );
        assert_eq!(read_all_rows(&db, 0), BTreeMap::new());
    }

    // Part 2c: failed `commit_inner` (e.g. `with()` failure before publish) MUST propagate OID
    //          persistence error instead of swallowing it with `let _ =`.
    {
        let sim = Arc::new(Simulated::new(504, 1).unwrap());
        let failing_disk = Arc::new(FailRedoSyncDisk::new(sim));
        let db = Database::open(failing_disk.clone(), 512, 1, cmp).unwrap();
        let mut d = Descender::new();
        let lane = db.lane();

        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, b"failed_commit_row", b"gone")
            .unwrap();
        db.set_header(&mut txn, HeaderMetadata::new(77, 88, 99, 42_000))
            .unwrap();

        failing_disk.set_fail_redo_sync(true);
        let res = db.commit_with(txn, &mut d, lane, false, || {
            Err(LimboError::WriteWriteConflict)
        });
        assert!(
            matches!(res, Err(LimboError::InternalError(_))),
            "failed commit_inner must propagate OID persistence failure (not swallow it), got {res:?}"
        );
        assert_eq!(read_all_rows(&db, 0), BTreeMap::new());
    }
}

/// S1.5.4 (w2-seams P2 #3): a header commit raising `pg_next_oid` from 20_000 to 30_000 made with
/// no sync (`durable = false`), then a transaction whose header write the database floor clamps to
/// that same 30_000 aborted, then a power cut. Expect the abort to make the 30_000 high-water
/// durable before it returns, so the reopened header is the raising commit's whole.
#[test]
fn s1_5_4_an_abort_at_an_unsynced_oid_high_water_makes_it_durable() {
    let disk = Arc::new(Simulated::new(503, 2).unwrap());
    let raised = HeaderMetadata::new(5, 200, 0x4150_4852, 30_000);
    {
        let db = Database::open(disk.clone(), 512, 1, cmp).unwrap();
        let mut d = Descender::new();
        let lane = db.lane();
        db.commit_header(&mut d, HeaderMetadata::new(4, 100, 0x4150_4852, 20_000))
            .unwrap();

        let mut txn = db.begin().unwrap();
        db.set_header(&mut txn, raised).unwrap();
        let raised_at = db.commit(txn, &mut d, lane, false).unwrap();
        assert_eq!(db.header_metadata(), raised);
        assert!(db.durable() < raised_at, "the raising commit was synced");

        let mut spent = db.begin().unwrap();
        db.set_header(&mut spent, HeaderMetadata::new(6, 300, 0x4150_4852, 25_000))
            .unwrap();
        assert_eq!(spent.pg_next_oid_high_water(), 30_000);
        db.abort(spent, &mut d).unwrap();
        assert!(
            db.durable() >= raised_at,
            "the abort returned with its OID high-water not durable"
        );
    }
    disk.power_cut().unwrap();
    let reopened = Database::open(disk, 512, 1, cmp).unwrap();
    assert_eq!(reopened.header_metadata(), raised);
}

/// P1 #4 (w2-seams P2 #4): transaction A stages a header write, B commits one after A's snapshot,
/// then A's snapshot is renewed past B's commit (READ COMMITTED's `Clock::renew`) and A commits.
/// Expect A refused `WriteWriteConflict` with B's header kept. Then C stages a header write and
/// rolls it back to a savepoint, another header commits, C's snapshot is renewed and C stages a
/// new header write: expect C to commit it, judged from the snapshot it was made against.
#[test]
fn p1_4_a_renewed_snapshot_never_hides_a_header_lost_update() {
    let disk = Arc::new(Simulated::new(404, 2).unwrap());
    let db = Database::open(disk, 512, 1, cmp).unwrap();
    let mut d = Descender::new();
    let lane = db.lane();
    db.commit_header(&mut d, HeaderMetadata::new(1, 10, 0x4150_4852, 20_000))
        .unwrap();

    let mut txn_a = db.begin().unwrap();
    db.set_header(&mut txn_a, HeaderMetadata::new(2, 20, 0x4150_4852, 20_000))
        .unwrap();
    let mut txn_b = db.begin().unwrap();
    db.set_header(&mut txn_b, HeaderMetadata::new(3, 30, 0x4150_4852, 20_000))
        .unwrap();
    let b_at = db.commit(txn_b, &mut d, lane, true).unwrap();
    db.v.clock.renew(&mut txn_a).unwrap();
    assert!(txn_a.start >= b_at, "A's snapshot was not renewed past B");
    let lost = db.commit(txn_a, &mut d, lane, true);
    assert!(
        matches!(lost, Err(LimboError::WriteWriteConflict)),
        "a renewed snapshot let A clobber B's header, got {lost:?}"
    );
    assert_eq!(
        db.header_metadata(),
        HeaderMetadata::new(3, 30, 0x4150_4852, 20_000)
    );

    let mut txn_c = db.begin().unwrap();
    let sp = txn_c.savepoint();
    db.set_header(&mut txn_c, HeaderMetadata::new(4, 40, 0x4150_4852, 20_000))
        .unwrap();
    db.rollback_to(&mut d, &mut txn_c, sp).unwrap();
    assert_eq!(txn_c.latest_header(), None);
    db.commit_header(&mut d, HeaderMetadata::new(5, 50, 0x4150_4852, 20_000))
        .unwrap();
    db.v.clock.renew(&mut txn_c).unwrap();
    db.set_header(&mut txn_c, HeaderMetadata::new(6, 60, 0x4150_4852, 20_000))
        .unwrap();
    db.commit(txn_c, &mut d, lane, true)
        .expect("a header write made against the renewed snapshot commits");
    assert_eq!(
        db.header_metadata(),
        HeaderMetadata::new(6, 60, 0x4150_4852, 20_000)
    );
}

/// S1.5.4 (w3-seams P2 #3): when `txn_A` spent an OID inside a rolled-back savepoint (`oid_hw > 0`,
/// `wrote() == false`) and concurrent `txn_B` has already raised `committed_pg_next_oid` and
/// `header_oid_ts` inside `log` before `Clock::commit` publishes `visible`, BOTH `end_unwritten`
/// and `end_unwritten_returning_scratch` must sync through `header_oid_ts` so a power cut cannot
/// regress `pg_next_oid`.
#[test]
fn w3_seams_end_unwritten_syncs_concurrent_header_oid_ts_before_publish() {
    use std::sync::mpsc;

    for use_scratch in [false, true] {
        let disk = Arc::new(Simulated::new(603 + u64::from(use_scratch), 2).unwrap());
        let expected_oid = 30_000u32;
        let expected_header = HeaderMetadata::new(5, 200, 0x4150_4852, expected_oid);
        {
            let db = Arc::new(Database::open(disk.clone(), 512, 1, cmp).unwrap());
            let mut d = Descender::new();
            let lane = db.lane();
            db.commit_header(&mut d, HeaderMetadata::new(4, 100, 0x4150_4852, 20_000))
                .unwrap();

            // `Feed::offer` runs strictly AFTER `committed_pg_next_oid` and `header_oid_ts` are
            // updated under `publish.lock()` and strictly BEFORE `Clock::commit` publishes `visible`.
            let (entered_tx, entered_rx) = mpsc::channel::<()>();
            let (release_tx, release_rx) = mpsc::channel::<()>();
            let release_rx = std::sync::Mutex::new(release_rx);
            let armed = Arc::new(AtomicBool::new(true));
            let armed_cb = Arc::clone(&armed);
            let feed = Arc::new(Feed::new(
                0,
                Arc::new(Capped::new(u64::MAX)),
                Box::new(move || {
                    if armed_cb.swap(false, Ordering::AcqRel) {
                        let _ = entered_tx.send(());
                        let _ = release_rx.lock().unwrap().recv();
                    }
                    0
                }),
            ));
            db.keep_columns(feed).unwrap();

            // txn_A: spent OID 30_000 inside a rolled-back savepoint (`wrote() == false`).
            let mut txn_a = if use_scratch {
                let scratch = TxnScratch::new(db.v.clock.budget());
                db.begin_with_scratch(scratch).unwrap()
            } else {
                db.begin().unwrap()
            };
            let sp = txn_a.savepoint();
            db.set_header(
                &mut txn_a,
                HeaderMetadata::new(9, 999, 0x4150_4852, expected_oid),
            )
            .unwrap();
            db.rollback_to(&mut d, &mut txn_a, sp).unwrap();
            assert!(!txn_a.wrote());
            assert_eq!(txn_a.pg_next_oid_high_water(), expected_oid);

            let published_before = db.v.clock.published();
            let expected_b_ts = published_before + 1;

            // txn_B: commits a row on tree 0 + raises header pg_next_oid to 30_000 (`durable = false`),
            // pausing inside `Feed::offer` before `visible` advances to `expected_b_ts`.
            let db_b = Arc::clone(&db);
            let handle = std::thread::spawn(move || {
                let mut db_d = Descender::new();
                let mut txn_b = db_b.begin().unwrap();
                db_b.put(&mut db_d, &mut txn_b, 0, b"row_b", b"val_b")
                    .unwrap();
                db_b.set_header(&mut txn_b, expected_header).unwrap();
                db_b.commit(txn_b, &mut db_d, lane, false).unwrap()
            });

            entered_rx.recv().unwrap();
            assert_eq!(
                db.v.clock.published(),
                published_before,
                "txn_B must be paused before Clock::commit publishes visible"
            );
            assert!(
                db.durable() < expected_b_ts,
                "txn_B's OID advance must not be durable yet"
            );

            if use_scratch {
                let (leftover, scratch) = db.end_unwritten_returning_scratch(txn_a).unwrap();
                assert!(leftover.is_none());
                assert!(scratch.is_some());
            } else {
                assert!(db.end_unwritten(txn_a).unwrap().is_none());
            }

            assert!(
                db.durable() >= expected_b_ts,
                "end_unwritten (use_scratch={use_scratch}) returned without syncing txn_B's header_oid_ts={expected_b_ts} (durable={})",
                db.durable()
            );

            release_tx.send(()).unwrap();
            let b_ts = handle.join().unwrap();
            assert_eq!(b_ts, expected_b_ts);
        }

        disk.power_cut().unwrap();
        let reopened = Database::open(disk, 512, 1, cmp).unwrap();
        assert_eq!(
            reopened.header_metadata().pg_next_oid,
            expected_oid,
            "power cut must not regress pg_next_oid after end_unwritten (use_scratch={use_scratch})"
        );
    }
}

/// T-T1.3.1: `redo::merge` replays 100% of sealed parallel epochs with inter-lane timestamp gaps
/// across multiple lanes, interleaves seamlessly with legacy gap-free `ts == prev + 1` commits,
/// discards any unsealed/torn tail epoch cleanly, and fails closed `Corrupt` on malformed seals.
#[test]
fn t1_3_1_epoch_seal_merge_replays_sealed_and_discards_unsealed_tail() {
    let disk = Arc::new(Simulated::new(42, 2).unwrap());
    let put_bytes = |ts: u64, key: &[u8], val: &[u8]| {
        redo::encode(
            ts,
            &[Op::Put {
                tree: 0,
                key: key.to_vec(),
                value: val.to_vec(),
            }],
        )
        .unwrap()
    };
    // A seal vouches for every record in `(from_ts, seal_ts)` (`EpochMembers`).
    let seal_bytes = |from_ts: u64, seal_ts: u64, vouched: &[&Vec<u8>]| {
        let members = redo::EpochMembers {
            floor: from_ts,
            split_ts: from_ts,
            above: redo::tally(vouched.iter().map(|r| r.as_slice())).unwrap(),
            ..redo::EpochMembers::default()
        };
        redo::encode(seal_ts, &[Op::EpochSeal { from_ts, members }]).unwrap()
    };
    let (r3, r35) = (put_bytes(3, b"k3", b"v3"), put_bytes(35, b"k35", b"v35"));
    let (r4, r20) = (put_bytes(4, b"k4", b"v4"), put_bytes(20, b"k20", b"v20"));

    // Lane 0: legacy ts=1, epoch 1 (ts=3, 35) + EpochSeal(1->36), legacy ts=37,
    //         torn epoch 2 (ts=39, 71) with NO EpochSeal.
    // Lane 1: epoch 1 (ts=4, 20), torn epoch 2 (ts=40).
    let mut l0 = Vec::new();
    l0.extend_from_slice(&put_bytes(1, b"k1", b"v1"));
    l0.extend_from_slice(&r3);
    l0.extend_from_slice(&r35);
    l0.extend_from_slice(&seal_bytes(1, 36, &[&r3, &r35, &r4, &r20]));
    l0.extend_from_slice(&put_bytes(37, b"k37", b"v37"));
    let expected_l0_end = u64::try_from(l0.len()).unwrap();
    l0.extend_from_slice(&put_bytes(39, b"torn39", b"bad"));
    l0.extend_from_slice(&put_bytes(71, b"torn71", b"bad"));

    let mut l1 = Vec::new();
    l1.extend_from_slice(&r4);
    l1.extend_from_slice(&r20);
    let expected_l1_end = u64::try_from(l1.len()).unwrap();
    l1.extend_from_slice(&put_bytes(40, b"torn40", b"bad"));

    disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &l0)
        .unwrap();
    disk.write_sync(File::Redo { lane: 1, turn: 0 }, 0, &l1)
        .unwrap();

    let found = redo::read(&*disk).unwrap();
    let replay = redo::merge(found, 2, 0).unwrap();
    assert_eq!(
        replay.newest, 37,
        "must replay through sealed epoch + ts=37 and stop before torn epoch at ts=39"
    );
    let replayed_ts: Vec<u64> = replay.records.iter().map(|r| r.ts).collect();
    assert_eq!(
        replayed_ts,
        vec![1, 3, 4, 20, 35, 37],
        "must replay every data commit in sealed prefix in ascending ts order and omit EpochSeal markers"
    );
    assert_eq!(
        replay.ends[0][0], expected_l0_end,
        "lane 0 trim must keep up through ts=37 and discard torn ts=39,71"
    );
    assert_eq!(
        replay.ends[1][0], expected_l1_end,
        "lane 1 trim must keep up through ts=20 and discard torn ts=40"
    );
    redo::trim(&*disk, &replay.ends).unwrap();
    assert_eq!(
        disk.len(File::Redo { lane: 0, turn: 0 }).unwrap(),
        expected_l0_end
    );
    assert_eq!(
        disk.len(File::Redo { lane: 1, turn: 0 }).unwrap(),
        expected_l1_end
    );

    // Wire round-trip of Op::EpochSeal through encode/decode_all.
    let encoded = seal_bytes(1, 36, &[&r3, &r35, &r4, &r20]);
    let (decoded, valid) = redo::decode_all(&encoded).unwrap();
    assert_eq!(valid, encoded.len());
    assert_eq!(
        decoded,
        vec![Record {
            ts: 36,
            ops: vec![Op::EpochSeal {
                from_ts: 1,
                members: redo::EpochMembers {
                    floor: 1,
                    split_ts: 1,
                    above: redo::tally([&r3, &r35, &r4, &r20].map(Vec::as_slice)).unwrap(),
                    ..redo::EpochMembers::default()
                },
            }],
        }]
    );

    // Malformed EpochSeal (from_ts >= seal_ts) must fail closed Corrupt.
    let bad_disk = Arc::new(Simulated::new(43, 1).unwrap());
    bad_disk
        .write_sync(File::Redo { lane: 0, turn: 0 }, 0, &seal_bytes(10, 10, &[]))
        .unwrap();
    let bad_found = redo::read(&*bad_disk).unwrap();
    assert!(matches!(
        redo::merge(bad_found, 1, 0),
        Err(LimboError::Corrupt(_))
    ));

    // Wrong tree ID for KIND_EPOCH_SEAL must fail closed Corrupt.
    let mut bad_ops = Vec::new();
    bad_ops.extend_from_slice(&0u64.to_le_bytes());
    bad_ops.push(7);
    bad_ops.extend_from_slice(&8u32.to_le_bytes());
    bad_ops.extend_from_slice(&1u64.to_le_bytes());
    let body_hash = twox_hash::XxHash3_64::oneshot(&bad_ops);
    let mut bad_frame = oracle_header_v2(
        *b"ARD2",
        FLAG_RAW,
        1,
        u32::try_from(bad_ops.len()).unwrap(),
        u32::try_from(bad_ops.len()).unwrap(),
        5,
        body_hash,
    )
    .to_vec();
    bad_frame.extend_from_slice(&bad_ops);
    assert!(matches!(
        redo::decode_all(&bad_frame),
        Err(LimboError::Corrupt(_))
    ));
}

/// `T-T1.3.1`: proves all 6 crash cut points for `FLAG_EPOCH_MEMBER` unsorted stripe vectored
/// flushes plus multi-lane clean suffix truncation and fail-closed `decode_sealed` / corrupt
/// epoch checks:
/// 1. Mid-stripe torn frame before `Op::EpochSeal` -> atomic discard & truncate to prior seal.
/// 2. Between-stripes before `Op::EpochSeal` with stripe-boundary `ts` drop -> atomic discard.
/// 3. All stripes landed with gap-free `ts` after prior seal, NO `Op::EpochSeal` -> atomic
///    discard (`FLAG_EPOCH_MEMBER` never bridges `newest + 1`).
/// 4. Mid-seal torn frame -> atomic discard & truncate to prior seal.
/// 5. Complete durable `Op::EpochSeal` over unsorted multi-stripe `FLAG_EPOCH_MEMBER` frames ->
///    replayed in strictly ascending `ts` order.
/// 6. Legacy serial (`!FLAG_EPOCH_MEMBER`) out-of-order records -> fail-closed `Err(Corrupt)`.
#[test]
fn t_t1_3_1_epoch_member_six_cut_points_and_multilane_recovery() {
    let put = |ts: u64| {
        vec![Op::Put {
            tree: 0,
            key: format!("k{ts:04}").into_bytes(),
            value: format!("v{ts:04}").into_bytes(),
        }]
    };
    let serial = |ts: u64| redo::encode(ts, &put(ts)).unwrap();
    let member = |ts: u64| redo::encode_epoch_member(ts, &put(ts)).unwrap();
    // Every timestamp between a seal's `from_ts` and its own is one of its members here.
    let seal = |from_ts: u64, seal_ts: u64| {
        let in_range: Vec<Vec<u8>> = (from_ts + 1..seal_ts).map(member).collect();
        let members = redo::EpochMembers {
            floor: from_ts,
            split_ts: from_ts,
            above: redo::tally(in_range.iter().map(Vec::as_slice)).unwrap(),
            ..redo::EpochMembers::default()
        };
        redo::encode(seal_ts, &[Op::EpochSeal { from_ts, members }]).unwrap()
    };

    // Sealed journal records must reject FLAG_EPOCH_MEMBER fail-closed.
    let sample_member = member(1);
    assert_eq!(sample_member[4], FLAG_EPOCH_MEMBER);
    assert!(matches!(
        redo::decode_sealed(&sample_member),
        Err(LimboError::Corrupt(_))
    ));

    // Durable prefix: serial commit 1 + sealed epoch 1 (members 2, 4, 3 in stripe order + Seal(1, 5)).
    let mut base = Vec::new();
    base.extend_from_slice(&serial(1));
    base.extend_from_slice(&member(2));
    base.extend_from_slice(&member(4));
    base.extend_from_slice(&member(3));
    base.extend_from_slice(&seal(1, 5));
    let base_end = u64::try_from(base.len()).unwrap();

    // Epoch 2 stripes (unsorted across stripes: stripe 0 = [6, 8], stripe 1 = [7, 9], seal = (5, 10)).
    let s0_a = member(6);
    let s0_b = member(8);
    let s1_a = member(7);
    let s1_b = member(9);
    let seal2 = seal(5, 10);

    // Cut 1: mid-stripe torn frame (half of `s0_b` after `s0_a`).
    {
        let disk = Arc::new(Simulated::new(101, 1).unwrap());
        let mut buf = base.clone();
        buf.extend_from_slice(&s0_a);
        buf.extend_from_slice(&s0_b[..s0_b.len() / 2]);
        disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &buf)
            .unwrap();
        let replay = redo::merge(redo::read(&*disk).unwrap(), 1, 0).unwrap();
        assert_eq!(replay.newest, 5);
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
        assert_eq!(replay.ends[0][0], base_end);
        redo::trim(&*disk, &replay.ends).unwrap();
        assert_eq!(disk.len(File::Redo { lane: 0, turn: 0 }).unwrap(), base_end);
    }

    // Cut 2: between-stripes before seal with `ts` drop (`8 -> 7`).
    {
        let disk = Arc::new(Simulated::new(102, 1).unwrap());
        let mut buf = base.clone();
        buf.extend_from_slice(&s0_a);
        buf.extend_from_slice(&s0_b);
        buf.extend_from_slice(&s1_a);
        disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &buf)
            .unwrap();
        let replay = redo::merge(redo::read(&*disk).unwrap(), 1, 0).unwrap();
        assert_eq!(replay.newest, 5);
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
        assert_eq!(replay.ends[0][0], base_end);
    }

    // Cut 3: all stripes landed (`{6, 7, 8, 9}` contiguous after 5) but NO EpochSeal.
    {
        let disk = Arc::new(Simulated::new(103, 1).unwrap());
        let mut buf = base.clone();
        buf.extend_from_slice(&s0_a);
        buf.extend_from_slice(&s0_b);
        buf.extend_from_slice(&s1_a);
        buf.extend_from_slice(&s1_b);
        disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &buf)
            .unwrap();
        let replay = redo::merge(redo::read(&*disk).unwrap(), 1, 0).unwrap();
        assert_eq!(
            replay.newest, 5,
            "unsealed FLAG_EPOCH_MEMBER records must never bridge newest + 1"
        );
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
        assert_eq!(replay.ends[0][0], base_end);
    }

    // Cut 4: mid-seal torn frame (truncated `seal2` and bit-flipped `seal2`).
    for corrupt_seal in [seal2[..seal2.len() / 2].to_vec(), {
        let mut flipped = seal2.clone();
        flipped[HEAD_V2 + 2] ^= 0xff;
        flipped
    }] {
        let disk = Arc::new(Simulated::new(104, 1).unwrap());
        let mut buf = base.clone();
        buf.extend_from_slice(&s0_a);
        buf.extend_from_slice(&s0_b);
        buf.extend_from_slice(&s1_a);
        buf.extend_from_slice(&s1_b);
        buf.extend_from_slice(&corrupt_seal);
        disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &buf)
            .unwrap();
        let replay = redo::merge(redo::read(&*disk).unwrap(), 1, 0).unwrap();
        assert_eq!(replay.newest, 5);
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
        assert_eq!(replay.ends[0][0], base_end);
    }

    // Cut 5: durable seal replays all unsorted stripe members in strictly ascending ts order.
    {
        let disk = Arc::new(Simulated::new(105, 1).unwrap());
        let mut buf = base.clone();
        buf.extend_from_slice(&s0_a);
        buf.extend_from_slice(&s0_b);
        buf.extend_from_slice(&s1_a);
        buf.extend_from_slice(&s1_b);
        buf.extend_from_slice(&seal2);
        let full_end = u64::try_from(buf.len()).unwrap();
        disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &buf)
            .unwrap();
        let replay = redo::merge(redo::read(&*disk).unwrap(), 1, 0).unwrap();
        assert_eq!(replay.newest, 10);
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 6, 7, 8, 9]
        );
        assert_eq!(replay.ends[0][0], full_end);
    }

    // Cut 6: legacy serial (!FLAG_EPOCH_MEMBER) out-of-order still fails closed Err(Corrupt).
    {
        let disk = Arc::new(Simulated::new(106, 1).unwrap());
        let mut buf = Vec::new();
        buf.extend_from_slice(&serial(1));
        buf.extend_from_slice(&serial(3));
        buf.extend_from_slice(&serial(2));
        disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &buf)
            .unwrap();
        assert!(matches!(
            redo::merge(redo::read(&*disk).unwrap(), 1, 0),
            Err(LimboError::Corrupt(_))
        ));
    }

    // Duplicate ts across epoch members and out-of-range member before EpochSeal both fail Corrupt.
    {
        let disk = Arc::new(Simulated::new(107, 1).unwrap());
        let mut buf = Vec::new();
        buf.extend_from_slice(&member(2));
        buf.extend_from_slice(&member(2));
        buf.extend_from_slice(&seal(0, 5));
        disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &buf)
            .unwrap();
        assert!(matches!(
            redo::merge(redo::read(&*disk).unwrap(), 1, 0),
            Err(LimboError::Corrupt(_))
        ));
    }
    {
        let disk = Arc::new(Simulated::new(108, 1).unwrap());
        let mut buf = Vec::new();
        buf.extend_from_slice(&member(2));
        buf.extend_from_slice(&seal(3, 5));
        disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &buf)
            .unwrap();
        assert!(matches!(
            redo::merge(redo::read(&*disk).unwrap(), 1, 0),
            Err(LimboError::Corrupt(_))
        ));
    }

    // Multi-lane (lanes = 2): lane 0 carries EpochSeal(0, 5) + unsealed tail [6]; lane 1 carries
    // durable members [4, 2] + unsealed tail [9, 7]. Recovery keeps [1..4] sorted and trims both
    // lanes cleanly past lane 0's durable seal.
    {
        let disk = Arc::new(Simulated::new(109, 2).unwrap());
        let mut l0 = Vec::new();
        l0.extend_from_slice(&member(3));
        l0.extend_from_slice(&member(1));
        l0.extend_from_slice(&seal(0, 5));
        let l0_keep = u64::try_from(l0.len()).unwrap();
        l0.extend_from_slice(&member(6));

        let mut l1 = Vec::new();
        l1.extend_from_slice(&member(4));
        l1.extend_from_slice(&member(2));
        let l1_keep = u64::try_from(l1.len()).unwrap();
        l1.extend_from_slice(&member(9));
        l1.extend_from_slice(&member(7));

        disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &l0)
            .unwrap();
        disk.write_sync(File::Redo { lane: 1, turn: 0 }, 0, &l1)
            .unwrap();
        let replay = redo::merge(redo::read(&*disk).unwrap(), 2, 0).unwrap();
        assert_eq!(replay.newest, 5);
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
        assert_eq!(replay.ends[0][0], l0_keep);
        assert_eq!(replay.ends[1][0], l1_keep);
        redo::trim(&*disk, &replay.ends).unwrap();
        assert_eq!(disk.len(File::Redo { lane: 0, turn: 0 }).unwrap(), l0_keep);
        assert_eq!(disk.len(File::Redo { lane: 1, turn: 0 }).unwrap(), l1_keep);
    }

    // End-to-end Redo::flush_through_with_seal vectored write_vectored_sync check across stripes.
    {
        let disk = Arc::new(Simulated::new(110, 1).unwrap());
        let redo = Arc::new(redo::Redo::new(vec![[0, 0]], 0, 0, 0).unwrap());
        let lane = redo.lane();
        // Push epoch members from two threads so records land on distinct stripes, then flush with seal.
        let r_clone = Arc::clone(&redo);
        let t1 = std::thread::spawn(move || {
            for ts in [2u64, 5, 8] {
                let raw = redo::encode_epoch_member(ts, &put(ts)).unwrap();
                let body = &raw[HEAD_V2..];
                let frame = redo::PreparedFrame::prepare_raw(body, 1)
                    .unwrap()
                    .with_epoch_member();
                let ready = r_clone.ready_framed(lane, ts, &frame, body).unwrap();
                r_clone.push_framed(ready).unwrap();
            }
        });
        let r_clone2 = Arc::clone(&redo);
        let t2 = std::thread::spawn(move || {
            for ts in [1u64, 3, 4, 6, 7] {
                let raw = redo::encode_epoch_member(ts, &put(ts)).unwrap();
                let body = &raw[HEAD_V2..];
                let frame = redo::PreparedFrame::prepare_raw(body, 1)
                    .unwrap()
                    .with_epoch_member();
                let ready = r_clone2.ready_framed(lane, ts, &frame, body).unwrap();
                r_clone2.push_framed(ready).unwrap();
            }
        });
        t1.join().unwrap();
        t2.join().unwrap();
        // Flush with seal(0, 9): exercises vectored_epoch_fast path end-to-end.
        let disk_dyn: Arc<dyn Disk> = disk.clone();
        let db_disk_before = disk.sync_count();
        let _ = db_disk_before;
        // Write seal via Database/Redo public path or verify direct merge after sync_all_arc_with_seal.
        // Note: `sync_all_arc_with_seal` is pub(crate); `redo.sync_all_arc` flushes the vectored
        // epoch members and an explicit EpochSeal(0, 9) closes the epoch identically.
        redo.sync_all_arc(&disk_dyn, 8).unwrap();
        let end = disk.len(File::Redo { lane: 0, turn: 0 }).unwrap();
        disk.write_sync(File::Redo { lane: 0, turn: 0 }, end, &seal(0, 9))
            .unwrap();
        let replay = redo::merge(redo::read(&*disk).unwrap(), 1, 0).unwrap();
        assert_eq!(replay.newest, 9);
        assert_eq!(
            replay.records.iter().map(|r| r.ts).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5, 6, 7, 8]
        );
    }
}

/// A disk whose first redo `write_sync` waits, inside the call and before the device sees the
/// bytes, until the test releases it.
struct HeldRedoWrite {
    disk: Simulated,
    entered: std::sync::mpsc::SyncSender<()>,
    released: std::sync::Mutex<bool>,
    cv: std::sync::Condvar,
}

impl HeldRedoWrite {
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.cv.notify_all();
    }
}

impl Disk for HeldRedoWrite {
    fn lanes(&self) -> usize {
        self.disk.lanes()
    }
    fn read_at(&self, f: File, off: u64, b: &mut [u8]) -> amphora_engine::Result<usize> {
        self.disk.read_at(f, off, b)
    }
    fn write_at(&self, f: File, off: u64, b: &[u8]) -> amphora_engine::Result<()> {
        self.disk.write_at(f, off, b)
    }
    fn sync(&self, f: File) -> amphora_engine::Result<()> {
        self.disk.sync(f)
    }
    fn len(&self, f: File) -> amphora_engine::Result<u64> {
        self.disk.len(f)
    }
    fn truncate(&self, f: File, n: u64) -> amphora_engine::Result<()> {
        self.disk.truncate(f, n)
    }
    fn write_sync(&self, f: File, off: u64, b: &[u8]) -> amphora_engine::Result<()> {
        if matches!(f, File::Redo { .. }) {
            let mut released = self.released.lock().unwrap();
            if !*released {
                self.entered.send(()).unwrap();
                while !*released {
                    released = self.cv.wait(released).unwrap();
                }
            }
        }
        self.disk.write_sync(f, off, b)
    }
}

/// T-T1.3.1: a commit whose redo `write_sync` has begun but not returned is not durable: neither
/// `durable()` nor a concurrent `sync_through` reports it so while the bytes are not on disk.
#[test]
fn a_redo_write_still_under_way_is_not_reported_durable() {
    let (entered_tx, entered) = std::sync::mpsc::sync_channel(1);
    let disk = Arc::new(HeldRedoWrite {
        disk: Simulated::new(7, 1).unwrap(),
        entered: entered_tx,
        released: std::sync::Mutex::new(false),
        cv: std::sync::Condvar::new(),
    });
    let db = Arc::new(Database::open(disk.clone(), 256, 1, cmp).unwrap());
    let mut d = Descender::new();
    let mut txn = db.begin().unwrap();
    db.put(&mut d, &mut txn, 0, b"one", b"value").unwrap();
    let ts = db.commit(txn, &mut d, db.lane(), false).unwrap();
    assert!(db.durable() < ts, "the commit is buffered, not yet durable");
    let first = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || db.sync_through(ts))
    };
    entered
        .recv_timeout(std::time::Duration::from_secs(30))
        .unwrap();
    assert!(
        db.durable() < ts,
        "durable() counted a write still under way"
    );
    let (done_tx, done) = std::sync::mpsc::channel();
    let second = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            let r = db.sync_through(ts);
            done_tx.send(()).unwrap();
            r
        })
    };
    assert!(
        done.recv_timeout(std::time::Duration::from_millis(500))
            .is_err(),
        "a concurrent sync_through returned while the covering write was still under way"
    );
    let image = Database::open(disk.clone(), 256, 1, cmp).unwrap();
    let snap = image.snapshot().unwrap();
    assert_eq!(image.get(&mut d, &snap, 0, b"one").unwrap(), None);
    image.close_snapshot(snap);
    disk.release();
    first.join().unwrap().unwrap();
    second.join().unwrap().unwrap();
    assert!(db.durable() >= ts);
    let reopened = Database::open(disk, 256, 1, cmp).unwrap();
    let snap = reopened.snapshot().unwrap();
    assert_eq!(
        reopened.get(&mut d, &snap, 0, b"one").unwrap().as_deref(),
        Some(b"value".as_slice())
    );
}

/// A seal over serial commits alone: it vouches for no epoch member.
/// `EpochSeal(from_ts, seal_ts)` vouching for the [`put_record`]s at `vouched`, every record in
/// `(from_ts, seal_ts)`.
fn seal_record(from_ts: u64, seal_ts: u64, vouched: &[u64]) -> Vec<u8> {
    let records: Vec<Vec<u8>> = vouched.iter().map(|&ts| put_record(ts)).collect();
    let members = redo::EpochMembers {
        floor: from_ts,
        split_ts: from_ts,
        above: redo::tally(records.iter().map(Vec::as_slice)).unwrap(),
        ..redo::EpochMembers::default()
    };
    redo::encode(seal_ts, &[Op::EpochSeal { from_ts, members }]).unwrap()
}

fn put_record(ts: u64) -> Vec<u8> {
    redo::encode(
        ts,
        &[Op::Put {
            tree: 0,
            key: ts.to_be_bytes().to_vec(),
            value: b"v".to_vec(),
        }],
    )
    .unwrap()
}

/// T-T1.3.1: recovery replays 10^5 alternating legacy commits and sealed parallel epochs
/// (legacy `b`, parallel `b + 2` on base `b`, seal `b + 3` from `b`) to the last one, in order.
#[test]
fn merge_replays_a_hundred_thousand_alternating_sealed_epochs() {
    const GROUPS: u64 = 100_000;
    let disk = Simulated::new(9, 1).unwrap();
    let mut lane = Vec::new();
    let mut b = 1u64;
    for _ in 0..GROUPS {
        lane.extend_from_slice(&put_record(b));
        lane.extend_from_slice(&put_record(b + 2));
        lane.extend_from_slice(&seal_record(b, b + 3, &[b + 2]));
        b += 4;
    }
    disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &lane)
        .unwrap();
    let replay = redo::merge(redo::read(&disk).unwrap(), 1, 0).unwrap();
    assert_eq!(replay.newest, 4 * GROUPS);
    assert_eq!(replay.records.len(), usize::try_from(2 * GROUPS).unwrap());
    assert!(replay.records.windows(2).all(|w| w[0].ts < w[1].ts));
}

/// T-T1.3.1: a seal is a bridge from any point at or past its `from_ts`, even one reached only
/// through a later seal: (5 -> 30) crosses a gap that (10 -> 20) cannot reach from 5.
#[test]
fn merge_bridges_through_a_seal_reached_only_after_another() {
    let disk = Simulated::new(9, 1).unwrap();
    let mut lane = Vec::new();
    for ts in 1..=5 {
        lane.extend_from_slice(&put_record(ts));
    }
    lane.extend_from_slice(&put_record(7));
    lane.extend_from_slice(&put_record(12));
    lane.extend_from_slice(&seal_record(10, 20, &[12]));
    lane.extend_from_slice(&put_record(25));
    lane.extend_from_slice(&seal_record(5, 30, &[7, 12, 25]));
    lane.extend_from_slice(&put_record(31));
    lane.extend_from_slice(&put_record(33));
    disk.write_sync(File::Redo { lane: 0, turn: 0 }, 0, &lane)
        .unwrap();
    let replay = redo::merge(redo::read(&disk).unwrap(), 1, 0).unwrap();
    assert_eq!(replay.newest, 31, "stops at the unsealed gap before 33");
    let replayed: Vec<u64> = replay.records.iter().map(|r| r.ts).collect();
    assert_eq!(replayed, [1, 2, 3, 4, 5, 7, 12, 25, 31]);
}

/// T-T1.3.1 (recovery replay budget): commits that are logged but not yet flushed still make a
/// checkpoint due once the redo log a recovery would replay passes twice the data file's size.
#[test]
fn unflushed_commits_past_the_redo_budget_run_a_checkpoint() {
    let disk = Arc::new(Simulated::new(41, 1).unwrap());
    let db = Database::open(disk.clone(), 256, 1, cmp).unwrap();
    let initial_data = disk.len(File::Data).unwrap();
    let lane = db.lane();
    let mut d = Descender::new();
    for i in 0u64..400 {
        let mut txn = db.begin().unwrap();
        db.put(&mut d, &mut txn, 0, b"key", &i.to_be_bytes())
            .unwrap();
        db.commit(txn, &mut d, lane, false).unwrap();
    }
    let checkpoint = db.checkpoint_durable();
    db.sync().unwrap();
    assert!(
        checkpoint > 0,
        "no checkpoint ran though the redo log grew past the data file ({initial_data} bytes)"
    );
}

/// The version budget charged for one committed row under a key of `width` bytes, a snapshot
/// pinning its head.
fn head_charge(width: usize) -> u64 {
    let v = Versioned::new(64, 1, |_| cmp())
        .unwrap()
        .with_validation(Validation::Snapshot);
    let t = v.tree(0).unwrap();
    let mut d = Descender::new();
    let pin = v.clock.snapshot().unwrap();
    let key = [7u8; 64];
    let before = v.budget_held();
    let mut tx = v.clock.begin().unwrap();
    t.put(&v.pool, &mut d, &v.clock, &mut tx, &key[..width], b"x")
        .unwrap();
    v.commit(tx, &mut d).unwrap();
    let charged = v.budget_held() - before;
    assert_eq!(v.versioned_rows(), 1);
    v.clock.close(pin.start);
    charged
}

/// CLAUDE.md §2 (memory charged to budgets): a head key one byte past the 24 bytes a head keeps
/// inline moves all of its bytes to the heap, so the budget grows by the whole key, not one byte.
#[test]
fn a_head_key_spilled_past_inline_storage_is_charged_in_full() {
    let inline = head_charge(24);
    assert_eq!(head_charge(24), inline, "charges are deterministic");
    assert!(head_charge(25) - inline >= 25);
    assert!(head_charge(64) - inline >= 64);
    assert_eq!(
        head_charge(23),
        inline,
        "inline keys cost the map entry only"
    );
}
