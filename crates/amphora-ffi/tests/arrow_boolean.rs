//! Boolean columns through the Arrow C Data Interface (docs/CONCURRENCY_DESIGN_PT2.md, Item 12.1,
//! S12.1.2; PT2 adaptation §6.3, H7): format `"b"`, values packed one to a bit least significant
//! first as buffer 1, the validity bitmap as buffer 0, a slice's bit offset as the array's
//! `offset` for both, no byte copied, and every buffer let go of once the consumer releases.
//! Expected bits come from the test's own packing and reading, never the exporter's. Engine-free,
//! so it also runs under Miri.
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

use std::sync::Arc;

use amphora_ffi::FfiErrorKind;
use amphora_ffi::arrow_c::{
    Column, DataType, FieldSpec, RecordBatch, export_array, export_record_batch, export_schema,
    export_stream,
};

/// `ARROW_FLAG_NULLABLE`, from the C Data Interface specification.
const NULLABLE: i64 = 2;

/// Row counts on each side of a byte and a 64-bit word, and one past a thousand.
const LENGTHS: [usize; 9] = [0, 1, 7, 8, 9, 63, 64, 65, 1024];
/// Bit offsets at a byte's start, inside one, at its last bit, and past whole bytes.
const OFFSETS: [usize; 6] = [0, 1, 3, 7, 8, 13];

/// SplitMix64 (Steele, Lea and Flood, OOPSLA 2014), seeded per case so every failure replays.
fn values(seed: u64, len: usize, nulls: bool) -> Vec<Option<bool>> {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^= z >> 31;
            if nulls && z.is_multiple_of(3) {
                None
            } else {
                Some(z & 1 == 1)
            }
        })
        .collect()
}

/// Packs `bits` after `offset` leading bits, one to a bit, least significant first. Padding bits
/// keep the pattern `0xa5`, so a reader that strays outside its range reads ones and zeros that
/// belong to no value.
fn pack(offset: usize, bits: impl ExactSizeIterator<Item = bool>) -> Arc<[u8]> {
    let len = bits.len();
    let mut bytes = vec![0xa5_u8; (offset + len).div_ceil(8)];
    for (i, bit) in bits.enumerate() {
        let at = offset + i;
        if bit {
            bytes[at / 8] |= 1 << (at % 8);
        } else {
            bytes[at / 8] &= !(1 << (at % 8));
        }
    }
    bytes.into()
}

fn seed(case: usize, offset: usize, salt: u64) -> u64 {
    u64::try_from(case).unwrap() * salt + u64::try_from(offset).unwrap()
}

fn n(count: usize) -> i64 {
    i64::try_from(count).unwrap()
}

fn bit(bytes: &[u8], at: usize) -> bool {
    bytes[at / 8] >> (at % 8) & 1 == 1
}

fn column(values: &[Option<bool>], offset: usize) -> (Column, Arc<[u8]>, Arc<[u8]>) {
    let bits = pack(offset, values.iter().map(|v| v.unwrap_or(false)));
    let validity = pack(offset, values.iter().map(Option::is_some));
    let column = Column::boolean(Arc::clone(&bits), offset, values.len())
        .unwrap()
        .with_validity(Arc::clone(&validity))
        .unwrap();
    (column, bits, validity)
}

/// What a C consumer reads back from an exported boolean array, through `offset`.
fn read_back(array: &amphora_ffi::arrow_c::FFI_ArrowArray) -> Vec<Option<bool>> {
    let offset = usize::try_from(array.offset()).unwrap();
    let len = usize::try_from(array.len()).unwrap();
    let bits = array.boolean_bits().unwrap();
    assert_eq!(bits.len(), (offset + len).div_ceil(8));
    let validity = array.validity();
    (0..len)
        .map(|i| {
            let present = validity.is_none_or(|bitmap| bit(bitmap, offset + i));
            present.then(|| bit(bits, offset + i))
        })
        .collect()
}

/// Export every length at every offset, all valid, all null, and mixed. Expect format `"b"`,
/// buffer 1 the column's own bits and buffer 0 its own validity (null when no value is), the
/// slice's bit offset as `offset`, the null count the values hold, every value read back as it
/// was, and the buffers let go of once released.
#[test]
fn s12_1_2_boolean_columns_round_trip_bit_exact_at_every_length_and_offset() {
    let field = FieldSpec::new("flag", DataType::Boolean, true).unwrap();
    let mut schema = export_schema(&field);
    assert_eq!(schema.format().unwrap(), c"b");
    assert_eq!(schema.flags(), Some(NULLABLE));
    schema.release();
    assert!(schema.is_released());

    let mut cases = 0usize;
    for (case, &len) in LENGTHS.iter().enumerate() {
        for &offset in &OFFSETS {
            let mixed = values(seed(case, offset, 31), len, true);
            let all_valid = values(seed(case, offset, 37), len, false);
            let all_null = vec![None; len];
            for expected in [mixed, all_valid, all_null] {
                let (column, bits, validity) = column(&expected, offset);
                let nulls = expected.iter().filter(|v| v.is_none()).count();
                assert_eq!(column.data_type(), DataType::Boolean);
                assert_eq!(column.len(), len);
                assert_eq!(column.offset(), offset);
                assert_eq!(column.null_count(), n(nulls));

                let mut array = export_array(&column).unwrap();
                drop(column);
                assert_eq!(array.len(), n(len));
                assert_eq!(array.offset(), n(offset));
                assert_eq!(array.null_count(), n(nulls));
                assert_eq!(array.n_buffers(), 2);
                assert_eq!(array.buffer(1).unwrap(), bits.as_ptr().cast());
                if nulls == 0 {
                    assert!(array.buffer(0).unwrap().is_null());
                    assert!(array.validity().is_none());
                } else {
                    assert_eq!(array.buffer(0).unwrap(), validity.as_ptr().cast());
                }
                assert_eq!(read_back(&array), expected, "len {len} offset {offset}");
                assert_eq!(Arc::strong_count(&bits), 2, "the array holds the bits");

                array.release();
                assert!(array.is_released());
                assert!(array.boolean_bits().is_none());
                assert_eq!(Arc::strong_count(&bits), 1, "released bits are let go of");
                assert_eq!(Arc::strong_count(&validity), 1, "released validity too");
                cases += 1;
            }
        }
    }
    assert_eq!(cases, LENGTHS.len() * OFFSETS.len() * 3);
}

/// One packed buffer sliced at bit offsets that start inside bytes. Expect each slice to export
/// the shared buffer itself, unshifted, and read back exactly its own values.
#[test]
fn s12_1_2_boolean_slices_of_one_buffer_share_it_and_read_their_own_bits() {
    let whole = values(7, 200, true);
    let (_, bits, validity) = column(&whole, 0);
    for (offset, len) in [
        (0, 200),
        (1, 9),
        (5, 3),
        (63, 65),
        (130, 70),
        (199, 1),
        (200, 0),
    ] {
        let slice = Column::boolean(Arc::clone(&bits), offset, len)
            .unwrap()
            .with_validity(Arc::clone(&validity))
            .unwrap();
        let expected = &whole[offset..offset + len];
        let nulls = expected.iter().filter(|v| v.is_none()).count();
        assert_eq!(slice.null_count(), n(nulls), "slice {offset}+{len}");
        let array = export_array(&slice).unwrap();
        assert_eq!(array.buffer(1).unwrap(), bits.as_ptr().cast());
        assert_eq!(array.offset(), n(offset));
        assert_eq!(read_back(&array), expected, "slice {offset}+{len}");
    }
    assert_eq!(
        Arc::strong_count(&bits),
        1,
        "every slice array was let go of"
    );
    assert_eq!(Arc::strong_count(&validity), 1);
}

/// Bits or a validity bitmap one byte short of `(offset + len).div_ceil(8)`, an offset that
/// overflows, a boolean column under an `Int64` field, and nulls under a non-nullable field.
/// Expect each refused `InvalidInput`, and the bytes just long enough accepted.
#[test]
fn s12_1_2_boolean_columns_short_of_their_bits_or_type_are_refused() {
    for (offset, len) in [(0usize, 1usize), (0, 8), (0, 9), (5, 4), (7, 64), (13, 65)] {
        let bytes = (offset + len).div_ceil(8);
        let short = Column::boolean(vec![0u8; bytes - 1].into(), offset, len).unwrap_err();
        assert_eq!(short.kind, FfiErrorKind::InvalidInput, "{offset}+{len}");
        let exact = Column::boolean(vec![0xff_u8; bytes].into(), offset, len).unwrap();
        let short = exact
            .with_validity(vec![0u8; bytes - 1].into())
            .unwrap_err();
        assert_eq!(short.kind, FfiErrorKind::InvalidInput, "{offset}+{len}");
    }
    let overflow = Column::boolean(vec![0u8; 1].into(), usize::MAX, 1).unwrap_err();
    assert_eq!(overflow.kind, FfiErrorKind::InvalidInput);

    let with_null = column(&[Some(true), None], 3).0;
    let int_field: Arc<[FieldSpec]> =
        Arc::from([FieldSpec::new("n", DataType::Int64, true).unwrap()]);
    let wrong_type = RecordBatch::new(int_field, vec![with_null.clone()]).unwrap_err();
    assert_eq!(wrong_type.kind, FfiErrorKind::InvalidInput);
    let required = FieldSpec::new("flag", DataType::Boolean, false).unwrap();
    let nulls = export_stream(required, vec![with_null]).unwrap_err();
    assert_eq!(nulls.kind, FfiErrorKind::InvalidInput);
}

/// A record batch of a boolean slice beside an `Int64` column, exported and released 1000 times,
/// then streamed in two chunks. Expect the struct's child 0 to be format `"b"` at its bit offset
/// with its values intact on every cycle, and every buffer back to one owner after each release.
#[test]
fn s12_1_2_boolean_batches_and_streams_release_every_buffer_on_every_cycle() {
    let expected = values(11, 65, true);
    let (flags, bits, validity) = column(&expected, 3);
    let ids: Arc<[i64]> = (0..65).collect::<Vec<i64>>().into();
    let schema: Arc<[FieldSpec]> = Arc::from([
        FieldSpec::new("flag", DataType::Boolean, true).unwrap(),
        FieldSpec::new("id", DataType::Int64, false).unwrap(),
    ]);
    let batch = RecordBatch::new(
        Arc::clone(&schema),
        vec![flags.clone(), Column::int64(Arc::clone(&ids))],
    )
    .unwrap();
    for _ in 0..1000 {
        let (mut root_schema, mut root) = export_record_batch(&batch).unwrap();
        assert_eq!(root_schema.child(0).unwrap().format().unwrap(), c"b");
        let child = root.child(0).unwrap();
        assert_eq!(child.offset(), 3);
        assert_eq!(read_back(child), expected);
        assert_eq!(Arc::strong_count(&bits), 4, "batch, flags and the export");
        root.release();
        root_schema.release();
        assert_eq!(Arc::strong_count(&bits), 3);
        assert_eq!(Arc::strong_count(&validity), 3);
        assert_eq!(Arc::strong_count(&ids), 2);
    }
    drop(batch);

    let field = FieldSpec::new("flag", DataType::Boolean, true).unwrap();
    let tail = Column::boolean(Arc::clone(&bits), 3 + 60, 5)
        .unwrap()
        .with_validity(Arc::clone(&validity))
        .unwrap();
    let mut stream = export_stream(field, vec![flags, tail]).unwrap();
    assert_eq!(stream.schema().unwrap().format().unwrap(), c"b");
    let first = stream.next_array().unwrap().unwrap();
    assert_eq!(read_back(&first), expected);
    let second = stream.next_array().unwrap().unwrap();
    assert_eq!(second.offset(), 63);
    assert_eq!(read_back(&second), expected[60..]);
    assert!(stream.next_array().unwrap().is_none());
    drop((first, second));
    stream.release();
    assert_eq!(
        Arc::strong_count(&bits),
        1,
        "nothing outlives the stream's release"
    );
    assert_eq!(Arc::strong_count(&validity), 1);
}
