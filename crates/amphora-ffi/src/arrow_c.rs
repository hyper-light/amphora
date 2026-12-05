//! Zero-copy export through the Apache Arrow C Data Interface
//! (<https://arrow.apache.org/docs/format/CDataInterface.html>) and its stream interface
//! (<https://arrow.apache.org/docs/format/CStreamInterface.html>).
//!
//! An exported array's buffers are the column's own: no value is copied. Its private data holds a
//! reference to them, so they stay valid after what produced them is gone (a closed statement),
//! until the consumer calls `release`; that drops the reference and, when it was the last one,
//! the bytes. A column may carry a validity bitmap, exported as buffer 0 when a value is null. A
//! record batch is a struct (`+s`) with one child per column, the root PyArrow's, Polars' and
//! DuckDB's record batch readers import; releasing it releases each child a consumer hasn't moved
//! out. The structs' fields are private: every one this crate hands out was built by its
//! exporters, which is what the `SAFETY` arguments below rest on.
#![expect(unsafe_code, reason = "Arrow C Data Interface FFI seam")]

use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::ptr;
use std::sync::Arc;

use crate::error::{FfiError, FfiErrorKind, sqlstate};

/// The error code stream callbacks return (the interface uses `errno` values): `EINVAL` in POSIX
/// `<errno.h>`, and the same value in the Windows CRT's.
const EINVAL: c_int = 22;

/// `ARROW_FLAG_NULLABLE` in a schema's `flags`: the field may hold nulls.
const ARROW_FLAG_NULLABLE: i64 = 2;

/// The interface's validity bitmaps hold one bit per value, eight to a byte, least significant
/// first.
const BITMAP_BITS: usize = 8;

/// A struct array's one buffer: its validity (none: a record batch's rows are never null).
const STRUCT_BUFFERS: i64 = 1;

/// The value types an exported column holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataType {
    Int64,
    Float64,
    /// UTF-8 text with 32-bit offsets.
    Utf8,
    /// Bytes with 32-bit offsets.
    Binary,
    /// Booleans, one bit per value, eight to a byte, least significant first.
    Boolean,
}

impl DataType {
    /// The format string the interface names the type by.
    #[must_use]
    pub fn format(self) -> &'static CStr {
        match self {
            Self::Int64 => c"l",
            Self::Float64 => c"g",
            Self::Utf8 => c"u",
            Self::Binary => c"z",
            Self::Boolean => c"b",
        }
    }
}

#[derive(Clone, Debug)]
enum ColumnData {
    Int64(Arc<[i64]>),
    Float64(Arc<[f64]>),
    Var {
        data_type: DataType,
        offsets: Arc<[i32]>,
        data: Arc<[u8]>,
    },
    /// Value `i` is bit `offset + i` of `bits`, which holds `(offset + len).div_ceil(8)` bytes or
    /// more.
    Boolean {
        bits: Arc<[u8]>,
        offset: usize,
        len: usize,
    },
}

/// Which of a column's values are present: bit `offset + i` of the bitmap, counted as the column's
/// values are, is set when value `i` is.
#[derive(Clone, Debug)]
struct Validity {
    bitmap: Arc<[u8]>,
    /// The values whose bit is clear, counted once when the bitmap is attached.
    null_count: i64,
}

/// An immutable column, shared with the arrays exported from it. Variable-size columns and
/// validity bitmaps are checked once when made, since a consumer indexes them unchecked.
#[derive(Clone, Debug)]
pub struct Column {
    data: ColumnData,
    validity: Option<Validity>,
}

impl Column {
    #[must_use]
    pub fn int64(values: Arc<[i64]>) -> Self {
        Self::of(ColumnData::Int64(values))
    }

    #[must_use]
    pub fn float64(values: Arc<[f64]>) -> Self {
        Self::of(ColumnData::Float64(values))
    }

    /// Text values: value `i` is `data[offsets[i]..offsets[i + 1]]`. Refused
    /// [`crate::FfiErrorKind::InvalidInput`] unless `offsets` is non-empty, non-negative,
    /// non-decreasing and within `data`, and each value is UTF-8.
    pub fn utf8(offsets: Arc<[i32]>, data: Arc<[u8]>) -> Result<Self, FfiError> {
        check_var(&offsets, &data, true)?;
        Ok(Self::of(ColumnData::Var {
            data_type: DataType::Utf8,
            offsets,
            data,
        }))
    }

    /// Byte values, laid out as [`Column::utf8`]'s, without the UTF-8 check.
    pub fn binary(offsets: Arc<[i32]>, data: Arc<[u8]>) -> Result<Self, FfiError> {
        check_var(&offsets, &data, false)?;
        Ok(Self::of(ColumnData::Var {
            data_type: DataType::Binary,
            offsets,
            data,
        }))
    }

    /// Booleans packed one to a bit, least significant first: value `i` is bit `(offset + i) % 8`
    /// of byte `(offset + i) / 8`. A non-zero `offset` is a slice of `bits` that starts within a
    /// byte, exported without shifting a bit; a validity bitmap attached after is read from the
    /// same `offset`. Refused [`crate::FfiErrorKind::InvalidInput`] when `bits` holds fewer than
    /// `(offset + len).div_ceil(8)` bytes.
    pub fn boolean(bits: Arc<[u8]>, offset: usize, len: usize) -> Result<Self, FfiError> {
        let bad = |why: &str| FfiError::invalid("boolean column", why);
        let end = offset
            .checked_add(len)
            .ok_or_else(|| bad("its offset and length overflow"))?;
        if bits.len() < end.div_ceil(BITMAP_BITS) {
            return Err(bad("it has fewer bits than its offset and length"));
        }
        Ok(Self::of(ColumnData::Boolean { bits, offset, len }))
    }

    fn of(data: ColumnData) -> Self {
        Self {
            data,
            validity: None,
        }
    }

    /// The column with `bitmap` saying which values are present: bit `j % 8` of byte `j / 8`,
    /// least significant first, where `j = offset() + i`, is set when value `i` is. Refused
    /// [`crate::FfiErrorKind::InvalidInput`] when the bitmap is shorter than
    /// `(offset() + len()).div_ceil(8)` bytes.
    pub fn with_validity(self, bitmap: Arc<[u8]>) -> Result<Self, FfiError> {
        let nulls = null_count(&bitmap, self.offset(), self.len()).ok_or_else(|| {
            FfiError::invalid(
                "validity bitmap",
                "it has fewer bits than its column values",
            )
        })?;
        let null_count = i64::try_from(nulls).map_err(|_| {
            FfiError::too_large(
                "a column's nulls",
                u64::try_from(nulls).unwrap_or(u64::MAX),
                u64::try_from(i64::MAX).unwrap_or(u64::MAX),
            )
        })?;
        Ok(Self {
            data: self.data,
            validity: if null_count > 0 {
                Some(Validity { bitmap, null_count })
            } else {
                None
            },
        })
    }

    #[must_use]
    pub fn data_type(&self) -> DataType {
        match &self.data {
            ColumnData::Int64(_) => DataType::Int64,
            ColumnData::Float64(_) => DataType::Float64,
            ColumnData::Var { data_type, .. } => *data_type,
            ColumnData::Boolean { .. } => DataType::Boolean,
        }
    }

    /// How many values the column holds.
    #[must_use]
    pub fn len(&self) -> usize {
        match &self.data {
            ColumnData::Int64(values) => values.len(),
            ColumnData::Float64(values) => values.len(),
            ColumnData::Var { offsets, .. } => offsets.len().saturating_sub(1),
            ColumnData::Boolean { len, .. } => *len,
        }
    }

    /// The bit (for booleans) or value its first value is at in its buffers, the C Data
    /// Interface's `offset`: non-zero only for a boolean column made from a slice.
    #[must_use]
    pub fn offset(&self) -> usize {
        match &self.data {
            ColumnData::Boolean { offset, .. } => *offset,
            ColumnData::Int64(_) | ColumnData::Float64(_) | ColumnData::Var { .. } => 0,
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// How many values are null.
    #[must_use]
    pub fn null_count(&self) -> i64 {
        self.validity
            .as_ref()
            .map_or(0, |validity| validity.null_count)
    }
}

/// How many of bits `offset..offset + len` of `bitmap` are clear; `None` when it holds fewer.
fn null_count(bitmap: &[u8], offset: usize, len: usize) -> Option<usize> {
    let end = offset.checked_add(len)?;
    let first = offset.checked_div(BITMAP_BITS)?;
    let mut start = first.checked_mul(BITMAP_BITS)?;
    let mut present = 0usize;
    for byte in bitmap.get(first..end.div_ceil(BITMAP_BITS))? {
        let low = u32::try_from(offset.saturating_sub(start)).ok()?;
        let high = u32::try_from(end.checked_sub(start)?.min(BITMAP_BITS)).ok()?;
        let mask = u8::MAX.checked_shl(low)? & u8::MAX.checked_shr(u8::BITS.checked_sub(high)?)?;
        present = present.checked_add(usize::try_from((byte & mask).count_ones()).ok()?)?;
        start = start.checked_add(BITMAP_BITS)?;
    }
    len.checked_sub(present)
}

fn check_var(offsets: &[i32], data: &[u8], utf8: bool) -> Result<(), FfiError> {
    let bad = |why: &str| FfiError::invalid("variable-size column", why);
    let first = *offsets.first().ok_or_else(|| bad("it has no offsets"))?;
    let first = usize::try_from(first).map_err(|_| bad("an offset is negative"))?;
    if first > data.len() {
        return Err(bad("an offset is past its data"));
    }
    for pair in offsets.windows(2) {
        let [start, end] = pair else {
            return Err(bad("an offset pair is incomplete"));
        };
        if end < start {
            return Err(bad("its offsets decrease"));
        }
        let start = usize::try_from(*start).map_err(|_| bad("an offset is negative"))?;
        let end = usize::try_from(*end).map_err(|_| bad("an offset is negative"))?;
        let value = data
            .get(start..end)
            .ok_or_else(|| bad("an offset is past its data"))?;
        if utf8 && std::str::from_utf8(value).is_err() {
            return Err(bad("a value is not UTF-8"));
        }
    }
    Ok(())
}

/// A field of a record batch, or a stream's one column: its name, its type, and whether it may
/// hold nulls.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldSpec {
    name: CString,
    data_type: DataType,
    nullable: bool,
}

impl FieldSpec {
    /// Refused [`crate::FfiErrorKind::InvalidInput`] for a name holding NUL.
    pub fn new(name: &str, data_type: DataType, nullable: bool) -> Result<Self, FfiError> {
        let name =
            CString::new(name).map_err(|_| FfiError::invalid("field name", "it holds NUL"))?;
        Ok(Self {
            name,
            data_type,
            nullable,
        })
    }

    #[must_use]
    pub fn name(&self) -> &CStr {
        &self.name
    }

    #[must_use]
    pub fn data_type(&self) -> DataType {
        self.data_type
    }

    #[must_use]
    pub fn nullable(&self) -> bool {
        self.nullable
    }

    /// Refused [`crate::FfiErrorKind::InvalidInput`] unless `column` is of this field's type and
    /// holds no null the field doesn't allow.
    fn check(&self, column: &Column) -> Result<(), FfiError> {
        if column.data_type() != self.data_type {
            return Err(FfiError::invalid("column", "it is not of its field's type"));
        }
        if !self.nullable && column.null_count() > 0 {
            return Err(FfiError::invalid(
                "column",
                "it holds nulls its field doesn't allow",
            ));
        }
        Ok(())
    }
}

/// Columns of one length under one schema, exported as a struct array (`+s`).
#[derive(Clone, Debug)]
pub struct RecordBatch {
    schema: Arc<[FieldSpec]>,
    columns: Vec<Column>,
    rows: usize,
}

impl RecordBatch {
    /// Refused [`crate::FfiErrorKind::InvalidInput`] unless there is one column per field, each
    /// of its field's type and without nulls its field doesn't allow, all of one length.
    pub fn new(schema: Arc<[FieldSpec]>, columns: Vec<Column>) -> Result<Self, FfiError> {
        if columns.len() != schema.len() {
            return Err(FfiError::invalid(
                "record batch",
                "it has not one column per field",
            ));
        }
        let rows = columns.first().map_or(0, Column::len);
        for (field, column) in schema.iter().zip(&columns) {
            field.check(column)?;
            if column.len() != rows {
                return Err(FfiError::invalid(
                    "record batch",
                    "its columns differ in length",
                ));
            }
        }
        Ok(Self {
            schema,
            columns,
            rows,
        })
    }

    #[must_use]
    pub fn rows(&self) -> usize {
        self.rows
    }

    #[must_use]
    pub fn schema(&self) -> &[FieldSpec] {
        &self.schema
    }

    #[must_use]
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }
}

/// `struct ArrowSchema`.
#[repr(C)]
#[derive(Debug)]
pub struct FFI_ArrowSchema {
    format: *const c_char,
    name: *const c_char,
    metadata: *const c_char,
    flags: i64,
    n_children: i64,
    children: *mut *mut FFI_ArrowSchema,
    dictionary: *mut FFI_ArrowSchema,
    release: Option<unsafe extern "C" fn(*mut FFI_ArrowSchema)>,
    private_data: *mut c_void,
}

/// `struct ArrowArray`.
#[repr(C)]
#[derive(Debug)]
pub struct FFI_ArrowArray {
    length: i64,
    null_count: i64,
    offset: i64,
    n_buffers: i64,
    n_children: i64,
    buffers: *mut *const c_void,
    children: *mut *mut FFI_ArrowArray,
    dictionary: *mut FFI_ArrowArray,
    release: Option<unsafe extern "C" fn(*mut FFI_ArrowArray)>,
    private_data: *mut c_void,
}

/// `struct ArrowArrayStream`.
#[repr(C)]
#[derive(Debug)]
pub struct FFI_ArrowArrayStream {
    get_schema:
        Option<unsafe extern "C" fn(*mut FFI_ArrowArrayStream, *mut FFI_ArrowSchema) -> c_int>,
    get_next: Option<unsafe extern "C" fn(*mut FFI_ArrowArrayStream, *mut FFI_ArrowArray) -> c_int>,
    get_last_error: Option<unsafe extern "C" fn(*mut FFI_ArrowArrayStream) -> *const c_char>,
    release: Option<unsafe extern "C" fn(*mut FFI_ArrowArrayStream)>,
    private_data: *mut c_void,
}

// SAFETY: an exported struct's pointers address its own private data, its children (owned by that
// data), the column buffers that data holds (`Arc`s of `Send + Sync` slices), and static format
// strings; nothing in it belongs to the thread that made it, and the interface lets any thread
// call `release`.
unsafe impl Send for FFI_ArrowSchema {}
// SAFETY: as for `FFI_ArrowSchema`.
unsafe impl Send for FFI_ArrowArray {}
// SAFETY: as for `FFI_ArrowSchema`; the stream's private data owns what it has yet to hand out.
unsafe impl Send for FFI_ArrowArrayStream {}

struct SchemaPrivate {
    name: CString,
    /// A struct schema's field schemas, each a leaked `Box` its `children` points at; only
    /// `release_struct_schema` takes them back (a raw pointer's drop frees nothing).
    children: Vec<*mut FFI_ArrowSchema>,
}

struct ArrayPrivate {
    /// What the array's `buffers` points at: validity (null when no value is null), then values,
    /// or offsets and bytes; a struct array's one buffer, its validity, is null.
    buffers: [*const c_void; 3],
    content: ArrayContent,
}

enum ArrayContent {
    /// The column whose buffers `buffers` points into, kept alive until `release`.
    Column(Column),
    /// A record batch's column arrays, each a leaked `Box` the array's `children` points at; only
    /// `release_struct_array` takes them back (a raw pointer's drop frees nothing).
    Struct(Vec<*mut FFI_ArrowArray>),
}

struct StreamPrivate {
    source: StreamSource,
    last_error: Option<CString>,
}

/// What a stream hands out: chunks of one column, or record batches.
enum StreamSource {
    Columns {
        field: FieldSpec,
        chunks: std::vec::IntoIter<Column>,
    },
    Batches {
        schema: Arc<[FieldSpec]>,
        batches: std::vec::IntoIter<RecordBatch>,
    },
}

impl StreamSource {
    fn schema(&self) -> Result<FFI_ArrowSchema, FfiError> {
        match self {
            Self::Columns { field, .. } => Ok(export_schema(field)),
            Self::Batches { schema, .. } => struct_schema(schema),
        }
    }

    /// The next array, or the released array that ends the stream.
    fn next_array(&mut self) -> Result<FFI_ArrowArray, FfiError> {
        match self {
            Self::Columns { chunks, .. } => chunks.next().map_or_else(
                || Ok(FFI_ArrowArray::released()),
                |chunk| export_array(&chunk),
            ),
            Self::Batches { batches, .. } => batches.next().map_or_else(
                || Ok(FFI_ArrowArray::released()),
                |batch| struct_array(&batch),
            ),
        }
    }
}

/// The schema of `field`: its type's format and name, flagged nullable when it may hold nulls.
#[must_use]
pub fn export_schema(field: &FieldSpec) -> FFI_ArrowSchema {
    let flags = if field.nullable {
        ARROW_FLAG_NULLABLE
    } else {
        0
    };
    schema_of(
        field.data_type.format(),
        field.name.clone(),
        flags,
        (0, Vec::new()),
        release_schema,
    )
}

/// A record batch schema: a struct (`+s`) with one child schema per field.
fn struct_schema(fields: &[FieldSpec]) -> Result<FFI_ArrowSchema, FfiError> {
    let n_children = count_of(fields.len())?;
    let mut children = Vec::new();
    children.try_reserve_exact(fields.len()).map_err(|_| {
        FfiError::memory_budget(
            "a record batch schema's fields",
            u64::try_from(fields.len()).unwrap_or(u64::MAX),
        )
    })?;
    children.extend(
        fields
            .iter()
            .map(|field| Box::into_raw(Box::new(export_schema(field)))),
    );
    Ok(schema_of(
        c"+s",
        CString::default(),
        0,
        (n_children, children),
        release_struct_schema,
    ))
}

fn schema_of(
    format: &'static CStr,
    name: CString,
    flags: i64,
    (n_children, mut children): (i64, Vec<*mut FFI_ArrowSchema>),
    release: unsafe extern "C" fn(*mut FFI_ArrowSchema),
) -> FFI_ArrowSchema {
    let children_at = if children.is_empty() {
        ptr::null_mut()
    } else {
        children.as_mut_ptr()
    };
    let private = Box::into_raw(Box::new(SchemaPrivate { name, children }));
    // SAFETY: `private` is the live allocation `Box::into_raw` just returned; the name's bytes live
    // in it until `release` frees it.
    let name = unsafe { (*private).name.as_ptr() };
    FFI_ArrowSchema {
        format: format.as_ptr(),
        name,
        metadata: ptr::null(),
        flags,
        n_children,
        children: children_at,
        dictionary: ptr::null_mut(),
        release: Some(release),
        private_data: private.cast(),
    }
}

/// An array over `column`'s buffers, copying none of their bytes; its validity bitmap is buffer 0
/// when a value is null. A boolean slice keeps its bit offset as the array's `offset`.
pub fn export_array(column: &Column) -> Result<FFI_ArrowArray, FfiError> {
    let length = count_of(column.len())?;
    let validity = column
        .validity
        .as_ref()
        .map_or(ptr::null(), |validity| validity.bitmap.as_ptr().cast());
    let (n_buffers, buffers) = match &column.data {
        ColumnData::Int64(values) => (2, [validity, values.as_ptr().cast(), ptr::null()]),
        ColumnData::Float64(values) => (2, [validity, values.as_ptr().cast(), ptr::null()]),
        ColumnData::Var { offsets, data, .. } => {
            (3, [validity, offsets.as_ptr().cast(), data.as_ptr().cast()])
        }
        ColumnData::Boolean { bits, .. } => (2, [validity, bits.as_ptr().cast(), ptr::null()]),
    };
    let offset = count_of(column.offset())?;
    let private = Box::into_raw(Box::new(ArrayPrivate {
        buffers,
        content: ArrayContent::Column(column.clone()),
    }));
    // SAFETY: `private` is the live allocation `Box::into_raw` just returned; its `buffers` stay at
    // this address until `release_array` frees it.
    let buffers = unsafe { (&raw mut (*private).buffers).cast::<*const c_void>() };
    Ok(FFI_ArrowArray {
        length,
        null_count: column.null_count(),
        offset,
        n_buffers,
        n_children: 0,
        buffers,
        children: ptr::null_mut(),
        dictionary: ptr::null_mut(),
        release: Some(release_array),
        private_data: private.cast(),
    })
}

/// A record batch's struct array: one child array per column, each over the column's own buffers.
fn struct_array(batch: &RecordBatch) -> Result<FFI_ArrowArray, FfiError> {
    let length = count_of(batch.rows)?;
    let n_children = count_of(batch.columns.len())?;
    let mut children = Vec::new();
    children
        .try_reserve_exact(batch.columns.len())
        .map_err(|_| {
            FfiError::memory_budget(
                "a record batch's columns",
                u64::try_from(batch.columns.len()).unwrap_or(u64::MAX),
            )
        })?;
    for column in &batch.columns {
        match export_array(column) {
            Ok(child) => children.push(Box::into_raw(Box::new(child))),
            Err(error) => {
                // SAFETY: each is a `Box::into_raw` of an array exported just above, freed once.
                unsafe { free_children(children) };
                return Err(error);
            }
        }
    }
    let children_at = if children.is_empty() {
        ptr::null_mut()
    } else {
        children.as_mut_ptr()
    };
    let private = Box::into_raw(Box::new(ArrayPrivate {
        buffers: [ptr::null(); 3],
        content: ArrayContent::Struct(children),
    }));
    // SAFETY: `private` is the live allocation `Box::into_raw` just returned; its `buffers` stay at
    // this address until `release_struct_array` frees it.
    let buffers = unsafe { (&raw mut (*private).buffers).cast::<*const c_void>() };
    Ok(FFI_ArrowArray {
        length,
        null_count: 0,
        offset: 0,
        n_buffers: STRUCT_BUFFERS,
        n_children,
        buffers,
        children: children_at,
        dictionary: ptr::null_mut(),
        release: Some(release_struct_array),
        private_data: private.cast(),
    })
}

/// A record batch as the C Data Interface's schema and array: a struct (`+s`) of its columns.
pub fn export_record_batch(
    batch: &RecordBatch,
) -> Result<(FFI_ArrowSchema, FFI_ArrowArray), FfiError> {
    Ok((struct_schema(&batch.schema)?, struct_array(batch)?))
}

/// A stream of `chunks` of one column, each of `field`'s type. Refused
/// [`crate::FfiErrorKind::InvalidInput`] when a chunk is of another type or holds nulls the field
/// doesn't allow.
pub fn export_stream(
    field: FieldSpec,
    chunks: Vec<Column>,
) -> Result<FFI_ArrowArrayStream, FfiError> {
    for chunk in &chunks {
        field.check(chunk)?;
    }
    Ok(stream_of(StreamSource::Columns {
        field,
        chunks: chunks.into_iter(),
    }))
}

/// A stream of record batches under `schema`, whose schema is a struct (`+s`). Refused
/// [`crate::FfiErrorKind::InvalidInput`] when a batch is under another schema.
pub fn export_record_batch_stream(
    schema: Arc<[FieldSpec]>,
    batches: Vec<RecordBatch>,
) -> Result<FFI_ArrowArrayStream, FfiError> {
    if batches.iter().any(|batch| *batch.schema != *schema) {
        return Err(FfiError::invalid(
            "record batch stream",
            "a batch is under another schema",
        ));
    }
    Ok(stream_of(StreamSource::Batches {
        schema,
        batches: batches.into_iter(),
    }))
}

fn stream_of(source: StreamSource) -> FFI_ArrowArrayStream {
    let private = Box::into_raw(Box::new(StreamPrivate {
        source,
        last_error: None,
    }));
    FFI_ArrowArrayStream {
        get_schema: Some(stream_get_schema),
        get_next: Some(stream_get_next),
        get_last_error: Some(stream_get_last_error),
        release: Some(release_stream),
        private_data: private.cast(),
    }
}

/// A count as the interface's `int64_t`.
fn count_of(count: usize) -> Result<i64, FfiError> {
    i64::try_from(count).map_err(|_| {
        FfiError::too_large(
            "an exported count",
            u64::try_from(count).unwrap_or(u64::MAX),
            u64::try_from(i64::MAX).unwrap_or(u64::MAX),
        )
    })
}

/// Releases each child a consumer hasn't moved out (its `Drop` calls its `release`), then frees
/// its struct.
///
/// # Safety
/// Each pointer is a `Box::into_raw` of a struct this module exported, not yet freed.
unsafe fn free_children<T>(children: Vec<*mut T>) {
    for child in children {
        // SAFETY: the caller's contract.
        drop(unsafe { Box::from_raw(child) });
    }
}

unsafe extern "C" fn release_schema(schema: *mut FFI_ArrowSchema) {
    // SAFETY: the interface calls `release` with the schema it was set on, or a moved copy of it.
    let Some(schema) = (unsafe { schema.as_mut() }) else {
        return;
    };
    let private = std::mem::replace(&mut schema.private_data, ptr::null_mut());
    if !private.is_null() {
        // SAFETY: a non-null `private_data` is the `Box<SchemaPrivate>` `schema_of` leaked, taken
        // back once: the field was nulled above. A field schema has no children.
        drop(unsafe { Box::from_raw(private.cast::<SchemaPrivate>()) });
    }
    schema.release = None;
}

unsafe extern "C" fn release_struct_schema(schema: *mut FFI_ArrowSchema) {
    // SAFETY: the interface calls `release` with the schema it was set on, or a moved copy of it.
    let Some(schema) = (unsafe { schema.as_mut() }) else {
        return;
    };
    let private = std::mem::replace(&mut schema.private_data, ptr::null_mut());
    if !private.is_null() {
        // SAFETY: a non-null `private_data` is the `Box<SchemaPrivate>` `schema_of` leaked, taken
        // back once: the field was nulled above.
        let private = unsafe { Box::from_raw(private.cast::<SchemaPrivate>()) };
        // SAFETY: a struct schema's children are the field schemas `struct_schema` leaked, freed
        // only here, with the private data that lists them.
        unsafe { free_children(private.children) };
    }
    schema.release = None;
}

unsafe extern "C" fn release_array(array: *mut FFI_ArrowArray) {
    // SAFETY: the interface calls `release` with the array it was set on, or a moved copy of it.
    let Some(array) = (unsafe { array.as_mut() }) else {
        return;
    };
    let private = std::mem::replace(&mut array.private_data, ptr::null_mut());
    if !private.is_null() {
        // SAFETY: a non-null `private_data` is the `Box<ArrayPrivate>` `export_array` leaked,
        // taken back once: the field was nulled above.
        drop(unsafe { Box::from_raw(private.cast::<ArrayPrivate>()) });
    }
    array.release = None;
}

unsafe extern "C" fn release_struct_array(array: *mut FFI_ArrowArray) {
    // SAFETY: the interface calls `release` with the array it was set on, or a moved copy of it.
    let Some(array) = (unsafe { array.as_mut() }) else {
        return;
    };
    let private = std::mem::replace(&mut array.private_data, ptr::null_mut());
    if !private.is_null() {
        // SAFETY: a non-null `private_data` is the `Box<ArrayPrivate>` `struct_array` leaked,
        // taken back once: the field was nulled above.
        let private = unsafe { Box::from_raw(private.cast::<ArrayPrivate>()) };
        if let ArrayContent::Struct(children) = private.content {
            // SAFETY: a struct array's children are the arrays `struct_array` leaked, freed only
            // here, with the private data that lists them.
            unsafe { free_children(children) };
        }
    }
    array.release = None;
}

/// The stream's private data, if it is unreleased.
///
/// # Safety
/// `stream` is null or a stream this module exported (or a moved copy of one), not used through
/// any other reference for `'a`.
unsafe fn stream_private<'a>(stream: *mut FFI_ArrowArrayStream) -> Option<&'a mut StreamPrivate> {
    // SAFETY: the caller's contract.
    let stream = unsafe { stream.as_mut() }?;
    stream.release?;
    // SAFETY: an unreleased stream's `private_data` is the `Box<StreamPrivate>` `stream_of`
    // leaked, alive until `release_stream`.
    unsafe { stream.private_data.cast::<StreamPrivate>().as_mut() }
}

unsafe extern "C" fn stream_get_schema(
    stream: *mut FFI_ArrowArrayStream,
    out: *mut FFI_ArrowSchema,
) -> c_int {
    // SAFETY: the interface calls the stream's callbacks with that stream, one call at a time.
    let Some(private) = (unsafe { stream_private(stream) }) else {
        return EINVAL;
    };
    if out.is_null() {
        private.last_error = CString::new("get_schema was given no schema to fill").ok();
        return EINVAL;
    }
    match private.source.schema() {
        Ok(schema) => {
            private.last_error = None;
            // SAFETY: `out` is the consumer's non-null schema to fill; it is written whole,
            // without reading or dropping what it held (the interface leaves it uninitialized).
            unsafe { out.write(schema) };
            0
        }
        Err(error) => {
            private.last_error = CString::new(error.message).ok();
            EINVAL
        }
    }
}

unsafe extern "C" fn stream_get_next(
    stream: *mut FFI_ArrowArrayStream,
    out: *mut FFI_ArrowArray,
) -> c_int {
    // SAFETY: the interface calls the stream's callbacks with that stream, one call at a time.
    let Some(private) = (unsafe { stream_private(stream) }) else {
        return EINVAL;
    };
    if out.is_null() {
        private.last_error = CString::new("get_next was given no array to fill").ok();
        return EINVAL;
    }
    match private.source.next_array() {
        Ok(array) => {
            private.last_error = None;
            // SAFETY: `out` is the consumer's non-null array to fill; it is written whole, without
            // reading or dropping what it held (the interface leaves it uninitialized).
            unsafe { out.write(array) };
            0
        }
        Err(error) => {
            private.last_error = CString::new(error.message).ok();
            EINVAL
        }
    }
}

unsafe extern "C" fn stream_get_last_error(stream: *mut FFI_ArrowArrayStream) -> *const c_char {
    // SAFETY: the interface calls the stream's callbacks with that stream, one call at a time.
    match unsafe { stream_private(stream) } {
        Some(StreamPrivate {
            last_error: Some(error),
            ..
        }) => error.as_ptr(),
        _ => ptr::null(),
    }
}

unsafe extern "C" fn release_stream(stream: *mut FFI_ArrowArrayStream) {
    // SAFETY: the interface calls `release` with the stream it was set on, or a moved copy of it.
    let Some(stream) = (unsafe { stream.as_mut() }) else {
        return;
    };
    let private = std::mem::replace(&mut stream.private_data, ptr::null_mut());
    if !private.is_null() {
        // SAFETY: a non-null `private_data` is the `Box<StreamPrivate>` `stream_of` leaked, taken
        // back once: the field was nulled above.
        drop(unsafe { Box::from_raw(private.cast::<StreamPrivate>()) });
    }
    stream.release = None;
}

impl FFI_ArrowSchema {
    #[must_use]
    pub fn is_released(&self) -> bool {
        self.release.is_none()
    }

    /// Releases the schema through its `release` callback, as a C consumer would.
    pub fn release(&mut self) {
        if let Some(release) = self.release {
            // SAFETY: `release` is `release_schema` or `release_struct_schema` (the fields are
            // private, so only `schema_of` set it), called with the schema it was set on.
            unsafe { release(self) };
        }
    }

    /// The format string; `None` once released.
    #[must_use]
    pub fn format(&self) -> Option<&CStr> {
        // SAFETY: an unreleased schema's `format` is `+s` or one of `DataType::format`'s, static.
        (!self.is_released()).then(|| unsafe { CStr::from_ptr(self.format) })
    }

    /// The field name; `None` once released.
    #[must_use]
    pub fn name(&self) -> Option<&CStr> {
        // SAFETY: an unreleased schema's `name` points into its private data's `CString`, freed
        // only by `release`, which takes `&mut self`.
        (!self.is_released()).then(|| unsafe { CStr::from_ptr(self.name) })
    }

    /// The `ARROW_FLAG_*` bits; `None` once released.
    #[must_use]
    pub fn flags(&self) -> Option<i64> {
        if self.is_released() {
            None
        } else {
            Some(self.flags)
        }
    }

    #[must_use]
    pub fn n_children(&self) -> i64 {
        self.n_children
    }

    /// Child `index`'s schema, read through `children`; `None` once released or past
    /// `n_children`.
    #[must_use]
    pub fn child(&self, index: usize) -> Option<&FFI_ArrowSchema> {
        if self.is_released() || index >= usize::try_from(self.n_children).ok()? {
            return None;
        }
        // SAFETY: an unreleased schema with children has `children` pointing at its private
        // data's `n_children` child pointers, each a live boxed schema, freed only by `release`,
        // which takes `&mut self`; `index` is below `n_children`.
        unsafe { (*self.children.add(index)).as_ref() }
    }
}

impl Drop for FFI_ArrowSchema {
    fn drop(&mut self) {
        self.release();
    }
}

impl FFI_ArrowArray {
    /// The released array a stream's `get_next` gives at its end.
    fn released() -> Self {
        Self {
            length: 0,
            null_count: 0,
            offset: 0,
            n_buffers: 0,
            n_children: 0,
            buffers: ptr::null_mut(),
            children: ptr::null_mut(),
            dictionary: ptr::null_mut(),
            release: None,
            private_data: ptr::null_mut(),
        }
    }

    #[must_use]
    pub fn is_released(&self) -> bool {
        self.release.is_none()
    }

    /// Releases the array through its `release` callback, as a C consumer would.
    pub fn release(&mut self) {
        if let Some(release) = self.release {
            // SAFETY: `release` is `release_array` or `release_struct_array` (the fields are
            // private, so only `export_array` and `struct_array` set it), called with the array
            // it was set on.
            unsafe { release(self) };
        }
    }

    #[must_use]
    pub fn len(&self) -> i64 {
        self.length
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    #[must_use]
    pub fn null_count(&self) -> i64 {
        self.null_count
    }

    /// The bit or value its first value is at in its buffers, validity included.
    #[must_use]
    pub fn offset(&self) -> i64 {
        self.offset
    }

    #[must_use]
    pub fn n_buffers(&self) -> i64 {
        self.n_buffers
    }

    #[must_use]
    pub fn n_children(&self) -> i64 {
        self.n_children
    }

    /// The address buffer `index` starts at, as a consumer reads it from `buffers`; `None` once
    /// released or past `n_buffers`.
    #[must_use]
    pub fn buffer(&self, index: usize) -> Option<*const c_void> {
        self.buffers()
            .and_then(|buffers| buffers.get(index).copied())
    }

    /// The validity bitmap of an unreleased array, read through buffer 0, `offset` and `length`:
    /// the `(offset + length).div_ceil(8)` bytes that hold bits `offset..offset + length`. `None`
    /// when no value is null (buffer 0 is null).
    #[must_use]
    pub fn validity(&self) -> Option<&[u8]> {
        self.bitmap(0)
    }

    /// The packed values of an unreleased `Boolean` array, read through buffer 1, `offset` and
    /// `length`: the `(offset + length).div_ceil(8)` bytes that hold bits
    /// `offset..offset + length`.
    #[must_use]
    pub fn boolean_bits(&self) -> Option<&[u8]> {
        if self.column()?.data_type() != DataType::Boolean {
            return None;
        }
        self.bitmap(1)
    }

    /// Buffer `index` read as a bitmap over bits `offset..offset + length`: a column array's
    /// buffer 0 (its validity), or a boolean array's buffer 1 (its values). `None` when null.
    fn bitmap(&self, index: usize) -> Option<&[u8]> {
        let bitmap = self.buffer(index)?.cast::<u8>();
        if bitmap.is_null() {
            return None;
        }
        let offset = usize::try_from(self.offset).ok()?;
        let length = usize::try_from(self.length).ok()?;
        let bytes = offset.checked_add(length)?.div_ceil(BITMAP_BITS);
        // SAFETY: callers pass buffer 0, which `export_array` sets non-null only to its column's
        // validity bitmap (`Column::with_validity` checked it holds `(offset + length).div_ceil(8)`
        // bytes or more), or a boolean array's buffer 1, its column's bits (`Column::boolean`
        // checked the same); the private data keeps both alive until `release`, which takes
        // `&mut self`. A struct array's buffer 0 is null.
        Some(unsafe { std::slice::from_raw_parts(bitmap, bytes) })
    }

    /// Child `index`'s array, read through `children`; `None` once released or past
    /// `n_children`.
    #[must_use]
    pub fn child(&self, index: usize) -> Option<&FFI_ArrowArray> {
        if self.is_released() || index >= usize::try_from(self.n_children).ok()? {
            return None;
        }
        // SAFETY: an unreleased array with children has `children` pointing at its private
        // data's `n_children` child pointers, each a live boxed array, freed only by `release`,
        // which takes `&mut self`; `index` is below `n_children`.
        unsafe { (*self.children.add(index)).as_ref() }
    }

    /// The values of an unreleased `Int64` array, read through `buffers` and `length`.
    #[must_use]
    pub fn int64_values(&self) -> Option<&[i64]> {
        self.fixed(DataType::Int64)
    }

    /// The values of an unreleased `Float64` array, read through `buffers` and `length`.
    #[must_use]
    pub fn float64_values(&self) -> Option<&[f64]> {
        self.fixed(DataType::Float64)
    }

    /// The offsets and bytes of an unreleased `Utf8` or `Binary` array, read through `buffers`
    /// and `length`.
    #[must_use]
    pub fn var_values(&self) -> Option<(&[i32], &[u8])> {
        if !matches!(
            self.column()?.data_type(),
            DataType::Utf8 | DataType::Binary
        ) {
            return None;
        }
        let count = usize::try_from(self.length).ok()?.checked_add(1)?;
        let offsets = self.buffer(1)?.cast::<i32>();
        // SAFETY: `export_array` set buffer 1 of a variable-size array to its column's `length + 1`
        // offsets, which the private data keeps alive until `release`, which takes `&mut self`.
        let offsets = unsafe { std::slice::from_raw_parts(offsets, count) };
        let end = usize::try_from(*offsets.last()?).ok()?;
        let data = self.buffer(2)?.cast::<u8>();
        // SAFETY: buffer 2 is the column's bytes, kept alive the same way; `Column::utf8` and
        // `Column::binary` checked every offset is within them.
        let data = unsafe { std::slice::from_raw_parts(data, end) };
        Some((offsets, data))
    }

    fn fixed<T>(&self, data_type: DataType) -> Option<&[T]> {
        if self.column()?.data_type() != data_type {
            return None;
        }
        let length = usize::try_from(self.length).ok()?;
        let values = self.buffer(1)?.cast::<T>();
        // SAFETY: `export_array` set buffer 1 of a fixed-size array of `data_type` to its column's
        // `length` values of `T`, which the private data keeps alive until `release`, which takes
        // `&mut self`.
        Some(unsafe { std::slice::from_raw_parts(values, length) })
    }

    fn buffers(&self) -> Option<&[*const c_void]> {
        if self.is_released() {
            return None;
        }
        let count = usize::try_from(self.n_buffers).ok()?;
        // SAFETY: an unreleased array's `buffers` points at its private data's `n_buffers` (at most
        // 3) pointers, freed only by `release`, which takes `&mut self`.
        Some(unsafe { std::slice::from_raw_parts(self.buffers.cast_const(), count) })
    }

    /// The column an unreleased column array was exported from; `None` for a struct array.
    fn column(&self) -> Option<&Column> {
        if self.is_released() {
            return None;
        }
        // SAFETY: an unreleased array's `private_data` is the `ArrayPrivate` `export_array` or
        // `struct_array` leaked, freed only by `release`, which takes `&mut self`.
        match unsafe { self.private_data.cast::<ArrayPrivate>().as_ref() }?.content {
            ArrayContent::Column(ref column) => Some(column),
            ArrayContent::Struct(_) => None,
        }
    }
}

impl Drop for FFI_ArrowArray {
    fn drop(&mut self) {
        self.release();
    }
}

impl FFI_ArrowArrayStream {
    #[must_use]
    pub fn is_released(&self) -> bool {
        self.release.is_none()
    }

    /// The stream's schema, through its `get_schema` callback.
    pub fn schema(&mut self) -> Result<FFI_ArrowSchema, FfiError> {
        let get_schema = self.get_schema.filter(|_| !self.is_released());
        let Some(get_schema) = get_schema else {
            return Err(released_stream());
        };
        let mut out = std::mem::MaybeUninit::<FFI_ArrowSchema>::uninit();
        // SAFETY: `get_schema` is `stream_get_schema` (the fields are private, so only
        // `stream_of` set it), called with this unreleased stream and room for one schema.
        let code = unsafe { get_schema(self, out.as_mut_ptr()) };
        if code != 0 {
            return Err(self.last_error(code));
        }
        // SAFETY: `stream_get_schema` returned 0, so it wrote a whole schema to `out`.
        Ok(unsafe { out.assume_init() })
    }

    /// The next chunk, through the `get_next` callback; `None` at the stream's end.
    pub fn next_array(&mut self) -> Result<Option<FFI_ArrowArray>, FfiError> {
        let get_next = self.get_next.filter(|_| !self.is_released());
        let Some(get_next) = get_next else {
            return Err(released_stream());
        };
        let mut out = std::mem::MaybeUninit::<FFI_ArrowArray>::uninit();
        // SAFETY: `get_next` is `stream_get_next` (the fields are private, so only `stream_of`
        // set it), called with this unreleased stream and room for one array.
        let code = unsafe { get_next(self, out.as_mut_ptr()) };
        if code != 0 {
            return Err(self.last_error(code));
        }
        // SAFETY: `stream_get_next` returned 0, so it wrote a whole array to `out`.
        let array = unsafe { out.assume_init() };
        if array.is_released() {
            Ok(None)
        } else {
            Ok(Some(array))
        }
    }

    /// Releases the stream through its `release` callback, as a C consumer would.
    pub fn release(&mut self) {
        if let Some(release) = self.release {
            // SAFETY: `release` is `release_stream` (the fields are private, so only `stream_of`
            // set it), called with the stream it was set on.
            unsafe { release(self) };
        }
    }

    fn last_error(&mut self, code: c_int) -> FfiError {
        let message = match self.get_last_error {
            // SAFETY: `get_last_error` is `stream_get_last_error`, called with this stream; the
            // string it returns lives in the stream's private data, read before any other call.
            Some(get_last_error) => match unsafe { get_last_error(self) } {
                text if text.is_null() => format!("the stream's callback returned {code}"),
                // SAFETY: a non-null result is the private data's `CString`, NUL-terminated.
                text => unsafe { CStr::from_ptr(text) }
                    .to_string_lossy()
                    .into_owned(),
            },
            None => format!("the stream's callback returned {code}"),
        };
        FfiError::internal(&message)
    }
}

fn released_stream() -> FfiError {
    FfiError::new(
        FfiErrorKind::Closed,
        sqlstate::CONNECTION_DOES_NOT_EXIST,
        "the Arrow stream was released".to_owned(),
    )
}

impl Drop for FFI_ArrowArrayStream {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::{offset_of, size_of};

    /// The structs are laid out as the interface's C declarations on a 64-bit target: every field
    /// 8 bytes, in declaration order.
    #[test]
    #[cfg(target_pointer_width = "64")]
    fn structs_have_the_c_layout() {
        assert_eq!(size_of::<FFI_ArrowSchema>(), 72);
        assert_eq!(offset_of!(FFI_ArrowSchema, format), 0);
        assert_eq!(offset_of!(FFI_ArrowSchema, name), 8);
        assert_eq!(offset_of!(FFI_ArrowSchema, metadata), 16);
        assert_eq!(offset_of!(FFI_ArrowSchema, flags), 24);
        assert_eq!(offset_of!(FFI_ArrowSchema, n_children), 32);
        assert_eq!(offset_of!(FFI_ArrowSchema, children), 40);
        assert_eq!(offset_of!(FFI_ArrowSchema, dictionary), 48);
        assert_eq!(offset_of!(FFI_ArrowSchema, release), 56);
        assert_eq!(offset_of!(FFI_ArrowSchema, private_data), 64);

        assert_eq!(size_of::<FFI_ArrowArray>(), 80);
        assert_eq!(offset_of!(FFI_ArrowArray, length), 0);
        assert_eq!(offset_of!(FFI_ArrowArray, null_count), 8);
        assert_eq!(offset_of!(FFI_ArrowArray, offset), 16);
        assert_eq!(offset_of!(FFI_ArrowArray, n_buffers), 24);
        assert_eq!(offset_of!(FFI_ArrowArray, n_children), 32);
        assert_eq!(offset_of!(FFI_ArrowArray, buffers), 40);
        assert_eq!(offset_of!(FFI_ArrowArray, children), 48);
        assert_eq!(offset_of!(FFI_ArrowArray, dictionary), 56);
        assert_eq!(offset_of!(FFI_ArrowArray, release), 64);
        assert_eq!(offset_of!(FFI_ArrowArray, private_data), 72);

        assert_eq!(size_of::<FFI_ArrowArrayStream>(), 40);
        assert_eq!(offset_of!(FFI_ArrowArrayStream, get_schema), 0);
        assert_eq!(offset_of!(FFI_ArrowArrayStream, get_next), 8);
        assert_eq!(offset_of!(FFI_ArrowArrayStream, get_last_error), 16);
        assert_eq!(offset_of!(FFI_ArrowArrayStream, release), 24);
        assert_eq!(offset_of!(FFI_ArrowArrayStream, private_data), 32);
    }

    /// Calling `release` through the C callback twice on one array frees its column once and leaves
    /// it marked released; called with null, it does nothing.
    #[test]
    fn release_through_the_callback_is_idempotent() {
        let values: Arc<[i64]> = Arc::from(vec![1i64, 2, 3]);
        let watch = Arc::downgrade(&values);
        let mut array = export_array(&Column::int64(values)).unwrap();
        let release = array.release.unwrap();
        // SAFETY: `release` is `release_array`, called with the array it was set on.
        unsafe { release(&mut array) };
        assert!(array.is_released());
        assert_eq!(watch.strong_count(), 0);
        // SAFETY: as above; a released array's callback finds no private data.
        unsafe { release(&mut array) };
        assert!(array.is_released());
        // SAFETY: the callback accepts null and does nothing.
        unsafe { release(ptr::null_mut()) };
    }

    /// Calling `release_struct_schema`, `release_struct_array`, and `release_schema` twice on one
    /// struct frees its children and buffers once and leaves it marked released; called with null,
    /// each does nothing.
    #[test]
    fn struct_release_callbacks_are_idempotent_and_ignore_null() {
        let ids: Arc<[i64]> = Arc::from(vec![1i64, 2]);
        let bitmap: Arc<[u8]> = Arc::from(vec![0b01u8]);
        let (ids_watch, bitmap_watch) = (Arc::downgrade(&ids), Arc::downgrade(&bitmap));
        let fields: Arc<[FieldSpec]> =
            Arc::from(vec![FieldSpec::new("id", DataType::Int64, true).unwrap()]);
        let batch = RecordBatch::new(
            fields,
            vec![Column::int64(ids).with_validity(bitmap).unwrap()],
        )
        .unwrap();
        let (mut schema, mut array) = export_record_batch(&batch).unwrap();
        drop(batch);

        let release_a = array.release.unwrap();
        // SAFETY: `release_a` is `release_struct_array`, called with the array it was set on.
        unsafe { release_a(&mut array) };
        assert!(array.is_released());
        assert_eq!(ids_watch.strong_count(), 0);
        assert_eq!(bitmap_watch.strong_count(), 0);
        // SAFETY: as above; a released struct array's callback finds no private data.
        unsafe { release_a(&mut array) };
        assert!(array.is_released());
        // SAFETY: the callback accepts null and does nothing.
        unsafe { release_a(ptr::null_mut()) };

        let release_s = schema.release.unwrap();
        // SAFETY: `release_s` is `release_struct_schema`, called with the schema it was set on.
        unsafe { release_s(&mut schema) };
        assert!(schema.is_released());
        // SAFETY: as above; a released struct schema's callback finds no private data.
        unsafe { release_s(&mut schema) };
        assert!(schema.is_released());
        // SAFETY: the callback accepts null and does nothing.
        unsafe { release_s(ptr::null_mut()) };

        let mut leaf = export_schema(&FieldSpec::new("x", DataType::Int64, false).unwrap());
        let release_leaf = leaf.release.unwrap();
        // SAFETY: `release_leaf` is `release_schema`, called with the schema it was set on.
        unsafe { release_leaf(&mut leaf) };
        assert!(leaf.is_released());
        // SAFETY: as above; a released leaf schema's callback finds no private data.
        unsafe { release_leaf(&mut leaf) };
        assert!(leaf.is_released());
        // SAFETY: the callback accepts null and does nothing.
        unsafe { release_leaf(ptr::null_mut()) };
    }

    /// Leaf schemas, leaf arrays, and 0-column record batches carry null `children` pointers
    /// (never a dangling `Vec::new().as_mut_ptr()`), and release cleanly.
    #[test]
    fn leaf_and_zero_column_exports_have_null_children_pointers() {
        let mut leaf_schema = export_schema(&FieldSpec::new("id", DataType::Int64, false).unwrap());
        assert_eq!(leaf_schema.n_children(), 0);
        assert!(
            leaf_schema.children.is_null(),
            "leaf schema children pointer must be null when n_children == 0"
        );
        assert!(leaf_schema.child(0).is_none());
        leaf_schema.release();
        assert!(leaf_schema.is_released());

        let mut leaf_array = export_array(&Column::int64(Arc::from(vec![1i64]))).unwrap();
        assert_eq!(leaf_array.n_children(), 0);
        assert!(leaf_array.children.is_null());
        assert!(leaf_array.child(0).is_none());
        leaf_array.release();
        assert!(leaf_array.is_released());

        let empty_fields: Arc<[FieldSpec]> = Arc::from(Vec::new());
        let batch = RecordBatch::new(Arc::clone(&empty_fields), Vec::new()).unwrap();
        assert_eq!(batch.rows(), 0);
        assert!(batch.schema().is_empty());
        assert!(batch.columns().is_empty());

        let (mut schema, mut array) = export_record_batch(&batch).unwrap();
        assert_eq!(schema.format(), Some(c"+s"));
        assert_eq!(schema.n_children(), 0);
        assert!(
            schema.children.is_null(),
            "0-column RecordBatch schema children pointer must be null"
        );
        assert!(schema.child(0).is_none());
        assert_eq!(
            (array.len(), array.null_count(), array.n_buffers()),
            (0, 0, 1)
        );
        assert_eq!(array.n_children(), 0);
        assert!(
            array.children.is_null(),
            "0-column RecordBatch array children pointer must be null"
        );
        assert!(array.child(0).is_none());

        let release_s = schema.release.unwrap();
        let release_a = array.release.unwrap();
        // SAFETY: each callback is invoked on its own 0-column struct, then again, then on null.
        unsafe {
            release_a(&mut array);
            release_a(&mut array);
            release_a(ptr::null_mut());
            release_s(&mut schema);
            release_s(&mut schema);
            release_s(ptr::null_mut());
        }
        assert!(array.is_released() && schema.is_released());

        let mut stream = export_record_batch_stream(empty_fields, vec![batch]).unwrap();
        let stream_schema = stream.schema().unwrap();
        assert_eq!(stream_schema.n_children(), 0);
        assert!(stream_schema.children.is_null());
        let stream_array = stream.next_array().unwrap().unwrap();
        assert_eq!(stream_array.n_children(), 0);
        assert!(stream_array.children.is_null());
        assert!(stream.next_array().unwrap().is_none());
    }

    /// A consumer moves child 0 of an exported record batch out (copies it and marks the original
    /// released, as the interface allows), then releases the parent. Expect the parent's release
    /// to free child 1's column and leave child 0's alive in the moved copy, whose own release
    /// frees it; the schema's children likewise.
    #[test]
    fn a_struct_release_skips_a_child_moved_out_and_frees_the_rest() {
        let ids: Arc<[i64]> = Arc::from(vec![1i64, 2]);
        let scores: Arc<[f64]> = Arc::from(vec![0.5, 1.5]);
        let bitmap: Arc<[u8]> = Arc::from(vec![0b01u8]);
        let (ids_watch, scores_watch, bitmap_watch) = (
            Arc::downgrade(&ids),
            Arc::downgrade(&scores),
            Arc::downgrade(&bitmap),
        );
        let schema: Arc<[FieldSpec]> = Arc::from(vec![
            FieldSpec::new("id", DataType::Int64, true).unwrap(),
            FieldSpec::new("score", DataType::Float64, false).unwrap(),
        ]);
        let batch = RecordBatch::new(
            schema,
            vec![
                Column::int64(ids).with_validity(bitmap).unwrap(),
                Column::float64(scores),
            ],
        )
        .unwrap();
        let (mut schema, mut array) = export_record_batch(&batch).unwrap();
        drop(batch);

        // SAFETY: child 0 is a live boxed array; the copy takes it over and the original is marked
        // released, as the interface's moving of a child does.
        let mut moved = unsafe {
            let child = *array.children;
            let copy = ptr::read(child);
            (*child).release = None;
            copy
        };
        // SAFETY: as above, for the schema's child 0.
        let mut moved_schema = unsafe {
            let child = *schema.children;
            let copy = ptr::read(child);
            (*child).release = None;
            copy
        };
        array.release();
        schema.release();
        assert!(array.is_released() && schema.is_released());
        assert_eq!(scores_watch.strong_count(), 0, "child 1 was not released");
        assert_eq!(
            ids_watch.strong_count(),
            1,
            "the moved child lost its column"
        );
        assert_eq!(moved.int64_values(), Some(&[1i64, 2][..]));
        assert_eq!(moved.validity(), Some(&[0b01u8][..]));
        assert_eq!(moved_schema.name(), Some(c"id"));
        moved.release();
        moved_schema.release();
        assert_eq!(ids_watch.strong_count(), 0);
        assert_eq!(bitmap_watch.strong_count(), 0);
    }

    /// A stream callback given no struct to fill fails with `EINVAL` and a last error; the next
    /// call that succeeds clears it, for `get_schema` and `get_next` alike.
    #[test]
    fn a_successful_stream_call_clears_the_last_error() {
        let field = FieldSpec::new("n", DataType::Int64, false).unwrap();
        let mut stream = export_stream(field, vec![Column::int64(Arc::from(vec![7i64]))]).unwrap();
        let (get_schema, get_next, get_last_error) = (
            stream.get_schema.unwrap(),
            stream.get_next.unwrap(),
            stream.get_last_error.unwrap(),
        );
        // SAFETY: the callbacks are this stream's, called with it, one at a time; a null `out` is
        // refused before it is written.
        unsafe {
            assert_eq!(get_next(&mut stream, ptr::null_mut()), EINVAL);
            assert!(!get_last_error(&mut stream).is_null());
            let mut array = std::mem::MaybeUninit::<FFI_ArrowArray>::uninit();
            assert_eq!(get_next(&mut stream, array.as_mut_ptr()), 0);
            assert!(get_last_error(&mut stream).is_null());
            assert_eq!(array.assume_init().int64_values(), Some(&[7i64][..]));

            assert_eq!(get_schema(&mut stream, ptr::null_mut()), EINVAL);
            assert!(!get_last_error(&mut stream).is_null());
            let mut schema = std::mem::MaybeUninit::<FFI_ArrowSchema>::uninit();
            assert_eq!(get_schema(&mut stream, schema.as_mut_ptr()), 0);
            assert!(get_last_error(&mut stream).is_null());
            assert_eq!(schema.assume_init().format(), Some(c"l"));
        }
    }
}
