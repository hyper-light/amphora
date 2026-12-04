//! Zero-copy export through the Apache Arrow C Data Interface
//! (<https://arrow.apache.org/docs/format/CDataInterface.html>) and its stream interface
//! (<https://arrow.apache.org/docs/format/CStreamInterface.html>).
//!
//! An exported array's buffers are the column's own: no value is copied. Its private data holds a
//! reference to them, so they stay valid after what produced them is gone (a closed statement),
//! until the consumer calls `release`; that drops the reference and, when it was the last one,
//! the bytes. The structs' fields are private: every one this crate hands out was built by its
//! exporters, which is what the `SAFETY` arguments below rest on.
#![expect(unsafe_code, reason = "Arrow C Data Interface FFI seam")]

use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::ptr;
use std::sync::Arc;

use crate::error::{FfiError, FfiErrorKind, sqlstate};

/// The error code stream callbacks return (the interface uses `errno` values): `EINVAL` in POSIX
/// `<errno.h>`, and the same value in the Windows CRT's.
const EINVAL: c_int = 22;

/// The value types an exported column holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataType {
    Int64,
    Float64,
    /// UTF-8 text with 32-bit offsets.
    Utf8,
    /// Bytes with 32-bit offsets.
    Binary,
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
}

/// An immutable column, shared with the arrays exported from it. Variable-size columns are
/// checked once when made, since a consumer indexes their bytes by their offsets unchecked.
#[derive(Clone, Debug)]
pub struct Column(ColumnData);

impl Column {
    #[must_use]
    pub fn int64(values: Arc<[i64]>) -> Self {
        Self(ColumnData::Int64(values))
    }

    #[must_use]
    pub fn float64(values: Arc<[f64]>) -> Self {
        Self(ColumnData::Float64(values))
    }

    /// Text values: value `i` is `data[offsets[i]..offsets[i + 1]]`. Refused
    /// [`crate::FfiErrorKind::InvalidInput`] unless `offsets` is non-empty, non-negative,
    /// non-decreasing and within `data`, and each value is UTF-8.
    pub fn utf8(offsets: Arc<[i32]>, data: Arc<[u8]>) -> Result<Self, FfiError> {
        check_var(&offsets, &data, true)?;
        Ok(Self(ColumnData::Var {
            data_type: DataType::Utf8,
            offsets,
            data,
        }))
    }

    /// Byte values, laid out as [`Column::utf8`]'s, without the UTF-8 check.
    pub fn binary(offsets: Arc<[i32]>, data: Arc<[u8]>) -> Result<Self, FfiError> {
        check_var(&offsets, &data, false)?;
        Ok(Self(ColumnData::Var {
            data_type: DataType::Binary,
            offsets,
            data,
        }))
    }

    #[must_use]
    pub fn data_type(&self) -> DataType {
        match &self.0 {
            ColumnData::Int64(_) => DataType::Int64,
            ColumnData::Float64(_) => DataType::Float64,
            ColumnData::Var { data_type, .. } => *data_type,
        }
    }

    /// How many values the column holds.
    #[must_use]
    pub fn len(&self) -> usize {
        match &self.0 {
            ColumnData::Int64(values) => values.len(),
            ColumnData::Float64(values) => values.len(),
            ColumnData::Var { offsets, .. } => offsets.len().saturating_sub(1),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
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

// SAFETY: an exported struct's pointers address its own private data and the column buffers that
// data holds (`Arc`s of `Send + Sync` slices), and static format strings; nothing in it belongs to
// the thread that made it, and the interface lets any thread call `release`.
unsafe impl Send for FFI_ArrowSchema {}
// SAFETY: as for `FFI_ArrowSchema`.
unsafe impl Send for FFI_ArrowArray {}
// SAFETY: as for `FFI_ArrowSchema`; the stream's private data owns its remaining columns.
unsafe impl Send for FFI_ArrowArrayStream {}

struct SchemaPrivate {
    name: CString,
}

struct ArrayPrivate {
    data_type: DataType,
    /// What the array's `buffers` points at: validity (none: the columns hold no nulls), then
    /// values, or offsets and bytes.
    buffers: [*const c_void; 3],
    /// Keeps the buffers alive until `release`.
    _column: ColumnData,
}

struct StreamPrivate {
    data_type: DataType,
    name: CString,
    chunks: std::vec::IntoIter<Column>,
    last_error: Option<CString>,
}

/// The schema of a column of `data_type` named `name`.
pub fn export_schema(data_type: DataType, name: &str) -> Result<FFI_ArrowSchema, FfiError> {
    let name = CString::new(name).map_err(|_| FfiError::invalid("column name", "it holds NUL"))?;
    Ok(schema_of(data_type, name))
}

fn schema_of(data_type: DataType, name: CString) -> FFI_ArrowSchema {
    let private = Box::into_raw(Box::new(SchemaPrivate { name }));
    // SAFETY: `private` is the live allocation `Box::into_raw` just returned; the name's bytes live
    // in it until `release_schema` frees it.
    let name = unsafe { (*private).name.as_ptr() };
    FFI_ArrowSchema {
        format: data_type.format().as_ptr(),
        name,
        metadata: ptr::null(),
        flags: 0,
        n_children: 0,
        children: ptr::null_mut(),
        dictionary: ptr::null_mut(),
        release: Some(release_schema),
        private_data: private.cast(),
    }
}

/// An array over `column`'s buffers, copying none of their bytes.
pub fn export_array(column: &Column) -> Result<FFI_ArrowArray, FfiError> {
    let length = i64::try_from(column.len()).map_err(|_| {
        FfiError::too_large(
            "an exported column",
            u64::try_from(column.len()).unwrap_or(u64::MAX),
            u64::try_from(i64::MAX).unwrap_or(u64::MAX),
        )
    })?;
    let (n_buffers, buffers) = match &column.0 {
        ColumnData::Int64(values) => (2, [ptr::null(), values.as_ptr().cast(), ptr::null()]),
        ColumnData::Float64(values) => (2, [ptr::null(), values.as_ptr().cast(), ptr::null()]),
        ColumnData::Var { offsets, data, .. } => (
            3,
            [ptr::null(), offsets.as_ptr().cast(), data.as_ptr().cast()],
        ),
    };
    let private = Box::into_raw(Box::new(ArrayPrivate {
        data_type: column.data_type(),
        buffers,
        _column: column.0.clone(),
    }));
    // SAFETY: `private` is the live allocation `Box::into_raw` just returned; its `buffers` stay at
    // this address until `release_array` frees it.
    let buffers = unsafe { (&raw mut (*private).buffers).cast::<*const c_void>() };
    Ok(FFI_ArrowArray {
        length,
        null_count: 0,
        offset: 0,
        n_buffers,
        n_children: 0,
        buffers,
        children: ptr::null_mut(),
        dictionary: ptr::null_mut(),
        release: Some(release_array),
        private_data: private.cast(),
    })
}

/// A stream of `chunks`, each a column of `data_type`, named `name`.
pub fn export_stream(
    data_type: DataType,
    name: &str,
    chunks: Vec<Column>,
) -> Result<FFI_ArrowArrayStream, FfiError> {
    if chunks.iter().any(|chunk| chunk.data_type() != data_type) {
        return Err(FfiError::invalid(
            "stream",
            "its chunks don't all hold its data type",
        ));
    }
    let name = CString::new(name).map_err(|_| FfiError::invalid("column name", "it holds NUL"))?;
    let private = Box::into_raw(Box::new(StreamPrivate {
        data_type,
        name,
        chunks: chunks.into_iter(),
        last_error: None,
    }));
    Ok(FFI_ArrowArrayStream {
        get_schema: Some(stream_get_schema),
        get_next: Some(stream_get_next),
        get_last_error: Some(stream_get_last_error),
        release: Some(release_stream),
        private_data: private.cast(),
    })
}

unsafe extern "C" fn release_schema(schema: *mut FFI_ArrowSchema) {
    // SAFETY: the interface calls `release` with the schema it was set on, or a moved copy of it.
    let Some(schema) = (unsafe { schema.as_mut() }) else {
        return;
    };
    let private = std::mem::replace(&mut schema.private_data, ptr::null_mut());
    if !private.is_null() {
        // SAFETY: a non-null `private_data` is the `Box<SchemaPrivate>` `schema_of` leaked, taken
        // back once: the field was nulled above.
        drop(unsafe { Box::from_raw(private.cast::<SchemaPrivate>()) });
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

/// The stream's private data, if it is unreleased.
///
/// # Safety
/// `stream` is null or a stream `export_stream` made (or a moved copy of one), not used through
/// any other reference for `'a`.
unsafe fn stream_private<'a>(stream: *mut FFI_ArrowArrayStream) -> Option<&'a mut StreamPrivate> {
    // SAFETY: the caller's contract.
    let stream = unsafe { stream.as_mut() }?;
    stream.release?;
    // SAFETY: an unreleased stream's `private_data` is the `Box<StreamPrivate>` `export_stream`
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
    let schema = schema_of(private.data_type, private.name.clone());
    // SAFETY: `out` is the consumer's non-null schema to fill; it is written whole, without
    // reading or dropping what it held (the interface leaves it uninitialized).
    unsafe { out.write(schema) };
    0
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
    let array = match private.chunks.next() {
        Some(chunk) => match export_array(&chunk) {
            Ok(array) => array,
            Err(error) => {
                private.last_error = CString::new(error.message).ok();
                return EINVAL;
            }
        },
        None => FFI_ArrowArray::released(),
    };
    // SAFETY: `out` is the consumer's non-null array to fill; it is written whole, without reading
    // or dropping what it held (the interface leaves it uninitialized).
    unsafe { out.write(array) };
    0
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
        // SAFETY: a non-null `private_data` is the `Box<StreamPrivate>` `export_stream` leaked,
        // taken back once: the field was nulled above.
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
            // SAFETY: `release` is `release_schema` (the fields are private, so only `schema_of`
            // set it), called with the schema it was set on.
            unsafe { release(self) };
        }
    }

    /// The format string; `None` once released.
    #[must_use]
    pub fn format(&self) -> Option<&CStr> {
        // SAFETY: an unreleased schema's `format` is one of `DataType::format`'s static strings.
        (!self.is_released()).then(|| unsafe { CStr::from_ptr(self.format) })
    }

    /// The field name; `None` once released.
    #[must_use]
    pub fn name(&self) -> Option<&CStr> {
        // SAFETY: an unreleased schema's `name` points into its private data's `CString`, freed
        // only by `release`, which takes `&mut self`.
        (!self.is_released()).then(|| unsafe { CStr::from_ptr(self.name) })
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
            // SAFETY: `release` is `release_array` (the fields are private, so only `export_array`
            // set it), called with the array it was set on.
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

    #[must_use]
    pub fn n_buffers(&self) -> i64 {
        self.n_buffers
    }

    /// The address buffer `index` starts at, as a consumer reads it from `buffers`; `None` once
    /// released or past `n_buffers`.
    #[must_use]
    pub fn buffer(&self, index: usize) -> Option<*const c_void> {
        self.buffers()
            .and_then(|buffers| buffers.get(index).copied())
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
        let private = self.private()?;
        if !matches!(private.data_type, DataType::Utf8 | DataType::Binary) {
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
        if self.private()?.data_type != data_type {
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

    fn private(&self) -> Option<&ArrayPrivate> {
        if self.is_released() {
            return None;
        }
        // SAFETY: an unreleased array's `private_data` is the `ArrayPrivate` `export_array` leaked,
        // freed only by `release`, which takes `&mut self`.
        unsafe { self.private_data.cast::<ArrayPrivate>().as_ref() }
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
        // `export_stream` set it), called with this unreleased stream and room for one schema.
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
        // SAFETY: `get_next` is `stream_get_next` (the fields are private, so only
        // `export_stream` set it), called with this unreleased stream and room for one array.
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
            // SAFETY: `release` is `release_stream` (the fields are private, so only
            // `export_stream` set it), called with the stream it was set on.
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

    /// Calling `release` through the C callback twice (a consumer releasing a moved copy, then
    /// the original) frees once and leaves both marked released.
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
}
