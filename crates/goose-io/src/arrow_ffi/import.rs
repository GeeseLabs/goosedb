// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::ffi::CStr;
use std::os::raw::c_int;
use std::ptr;
use std::sync::Arc;

use arrow_buffer::ArrowNativeType;
use goose_ir::DataType;
use goose_ir::Schema;
use goose_ir::VariantBuilder;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryView;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::arrow_ffi::ArrowArray;
use crate::arrow_ffi::ArrowArrayStream;
use crate::arrow_ffi::ArrowSchema;
use crate::arrow_ffi::import_bytes::ByteColumnSink;
use crate::arrow_ffi::import_bytes::VariantJsonSink;
use crate::arrow_ffi::import_bytes::import_arrow_bytes;
use crate::arrow_ffi::import_bytes::import_views;
use crate::arrow_ffi::import_schema::ImportedColKind;
pub use crate::arrow_ffi::import_schema::import_arrow_schema;
use crate::arrow_ffi::import_schema::import_arrow_schema_internal;
use crate::arrow_ffi::raw::ArrowArrayView;

fn decode_dictionary_indices<T: ArrowNativeType + TryInto<u32>>(
    array: ArrowArrayView<'_>,
    nulls: Option<&Bitmap>,
    count: usize,
) -> exn::Result<AlignedBuffer<u32>, IoError> {
    let indices = array.values::<T>()?;
    let mut result = MutableBuffer::with_capacity(indices.len());
    for (i, &index) in indices.iter().enumerate() {
        if nulls.is_some_and(|b| !b.is_set(i)) {
            result.push(0);
            continue;
        }
        let index = index
            .try_into()
            .ok()
            .filter(|index| (*index as usize) < count)
            .ok_or_else(|| IoError::data_corruption("Arrow dictionary index out of bounds"))?;
        result.push(index);
    }
    Ok(result.freeze())
}

pub(crate) fn import_arrow_column(
    array: ArrowArrayView<'_>,
    kind: &ImportedColKind,
    start: usize,
    len: usize,
    parent_valid: Option<&Bitmap>,
) -> exn::Result<Vector, IoError> {
    let array = array.slice(start, len)?;
    if matches!(kind, ImportedColKind::Null) {
        return Ok(Vector::new_null(DataType::Null, len));
    }
    let child_valid = array.validity()?;
    let nulls = match (child_valid, parent_valid) {
        (Some(child), Some(parent)) => Some(child.bitwise_and(parent)),
        (None, Some(parent)) => Some(parent.clone()),
        (child, None) => child,
    };

    macro_rules! direct_prim {
        ($T:ty, $Variant:ident) => {
            FlatVector::$Variant {
                values: AlignedBuffer::from_slice(&array.values::<$T>()?),
                nulls,
            }
        };
    }

    let flat = match kind {
        ImportedColKind::Nested(layout) => layout.import(array, nulls.as_ref())?,
        ImportedColKind::Dictionary { index, values } => {
            let dictionary = array.dictionary()?;
            let count = dictionary.len();
            let values = import_arrow_column(dictionary, values, 0, count, None)?;
            macro_rules! decode {
                ($ty:ty) => {
                    decode_dictionary_indices::<$ty>(array, nulls.as_ref(), count)?
                };
            }
            let codes = match index.as_ref() {
                ImportedColKind::Int8 => decode!(i8),
                ImportedColKind::Int16 => decode!(i16),
                ImportedColKind::Int32 => decode!(i32),
                ImportedColKind::Int64 => decode!(i64),
                ImportedColKind::UInt8 => decode!(u8),
                ImportedColKind::UInt16 => decode!(u16),
                ImportedColKind::UInt32 => decode!(u32),
                ImportedColKind::UInt64 => decode!(u64),
                _ => unreachable!("validated Arrow index type"),
            };
            if count == 0 {
                return Ok(Vector::new_null(values.data_type(), len));
            }
            return Vector::from_dictionary(codes, values, nulls).map_err(IoError::from_vector);
        }
        ImportedColKind::Boolean => FlatVector::Boolean {
            values: array.bitmap(1)?.ok_or_else(|| {
                IoError::data_corruption("ArrowArray boolean data buffer is null")
            })?,
            nulls,
        },
        ImportedColKind::View { binary, variant } => {
            let imported = if *binary {
                let (views, buffers) = import_views(array, nulls.as_ref(), false, BinaryView)?;
                FlatVector::Binary {
                    views,
                    buffers,
                    nulls,
                }
            } else {
                let (views, buffers) =
                    import_views(array, nulls.as_ref(), true, std::convert::identity)?;
                if *variant {
                    let mut sink = VariantJsonSink {
                        builder: VariantVectorBuilder::with_capacity(len),
                        scratch: VariantBuilder::new(),
                    };
                    for (i, view) in views.iter().enumerate() {
                        if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                            sink.append_null();
                        } else {
                            sink.append_bytes(view.as_bytes(&buffers), "Variant")?;
                        }
                    }
                    return Ok(Vector::Flat(sink.finish()));
                }
                FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls,
                    is_ascii: false,
                }
            };
            imported.repack_sparse_slabs_opt().unwrap_or(imported)
        }
        ImportedColKind::FixedBinary(width) => {
            let data = array.fixed_bytes(*width)?;
            let mut out = BinaryViewBuilder::with_capacity(len);
            for i in 0..len {
                if nulls.as_ref().is_some_and(|v| !v.is_set(i)) {
                    out.append_null();
                } else {
                    let start = i * width;
                    let bytes = &data[start..start + width];
                    out.try_append(bytes).map_err(IoError::from_vector)?;
                }
            }
            out.finish()
        }
        ImportedColKind::Float16 => {
            let raw = array.values::<u16>()?;
            let values = raw
                .iter()
                .map(|&bits| {
                    let sign = if bits & 0x8000 == 0 { 1.0 } else { -1.0 };
                    let exponent = (bits >> 10) & 31;
                    let fraction = f32::from(bits & 1023);
                    sign * match exponent {
                        0 => fraction * 2f32.powi(-24),
                        31 if fraction == 0.0 => f32::INFINITY,
                        31 => f32::NAN,
                        e => (1.0 + fraction / 1024.0) * 2f32.powi(i32::from(e) - 15),
                    }
                })
                .collect::<Vec<_>>();
            FlatVector::Float32 {
                values: AlignedBuffer::from_slice(&values),
                nulls,
            }
        }
        ImportedColKind::Date64 => {
            let raw = array.values::<i64>()?;
            let values = raw
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    if nulls.as_ref().is_some_and(|b| !b.is_set(i)) {
                        Ok(0)
                    } else {
                        i32::try_from(v.div_euclid(86_400_000))
                            .map_err(|_| IoError::overflow("Arrow date exceeds date range"))
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            FlatVector::Date32 {
                values: AlignedBuffer::from_slice(&values),
                nulls,
            }
        }
        ImportedColKind::Ticks { narrow, scale, div } => {
            let raw = if *narrow {
                let ticks = array.values::<i32>()?;
                std::borrow::Cow::Owned(ticks.iter().map(|&n| i64::from(n)).collect::<Vec<_>>())
            } else {
                array.values::<i64>()?
            };
            let scaled = raw
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    if nulls.as_ref().is_some_and(|b| !b.is_set(i)) {
                        Ok(0)
                    } else {
                        v.checked_mul(*scale)
                            .map(|n| n.div_euclid(*div))
                            .ok_or_else(|| {
                                IoError::overflow("Arrow time exceeds microsecond range")
                            })
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&scaled),
                nulls,
            }
        }
        ImportedColKind::Int32 => direct_prim!(i32, Int32),
        ImportedColKind::Int8 => direct_prim!(i8, Int8),
        ImportedColKind::Int16 => direct_prim!(i16, Int16),
        ImportedColKind::UInt8 => direct_prim!(u8, UInt8),
        ImportedColKind::UInt16 => direct_prim!(u16, UInt16),
        ImportedColKind::UInt32 => direct_prim!(u32, UInt32),
        ImportedColKind::UInt64 => direct_prim!(u64, UInt64),
        ImportedColKind::Int64 => direct_prim!(i64, Int64),
        ImportedColKind::Float32 => direct_prim!(f32, Float32),
        ImportedColKind::Float64 => direct_prim!(f64, Float64),
        ImportedColKind::Date32 => direct_prim!(i32, Date32),
        ImportedColKind::Timestamp {
            unit_scale_to_micros,
            div,
        } => {
            let raw = array.values::<i64>()?;
            let values = if *unit_scale_to_micros == 1 && *div == 1 {
                AlignedBuffer::from_slice(&raw)
            } else {
                let scaled: Vec<i64> = raw
                    .iter()
                    .enumerate()
                    .map(|(row, &v)| {
                        if nulls.as_ref().is_some_and(|valid| !valid.is_set(row)) {
                            return Ok(0);
                        }
                        v.checked_mul(*unit_scale_to_micros)
                            .map(|ticks| ticks.div_euclid(*div))
                            .ok_or_else(|| {
                                IoError::overflow("Arrow timestamp exceeds microsecond range")
                            })
                    })
                    .collect::<Result<_, _>>()?;
                AlignedBuffer::from_slice(&scaled)
            };
            FlatVector::TimestampMicros { values, nulls }
        }
        ImportedColKind::Decimal128 { precision, scale } => {
            let values = array.values::<i128>()?;
            let limit = 10i128.pow(u32::from(*precision));
            if values.iter().enumerate().any(|(row, &value)| {
                nulls.as_ref().is_none_or(|valid| valid.is_set(row))
                    && (value <= -limit || value >= limit)
            }) {
                exn::bail!(IoError::overflow(
                    "Arrow Decimal128 value exceeds its declared precision"
                ));
            }
            FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&values),
                precision: *precision,
                scale: *scale,
                nulls,
            }
        }
        ImportedColKind::Utf8 | ImportedColKind::VariantJsonUtf8 | ImportedColKind::Binary => {
            import_arrow_bytes::<i32>(array, nulls.as_ref(), kind)?
        }
        ImportedColKind::LargeUtf8
        | ImportedColKind::VariantJsonLargeUtf8
        | ImportedColKind::LargeBinary => import_arrow_bytes::<i64>(array, nulls.as_ref(), kind)?,
        ImportedColKind::Null => unreachable!("handled above"),
    };
    Ok(Vector::Flat(flat))
}

/// Imports a single Apache Arrow C `(ArrowSchema, ArrowArray)` struct pair into a Goose
/// [`RowVector`].
///
/// # Safety
/// The caller guarantees only what the descriptors cannot express themselves:
/// - every non-null `format` and `name` is a NUL-terminated string, and non-null `metadata` follows
///   the interface's encoding up to its pair count or first negative length;
/// - a non-null `children` or `buffers` array holds at least `n_children` or `n_buffers` readable
///   pointers when that count is positive, and every non-null child or dictionary pointer refers to
///   a descriptor that meets these same requirements;
/// - every non-null buffer covers the elements implied by its array's own `offset + length` for the
///   layout its format declares: validity and boolean bits, fixed-width values, one extra offset
///   for variable-width and list layouts, and 16-byte views;
/// - variable-width offsets do not exceed their data buffer, and each declared byte view buffer
///   size does not exceed that buffer.
///
/// Everything else is validated, and a violation returns an error before any out-of-bounds read:
/// - negative or overflowing lengths, offsets, and counts, and `null_count` outside `-1..=length`;
/// - fewer buffers or children than the layout needs, and null required buffers, children, or
///   dictionaries;
/// - negative or decreasing offsets, and nested offsets beyond a child's length;
/// - view lengths, buffer indexes, and extents outside the declared buffers, and dictionary indexes
///   outside the dictionary;
/// - unknown or malformed format strings, invalid UTF-8 names and text, and negative metadata
///   lengths.
pub unsafe fn import_arrow_batch(
    schema: &ArrowSchema,
    array: &ArrowArray,
) -> exn::Result<RowVector, IoError> {
    // SAFETY: The caller guarantees readable descriptors and schema storage.
    let (goose_schema, kinds) = unsafe { import_arrow_schema_internal(schema, false)? };
    // SAFETY: The caller supplies the entire array tree for the parsed schema.
    let array = unsafe { ArrowArrayView::new(array)? };
    import_arrow_array_with_schema(&goose_schema, &kinds, array)
}

/// One statement-local Arrow table with its independently owned batches.
pub struct ArrowTableArgument {
    pub name: String,
    pub schema: Schema,
    pub batches: Vec<RowVector>,
}

/// Borrows a single valid struct row of named scalar SQL parameters.
///
/// # Safety
/// Both descriptors and their buffers must be live Arrow C Data Interface values.
pub unsafe fn import_arrow_parameter_row(
    schema: &ArrowSchema,
    row: &ArrowArray,
) -> exn::Result<RowVector, IoError> {
    if row.length != 1
        || !matches!(row.null_count, -1 | 0)
        || row.n_buffers != 1
        || !row.dictionary.is_null()
        || !schema.dictionary.is_null()
    {
        exn::bail!(IoError::invalid_sql(
            "Expected one non-null Arrow parameter struct row"
        ));
    }
    // SAFETY: The parameter schema and all its children are borrowed for this call.
    let (schema, kinds) = unsafe { import_arrow_schema_internal(schema, true)? };
    if !(0..isize::MAX as i64).contains(&row.offset) {
        exn::bail!(IoError::invalid_sql("Invalid Arrow parameter offset"));
    }
    if usize::try_from(row.n_children).ok() != Some(kinds.len())
        || (!kinds.is_empty() && row.children.is_null())
    {
        exn::bail!(IoError::invalid_sql("Arrow parameter field count mismatch"));
    }
    // SAFETY: The caller supplies the parameter row and all its scalar fields.
    let row = unsafe { ArrowArrayView::new(row)? };
    let validity = row.bitmap(0)?;
    if validity.is_none() && row.null_count() == -1 {
        exn::bail!(IoError::invalid_sql(
            "Missing Arrow parameter validity bitmap"
        ));
    }
    if validity.is_some_and(|bits| !bits.is_set(0)) {
        exn::bail!(IoError::invalid_sql("Arrow parameter struct row is null"));
    }
    for (child, kind) in row.children().zip(kinds.iter()) {
        let child =
            child.map_err(|_| IoError::invalid_sql("Invalid Arrow parameter field layout"))?;
        let buffers = match kind {
            ImportedColKind::Null => 0,
            ImportedColKind::Utf8
            | ImportedColKind::LargeUtf8
            | ImportedColKind::Binary
            | ImportedColKind::LargeBinary
            | ImportedColKind::VariantJsonUtf8
            | ImportedColKind::VariantJsonLargeUtf8 => 3,
            _ => 2,
        };
        if child.has_dictionary()
            || child.children().len() != 0
            || if matches!(kind, ImportedColKind::View { .. }) {
                child.n_buffers() < 2
            } else {
                child.n_buffers() != buffers
            }
        {
            exn::bail!(IoError::invalid_sql("Invalid Arrow parameter field layout"));
        }
        if buffers > 0 && child.null_count() > 0 && !child.has_validity()? {
            exn::bail!(IoError::invalid_sql(
                "Missing Arrow parameter validity bitmap"
            ));
        }
    }
    import_arrow_array_with_schema(&schema, &kinds, row)
}

fn import_arrow_array_with_schema(
    schema: &Schema,
    kinds: &[ImportedColKind],
    array: ArrowArrayView<'_>,
) -> exn::Result<RowVector, IoError> {
    let num_rows = array.len();
    let start = array.offset();
    let parent_valid = array.validity()?;
    let children = array.children();
    if children.len() != kinds.len() {
        exn::bail!(IoError::data_corruption(format!(
            "ArrowArray child count {} does not match schema field count {}",
            children.len(),
            kinds.len()
        )));
    }
    let mut columns = Vec::with_capacity(kinds.len());
    for (child, kind) in children.zip(kinds) {
        columns.push(import_arrow_column(
            child?,
            kind,
            start,
            num_rows,
            parent_valid.as_ref(),
        )?);
    }
    let mut schema = schema.clone();
    if parent_valid.is_some() {
        for field in &mut schema.fields {
            field.nullable = true;
        }
    }
    RowVector::new_with_rows(Arc::new(schema), columns, num_rows).map_err(IoError::from_vector)
}

/// Consumes an external Apache Arrow C [`ArrowArrayStream`], returning the decoded Goose
/// [`Schema`] and [`RowVector`] batches.
///
/// Ownership of `stream` is transferred to this function; its `release` callback is always
/// invoked before returning (even on error).
///
/// # Safety
/// `stream` must be a valid, non-null pointer to an initialized [`ArrowArrayStream`].
pub unsafe fn import_arrow_stream(
    stream: *mut ArrowArrayStream,
) -> exn::Result<(Schema, Vec<RowVector>), IoError> {
    // SAFETY: The caller transfers ownership under the C Stream contract.
    unsafe { import_arrow_stream_checked(stream, |_| Ok(())) }
}

/// Consumes an Arrow C Stream and checks each decoded batch before retaining it.
///
/// # Safety
/// The pointer and its callbacks must satisfy the same contract as [`import_arrow_stream`].
pub unsafe fn import_arrow_stream_checked(
    stream: *mut ArrowArrayStream,
    mut check: impl FnMut(&RowVector) -> exn::Result<(), IoError>,
) -> exn::Result<(Schema, Vec<RowVector>), IoError> {
    if stream.is_null() {
        exn::bail!(IoError::invalid_sql("Null ArrowArrayStream pointer"));
    }
    // Move ownership into a local `ArrowArrayStream` so `Drop` guarantees `release` is called
    // on every return path, leaving the caller's slot marked released
    // SAFETY: The caller transferred ownership of the initialized stream slot.
    let mut owned = unsafe { ptr::replace(stream, ArrowArrayStream::empty()) };
    if owned.release.is_none() {
        exn::bail!(IoError::invalid_sql(
            "ArrowArrayStream has already been released"
        ));
    }
    let Some(get_schema_fn) = owned.get_schema else {
        exn::bail!(IoError::data_corruption(
            "ArrowArrayStream missing get_schema callback"
        ));
    };
    let Some(get_next_fn) = owned.get_next else {
        exn::bail!(IoError::data_corruption(
            "ArrowArrayStream missing get_next callback"
        ));
    };

    let read_last_err = |st: &mut ArrowArrayStream, rc: c_int| -> String {
        if let Some(err_fn) = st.get_last_error {
            // SAFETY: `st` is a live `ArrowArrayStream`.
            let cptr = unsafe { err_fn(st) };
            if !cptr.is_null() {
                // SAFETY: `get_last_error` returns a valid NUL-terminated C string.
                return unsafe { CStr::from_ptr(cptr) }
                    .to_string_lossy()
                    .into_owned();
            }
        }
        format!("ArrowArrayStream error code {rc}")
    };

    let mut c_schema = ArrowSchema::empty();
    // SAFETY: `owned` is live and `c_schema` is an empty stack-allocated slot.
    let rc = unsafe { get_schema_fn(&mut owned, &mut c_schema) };
    if rc != 0 {
        exn::bail!(IoError::data_corruption(format!(
            "ArrowArrayStream::get_schema failed: {}",
            read_last_err(&mut owned, rc)
        )));
    }
    // SAFETY: The successful callback transferred a live schema tree to us.
    let (mut schema, kinds) = unsafe { import_arrow_schema_internal(&c_schema, false)? };
    drop(c_schema);

    let mut batches: Vec<RowVector> = Vec::new();
    loop {
        let mut c_array = ArrowArray::empty();
        // SAFETY: `owned` is live and `c_array` is an empty stack-allocated slot.
        let rc = unsafe { get_next_fn(&mut owned, &mut c_array) };
        if rc != 0 {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArrayStream::get_next failed: {}",
                read_last_err(&mut owned, rc)
            )));
        }
        if c_array.is_released() {
            break;
        }
        // SAFETY: `c_array` conforms to `schema` returned by `get_schema`.
        let array = unsafe { ArrowArrayView::new(&c_array)? };
        let batch = import_arrow_array_with_schema(&schema, &kinds, array)?;
        drop(c_array);
        if batch.schema.as_ref() != &schema {
            // A producer may supply a parent validity bitmap only in a later batch.
            schema = batch.schema.as_ref().clone();
            for previous in &mut batches {
                previous.schema = Arc::clone(&batch.schema);
            }
        }
        check(&batch)?;
        batches.push(batch);
    }

    Ok((schema, batches))
}
