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
use std::os::raw::c_void;
use std::ptr;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Schema;
use goose_ir::VariantBuilder;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryView;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use super::ArrowArray;
use super::ArrowArrayStream;
use super::ArrowSchema;
use super::import_bytes::ByteColumnSink;
use super::import_bytes::VariantJsonSink;
use super::import_bytes::import_arrow_bytes;
use super::import_bytes::import_views;
use super::import_schema::ImportedColKind;
pub use super::import_schema::import_arrow_schema;
use super::import_schema::import_arrow_schema_internal;
use crate::IoError;

#[inline]
pub(super) unsafe fn arrow_bit_is_set(buf: *const u8, abs_bit: usize) -> bool {
    // SAFETY: Caller ensures `abs_bit / 8` is within the valid Arrow bitmap buffer.
    let byte = unsafe { *buf.add(abs_bit >> 3) };
    ((byte >> (abs_bit & 7)) & 1) != 0
}

unsafe fn import_arrow_bitmap(buf: *const c_void, offset: usize, len: usize) -> Option<Bitmap> {
    if buf.is_null() || len == 0 {
        return None;
    }
    let bytes_ptr = buf as *const u8;
    let mut mb = MutableBitmap::with_capacity(len);
    let mut any_null = false;
    for i in 0..len {
        // SAFETY: Caller guarantees buffer holds at least `(offset + len).div_ceil(8)` bytes.
        let valid = unsafe { arrow_bit_is_set(bytes_ptr, offset + i) };
        if !valid {
            any_null = true;
        }
        mb.push(valid);
    }
    any_null.then(|| mb.freeze())
}

pub(super) unsafe fn read_buffer_ptr(
    array: &ArrowArray,
    idx: usize,
) -> exn::Result<*const c_void, IoError> {
    if array.n_buffers < 0 || idx >= array.n_buffers as usize || array.buffers.is_null() {
        exn::bail!(IoError::data_corruption(format!(
            "ArrowArray missing required buffer {idx} (n_buffers={})",
            array.n_buffers
        )));
    }
    // SAFETY: `idx < array.n_buffers` and `array.buffers` is non-null.
    Ok(unsafe { *array.buffers.add(idx) })
}

/// Rejects a null count outside `-1..=length`, where `-1` means the count was not computed.
pub(super) fn check_null_count(array: &ArrowArray) -> exn::Result<(), IoError> {
    if !(-1..=array.length).contains(&array.null_count) {
        exn::bail!(IoError::data_corruption(format!(
            "ArrowArray null_count {} is outside -1..={}",
            array.null_count, array.length
        )));
    }
    Ok(())
}

/// Imports the validity bitmap for `len` slots starting at `offset`.
///
/// Rejects a positive null count without a bitmap, which would otherwise import every slot as
/// valid.
pub(super) unsafe fn import_validity(
    array: &ArrowArray,
    offset: usize,
    len: usize,
) -> exn::Result<Option<Bitmap>, IoError> {
    if array.null_count == 0 {
        return Ok(None);
    }
    // SAFETY: Buffer 0 is the validity bitmap of every array that carries one.
    let validity = unsafe { read_buffer_ptr(array, 0)? };
    if validity.is_null() && array.null_count > 0 {
        exn::bail!(IoError::data_corruption(
            "ArrowArray reports nulls without a validity bitmap"
        ));
    }
    // SAFETY: A non-null bitmap covers `(offset + len).div_ceil(8)` bytes.
    Ok(unsafe { import_arrow_bitmap(validity, offset, len) })
}

/// Rejects an offsets buffer whose `offset + len + 1` entries of `O` exceed `isize::MAX` bytes.
pub(super) fn check_offsets_extent<O>(offset: usize, len: usize) -> exn::Result<(), IoError> {
    if offset
        .checked_add(len)
        .and_then(|n| n.checked_add(1))
        .is_none_or(|n| n > isize::MAX as usize / size_of::<O>())
    {
        exn::bail!(IoError::data_corruption(
            "Arrow offsets buffer extent overflow"
        ));
    }
    Ok(())
}

unsafe fn read_primitive_slice<T: Copy + Default + Send + Sync + 'static>(
    array: &ArrowArray,
    buf_idx: usize,
    offset: usize,
    len: usize,
) -> exn::Result<AlignedBuffer<T>, IoError> {
    if len == 0 {
        return Ok(AlignedBuffer::empty());
    }
    // SAFETY: Bounds checked inside `read_buffer_ptr`.
    let raw = unsafe { read_buffer_ptr(array, buf_idx)? };
    if raw.is_null() {
        exn::bail!(IoError::data_corruption(
            "ArrowArray primitive data buffer is null for non-empty array"
        ));
    }
    if offset
        .checked_add(len)
        .and_then(|n| n.checked_mul(size_of::<T>()))
        .is_none_or(|bytes| bytes > isize::MAX as usize)
    {
        exn::bail!(IoError::data_corruption(
            "Arrow primitive buffer extent overflow"
        ));
    }
    // SAFETY: The producer supplies storage through offset + len and the byte extent fits isize.
    let base = unsafe { raw.cast::<T>().add(offset) };
    if base.is_aligned() {
        // SAFETY: The typed Arrow buffer is aligned and contains len initialized values.
        return Ok(AlignedBuffer::from_slice(unsafe {
            std::slice::from_raw_parts(base, len)
        }));
    }
    let mut out = MutableBuffer::with_capacity(len);
    for i in 0..len {
        // SAFETY: The Arrow C buffer covers each slot even when the producer omits alignment.
        out.push(unsafe { ptr::read_unaligned(base.add(i)) });
    }
    Ok(out.freeze())
}

unsafe fn decode_dictionary_indices<T: Copy + TryInto<u32>>(
    raw: *const c_void,
    offset: usize,
    len: usize,
    nulls: Option<&Bitmap>,
    count: usize,
) -> exn::Result<AlignedBuffer<u32>, IoError> {
    if len != 0 && (raw.is_null() || offset + len > isize::MAX as usize / size_of::<T>()) {
        exn::bail!(IoError::data_corruption(
            "Invalid Arrow dictionary index buffer"
        ));
    }
    let mut result = MutableBuffer::with_capacity(len);
    for i in 0..len {
        if nulls.is_some_and(|b| !b.is_set(i)) {
            result.push(0);
            continue;
        }
        // SAFETY: The integer buffer covers offset + len elements; unaligned input is supported.
        let index = unsafe { raw.cast::<T>().add(offset + i).read_unaligned() }
            .try_into()
            .ok()
            .filter(|index| (*index as usize) < count)
            .ok_or_else(|| IoError::data_corruption("Arrow dictionary index out of bounds"))?;
        result.push(index);
    }
    Ok(result.freeze())
}

pub(super) unsafe fn import_arrow_column(
    array: &ArrowArray,
    kind: &ImportedColKind,
    start: usize,
    len: usize,
    parent_valid: Option<&Bitmap>,
) -> exn::Result<Vector, IoError> {
    let child_len = usize::try_from(array.length)
        .map_err(|_| IoError::data_corruption("ArrowArray has an invalid length"))?;
    if start.checked_add(len).is_none_or(|end| end > child_len) {
        exn::bail!(IoError::data_corruption(
            "ArrowArray child does not cover the struct slice"
        ));
    }
    let offset = usize::try_from(array.offset)
        .ok()
        .and_then(|offset| offset.checked_add(start))
        .filter(|offset| {
            offset
                .checked_add(len)
                .is_some_and(|end| end <= isize::MAX as usize)
        })
        .ok_or_else(|| IoError::data_corruption("ArrowArray has an invalid offset"))?;
    check_null_count(array)?;
    if matches!(kind, ImportedColKind::Null) {
        return Ok(Vector::new_null(DataType::Null, len));
    }
    // SAFETY: Buffer 0 is the validity bitmap for non-Null Arrow arrays.
    let child_valid = unsafe { import_validity(array, offset, len)? };
    let nulls = match (child_valid, parent_valid) {
        (Some(child), Some(parent)) => Some(child.bitwise_and(parent)),
        (None, Some(parent)) => Some(parent.clone()),
        (child, None) => child,
    };

    macro_rules! direct_prim {
        ($T:ty, $Variant:ident) => {
            FlatVector::$Variant {
                // SAFETY: Buffer 1 holds `$T` elements.
                values: unsafe { read_primitive_slice::<$T>(array, 1, offset, len)? },
                nulls,
            }
        };
    }

    let flat = match kind {
        ImportedColKind::Nested(layout) => {
            // SAFETY: The recursive schema and array descriptors come from the same Arrow batch.
            unsafe { layout.import(array, offset, len, nulls.as_ref())? }
        }
        ImportedColKind::Dictionary { index, values } => {
            // SAFETY: Dictionary descriptors are live for the lifetime of their parent.
            let dictionary = unsafe { array.dictionary.as_ref() }
                .ok_or_else(|| IoError::data_corruption("Missing Arrow dictionary values"))?;
            let count = usize::try_from(dictionary.length)
                .map_err(|_| IoError::data_corruption("Invalid Arrow dictionary length"))?;
            // SAFETY: Dictionary values have their own offset and index validity is independent.
            let values = unsafe { import_arrow_column(dictionary, values, 0, count, None)? };
            // SAFETY: Buffer 1 is the index data with the schema-validated integer width.
            let data = unsafe { read_buffer_ptr(array, 1)? };
            macro_rules! decode {
                ($ty:ty) => {
                    unsafe {
                        decode_dictionary_indices::<$ty>(data, offset, len, nulls.as_ref(), count)?
                    }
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
        ImportedColKind::Boolean => {
            let mut mb = MutableBitmap::with_capacity(len);
            if len > 0 {
                // SAFETY: Buffer 1 is the boolean bitpacked values buffer.
                let data_ptr = unsafe { read_buffer_ptr(array, 1)? } as *const u8;
                if data_ptr.is_null() {
                    exn::bail!(IoError::data_corruption(
                        "ArrowArray boolean data buffer is null"
                    ));
                }
                for i in 0..len {
                    // SAFETY: Buffer holds `(offset + len).div_ceil(8)` bytes.
                    mb.push(unsafe { arrow_bit_is_set(data_ptr, offset + i) });
                }
            }
            FlatVector::Boolean {
                values: mb.freeze(),
                nulls,
            }
        }
        ImportedColKind::View { binary, variant } => {
            // SAFETY: The producer supplies the declared view and variadic data buffers.
            let imported = if *binary {
                let (views, buffers) =
                    unsafe { import_views(array, offset, len, nulls.as_ref(), false, BinaryView)? };
                FlatVector::Binary {
                    views,
                    buffers,
                    nulls,
                }
            } else {
                let (views, buffers) = unsafe {
                    import_views(
                        array,
                        offset,
                        len,
                        nulls.as_ref(),
                        true,
                        std::convert::identity,
                    )?
                };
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
            let mut out = BinaryViewBuilder::with_capacity(len);
            if len == 0 {
                return Ok(Vector::Flat(out.finish()));
            }
            let data = unsafe { read_buffer_ptr(array, 1)? }.cast::<u8>();
            if (offset + len)
                .checked_mul(*width)
                .is_none_or(|n| n > isize::MAX as usize || n > 0 && data.is_null())
            {
                exn::bail!(IoError::data_corruption("Invalid fixed binary buffer"));
            }
            for i in 0..len {
                if nulls.as_ref().is_some_and(|v| !v.is_set(i)) {
                    out.append_null();
                } else {
                    let bytes = if *width == 0 {
                        &[]
                    } else {
                        unsafe {
                            std::slice::from_raw_parts(data.add((offset + i) * width), *width)
                        }
                    };
                    out.try_append(bytes).map_err(IoError::from_vector)?;
                }
            }
            out.finish()
        }
        ImportedColKind::Float16 => {
            let raw = unsafe { read_primitive_slice::<u16>(array, 1, offset, len)? };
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
            let raw = unsafe { read_primitive_slice::<i64>(array, 1, offset, len)? };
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
                let ticks = unsafe { read_primitive_slice::<i32>(array, 1, offset, len)? };
                AlignedBuffer::from_slice(&ticks.iter().map(|&n| i64::from(n)).collect::<Vec<_>>())
            } else {
                unsafe { read_primitive_slice::<i64>(array, 1, offset, len)? }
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
            // SAFETY: Buffer 1 holds `i64` timestamp ticks.
            let raw = unsafe { read_primitive_slice::<i64>(array, 1, offset, len)? };
            let values = if *unit_scale_to_micros == 1 && *div == 1 {
                raw
            } else {
                let scaled: Vec<i64> = raw
                    .as_slice()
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
            // SAFETY: Buffer 1 holds 128-bit little-endian signed integers.
            let values = unsafe { read_primitive_slice::<i128>(array, 1, offset, len)? };
            let limit = 10i128.pow(u32::from(*precision));
            if values.as_slice().iter().enumerate().any(|(row, &value)| {
                nulls.as_ref().is_none_or(|valid| valid.is_set(row))
                    && (value <= -limit || value >= limit)
            }) {
                exn::bail!(IoError::overflow(
                    "Arrow Decimal128 value exceeds its declared precision"
                ));
            }
            FlatVector::Decimal128 {
                values,
                precision: *precision,
                scale: *scale,
                nulls,
            }
        }
        ImportedColKind::Utf8 | ImportedColKind::VariantJsonUtf8 | ImportedColKind::Binary => {
            // SAFETY: Buffers 1 (i32 offsets) and 2 (value bytes) use Arrow variable-width layout.
            unsafe { import_arrow_bytes::<i32>(array, offset, len, nulls.as_ref(), kind)? }
        }
        ImportedColKind::LargeUtf8
        | ImportedColKind::VariantJsonLargeUtf8
        | ImportedColKind::LargeBinary => {
            // SAFETY: Buffers 1 (i64 offsets) and 2 (value bytes) use Arrow variable-width layout.
            unsafe { import_arrow_bytes::<i64>(array, offset, len, nulls.as_ref(), kind)? }
        }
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
    // SAFETY: Caller guarantees `array` conforms to `schema`.
    unsafe { import_arrow_array_with_schema(&goose_schema, &kinds, array) }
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
    let offset = usize::try_from(row.offset)
        .ok()
        .filter(|i| *i < isize::MAX as usize)
        .ok_or_else(|| IoError::invalid_sql("Invalid Arrow parameter offset"))?;
    // SAFETY: The caller supplies the buffer slots and the validity bitmap for this row.
    let validity = unsafe { read_buffer_ptr(row, 0)? };
    if validity.is_null() && row.null_count == -1 {
        exn::bail!(IoError::invalid_sql(
            "Missing Arrow parameter validity bitmap"
        ));
    }
    // SAFETY: The bitmap covers the sliced row at `offset`.
    if !validity.is_null() && !unsafe { arrow_bit_is_set(validity.cast(), offset) } {
        exn::bail!(IoError::invalid_sql("Arrow parameter struct row is null"));
    }
    if usize::try_from(row.n_children).ok() != Some(kinds.len())
        || (!kinds.is_empty() && row.children.is_null())
    {
        exn::bail!(IoError::invalid_sql("Arrow parameter field count mismatch"));
    }
    for (i, kind) in kinds.iter().enumerate() {
        // SAFETY: The child pointer array contains n_children initialized slots.
        let child = unsafe { (*row.children.add(i)).as_ref() }
            .ok_or_else(|| IoError::invalid_sql("Missing Arrow parameter field"))?;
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
        if !child.dictionary.is_null()
            || child.n_children != 0
            || if matches!(kind, ImportedColKind::View { .. }) {
                child.n_buffers < 2
            } else {
                child.n_buffers != buffers
            }
            || child.length < 0
            || !(-1..=child.length).contains(&child.null_count)
        {
            exn::bail!(IoError::invalid_sql("Invalid Arrow parameter field layout"));
        }
        if buffers > 0 && child.null_count > 0 {
            // SAFETY: This non-null scalar type has a validity buffer slot.
            if unsafe { read_buffer_ptr(child, 0)? }.is_null() {
                exn::bail!(IoError::invalid_sql(
                    "Missing Arrow parameter validity bitmap"
                ));
            }
        }
    }
    // SAFETY: The caller borrows the validated struct and scalar arrays for this call.
    unsafe { import_arrow_array_with_schema(&schema, &kinds, row) }
}

unsafe fn import_arrow_array_with_schema(
    schema: &Schema,
    kinds: &[ImportedColKind],
    array: &ArrowArray,
) -> exn::Result<RowVector, IoError> {
    let num_rows = usize::try_from(array.length)
        .map_err(|_| IoError::data_corruption("ArrowArray struct batch has an invalid length"))?;
    let start = usize::try_from(array.offset)
        .ok()
        .filter(|start| {
            start
                .checked_add(num_rows)
                .is_some_and(|end| end <= isize::MAX as usize)
        })
        .ok_or_else(|| IoError::data_corruption("ArrowArray struct batch has an invalid offset"))?;
    check_null_count(array)?;
    // SAFETY: The struct validity bitmap covers its offset and logical length.
    let parent_valid = unsafe { import_validity(array, start, num_rows)? };
    if array.n_children < 0 || array.n_children as usize != kinds.len() {
        exn::bail!(IoError::data_corruption(format!(
            "ArrowArray child count {} does not match schema field count {}",
            array.n_children,
            kinds.len()
        )));
    }
    if !kinds.is_empty() && array.children.is_null() {
        exn::bail!(IoError::data_corruption(
            "ArrowArray has non-zero n_children but null children pointer"
        ));
    }
    let mut columns = Vec::with_capacity(kinds.len());
    for (i, kind) in kinds.iter().enumerate() {
        // SAFETY: `i < array.n_children` and `array.children` is non-null.
        let child_ptr = unsafe { *array.children.add(i) };
        if child_ptr.is_null() {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArray child {i} is null"
            )));
        }
        // SAFETY: `child_ptr` points to a valid child `ArrowArray`.
        let child = unsafe { &*child_ptr };
        // SAFETY: Child array buffers match the declared kind.
        let vec =
            unsafe { import_arrow_column(child, kind, start, num_rows, parent_valid.as_ref())? };
        columns.push(vec);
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
    // (`ArrowArrayStream::empty()`). SAFETY: Caller transferred ownership of a valid
    // `ArrowArrayStream` at `stream`.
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
        let batch = unsafe { import_arrow_array_with_schema(&schema, &kinds, &c_array)? };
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
