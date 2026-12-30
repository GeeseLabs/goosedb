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

use std::any::Any;
use std::collections::VecDeque;
use std::ffi::CString;
use std::os::raw::c_char;
use std::os::raw::c_int;
use std::os::raw::c_void;
use std::ptr;

use goose_ir::DataType;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;

use super::ARROW_EXTENSION_NAME_KEY;
use super::ARROW_FLAG_NULLABLE;
use super::ArrowArray;
use super::ArrowArrayStream;
use super::ArrowSchema;
use super::ERRNO_EINVAL;
use super::ERRNO_EIO;
use super::VARIANT_EXTENSION_NAME;
use super::catch_ffi_panic;
use crate::IoError;

struct SchemaPrivateData {
    _format: CString,
    _name: CString,
    _metadata: Option<Vec<u8>>,
    _children_ptrs: Vec<*mut ArrowSchema>,
    _children: Box<[ArrowSchema]>,
}

unsafe extern "C" fn release_arrow_schema(schema: *mut ArrowSchema) {
    catch_ffi_panic(
        || {
            if schema.is_null() {
                return;
            }
            // SAFETY: Caller passes a valid non-null `ArrowSchema` created by Goose.
            let s = unsafe { &mut *schema };
            if s.release.is_none() {
                return;
            }
            s.release = None;
            let priv_ptr = s.private_data as *mut SchemaPrivateData;
            s.private_data = ptr::null_mut();
            s.format = ptr::null();
            s.name = ptr::null();
            s.metadata = ptr::null();
            s.children = ptr::null_mut();
            s.n_children = 0;
            if !priv_ptr.is_null() {
                // SAFETY: `priv_ptr` was allocated via `Box::into_raw` in `build_arrow_schema`.
                drop(unsafe { Box::from_raw(priv_ptr) });
            }
        },
        |_| (),
    );
}

pub struct ArrayPrivateData {
    pub _kept_alive: Vec<Box<dyn Any>>,
    pub _buffer_ptrs: Vec<*const c_void>,
    pub _children_ptrs: Vec<*mut ArrowArray>,
    pub _children: Box<[ArrowArray]>,
}

/// # Safety
/// `array` must be null or point to a valid `ArrowArray` produced by Goose's Arrow C Data exporter.
pub unsafe extern "C" fn release_arrow_array(array: *mut ArrowArray) {
    catch_ffi_panic(
        || {
            if array.is_null() {
                return;
            }
            // SAFETY: Caller passes a valid non-null `ArrowArray` created by Goose.
            let a = unsafe { &mut *array };
            if a.release.is_none() {
                return;
            }
            a.release = None;
            let priv_ptr = a.private_data as *mut ArrayPrivateData;
            a.private_data = ptr::null_mut();
            a.buffers = ptr::null_mut();
            a.n_buffers = 0;
            a.children = ptr::null_mut();
            a.n_children = 0;
            if !priv_ptr.is_null() {
                // SAFETY: `priv_ptr` was allocated via `Box::into_raw` in `build_arrow_array`.
                drop(unsafe { Box::from_raw(priv_ptr) });
            }
        },
        |_| (),
    );
}

struct StreamPrivateData {
    schema: Schema,
    pending: VecDeque<RowVector>,
    source: Option<Box<dyn Iterator<Item = exn::Result<RowVector, IoError>> + Send>>,
    last_error: Option<CString>,
}

impl StreamPrivateData {
    fn set_error(&mut self, msg: impl Into<String>) {
        let source = self.source.take();
        catch_ffi_panic(|| drop(source), |_| ());
        self.pending.clear();
        let s = msg.into().replace('\0', " ");
        self.last_error = CString::new(s).ok();
    }
}

unsafe fn with_stream_out<T>(
    stream: *mut ArrowArrayStream,
    out: *mut T,
    body: impl FnOnce(&mut StreamPrivateData) -> exn::Result<T, IoError>,
) -> c_int {
    if stream.is_null() || out.is_null() {
        return ERRNO_EINVAL;
    }
    // SAFETY: Caller provides valid `stream` and uninitialized/empty `out` pointers.
    let st = unsafe { &mut *stream };
    if st.private_data.is_null() {
        return ERRNO_EINVAL;
    }
    // SAFETY: `private_data` is a valid `StreamPrivateData` owned by `stream`.
    let data = unsafe { &mut *(st.private_data as *mut StreamPrivateData) };
    catch_ffi_panic(
        || match body(data) {
            Ok(val) => {
                // SAFETY: Caller provides `out` allocated for one `T`.
                unsafe { ptr::write(out, val) };
                0
            }
            Err(e) => {
                let report = goose_vector::report_from_exn_frame(e.code, &e.message, e.frame());
                let json = report.to_json_with_redactor(crate::redact_uri_in_text);
                data.set_error(format!("GooseError:{json}"));
                ERRNO_EIO
            }
        },
        |message| {
            // SAFETY: The stream's private state remains valid after the callback failed.
            let data = unsafe { &mut *(st.private_data as *mut StreamPrivateData) };
            data.set_error(format!("Rust panic: {message}"));
            ERRNO_EIO
        },
    )
}

unsafe extern "C" fn stream_get_schema(
    stream: *mut ArrowArrayStream,
    out: *mut ArrowSchema,
) -> c_int {
    // SAFETY: Caller provides valid `stream` and `out` pointers per Arrow C Stream spec.
    unsafe { with_stream_out(stream, out, |data| export_arrow_schema(&data.schema)) }
}

/// # Safety
/// `stream` and `out` must be null or point to valid Arrow C Stream / `ArrowArray` structs
/// conforming to the Arrow C Stream interface.
pub unsafe extern "C" fn stream_get_next(
    stream: *mut ArrowArrayStream,
    out: *mut ArrowArray,
) -> c_int {
    // SAFETY: Caller provides valid `stream` and `out` pointers per Arrow C Stream spec.
    unsafe {
        with_stream_out(stream, out, |data| {
            if let Some(batch) = data.pending.pop_front() {
                return export_arrow_array(&batch);
            }
            let Some(batch) = data.source.as_mut().and_then(|source| source.next()) else {
                data.source = None;
                // A released empty array signals end of stream.
                return Ok(ArrowArray::empty());
            };
            let batch = batch?;
            validate_export(&batch, &data.schema)?;
            data.pending = split_arrow_batch(batch, i32::MAX as usize)?;
            let head = data
                .pending
                .pop_front()
                .expect("split retains an empty batch");
            export_arrow_array(&head)
        })
    }
}

unsafe extern "C" fn stream_get_last_error(stream: *mut ArrowArrayStream) -> *const c_char {
    catch_ffi_panic(
        || {
            if stream.is_null() {
                return ptr::null();
            }
            // SAFETY: Caller provides a valid `stream` pointer.
            let st = unsafe { &*stream };
            if st.private_data.is_null() {
                return ptr::null();
            }
            // SAFETY: `private_data` is a valid `StreamPrivateData` owned by `stream`.
            let data = unsafe { &*(st.private_data as *const StreamPrivateData) };
            data.last_error
                .as_ref()
                .map_or(ptr::null(), |cs| cs.as_ptr())
        },
        |_| ptr::null(),
    )
}

unsafe extern "C" fn stream_release(stream: *mut ArrowArrayStream) {
    catch_ffi_panic(
        || {
            if stream.is_null() {
                return;
            }
            // SAFETY: Caller provides a valid `stream` pointer.
            let st = unsafe { &mut *stream };
            if st.release.is_none() {
                return;
            }
            st.release = None;
            st.get_schema = None;
            st.get_next = None;
            st.get_last_error = None;
            let priv_ptr = st.private_data as *mut StreamPrivateData;
            st.private_data = ptr::null_mut();
            if !priv_ptr.is_null() {
                // SAFETY: `priv_ptr` was allocated via `Box::into_raw` in `export_arrow_stream`.
                drop(unsafe { Box::from_raw(priv_ptr) });
            }
        },
        |_| (),
    );
}

fn encode_arrow_metadata(pairs: &[(&str, &str)]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&(pairs.len() as i32).to_ne_bytes());
    for &(k, v) in pairs {
        buf.extend_from_slice(&(k.len() as i32).to_ne_bytes());
        buf.extend_from_slice(k.as_bytes());
        buf.extend_from_slice(&(v.len() as i32).to_ne_bytes());
        buf.extend_from_slice(v.as_bytes());
    }
    buf
}

fn datatype_to_arrow_format(dt: &DataType, large_utf8: bool) -> (String, Option<Vec<u8>>) {
    let utf8_fmt = || if large_utf8 { "U" } else { "u" }.to_owned();
    match dt {
        DataType::Boolean => ("b".to_owned(), None),
        DataType::Int32 => ("i".to_owned(), None),
        DataType::Int8 => ("c".to_owned(), None),
        DataType::Int16 => ("s".to_owned(), None),
        DataType::UInt8 => ("C".to_owned(), None),
        DataType::UInt16 => ("S".to_owned(), None),
        DataType::UInt32 => ("I".to_owned(), None),
        DataType::UInt64 => ("L".to_owned(), None),
        DataType::Binary => (if large_utf8 { "Z" } else { "z" }.to_owned(), None),
        DataType::Int64 => ("l".to_owned(), None),
        DataType::Float32 => ("f".to_owned(), None),
        DataType::Float64 => ("g".to_owned(), None),
        DataType::Date32 => ("tdD".to_owned(), None),
        DataType::TimestampMicros => ("tsu:UTC".to_owned(), None),
        DataType::Decimal(p, s) => (format!("d:{p},{s}"), None),
        DataType::Utf8 => (utf8_fmt(), None),
        DataType::Null => ("n".to_owned(), None),
        DataType::Variant => (
            utf8_fmt(),
            Some(encode_arrow_metadata(&[(
                ARROW_EXTENSION_NAME_KEY,
                VARIANT_EXTENSION_NAME,
            )])),
        ),
        _ => unreachable!("unsupported DataType: {dt:?}"),
    }
}

fn build_arrow_schema(
    format: String,
    name: String,
    metadata: Option<Vec<u8>>,
    flags: i64,
    children: Vec<ArrowSchema>,
) -> exn::Result<ArrowSchema, IoError> {
    let c_format = CString::new(format)
        .map_err(|_| IoError::data_corruption("Arrow schema format contains interior NUL"))?;
    let c_name = CString::new(name)
        .map_err(|_| IoError::data_corruption("Arrow schema field name contains interior NUL"))?;

    // Pin the private state at its final heap address before deriving any exported pointer, so
    // no later move of an owning `Box` invalidates the pointers handed to the consumer.
    let priv_ptr = Box::into_raw(Box::new(SchemaPrivateData {
        _format: c_format,
        _name: c_name,
        _metadata: metadata,
        _children_ptrs: Vec::with_capacity(children.len()),
        _children: children.into_boxed_slice(),
    }));
    // SAFETY: `priv_ptr` is a fresh, uniquely owned allocation that stays pinned until
    // `release_arrow_schema` reclaims it.
    let priv_data = unsafe { &mut *priv_ptr };
    let SchemaPrivateData {
        _format: format,
        _name: name,
        _metadata: metadata,
        _children_ptrs: children_ptrs,
        _children: children,
    } = priv_data;
    children_ptrs.extend(children.iter_mut().map(ptr::from_mut));
    let n_children = children_ptrs.len() as i64;
    Ok(ArrowSchema {
        format: format.as_ptr(),
        name: name.as_ptr(),
        metadata: metadata
            .as_ref()
            .map_or(ptr::null(), |m| m.as_ptr().cast::<c_char>()),
        flags,
        n_children,
        children: if children_ptrs.is_empty() {
            ptr::null_mut()
        } else {
            children_ptrs.as_mut_ptr()
        },
        dictionary: ptr::null_mut(),
        release: Some(release_arrow_schema),
        private_data: priv_ptr.cast::<c_void>(),
    })
}

/// Exports a Goose [`Schema`] as an Arrow C Data Interface struct schema (`+s`).
pub fn export_arrow_schema(schema: &Schema) -> exn::Result<ArrowSchema, IoError> {
    export_arrow_schema_with_large_flags(schema, &[])
}

fn export_arrow_schema_with_large_flags(
    schema: &Schema,
    large_utf8: &[bool],
) -> exn::Result<ArrowSchema, IoError> {
    let mut children = Vec::with_capacity(schema.len());
    for (idx, field) in schema.fields.iter().enumerate() {
        let is_large = large_utf8.get(idx).copied().unwrap_or(false);
        let (fmt, meta) = datatype_to_arrow_format(&field.data_type, is_large);
        let flags = if field.nullable {
            ARROW_FLAG_NULLABLE
        } else {
            0
        };
        children.push(build_arrow_schema(
            fmt,
            field.name.clone(),
            meta,
            flags,
            Vec::new(),
        )?);
    }
    build_arrow_schema("+s".to_owned(), String::new(), None, 0, children)
}

fn bitmap_to_arrow_bytes(bm: &Bitmap, len: usize) -> Vec<u8> {
    let num_bytes = len.div_ceil(8);
    let mut bytes = vec![0u8; num_bytes];
    let num_words = len.div_ceil(64);
    for w_idx in 0..num_words {
        let word = bm.get_word(w_idx).to_le_bytes();
        let base = w_idx * 8;
        let copy_len = (num_bytes - base).min(8);
        bytes[base..base + copy_len].copy_from_slice(&word[..copy_len]);
    }
    bytes
}

fn build_validity_buffer(
    nulls: Option<&Bitmap>,
    len: usize,
    kept_alive: &mut Vec<Box<dyn Any>>,
) -> (*const c_void, i64) {
    let Some(bm) = nulls else {
        return (ptr::null(), 0);
    };
    let valid_count = bm.count_ones();
    if valid_count == len {
        return (ptr::null(), 0);
    }
    let null_count = (len - valid_count) as i64;
    let bytes = bitmap_to_arrow_bytes(bm, len);
    let ptr = bytes.as_ptr() as *const c_void;
    kept_alive.push(Box::new(bytes));
    (ptr, null_count)
}

fn build_arrow_array(
    length: i64,
    null_count: i64,
    buffer_ptrs: Vec<*const c_void>,
    kept_alive: Vec<Box<dyn Any>>,
    children: Vec<ArrowArray>,
) -> ArrowArray {
    // Pin the private state at its final heap address before deriving any exported pointer, so
    // no later move of an owning `Box` invalidates the pointers handed to the consumer.
    let priv_ptr = Box::into_raw(Box::new(ArrayPrivateData {
        _kept_alive: kept_alive,
        _buffer_ptrs: buffer_ptrs,
        _children_ptrs: Vec::with_capacity(children.len()),
        _children: children.into_boxed_slice(),
    }));
    // SAFETY: `priv_ptr` is a fresh, uniquely owned allocation that stays pinned until
    // `release_arrow_array` reclaims it.
    let priv_data = unsafe { &mut *priv_ptr };
    let ArrayPrivateData {
        _buffer_ptrs: buffer_ptrs,
        _children_ptrs: children_ptrs,
        _children: children,
        ..
    } = priv_data;
    children_ptrs.extend(children.iter_mut().map(ptr::from_mut));
    ArrowArray {
        length,
        null_count,
        offset: 0,
        n_buffers: buffer_ptrs.len() as i64,
        n_children: children_ptrs.len() as i64,
        buffers: if buffer_ptrs.is_empty() {
            ptr::null_mut()
        } else {
            buffer_ptrs.as_mut_ptr()
        },
        children: if children_ptrs.is_empty() {
            ptr::null_mut()
        } else {
            children_ptrs.as_mut_ptr()
        },
        dictionary: ptr::null_mut(),
        release: Some(release_arrow_array),
        private_data: priv_ptr.cast::<c_void>(),
    }
}

fn is_null_field(schema: &Schema, idx: usize) -> bool {
    schema
        .fields
        .get(idx)
        .is_some_and(|f| f.data_type == DataType::Null)
}

fn empty_null_array(len: usize) -> ArrowArray {
    build_arrow_array(len as i64, len as i64, Vec::new(), Vec::new(), Vec::new())
}

fn export_primitive_column<T: Copy + Default + Send + Sync + 'static>(
    values: &AlignedBuffer<T>,
    nulls: Option<&Bitmap>,
    len: usize,
) -> ArrowArray {
    let mut kept_alive: Vec<Box<dyn Any>> = Vec::with_capacity(2);
    let (val_ptr, null_count) = build_validity_buffer(nulls, len, &mut kept_alive);
    // Zero-copy O(1) refcount bump on AlignedBuffer<T> (64-byte aligned).
    let cloned = values.clone();
    let data_ptr = cloned.as_slice().as_ptr() as *const c_void;
    kept_alive.push(Box::new(cloned));
    build_arrow_array(
        len as i64,
        null_count,
        vec![val_ptr, data_ptr],
        kept_alive,
        Vec::new(),
    )
}

struct JsonByteCount(usize);

impl std::fmt::Write for JsonByteCount {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0 = self.0.checked_add(s.len()).ok_or(std::fmt::Error)?;
        Ok(())
    }
}

struct JsonByteBuffer<'a>(&'a mut Vec<u8>);

impl std::fmt::Write for JsonByteBuffer<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

fn arrow_utf8_cell_bytes(flat: &FlatVector, i: usize) -> exn::Result<usize, IoError> {
    match flat {
        FlatVector::Utf8 { views, nulls, .. } if nulls.as_ref().is_none_or(|b| b.is_set(i)) => {
            Ok(views[i].len as usize)
        }
        FlatVector::Binary { views, nulls, .. } if nulls.as_ref().is_none_or(|b| b.is_set(i)) => {
            Ok(views[i].0.len as usize)
        }
        FlatVector::Variant {
            slices,
            arena,
            nulls,
        } if nulls.as_ref().is_none_or(|b| b.is_set(i)) => {
            let mut count = JsonByteCount(0);
            goose_ir::variant::json::write_variant_json_to(
                slices[i].as_variant(arena.as_slice()),
                &mut count,
            )
            .map_err(|_| IoError::overflow("Variant JSON exceeds Arrow offset capacity"))?;
            Ok(count.0)
        }
        _ => Ok(0),
    }
}

fn arrow_utf8_column_bytes(flat: &FlatVector, len: usize) -> exn::Result<usize, IoError> {
    if !flat.data_type().is_variable_width() {
        return Ok(0);
    }
    (0..len).try_fold(0usize, |total, row| {
        let bytes = arrow_utf8_cell_bytes(flat, row)?;
        Ok(total
            .checked_add(bytes)
            .ok_or_else(|| IoError::overflow("Arrow column size exceeds address space"))?)
    })
}

pub fn split_arrow_batch(
    batch: RowVector,
    byte_cap: usize,
) -> exn::Result<VecDeque<RowVector>, IoError> {
    let batch = batch.into_compact();
    let variables: Vec<_> = batch
        .columns
        .iter()
        .filter(|column| column.data_type().is_variable_width())
        .map(|column| column.to_flat())
        .collect();
    if variables.is_empty() {
        return Ok(VecDeque::from([batch]));
    }
    let mut sizes = vec![0usize; variables.len()];
    let mut row_bytes = sizes.clone();
    let mut chunks = VecDeque::new();
    let mut start = 0;
    for row in 0..batch.num_rows {
        let mut split = false;
        for (i, column) in variables.iter().enumerate() {
            let bytes = arrow_utf8_cell_bytes(column, row)?;
            if bytes > byte_cap {
                exn::bail!(IoError::overflow(
                    "One value exceeds Arrow stream UTF-8 offset limit"
                ));
            }
            row_bytes[i] = bytes;
            split |= bytes > byte_cap - sizes[i];
        }
        if split {
            chunks.push_back(batch.slice(start, row - start));
            start = row;
            sizes.fill(0);
        }
        for (total, bytes) in sizes.iter_mut().zip(&row_bytes) {
            *total += *bytes;
        }
    }
    if start == 0 {
        chunks.push_back(batch);
    } else {
        chunks.push_back(batch.slice(start, batch.num_rows - start));
    }
    Ok(chunks)
}

fn build_utf8_offsets<O: TryFrom<usize> + 'static>(
    len: usize,
    nulls: Option<&Bitmap>,
    data: &mut Vec<u8>,
    fill_bytes: &mut impl FnMut(usize, &mut Vec<u8>) -> exn::Result<(), IoError>,
    overflow_msg: &'static str,
) -> exn::Result<Vec<O>, IoError> {
    let mut offsets = Vec::with_capacity(len + 1);
    offsets.push(O::try_from(0).map_err(|_| IoError::overflow(overflow_msg))?);
    for i in 0..len {
        if nulls.is_none_or(|b| b.is_set(i)) {
            fill_bytes(i, data)?;
        }
        offsets.push(O::try_from(data.len()).map_err(|_| IoError::overflow(overflow_msg))?);
    }
    Ok(offsets)
}

fn export_utf8_buffers(
    total_bytes: usize,
    nulls: Option<&Bitmap>,
    len: usize,
    use_large: bool,
    mut fill_bytes: impl FnMut(usize, &mut Vec<u8>) -> exn::Result<(), IoError>,
) -> exn::Result<ArrowArray, IoError> {
    if !use_large && total_bytes > i32::MAX as usize {
        exn::bail!(IoError::overflow(
            "Arrow UTF-8 offsets exceed 32-bit capacity"
        ));
    }
    let mut kept_alive: Vec<Box<dyn Any>> = Vec::with_capacity(3);
    let (val_ptr, null_count) = build_validity_buffer(nulls, len, &mut kept_alive);
    let mut data = Vec::new();
    data.try_reserve_exact(total_bytes)
        .map_err(|_| IoError::overflow("Could not reserve Arrow UTF-8 data"))?;

    let off_ptr = if use_large {
        let offsets = build_utf8_offsets::<i64>(
            len,
            nulls,
            &mut data,
            &mut fill_bytes,
            "Arrow offset exceeds 64-bit capacity",
        )?;
        let ptr = offsets.as_ptr() as *const c_void;
        kept_alive.push(Box::new(offsets));
        ptr
    } else {
        let offsets = build_utf8_offsets::<i32>(
            len,
            nulls,
            &mut data,
            &mut fill_bytes,
            "Arrow offset exceeds 32-bit capacity",
        )?;
        let ptr = offsets.as_ptr() as *const c_void;
        kept_alive.push(Box::new(offsets));
        ptr
    };
    let data_ptr = data.as_ptr() as *const c_void;
    kept_alive.push(Box::new(data));
    Ok(build_arrow_array(
        len as i64,
        null_count,
        vec![val_ptr, off_ptr, data_ptr],
        kept_alive,
        Vec::new(),
    ))
}

fn export_flat_column(
    flat: &FlatVector,
    len: usize,
    total_bytes: usize,
    force_large_utf8: bool,
) -> exn::Result<ArrowArray, IoError> {
    macro_rules! export_prim {
        ($values:expr, $nulls:expr) => {
            export_primitive_column($values, $nulls.as_ref(), len)
        };
    }
    Ok(match flat {
        FlatVector::Boolean { values, nulls, .. } => {
            let mut kept_alive: Vec<Box<dyn Any>> = Vec::with_capacity(2);
            let (val_ptr, null_count) = build_validity_buffer(nulls.as_ref(), len, &mut kept_alive);
            let bool_bytes = bitmap_to_arrow_bytes(values, len);
            let data_ptr = bool_bytes.as_ptr() as *const c_void;
            kept_alive.push(Box::new(bool_bytes));
            build_arrow_array(
                len as i64,
                null_count,
                vec![val_ptr, data_ptr],
                kept_alive,
                Vec::new(),
            )
        }
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            export_prim!(values, nulls)
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            export_prim!(values, nulls)
        }
        FlatVector::Int8 { values, nulls } => export_prim!(values, nulls),
        FlatVector::Int16 { values, nulls } => export_prim!(values, nulls),
        FlatVector::UInt8 { values, nulls } => export_prim!(values, nulls),
        FlatVector::UInt16 { values, nulls } => export_prim!(values, nulls),
        FlatVector::UInt32 { values, nulls } => export_prim!(values, nulls),
        FlatVector::UInt64 { values, nulls } => export_prim!(values, nulls),
        FlatVector::Float32 { values, nulls } => export_prim!(values, nulls),
        FlatVector::Float64 { values, nulls } => export_prim!(values, nulls),
        FlatVector::Decimal128 { values, nulls, .. } => export_prim!(values, nulls),
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
            ..
        } => {
            return export_utf8_buffers(
                total_bytes,
                nulls.as_ref(),
                len,
                force_large_utf8,
                |i, out| {
                    out.extend_from_slice(views[i].as_bytes(buffers));
                    Ok(())
                },
            );
        }
        FlatVector::Binary {
            views,
            buffers,
            nulls,
        } => {
            return export_utf8_buffers(
                total_bytes,
                nulls.as_ref(),
                len,
                force_large_utf8,
                |i, out| {
                    out.extend_from_slice(views[i].0.as_bytes(buffers));
                    Ok(())
                },
            );
        }
        FlatVector::Variant {
            slices,
            arena,
            nulls,
        } => {
            return export_utf8_buffers(
                total_bytes,
                nulls.as_ref(),
                len,
                force_large_utf8,
                |i, out| {
                    goose_ir::variant::json::write_variant_json_to(
                        slices[i].as_variant(arena.as_slice()),
                        &mut JsonByteBuffer(out),
                    )
                    .map_err(|_| IoError::overflow("Could not write Arrow Variant JSON").into())
                },
            );
        }
    })
}

fn validate_export(batch: &RowVector, schema: &Schema) -> exn::Result<(), IoError> {
    batch
        .validate_schema(schema)
        .map_err(IoError::from_vector)?;
    for (field, column) in schema.fields.iter().zip(&batch.columns) {
        if !field.nullable
            && column.may_have_nulls()
            && batch.active_indices().any(|row| column.is_null(row))
        {
            exn::bail!(IoError::data_corruption(format!(
                "Null in non-nullable Arrow field '{}'",
                field.name
            )));
        }
    }
    Ok(())
}

/// Exports a Goose [`RowVector`] as an Apache Arrow C Data Interface struct [`ArrowArray`].
pub fn export_arrow_array(batch: &RowVector) -> exn::Result<ArrowArray, IoError> {
    validate_export(batch, &batch.schema)?;
    let compact = batch.compact();
    let len = compact.num_rows;
    let mut children = Vec::with_capacity(compact.columns.len());
    for (idx, col) in compact.columns.iter().enumerate() {
        if is_null_field(&compact.schema, idx) {
            children.push(empty_null_array(len));
        } else {
            let flat = col.to_flat();
            let total = arrow_utf8_column_bytes(&flat, len)?;
            children.push(export_flat_column(&flat, len, total, false)?);
        }
    }
    // Struct array has 1 buffer (null validity bitmap, null when no struct-level nulls).
    Ok(build_arrow_array(
        len as i64,
        0,
        vec![ptr::null()],
        Vec::new(),
        children,
    ))
}

/// Exports both schema and batch into a paired `(ArrowSchema, ArrowArray)`.
pub fn export_arrow_batch(batch: &RowVector) -> exn::Result<(ArrowSchema, ArrowArray), IoError> {
    validate_export(batch, &batch.schema)?;
    let compact = batch.compact();
    let len = compact.num_rows;
    let mut large_flags = vec![false; compact.columns.len()];
    let mut flats = Vec::with_capacity(compact.columns.len());
    for (idx, col) in compact.columns.iter().enumerate() {
        if is_null_field(&compact.schema, idx) {
            flats.push(None);
            continue;
        }
        let flat = col.to_flat();
        let total = arrow_utf8_column_bytes(&flat, len)?;
        large_flags[idx] = total > i32::MAX as usize;
        flats.push(Some((flat, total)));
    }
    let schema = export_arrow_schema_with_large_flags(&compact.schema, &large_flags)?;
    let mut children = Vec::with_capacity(flats.len());
    for (idx, flat_opt) in flats.iter().enumerate() {
        match flat_opt {
            Some((flat, total)) => {
                children.push(export_flat_column(flat, len, *total, large_flags[idx])?)
            }
            None => children.push(empty_null_array(len)),
        }
    }
    let array = build_arrow_array(len as i64, 0, vec![ptr::null()], Vec::new(), children);
    Ok((schema, array))
}

/// Exports a Goose [`Schema`] and sequence of [`RowVector`] batches as an [`ArrowArrayStream`].
pub fn export_arrow_stream(schema: Schema, batches: Vec<RowVector>) -> ArrowArrayStream {
    export_arrow_stream_from_iter(schema, batches.into_iter().map(Ok))
}

/// Exports a pull-based sequence of result batches. The iterator is released at the first
/// terminal error, at exhaustion, or when the consumer releases the stream.
pub fn export_arrow_stream_from_iter(
    schema: Schema,
    batches: impl Iterator<Item = exn::Result<RowVector, IoError>> + Send + 'static,
) -> ArrowArrayStream {
    let priv_data = Box::new(StreamPrivateData {
        schema,
        pending: VecDeque::new(),
        source: Some(Box::new(batches)),
        last_error: None,
    });
    ArrowArrayStream {
        get_schema: Some(stream_get_schema),
        get_next: Some(stream_get_next),
        get_last_error: Some(stream_get_last_error),
        release: Some(stream_release),
        private_data: Box::into_raw(priv_data) as *mut c_void,
    }
}
