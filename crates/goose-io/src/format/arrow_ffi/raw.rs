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

//! Single unsafe C Data and C Stream boundary for `arrow_ffi`.
//!
//! Validates untrusted C descriptors before delegating layout/buffer decoding to
//! `arrow_array::ffi::{from_ffi_and_data_type, to_ffi}` and `arrow_schema::ffi::FFI_ArrowSchema`,
//! and provides unwind-safe C Stream callbacks.

#[cfg(feature = "test-utils")]
use std::any::Any;
use std::ffi::CStr;
use std::ffi::CString;
use std::ffi::c_void;
use std::os::raw::c_char;
use std::os::raw::c_int;
use std::ptr;

use arrow_array::Array;
use arrow_array::StructArray;
use arrow_array::ffi::FFI_ArrowArray;
use arrow_array::ffi::FFI_ArrowSchema;
use arrow_array::ffi::from_ffi_and_data_type;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;

use crate::IoError;
use crate::arrow_ffi::ArrowArray;
use crate::arrow_ffi::ArrowArrayStream;
use crate::arrow_ffi::ArrowSchema;
use crate::arrow_ffi::ERRNO_EINVAL;
use crate::arrow_ffi::ERRNO_EIO;
use crate::arrow_ffi::catch_ffi_panic;

const MAX_NESTING_DEPTH: usize = 64;
const MAX_METADATA_PAIRS: i32 = 4096;

static ZERO_SENTINEL: [u64; 4] = [0; 4];

const _: () = {
    assert!(size_of::<ArrowSchema>() == size_of::<FFI_ArrowSchema>());
    assert!(align_of::<ArrowSchema>() == align_of::<FFI_ArrowSchema>());
    assert!(size_of::<ArrowArray>() == size_of::<FFI_ArrowArray>());
    assert!(align_of::<ArrowArray>() == align_of::<FFI_ArrowArray>());
};

pub(crate) fn ffi_schema_into_arrow(schema: FFI_ArrowSchema) -> ArrowSchema {
    // SAFETY: `ArrowSchema` and `FFI_ArrowSchema` are both `#[repr(C)]` implementations of the
    // Arrow C Data Interface schema struct with identical field layout, size, and alignment.
    unsafe { std::mem::transmute::<FFI_ArrowSchema, ArrowSchema>(schema) }
}

pub(crate) fn ffi_array_into_arrow(array: FFI_ArrowArray) -> ArrowArray {
    // SAFETY: `ArrowArray` and `FFI_ArrowArray` are both `#[repr(C)]` implementations of the
    // Arrow C Data Interface array struct with identical field layout, size, and alignment.
    unsafe { std::mem::transmute::<FFI_ArrowArray, ArrowArray>(array) }
}

fn ranges_overlap<A, B>(a: *const A, b: *const B) -> bool {
    let a_start = a.addr();
    let b_start = b.addr();
    let a_end = a_start.saturating_add(size_of::<A>());
    let b_end = b_start.saturating_add(size_of::<B>());
    a_start < b_end && b_start < a_end
}

/// Invokes a C `release` callback during `Drop` under unwind protection and marks the descriptor
/// released even if a foreign callback panics or neglects to clear its own `release` slot.
pub(crate) fn drop_with_release<T>(
    slot: &mut T,
    release: Option<unsafe extern "C" fn(*mut T)>,
    clear_release: impl FnOnce(&mut T),
) {
    if let Some(callback) = release {
        let raw_ptr = ptr::from_mut(slot);
        catch_ffi_panic(
            || {
                // SAFETY: `slot` is a live initialized Arrow C descriptor undergoing destruction
                // with its active `release` callback still installed per the Arrow C Data spec.
                unsafe { callback(raw_ptr) };
            },
            |_| (),
        );
        clear_release(slot);
    }
}

unsafe fn deref_descriptor<'a, T>(ptr: *const T, err: &'static str) -> exn::Result<&'a T, IoError> {
    if ptr.is_null() || !ptr.is_aligned() {
        exn::bail!(IoError::data_corruption(err));
    }
    // SAFETY: `ptr` is verified non-null and aligned for `T`, and lives for `'a`.
    Ok(unsafe { &*ptr })
}

unsafe fn ptr_table<'a, T>(table: *const T, count: i64) -> exn::Result<&'a [T], IoError> {
    let len = usize::try_from(count)
        .ok()
        .filter(|&n| {
            n.checked_mul(size_of::<T>())
                .is_some_and(|b| b <= isize::MAX as usize)
        })
        .ok_or_else(|| IoError::data_corruption("Arrow descriptor has invalid table count"))?;
    if len == 0 {
        return Ok(&[]);
    }
    if table.is_null() || !table.is_aligned() {
        exn::bail!(IoError::data_corruption(
            "Arrow descriptor has null or unaligned table pointer"
        ));
    }
    // SAFETY: `table` is non-null, aligned, and covers `len` readable entries for `'a`.
    Ok(unsafe { std::slice::from_raw_parts(table, len) })
}

unsafe fn opt_c_str<'a>(
    ptr: *const c_char,
    err: &'static str,
) -> exn::Result<Option<&'a str>, IoError> {
    if ptr.is_null() {
        return Ok(None);
    }
    // SAFETY: Caller guarantees non-null C strings in Arrow descriptors are NUL-terminated.
    let s = unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map_err(|_| IoError::data_corruption(err))?;
    Ok(Some(s))
}

unsafe fn validate_metadata_blob(meta: *const c_char) -> exn::Result<(), IoError> {
    if meta.is_null() {
        return Ok(());
    }
    let base = meta.cast::<u8>();
    let mut offset = 0usize;
    let read_i32 = |off: &mut usize| -> exn::Result<i32, IoError> {
        let next = off
            .checked_add(4)
            .filter(|&n| n <= isize::MAX as usize)
            .ok_or_else(|| IoError::data_corruption("Arrow metadata length overflow"))?;
        // SAFETY: Caller guarantees metadata is readable up to the pair count or first negative
        // len.
        let bytes = unsafe { std::slice::from_raw_parts(base.add(*off), 4) };
        *off = next;
        Ok(i32::from_ne_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    };
    let count = read_i32(&mut offset)?;
    if !(0..=MAX_METADATA_PAIRS).contains(&count) {
        exn::bail!(IoError::data_corruption(format!(
            "Invalid Arrow schema metadata pair count: {count}"
        )));
    }
    for _ in 0..count {
        for err in [
            "Negative Arrow metadata key length",
            "Negative Arrow metadata value length",
        ] {
            let raw_len = read_i32(&mut offset)?;
            let len = usize::try_from(raw_len).map_err(|_| IoError::data_corruption(err))?;
            offset = offset
                .checked_add(len)
                .filter(|&n| n <= isize::MAX as usize)
                .ok_or_else(|| IoError::data_corruption("Arrow metadata length overflow"))?;
        }
    }
    Ok(())
}

unsafe fn validate_schema_tree(raw: &ArrowSchema, depth: usize) -> exn::Result<(), IoError> {
    if depth > MAX_NESTING_DEPTH {
        exn::bail!(IoError::data_corruption(
            "Invalid or over-nested Arrow field"
        ));
    }
    if raw.is_released() && !raw.private_data.is_null() {
        exn::bail!(IoError::data_corruption("Released ArrowSchema"));
    }
    // SAFETY: Caller guarantees live NUL-terminated strings, metadata, and pointer tables.
    unsafe {
        let fmt = opt_c_str(raw.format, "Invalid Arrow field format")?
            .ok_or_else(|| IoError::data_corruption("ArrowSchema has null format pointer"))?;
        let _ = opt_c_str(raw.name, "ArrowSchema child name is not UTF-8")?;
        validate_metadata_blob(raw.metadata)?;
        if let Some(rest) = fmt.strip_prefix("d:") {
            let parts: Vec<&str> = rest.split(',').collect();
            if (parts.len() != 2 && parts.len() != 3) || (parts.len() == 3 && parts[2] != "128") {
                exn::bail!(IoError::data_corruption(format!(
                    "Invalid Arrow decimal format string '{fmt}'"
                )));
            }
        }
        let children = ptr_table(raw.children.cast_const(), raw.n_children)?;
        if fmt == "+s" {
            // Struct accepts any child count.
        } else if matches!(fmt, "+l" | "+L" | "+m") || fmt.starts_with("+w:") {
            if children.len() != 1 {
                exn::bail!(IoError::data_corruption(format!(
                    "Arrow schema format '{fmt}' requires exactly 1 child, got {}",
                    children.len()
                )));
            }
        } else if fmt.starts_with('+') {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Arrow C Data Interface format string '{fmt}'"
            )));
        } else if !children.is_empty() {
            exn::bail!(IoError::data_corruption(format!(
                "Arrow scalar format '{fmt}' cannot have children"
            )));
        }
        for &child_ptr in children {
            let child = deref_descriptor(child_ptr.cast_const(), "Missing Arrow field")?;
            if !raw.is_released() && child.is_released() {
                exn::bail!(IoError::data_corruption("Released Arrow schema child"));
            }
            validate_schema_tree(child, depth + 1)?;
        }
        if !raw.dictionary.is_null() {
            let dict = deref_descriptor(raw.dictionary.cast_const(), "Missing Arrow dictionary")?;
            if !raw.is_released() && dict.is_released() {
                exn::bail!(IoError::data_corruption("Released Arrow schema dictionary"));
            }
            validate_schema_tree(dict, depth + 1)?;
        }
    }
    Ok(())
}

pub(crate) struct ChildSchemaMeta {
    pub(crate) has_name: bool,
    pub(crate) n_children: i64,
}

pub(crate) struct ValidatedSchema {
    pub(crate) root_field: ArrowField,
    pub(crate) root_flags: i64,
    pub(crate) child_meta: Vec<ChildSchemaMeta>,
}

/// Validates an untrusted C `ArrowSchema` tree and parses it through
/// `arrow_schema::ffi::FFI_ArrowSchema`.
///
/// # Safety
/// `raw` and its referenced strings, metadata, and child/dictionary trees must remain live.
pub(crate) unsafe fn validate_and_parse_schema(
    raw: &ArrowSchema,
) -> exn::Result<ValidatedSchema, IoError> {
    // SAFETY: Caller guarantees `raw` is live for the duration of validation and parsing.
    unsafe {
        validate_schema_tree(raw, 0)?;
        let root_fmt = opt_c_str(raw.format, "Invalid Arrow field format")?
            .ok_or_else(|| IoError::data_corruption("ArrowSchema has null format pointer"))?;
        if root_fmt != "+s" {
            exn::bail!(IoError::data_corruption(format!(
                "Expected Arrow struct schema '+s', got '{root_fmt}'"
            )));
        }
        let children = ptr_table(raw.children.cast_const(), raw.n_children)?;
        let mut child_meta = Vec::with_capacity(children.len());
        for &child_ptr in children {
            let child = deref_descriptor(child_ptr.cast_const(), "Missing Arrow field")?;
            child_meta.push(ChildSchemaMeta {
                has_name: !child.name.is_null(),
                n_children: child.n_children,
            });
        }
        let ffi_ref = &*ptr::from_ref(raw).cast::<FFI_ArrowSchema>();
        let root_field = ArrowField::try_from(ffi_ref)
            .map_err(|e| IoError::data_corruption(format!("Invalid Arrow schema: {e}")))?;
        Ok(ValidatedSchema {
            root_field,
            root_flags: raw.flags,
            child_meta,
        })
    }
}

/// Shallow non-owning wrapper built from a validated borrowed [`ArrowArray`] tree so
/// `arrow_array::ffi::from_ffi_and_data_type` can decode borrowed C descriptors without calling
/// the producer's `release` callback.
struct BorrowedArrayShell {
    buffers: Box<[*const c_void]>,
    children_ptrs: Box<[*mut ArrowArray]>,
    _children: Box<[ArrowArray]>,
    _dictionary: Option<Box<ArrowArray>>,
}

unsafe extern "C" fn release_borrowed_shell(array: *mut ArrowArray) {
    if array.is_null() || !array.is_aligned() {
        return;
    }
    // SAFETY: Exclusively installed on shallow wrappers allocated in `build_borrowed_shell`.
    unsafe {
        let a = &mut *array;
        if a.release.take().is_some() {
            let data = a.private_data.cast::<BorrowedArrayShell>();
            ptr::write(a, ArrowArray::empty());
            if !data.is_null() {
                drop(Box::from_raw(data));
            }
        }
    }
}

fn fixed_elem_byte_width(dt: &ArrowDataType) -> Option<usize> {
    match dt {
        ArrowDataType::Int8 | ArrowDataType::UInt8 => Some(1),
        ArrowDataType::Int16 | ArrowDataType::UInt16 | ArrowDataType::Float16 => Some(2),
        ArrowDataType::Int32
        | ArrowDataType::UInt32
        | ArrowDataType::Float32
        | ArrowDataType::Date32
        | ArrowDataType::Time32(_) => Some(4),
        ArrowDataType::Int64
        | ArrowDataType::UInt64
        | ArrowDataType::Float64
        | ArrowDataType::Date64
        | ArrowDataType::Time64(_)
        | ArrowDataType::Duration(_)
        | ArrowDataType::Timestamp(_, _) => Some(8),
        ArrowDataType::Decimal128(_, _) => Some(16),
        ArrowDataType::FixedSizeBinary(w) => usize::try_from(*w).ok(),
        _ => None,
    }
}

fn check_extent_bytes(end: usize, width: usize) -> exn::Result<usize, IoError> {
    end.checked_mul(width)
        .filter(|&b| b <= isize::MAX as usize)
        .ok_or_else(|| IoError::data_corruption("Arrow buffer extent overflow").into())
}

unsafe fn validate_offsets_i32(
    buf_ptr: *const c_void,
    offset: usize,
    len: usize,
    max_bound: Option<usize>,
) -> exn::Result<usize, IoError> {
    let count = offset
        .checked_add(len)
        .and_then(|n| n.checked_add(1))
        .ok_or_else(|| IoError::data_corruption("Arrow offset count overflow"))?;
    check_extent_bytes(count, size_of::<i32>())?;
    if len == 0 && offset == 0 {
        return Ok(0);
    }
    if buf_ptr.is_null() {
        exn::bail!(IoError::data_corruption("ArrowArray offset buffer is null"));
    }
    let ptr = buf_ptr.cast::<i32>();
    // SAFETY: Caller guarantees non-null offset buffer covers `offset + len + 1` i32 elements.
    let mut prev = unsafe { ptr.add(offset).read_unaligned() };
    if prev < 0 {
        exn::bail!(IoError::data_corruption("Negative Arrow offset"));
    }
    for i in (offset + 1)..count {
        // SAFETY: `i < count` stays within the validated offset buffer.
        let cur = unsafe { ptr.add(i).read_unaligned() };
        if cur < prev {
            exn::bail!(IoError::data_corruption("Decreasing Arrow offset"));
        }
        prev = cur;
    }
    let last = usize::try_from(prev)
        .ok()
        .filter(|&n| n <= isize::MAX as usize)
        .ok_or_else(|| IoError::data_corruption("Arrow offset exceeds address space"))?;
    if let Some(bound) = max_bound
        && last > bound
    {
        exn::bail!(IoError::data_corruption(
            "Arrow nested offset exceeds child length"
        ));
    }
    Ok(last)
}

unsafe fn validate_offsets_i64(
    buf_ptr: *const c_void,
    offset: usize,
    len: usize,
    max_bound: Option<usize>,
) -> exn::Result<usize, IoError> {
    let count = offset
        .checked_add(len)
        .and_then(|n| n.checked_add(1))
        .ok_or_else(|| IoError::data_corruption("Arrow offset count overflow"))?;
    check_extent_bytes(count, size_of::<i64>())?;
    if len == 0 && offset == 0 {
        return Ok(0);
    }
    if buf_ptr.is_null() {
        exn::bail!(IoError::data_corruption("ArrowArray offset buffer is null"));
    }
    let ptr = buf_ptr.cast::<i64>();
    // SAFETY: Caller guarantees non-null offset buffer covers `offset + len + 1` i64 elements.
    let mut prev = unsafe { ptr.add(offset).read_unaligned() };
    if prev < 0 {
        exn::bail!(IoError::data_corruption("Negative Arrow offset"));
    }
    for i in (offset + 1)..count {
        // SAFETY: `i < count` stays within the validated offset buffer.
        let cur = unsafe { ptr.add(i).read_unaligned() };
        if cur < prev {
            exn::bail!(IoError::data_corruption("Decreasing Arrow offset"));
        }
        prev = cur;
    }
    let last = usize::try_from(prev)
        .ok()
        .filter(|&n| n <= isize::MAX as usize)
        .ok_or_else(|| IoError::data_corruption("Arrow offset exceeds address space"))?;
    if let Some(bound) = max_bound
        && last > bound
    {
        exn::bail!(IoError::data_corruption(
            "Arrow nested offset exceeds child length"
        ));
    }
    Ok(last)
}

unsafe fn validate_and_shell_array(
    raw: &ArrowArray,
    dt: &ArrowDataType,
    is_root: bool,
    depth: usize,
) -> exn::Result<ArrowArray, IoError> {
    if depth > MAX_NESTING_DEPTH {
        exn::bail!(IoError::data_corruption(
            "Invalid or over-nested Arrow array"
        ));
    }
    if raw.is_released()
        && (!raw.private_data.is_null()
            || (is_root && raw.buffers.is_null() && raw.children.is_null()))
    {
        exn::bail!(IoError::data_corruption("Released ArrowArray"));
    }
    let len = usize::try_from(raw.length)
        .map_err(|_| IoError::data_corruption("ArrowArray has an invalid length"))?;
    let offset = usize::try_from(raw.offset)
        .ok()
        .filter(|start| {
            start
                .checked_add(len)
                .is_some_and(|end| end <= isize::MAX as usize)
        })
        .ok_or_else(|| IoError::data_corruption("ArrowArray has an invalid offset"))?;
    let end = offset + len;
    if !(-1..=raw.length).contains(&raw.null_count) {
        exn::bail!(IoError::data_corruption(format!(
            "ArrowArray null_count {} is outside -1..={}",
            raw.null_count, raw.length
        )));
    }
    // SAFETY: Caller guarantees live pointer tables for `n_children` / `n_buffers`.
    let (raw_children, raw_buffers) = unsafe {
        (
            ptr_table(raw.children.cast_const(), raw.n_children)?,
            ptr_table(raw.buffers.cast_const(), raw.n_buffers)?,
        )
    };
    let is_dict = matches!(dt, ArrowDataType::Dictionary(_, _));
    if !is_dict && !raw.dictionary.is_null() {
        exn::bail!(IoError::data_corruption(
            "Unexpected dictionary on non-dictionary ArrowArray"
        ));
    }

    let check_validity = |buffers: &[*const c_void]| -> exn::Result<*const c_void, IoError> {
        if raw.null_count == 0 {
            return Ok(ptr::null());
        }
        let Some(&val_ptr) = buffers.first() else {
            exn::bail!(IoError::data_corruption(
                "ArrowArray missing required validity buffer"
            ));
        };
        if val_ptr.is_null() && raw.null_count > 0 {
            exn::bail!(IoError::data_corruption(
                "ArrowArray reports nulls without a validity bitmap"
            ));
        }
        Ok(val_ptr)
    };

    let zero_ptr = ZERO_SENTINEL.as_ptr().cast::<c_void>();
    let mut norm_buffers: Vec<*const c_void>;
    let mut children: Vec<ArrowArray> = Vec::new();
    let mut dictionary: Option<Box<ArrowArray>> = None;
    // Normalize `null_count` to `-1` whenever a non-null validity bitmap is active so `from_ffi`
    // recomputes the exact count matching the bitmap.
    let mut norm_null_count = if raw.null_count == 0 { 0 } else { -1 };

    let effective_dt = match dt {
        ArrowDataType::Dictionary(key_dt, value_dt) => {
            if !raw_children.is_empty() {
                exn::bail!(IoError::data_corruption(
                    "Arrow dictionary array must have no children"
                ));
            }
            // SAFETY: Validated non-null aligned dictionary descriptor shares caller lifetime.
            let dict_raw = unsafe {
                let d = deref_descriptor(raw.dictionary.cast_const(), "Missing Arrow dictionary")?;
                if !raw.is_released() && d.is_released() {
                    exn::bail!(IoError::data_corruption("Released Arrow array dictionary"));
                }
                d
            };
            let dict_shell =
                // SAFETY: `dict_raw` shares caller lifetime.
                unsafe { validate_and_shell_array(dict_raw, value_dt, false, depth + 1)? };
            dictionary = Some(Box::new(dict_shell));
            key_dt.as_ref()
        }
        other => other,
    };

    match effective_dt {
        ArrowDataType::Null => {
            norm_buffers = Vec::new();
            norm_null_count = raw.length;
        }
        ArrowDataType::Boolean => {
            if raw_buffers.len() < 2 {
                exn::bail!(IoError::data_corruption(
                    "ArrowArray boolean missing required buffers"
                ));
            }
            let val_ptr = check_validity(raw_buffers)?;
            let data_ptr = raw_buffers[1];
            if len > 0 && data_ptr.is_null() {
                exn::bail!(IoError::data_corruption(
                    "ArrowArray boolean data buffer is null"
                ));
            }
            norm_buffers = vec![
                val_ptr,
                if len == 0 && offset == 0 && data_ptr.is_null() {
                    zero_ptr
                } else {
                    data_ptr
                },
            ];
        }
        dt if fixed_elem_byte_width(dt).is_some() => {
            let width = fixed_elem_byte_width(dt).expect("checked Some");
            if raw_buffers.len() < 2 {
                exn::bail!(IoError::data_corruption(
                    "ArrowArray primitive missing required buffers"
                ));
            }
            check_extent_bytes(end, width)?;
            let val_ptr = check_validity(raw_buffers)?;
            let data_ptr = raw_buffers[1];
            if len > 0 && width > 0 && data_ptr.is_null() {
                exn::bail!(IoError::data_corruption("ArrowArray data buffer is null"));
            }
            norm_buffers = vec![
                val_ptr,
                if (len == 0 && offset == 0 || width == 0) && data_ptr.is_null() {
                    zero_ptr
                } else {
                    data_ptr
                },
            ];
        }
        ArrowDataType::Utf8 | ArrowDataType::Binary => {
            if raw_buffers.len() < 3 {
                exn::bail!(IoError::data_corruption(
                    "ArrowArray variable-width column missing required buffers"
                ));
            }
            let val_ptr = check_validity(raw_buffers)?;
            // SAFETY: Caller guarantees offset buffer covers `offset + len + 1` elements.
            let last = unsafe { validate_offsets_i32(raw_buffers[1], offset, len, None)? };
            if last > 0 && raw_buffers[2].is_null() {
                exn::bail!(IoError::data_corruption(
                    "ArrowArray variable-width data buffer is null"
                ));
            }
            let off_ptr = if len == 0 && offset == 0 && raw_buffers[1].is_null() {
                zero_ptr
            } else {
                raw_buffers[1]
            };
            norm_buffers = vec![val_ptr, off_ptr, raw_buffers[2]];
        }
        ArrowDataType::LargeUtf8 | ArrowDataType::LargeBinary => {
            if raw_buffers.len() < 3 {
                exn::bail!(IoError::data_corruption(
                    "ArrowArray large variable-width column missing required buffers"
                ));
            }
            let val_ptr = check_validity(raw_buffers)?;
            // SAFETY: Caller guarantees offset buffer covers `offset + len + 1` elements.
            let last = unsafe { validate_offsets_i64(raw_buffers[1], offset, len, None)? };
            if last > 0 && raw_buffers[2].is_null() {
                exn::bail!(IoError::data_corruption(
                    "ArrowArray variable-width data buffer is null"
                ));
            }
            let off_ptr = if len == 0 && offset == 0 && raw_buffers[1].is_null() {
                zero_ptr
            } else {
                raw_buffers[1]
            };
            norm_buffers = vec![val_ptr, off_ptr, raw_buffers[2]];
        }
        ArrowDataType::Utf8View | ArrowDataType::BinaryView => {
            if raw_buffers.len() < 2 || raw_buffers.len() > i32::MAX as usize + 3 {
                exn::bail!(IoError::data_corruption(
                    "ArrowArray byte-view has invalid buffer count"
                ));
            }
            check_extent_bytes(end, 16)?;
            let val_ptr = check_validity(raw_buffers)?;
            if len == 0 && offset == 0 {
                norm_buffers = vec![ptr::null(), zero_ptr, zero_ptr];
            } else {
                if raw_buffers[1].is_null() {
                    exn::bail!(IoError::data_corruption(
                        "ArrowArray byte-view views buffer is null"
                    ));
                }
                if raw_buffers.len() == 2 {
                    // Producers with all-inline views (<= 12 bytes) may omit the empty
                    // variadic-buffer-sizes trailing buffer; synthesize an empty sizes slot
                    // (0 variadic buffers) so `from_ffi` validates every active view is inline.
                    norm_buffers = vec![val_ptr, raw_buffers[1], zero_ptr];
                } else {
                    let variadic_count = raw_buffers.len() - 3;
                    if variadic_count > 0 {
                        let sizes_ptr = raw_buffers[raw_buffers.len() - 1];
                        if sizes_ptr.is_null() {
                            exn::bail!(IoError::data_corruption(
                                "ArrowArray byte-view variadic sizes buffer is null"
                            ));
                        }
                        check_extent_bytes(variadic_count, size_of::<i64>())?;
                        let sizes = sizes_ptr.cast::<i64>();
                        for k in 0..variadic_count {
                            // SAFETY: Caller guarantees sizes buffer holds `variadic_count` i64s.
                            let sz = unsafe { sizes.add(k).read_unaligned() };
                            if sz < 0
                                || usize::try_from(sz)
                                    .ok()
                                    .is_none_or(|n| n > isize::MAX as usize)
                            {
                                exn::bail!(IoError::data_corruption(
                                    "ArrowArray byte-view has invalid variadic buffer size"
                                ));
                            }
                            if sz > 0 && raw_buffers[2 + k].is_null() {
                                exn::bail!(IoError::data_corruption(
                                    "ArrowArray byte-view data buffer is null"
                                ));
                            }
                        }
                    }
                    norm_buffers = raw_buffers.to_vec();
                    norm_buffers[0] = val_ptr;
                }
            }
        }
        ArrowDataType::Struct(fields) => {
            if raw_children.len() != fields.len() {
                exn::bail!(IoError::data_corruption(format!(
                    "ArrowArray child count {} does not match schema field count {}",
                    raw_children.len(),
                    fields.len()
                )));
            }
            if raw_buffers.is_empty() && raw.null_count != 0 {
                exn::bail!(IoError::data_corruption(
                    "ArrowArray struct missing required validity buffer"
                ));
            }
            let val_ptr = if raw_buffers.is_empty() {
                ptr::null()
            } else {
                check_validity(raw_buffers)?
            };
            norm_buffers = vec![val_ptr];
            children.reserve(fields.len());
            for (&child_ptr, field) in raw_children.iter().zip(fields.iter()) {
                // SAFETY: Validated non-null aligned child descriptor shares caller lifetime.
                let child_raw = unsafe {
                    let c = deref_descriptor(child_ptr.cast_const(), "Missing Arrow array child")?;
                    if !raw.is_released() && c.is_released() {
                        exn::bail!(IoError::data_corruption("Released Arrow array child"));
                    }
                    c
                };
                let child_len = usize::try_from(child_raw.length)
                    .map_err(|_| IoError::data_corruption("ArrowArray child has invalid length"))?;
                if end > child_len {
                    exn::bail!(IoError::data_corruption(
                        "ArrowArray child does not cover the struct slice"
                    ));
                }
                // SAFETY: `child_raw` shares caller lifetime.
                children.push(unsafe {
                    validate_and_shell_array(child_raw, field.data_type(), false, depth + 1)?
                });
            }
        }
        ArrowDataType::List(item) | ArrowDataType::Map(item, _) => {
            if raw_buffers.len() < 2 || raw_children.len() != 1 {
                exn::bail!(IoError::data_corruption(
                    "Invalid Arrow list/map array layout"
                ));
            }
            let val_ptr = check_validity(raw_buffers)?;
            // SAFETY: Validated non-null aligned child descriptor shares caller lifetime.
            let child_raw = unsafe {
                let c = deref_descriptor(raw_children[0].cast_const(), "Missing Arrow list child")?;
                if !raw.is_released() && c.is_released() {
                    exn::bail!(IoError::data_corruption("Released Arrow array child"));
                }
                c
            };
            let child_len = usize::try_from(child_raw.length)
                .map_err(|_| IoError::data_corruption("ArrowArray child has invalid length"))?;
            // SAFETY: Caller guarantees offset buffer covers `offset + len + 1` elements.
            unsafe { validate_offsets_i32(raw_buffers[1], offset, len, Some(child_len))? };
            // SAFETY: `child_raw` shares caller lifetime.
            children.push(unsafe {
                validate_and_shell_array(child_raw, item.data_type(), false, depth + 1)?
            });
            let off_ptr = if len == 0 && offset == 0 && raw_buffers[1].is_null() {
                zero_ptr
            } else {
                raw_buffers[1]
            };
            norm_buffers = vec![val_ptr, off_ptr];
        }
        ArrowDataType::LargeList(item) => {
            if raw_buffers.len() < 2 || raw_children.len() != 1 {
                exn::bail!(IoError::data_corruption(
                    "Invalid Arrow large-list array layout"
                ));
            }
            let val_ptr = check_validity(raw_buffers)?;
            // SAFETY: Validated non-null aligned child descriptor shares caller lifetime.
            let child_raw = unsafe {
                let c = deref_descriptor(raw_children[0].cast_const(), "Missing Arrow list child")?;
                if !raw.is_released() && c.is_released() {
                    exn::bail!(IoError::data_corruption("Released Arrow array child"));
                }
                c
            };
            let child_len = usize::try_from(child_raw.length)
                .map_err(|_| IoError::data_corruption("ArrowArray child has invalid length"))?;
            // SAFETY: Caller guarantees offset buffer covers `offset + len + 1` elements.
            unsafe { validate_offsets_i64(raw_buffers[1], offset, len, Some(child_len))? };
            // SAFETY: `child_raw` shares caller lifetime.
            children.push(unsafe {
                validate_and_shell_array(child_raw, item.data_type(), false, depth + 1)?
            });
            let off_ptr = if len == 0 && offset == 0 && raw_buffers[1].is_null() {
                zero_ptr
            } else {
                raw_buffers[1]
            };
            norm_buffers = vec![val_ptr, off_ptr];
        }
        ArrowDataType::FixedSizeList(item, size) => {
            let elem_count = usize::try_from(*size)
                .map_err(|_| IoError::data_corruption("Invalid Arrow FixedSizeList width"))?;
            if raw_buffers.is_empty() || raw_children.len() != 1 {
                exn::bail!(IoError::data_corruption(
                    "Invalid Arrow fixed-size list array layout"
                ));
            }
            let val_ptr = check_validity(raw_buffers)?;
            let needed = check_extent_bytes(end, elem_count)?;
            // SAFETY: Validated non-null aligned child descriptor shares caller lifetime.
            let child_raw = unsafe {
                let c = deref_descriptor(raw_children[0].cast_const(), "Missing Arrow list child")?;
                if !raw.is_released() && c.is_released() {
                    exn::bail!(IoError::data_corruption("Released Arrow array child"));
                }
                c
            };
            let child_len = usize::try_from(child_raw.length)
                .map_err(|_| IoError::data_corruption("ArrowArray child has invalid length"))?;
            if needed > child_len {
                exn::bail!(IoError::data_corruption(
                    "Arrow FixedSizeList exceeds child length"
                ));
            }
            // SAFETY: `child_raw` shares caller lifetime.
            children.push(unsafe {
                validate_and_shell_array(child_raw, item.data_type(), false, depth + 1)?
            });
            norm_buffers = vec![val_ptr];
        }
        other => exn::bail!(IoError::data_corruption(format!(
            "Unsupported Arrow array type {other}"
        ))),
    }

    let mut boxed_children = children.into_boxed_slice();
    let children_ptrs: Box<[*mut ArrowArray]> =
        boxed_children.iter_mut().map(ptr::from_mut).collect();
    let dict_ptr = dictionary
        .as_deref_mut()
        .map_or(ptr::null_mut(), ptr::from_mut);
    let mut shell = Box::new(BorrowedArrayShell {
        buffers: norm_buffers.into_boxed_slice(),
        children_ptrs,
        _children: boxed_children,
        _dictionary: dictionary,
    });
    let n_buffers = shell.buffers.len() as i64;
    let buffers_ptr = if shell.buffers.is_empty() {
        ptr::null_mut()
    } else {
        shell.buffers.as_mut_ptr()
    };
    let n_children = shell.children_ptrs.len() as i64;
    let children_ptr = if shell.children_ptrs.is_empty() {
        ptr::null_mut()
    } else {
        shell.children_ptrs.as_mut_ptr()
    };
    Ok(ArrowArray {
        length: raw.length,
        null_count: norm_null_count,
        offset: raw.offset,
        n_buffers,
        n_children,
        buffers: buffers_ptr,
        children: children_ptr,
        dictionary: dict_ptr,
        release: Some(release_borrowed_shell),
        private_data: Box::into_raw(shell).cast(),
    })
}

/// Validates and imports a borrowed struct [`ArrowArray`] through
/// `arrow_array::ffi::from_ffi_and_data_type`.
///
/// # Safety
/// `raw` and its backing buffers must remain live until the returned [`StructArray`] is dropped.
pub(crate) unsafe fn import_borrowed_struct_array(
    raw: &ArrowArray,
    struct_type: &ArrowDataType,
) -> exn::Result<StructArray, IoError> {
    // SAFETY: Caller guarantees `raw` and its referenced buffers remain live for this call.
    let shell = unsafe { validate_and_shell_array(raw, struct_type, true, 0)? };
    // SAFETY: `ArrowArray` and `FFI_ArrowArray` have identical `#[repr(C)]` ABI layout.
    let ffi_array = unsafe { std::mem::transmute::<ArrowArray, FFI_ArrowArray>(shell) };
    // SAFETY: `validate_and_shell_array` verified every pointer, count, alignment, and extent.
    let data = unsafe { from_ffi_and_data_type(ffi_array, struct_type.clone()) }
        .map_err(|e| IoError::data_corruption(format!("Invalid Arrow array: {e}")))?;
    let struct_array = StructArray::from(data);
    for col in struct_array.columns() {
        col.to_data()
            .validate_full()
            .map_err(|e| IoError::data_corruption(format!("Invalid Arrow column data: {e}")))?;
    }
    Ok(struct_array)
}

/// Enforces the stricter parameter-row invariants before importing via
/// `import_borrowed_struct_array`.
///
/// # Safety
/// `row` must be a live borrowed 1-row struct array descriptor.
pub(crate) unsafe fn validate_parameter_row_array(
    row: &ArrowArray,
    struct_type: &ArrowDataType,
) -> exn::Result<(), IoError> {
    let ArrowDataType::Struct(fields) = struct_type else {
        exn::bail!(IoError::invalid_sql("Expected Arrow parameter struct"));
    };
    if usize::try_from(row.n_children).ok() != Some(fields.len())
        || (!fields.is_empty() && row.children.is_null())
    {
        exn::bail!(IoError::invalid_sql("Arrow parameter field count mismatch"));
    }
    // SAFETY: Caller guarantees `row` has live `buffers` and `children` tables.
    unsafe {
        let buffers = ptr_table(row.buffers.cast_const(), row.n_buffers)
            .map_err(|_| IoError::invalid_sql("Invalid Arrow parameter buffer table"))?;
        let val_ptr = buffers.first().copied().unwrap_or(ptr::null());
        if val_ptr.is_null() && row.null_count == -1 {
            exn::bail!(IoError::invalid_sql(
                "Missing Arrow parameter validity bitmap"
            ));
        }
        if !val_ptr.is_null() {
            let bit = usize::try_from(row.offset)
                .map_err(|_| IoError::invalid_sql("Invalid Arrow parameter offset"))?;
            let byte = *val_ptr.cast::<u8>().add(bit / 8);
            if (byte & (1 << (bit % 8))) == 0 {
                exn::bail!(IoError::invalid_sql("Arrow parameter struct row is null"));
            }
        }
        let children = ptr_table(row.children.cast_const(), row.n_children)
            .map_err(|_| IoError::invalid_sql("Invalid Arrow parameter child table"))?;
        for (&child_ptr, field) in children.iter().zip(fields.iter()) {
            let child =
                deref_descriptor(child_ptr.cast_const(), "Invalid Arrow parameter field")
                    .map_err(|_| IoError::invalid_sql("Invalid Arrow parameter field layout"))?;
            let expected_buffers: i64 = match field.data_type() {
                ArrowDataType::Null => 0,
                ArrowDataType::Utf8
                | ArrowDataType::LargeUtf8
                | ArrowDataType::Binary
                | ArrowDataType::LargeBinary => 3,
                _ => 2,
            };
            let is_view = matches!(
                field.data_type(),
                ArrowDataType::Utf8View | ArrowDataType::BinaryView
            );
            if !child.dictionary.is_null()
                || child.n_children != 0
                || if is_view {
                    child.n_buffers < 2
                } else {
                    child.n_buffers != expected_buffers
                }
            {
                exn::bail!(IoError::invalid_sql("Invalid Arrow parameter field layout"));
            }
            if expected_buffers > 0 && child.null_count > 0 {
                let cbufs = ptr_table(child.buffers.cast_const(), child.n_buffers)
                    .map_err(|_| IoError::invalid_sql("Invalid Arrow parameter field layout"))?;
                if cbufs.first().copied().unwrap_or(ptr::null()).is_null() {
                    exn::bail!(IoError::invalid_sql(
                        "Missing Arrow parameter validity bitmap"
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Exclusive owning reader over a caller-supplied [`ArrowArrayStream`].
/// Always releases the stream on drop, including on early errors or panics.
pub(crate) struct ArrowStreamReader {
    stream: ArrowArrayStream,
}

impl ArrowStreamReader {
    /// Transfers exclusive ownership of `stream` into an RAII reader, clearing the caller's slot
    /// immediately so double-release is impossible.
    ///
    /// # Safety
    /// When non-null and aligned, `stream` must point to a live [`ArrowArrayStream`] whose
    /// ownership is transferred to this reader under the Arrow C Stream contract.
    pub(crate) unsafe fn take(stream: *mut ArrowArrayStream) -> exn::Result<Self, IoError> {
        if stream.is_null() {
            exn::bail!(IoError::invalid_sql("ArrowArrayStream pointer is null"));
        }
        if !stream.is_aligned() {
            exn::bail!(IoError::data_corruption(
                "ArrowArrayStream pointer is unaligned"
            ));
        }
        // SAFETY: `stream` is non-null, aligned, and exclusively owned by this call.
        let taken = unsafe { ptr::replace(stream, ArrowArrayStream::empty()) };
        if taken.is_released() {
            exn::bail!(IoError::invalid_sql("ArrowArrayStream is already released"));
        }
        Ok(Self { stream: taken })
    }

    fn last_error(&mut self, rc: c_int) -> String {
        let Some(get_last_error) = self.stream.get_last_error else {
            return format!("errno={rc}");
        };
        let raw = ptr::from_mut(&mut self.stream);
        // SAFETY: `self.stream` is live and unreleased for the duration of this call.
        let msg_ptr = unsafe { get_last_error(raw) };
        if msg_ptr.is_null() {
            return format!("errno={rc}");
        }
        // SAFETY: Non-null return from `get_last_error` is a NUL-terminated C string valid until
        // the next stream call or stream release.
        unsafe { CStr::from_ptr(msg_ptr) }
            .to_string_lossy()
            .into_owned()
    }

    pub(crate) fn schema(
        &mut self,
        slot: &mut ArrowSchema,
    ) -> exn::Result<ValidatedSchema, IoError> {
        let get_schema = self
            .stream
            .get_schema
            .ok_or_else(|| IoError::data_corruption("ArrowArrayStream has null get_schema"))?;
        let raw = ptr::from_mut(&mut self.stream);
        // SAFETY: `self.stream` is live and `slot` is an empty caller-allocated output struct.
        let rc = unsafe { get_schema(raw, ptr::from_mut(slot)) };
        if rc != 0 {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArrayStream::get_schema failed: {}",
                self.last_error(rc)
            )));
        }
        // SAFETY: `slot` was populated by `get_schema` and remains live until dropped by caller.
        unsafe { validate_and_parse_schema(slot) }
    }

    pub(crate) fn next_batch(
        &mut self,
        slot: &mut ArrowArray,
        struct_type: &ArrowDataType,
    ) -> exn::Result<Option<StructArray>, IoError> {
        let get_next = self
            .stream
            .get_next
            .ok_or_else(|| IoError::data_corruption("ArrowArrayStream has null get_next"))?;
        let raw = ptr::from_mut(&mut self.stream);
        // SAFETY: `self.stream` is live and `slot` is an empty caller-allocated output struct.
        let rc = unsafe { get_next(raw, ptr::from_mut(slot)) };
        if rc != 0 {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArrayStream::get_next failed: {}",
                self.last_error(rc)
            )));
        }
        if slot.is_released() {
            return Ok(None);
        }
        // SAFETY: `slot` was populated by `get_next` and remains live until dropped by caller.
        unsafe { import_borrowed_struct_array(slot, struct_type).map(Some) }
    }
}

/// Test-only descriptor payload used by FFI safety tests to exercise idempotent and unwind-safe
/// `release` handling on synthetic `ArrowArray` instances.
#[cfg(feature = "test-utils")]
pub struct PrivateData<T, Payload, Buffers> {
    pub _kept_alive: Payload,
    pub _buffer_ptrs: Buffers,
    pub _children_ptrs: Vec<*mut T>,
    pub _children: Box<[T]>,
}

#[cfg(feature = "test-utils")]
pub type ArrayPrivateData = PrivateData<ArrowArray, Vec<Box<dyn Any>>, Vec<*const c_void>>;

unsafe fn release_owned_slot<T: Default, D>(
    slot: *mut T,
    detach: impl FnOnce(&mut T) -> Option<*mut D>,
) {
    if slot.is_null() || !slot.is_aligned() {
        return;
    }
    catch_ffi_panic(
        || {
            // SAFETY: Non-null, aligned `slot` is exclusively owned by this release call.
            unsafe {
                let slot_ref = &mut *slot;
                if let Some(data) = detach(slot_ref) {
                    ptr::write(slot_ref, T::default());
                    if !data.is_null() && data.is_aligned() {
                        drop(Box::from_raw(data));
                    }
                }
            }
        },
        |_| (),
    );
}

#[cfg(feature = "test-utils")]
pub(crate) unsafe fn release_exported_array(array: *mut ArrowArray) {
    // SAFETY: Caller guarantees `array` carries a matching `Box<ArrayPrivateData>` when unreleased.
    unsafe {
        release_owned_slot(array, |a| {
            a.release
                .take()
                .map(|_| a.private_data.cast::<ArrayPrivateData>())
        });
    }
}

/// Safe pull-stream implementation backing an exported [`ArrowArrayStream`].
pub(crate) trait ExportedStreamSource: Send {
    fn export_schema(&mut self) -> exn::Result<ArrowSchema, IoError>;
    fn export_next(&mut self) -> exn::Result<ArrowArray, IoError>;
    fn clear_on_error(&mut self);
}

struct RawStreamState {
    source: Box<dyn ExportedStreamSource>,
    last_error: Option<CString>,
}

impl RawStreamState {
    fn set_error(&mut self, msg: String) {
        catch_ffi_panic(|| self.source.clear_on_error(), |_| ());
        let sanitized = msg.replace('\0', " ");
        self.last_error = CString::new(sanitized).ok();
    }
}

fn format_stream_io_error(e: exn::Exn<IoError>) -> (c_int, String) {
    let report = goose_vector::report_from_exn_frame(e.code, &e.message, e.frame());
    let json = report.to_json_with_redactor(crate::redact_uri_in_text);
    (ERRNO_EIO, format!("GooseError:{json}"))
}

unsafe fn with_raw_stream_out<T>(
    stream: *mut ArrowArrayStream,
    out: *mut T,
    body: impl FnOnce(&mut dyn ExportedStreamSource) -> exn::Result<T, IoError>,
) -> c_int {
    if stream.is_null()
        || !stream.is_aligned()
        || out.is_null()
        || !out.is_aligned()
        || ranges_overlap(stream.cast_const(), out.cast_const())
    {
        return ERRNO_EINVAL;
    }
    // SAFETY: `stream` is non-null, aligned, and disjoint from `out` for a header inspection.
    let private_ptr = unsafe {
        let st = &*stream;
        if st.is_released() || st.private_data.is_null() {
            return ERRNO_EINVAL;
        }
        st.private_data.cast::<RawStreamState>()
    };
    if !private_ptr.is_aligned() || ranges_overlap(private_ptr.cast_const(), out.cast_const()) {
        return ERRNO_EINVAL;
    }
    catch_ffi_panic(
        || {
            // SAFETY: `private_ptr` is non-null, aligned, and disjoint from `out`.
            unsafe {
                let state = &mut *private_ptr;
                match body(state.source.as_mut()) {
                    Ok(val) => {
                        ptr::write(out, val);
                        0
                    }
                    Err(err) => {
                        let (code, message) = format_stream_io_error(err);
                        state.set_error(message);
                        code
                    }
                }
            }
        },
        |message| {
            // SAFETY: `body`'s stack frame has unwound, so re-borrowing `private_ptr` is exclusive.
            unsafe {
                (*private_ptr).set_error(format!("Rust panic: {message}"));
            }
            ERRNO_EIO
        },
    )
}

unsafe extern "C" fn raw_stream_get_schema(
    stream: *mut ArrowArrayStream,
    out: *mut ArrowSchema,
) -> c_int {
    // SAFETY: Installed exclusively on streams created by `into_exported_stream`.
    unsafe { with_raw_stream_out(stream, out, |src| src.export_schema()) }
}

/// Pulls the next [`ArrowArray`] batch from an exported [`ArrowArrayStream`].
///
/// # Safety
/// `stream` and `out` must be null or point to valid [`ArrowArrayStream`] / [`ArrowArray`] slots.
pub(crate) unsafe fn exported_stream_get_next(
    stream: *mut ArrowArrayStream,
    out: *mut ArrowArray,
) -> c_int {
    // SAFETY: Caller upholds the Arrow C Stream `get_next` pointer contract.
    unsafe { with_raw_stream_out(stream, out, |src| src.export_next()) }
}

unsafe extern "C" fn raw_stream_get_last_error(stream: *mut ArrowArrayStream) -> *const c_char {
    if stream.is_null() || !stream.is_aligned() {
        return ptr::null();
    }
    catch_ffi_panic(
        || {
            // SAFETY: `stream` is non-null and aligned; while unreleased, non-null aligned
            // `private_data` points to the live `RawStreamState`.
            unsafe {
                let st = &*stream;
                let private_ptr = st.private_data.cast::<RawStreamState>().cast_const();
                if st.is_released() || private_ptr.is_null() || !private_ptr.is_aligned() {
                    return ptr::null();
                }
                (*private_ptr)
                    .last_error
                    .as_ref()
                    .map_or(ptr::null(), |cs| cs.as_ptr())
            }
        },
        |_| ptr::null(),
    )
}

unsafe extern "C" fn raw_stream_release(stream: *mut ArrowArrayStream) {
    // SAFETY: Installed exclusively on streams created by `into_exported_stream`.
    unsafe {
        release_owned_slot(stream, |s| {
            s.release
                .take()
                .map(|_| s.private_data.cast::<RawStreamState>())
        });
    }
}

/// Wraps a safe [`ExportedStreamSource`] into an [`ArrowArrayStream`].
pub(crate) fn into_exported_stream(source: Box<dyn ExportedStreamSource>) -> ArrowArrayStream {
    let state = Box::new(RawStreamState {
        source,
        last_error: None,
    });
    ArrowArrayStream {
        get_schema: Some(raw_stream_get_schema),
        get_next: Some(crate::arrow_ffi::export::stream_get_next),
        get_last_error: Some(raw_stream_get_last_error),
        release: Some(raw_stream_release),
        private_data: Box::into_raw(state).cast(),
    }
}
