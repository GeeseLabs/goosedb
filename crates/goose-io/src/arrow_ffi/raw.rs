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

//! Borrowed C Data descriptors. The unsafe entry points supply live storage for the
//! declared layout. Arrow has no buffer capacities, so each decoder must select the
//! slot and element width specified by its parsed format.

use std::borrow::Cow;
use std::ffi::CStr;
use std::ffi::c_void;

use arrow_buffer::ArrowNativeType;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;

use super::ArrowArray;
use super::ArrowSchema;
use crate::IoError;

fn table_len<T>(ptr: *const T, count: i64) -> exn::Result<usize, IoError> {
    let count = usize::try_from(count)
        .ok()
        .filter(|&n| n <= isize::MAX as usize / size_of::<T>())
        .ok_or_else(|| IoError::data_corruption("Invalid Arrow pointer count"))?;
    if count > 0 && (ptr.is_null() || !ptr.is_aligned()) {
        exn::bail!(IoError::data_corruption("Invalid Arrow pointer table"));
    }
    Ok(count)
}

/// # Safety
/// A non-null child table contains count initialized pointers for the lifetime of the owner.
unsafe fn children<T>(_owner: &T, ptr: *mut *mut T, count: i64) -> exn::Result<&[*mut T], IoError> {
    let count = table_len(ptr, count)?;
    if count == 0 {
        return Ok(&[]);
    }
    // SAFETY: The descriptor guarantees readable entries and we checked alignment and extent.
    Ok(unsafe { std::slice::from_raw_parts(ptr, count) })
}

#[derive(Clone, Copy)]
pub(super) struct ArrowSchemaView<'a> {
    raw: &'a ArrowSchema,
    children: &'a [*mut ArrowSchema],
    pub(super) format: &'a str,
    pub(super) name: Option<&'a str>,
}

impl<'a> ArrowSchemaView<'a> {
    /// # Safety
    /// The tree must satisfy the storage contract of import_arrow_schema for 'a.
    pub(super) unsafe fn new(raw: &'a ArrowSchema) -> exn::Result<Self, IoError> {
        // Borrowed descriptors can omit a release callback. A cleared slot has no format.
        if raw.is_released() && !raw.private_data.is_null() {
            exn::bail!(IoError::data_corruption("Released ArrowSchema"));
        }
        if raw.format.is_null() {
            exn::bail!(IoError::data_corruption(
                "ArrowSchema has null format pointer"
            ));
        }
        // SAFETY: The producer supplies NUL-terminated strings and a live child table.
        unsafe {
            Ok(Self {
                raw,
                children: children(raw, raw.children, raw.n_children)?,
                format: CStr::from_ptr(raw.format)
                    .to_str()
                    .map_err(|_| IoError::data_corruption("Invalid Arrow field format"))?,
                name: (!raw.name.is_null())
                    .then(|| CStr::from_ptr(raw.name).to_str())
                    .transpose()
                    .map_err(|_| IoError::data_corruption("ArrowSchema child name is not UTF-8"))?,
            })
        }
    }

    pub(super) fn has_dictionary(self) -> bool {
        !self.raw.dictionary.is_null()
    }

    pub(super) fn flags(self) -> i64 {
        self.raw.flags
    }

    fn child(self, ptr: *mut ArrowSchema) -> exn::Result<Self, IoError> {
        if ptr.is_null() || !ptr.is_aligned() {
            exn::bail!(IoError::data_corruption("Missing Arrow field"));
        }
        // SAFETY: Child and dictionary descriptors share the parent's lifetime and contract.
        let child = unsafe { &*ptr };
        if !self.raw.is_released() && child.is_released() {
            exn::bail!(IoError::data_corruption("Released Arrow schema child"));
        }
        // SAFETY: The child belongs to the same live schema tree.
        unsafe { Self::new(child) }
    }

    pub(super) fn children(self) -> impl ExactSizeIterator<Item = exn::Result<Self, IoError>> {
        self.children.iter().map(move |&ptr| self.child(ptr))
    }

    pub(super) fn dictionary(self) -> exn::Result<Option<Self>, IoError> {
        let ptr = self.raw.dictionary;
        (!ptr.is_null()).then(|| self.child(ptr)).transpose()
    }

    pub(super) fn metadata(self) -> exn::Result<Vec<(String, String)>, IoError> {
        let mut cur = self.raw.metadata.cast::<u8>();
        if cur.is_null() {
            return Ok(Vec::new());
        }
        // SAFETY: Metadata begins with a native-endian pair count.
        let count = unsafe { cur.cast::<i32>().read_unaligned() };
        cur = cur.wrapping_add(4);
        if !(0..=4096).contains(&count) {
            exn::bail!(IoError::data_corruption(format!(
                "Invalid Arrow schema metadata pair count: {count}"
            )));
        }
        let mut string = |error: &'static str| -> exn::Result<String, IoError> {
            // SAFETY: Metadata covers each length up to and including the first negative one.
            let len = unsafe { cur.cast::<i32>().read_unaligned() };
            let len = usize::try_from(len).map_err(|_| IoError::data_corruption(error))?;
            cur = cur.wrapping_add(4);
            // SAFETY: Each non-negative length is followed by that many readable bytes.
            let bytes = unsafe { std::slice::from_raw_parts(cur, len) };
            cur = cur.wrapping_add(len);
            Ok(String::from_utf8_lossy(bytes).into_owned())
        };
        let mut pairs = Vec::with_capacity(count as usize);
        for _ in 0..count {
            pairs.push((
                string("Negative Arrow metadata key length")?,
                string("Negative Arrow metadata value length")?,
            ));
        }
        Ok(pairs)
    }
}

#[derive(Clone, Copy)]
pub(super) struct ArrowArrayView<'a> {
    raw: &'a ArrowArray,
    children: &'a [*mut ArrowArray],
    n_buffers: usize,
    offset: usize,
    len: usize,
}

impl<'a> ArrowArrayView<'a> {
    /// # Safety
    /// The tree and buffers must satisfy import_arrow_batch's storage contract for 'a.
    pub(super) unsafe fn new(raw: &'a ArrowArray) -> exn::Result<Self, IoError> {
        // Caller-owned borrowed struct arrays may omit release, but a cleared root slot has no
        // buffer table or children.
        if raw.is_released() && raw.buffers.is_null() && raw.children.is_null() {
            exn::bail!(IoError::data_corruption("Released ArrowArray"));
        }
        // SAFETY: The root descriptor satisfies the caller's storage contract.
        unsafe { Self::new_node(raw) }
    }

    /// # Safety
    /// The child descriptor and its buffers must satisfy the parent's storage contract for 'a.
    unsafe fn new_node(raw: &'a ArrowArray) -> exn::Result<Self, IoError> {
        // Borrowed child arrays (including Arrow `Null` arrays with zero buffers and zero
        // children) may omit release, while a released descriptor still holding private_data is
        // corrupt.
        if raw.is_released() && !raw.private_data.is_null() {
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
        if !(-1..=raw.length).contains(&raw.null_count) {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArray null_count {} is outside -1..={}",
                raw.null_count, raw.length
            )));
        }
        // SAFETY: The producer supplies both pointer tables for this array's lifetime.
        unsafe {
            Ok(Self {
                raw,
                offset,
                len,
                children: children(raw, raw.children, raw.n_children)?,
                n_buffers: table_len(raw.buffers, raw.n_buffers)?,
            })
        }
    }

    pub(super) fn slice(self, start: usize, len: usize) -> exn::Result<Self, IoError> {
        if start.checked_add(len).is_none_or(|end| end > self.len) {
            exn::bail!(IoError::data_corruption(
                "ArrowArray child does not cover the struct slice"
            ));
        }
        Ok(Self {
            offset: self.offset + start,
            len,
            ..self
        })
    }

    pub(super) fn len(self) -> usize {
        self.len
    }

    pub(super) fn offset(self) -> usize {
        self.offset
    }

    pub(super) fn n_buffers(self) -> usize {
        self.n_buffers
    }

    pub(super) fn null_count(self) -> i64 {
        self.raw.null_count
    }

    pub(super) fn has_dictionary(self) -> bool {
        !self.raw.dictionary.is_null()
    }

    fn child(self, ptr: *mut ArrowArray) -> exn::Result<Self, IoError> {
        if ptr.is_null() || !ptr.is_aligned() {
            exn::bail!(IoError::data_corruption("Missing Arrow array child"));
        }
        // SAFETY: Child and dictionary descriptors share the parent's lifetime and contract.
        let child = unsafe { &*ptr };
        if !self.raw.is_released() && child.is_released() {
            exn::bail!(IoError::data_corruption("Released Arrow array child"));
        }
        // SAFETY: The child belongs to the same live array tree.
        unsafe { Self::new_node(child) }
    }

    pub(super) fn children(self) -> impl ExactSizeIterator<Item = exn::Result<Self, IoError>> {
        self.children.iter().map(move |&ptr| self.child(ptr))
    }

    pub(super) fn nested_child(self, index: usize, expected: usize) -> exn::Result<Self, IoError> {
        if self.children.len() != expected || index >= expected {
            exn::bail!(IoError::data_corruption("Invalid Arrow nested child count"));
        }
        self.child(self.children[index])
    }

    pub(super) fn dictionary(self) -> exn::Result<Self, IoError> {
        self.child(self.raw.dictionary)
    }

    fn buffer(self, slot: usize) -> exn::Result<*const c_void, IoError> {
        if slot >= self.n_buffers {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArray missing required buffer {slot} (n_buffers={})",
                self.n_buffers
            )));
        }
        // SAFETY: The table covers n_buffers slots. Only touch the requested entry.
        Ok(unsafe { *self.raw.buffers.add(slot) })
    }

    pub(super) fn byte_buffer(self, slot: usize, len: usize) -> exn::Result<&'a [u8], IoError> {
        let ptr = self.buffer(slot)?;
        if len == 0 {
            return Ok(&[]);
        }
        if ptr.is_null() || len > isize::MAX as usize {
            exn::bail!(IoError::data_corruption("Invalid Arrow data buffer"));
        }
        // SAFETY: The format, offsets or declared view size guarantee len readable bytes.
        Ok(unsafe { std::slice::from_raw_parts(ptr.cast(), len) })
    }

    fn typed_buffer<T: ArrowNativeType>(self, len: usize) -> exn::Result<Cow<'a, [T]>, IoError> {
        let bytes = self.fixed_range(size_of::<T>(), len)?;
        if bytes.is_empty() {
            return Ok(Cow::Borrowed(&[]));
        }
        let ptr = bytes.as_ptr().cast::<T>();
        if ptr.is_aligned() {
            // SAFETY: Exactly len aligned native elements, and all bit patterns are valid for T.
            return Ok(Cow::Borrowed(unsafe {
                std::slice::from_raw_parts(ptr, len)
            }));
        }
        // The C interface permits unaligned values. Never form an unaligned reference.
        Ok(Cow::Owned(
            bytes
                .chunks_exact(size_of::<T>())
                .map(|chunk| {
                    // SAFETY: Each chunk is one complete Arrow native element.
                    unsafe { chunk.as_ptr().cast::<T>().read_unaligned() }
                })
                .collect(),
        ))
    }

    pub(super) fn values<T: ArrowNativeType>(self) -> exn::Result<Cow<'a, [T]>, IoError> {
        self.typed_buffer(self.len)
    }

    pub(super) fn offsets<T: ArrowNativeType>(self) -> exn::Result<Cow<'a, [T]>, IoError> {
        self.typed_buffer(self.len + 1)
    }

    pub(super) fn fixed_bytes(self, width: usize) -> exn::Result<&'a [u8], IoError> {
        self.fixed_range(width, self.len)
    }

    fn fixed_range(self, width: usize, count: usize) -> exn::Result<&'a [u8], IoError> {
        if count == 0 {
            return Ok(&[]);
        }
        let len = (self.offset + count)
            .checked_mul(width)
            .ok_or_else(|| IoError::data_corruption("Arrow fixed buffer extent overflow"))?;
        Ok(&self.byte_buffer(1, len)?[self.offset * width..])
    }

    pub(super) fn has_validity(self) -> exn::Result<bool, IoError> {
        Ok(!self.buffer(0)?.is_null())
    }

    pub(super) fn bitmap(self, slot: usize) -> exn::Result<Option<Bitmap>, IoError> {
        if self.len == 0 {
            return Ok(Some(Bitmap::empty()));
        }
        if self.buffer(slot)?.is_null() {
            return Ok(None);
        }
        let end = self.offset + self.len;
        let bytes = self.byte_buffer(slot, end.div_ceil(8))?;
        let mut bits = MutableBitmap::with_capacity(self.len);
        for i in self.offset..end {
            bits.push(bytes[i / 8] & (1 << (i % 8)) != 0);
        }
        Ok(Some(bits.freeze()))
    }

    pub(super) fn validity(self) -> exn::Result<Option<Bitmap>, IoError> {
        if self.null_count() == 0 {
            return Ok(None);
        }
        let bitmap = self.bitmap(0)?;
        if bitmap.is_none() && self.null_count() > 0 {
            exn::bail!(IoError::data_corruption(
                "ArrowArray reports nulls without a validity bitmap"
            ));
        }
        Ok(bitmap.filter(|bits| bits.count_ones() != self.len))
    }
}
