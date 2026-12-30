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

//! Borrowed C Data and C Stream boundary adapters. The unsafe entry points validate
//! pointer nullness, alignment, release state, and addressable extents before exposing
//! safe views and callback wrappers to the Arrow importer and exporter.

use std::borrow::Cow;
use std::ffi::CStr;
use std::ffi::c_void;
use std::marker::PhantomData;
use std::os::raw::c_char;
use std::os::raw::c_int;
use std::ptr;

use arrow_buffer::ArrowNativeType;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;

use crate::IoError;
use crate::arrow_ffi::ArrowArray;
use crate::arrow_ffi::ArrowArrayStream;
use crate::arrow_ffi::ArrowSchema;
use crate::arrow_ffi::ERRNO_EINVAL;
use crate::arrow_ffi::ERRNO_EIO;
use crate::arrow_ffi::catch_ffi_panic;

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
/// A non-null child table contains `count` initialized pointers for the lifetime of `_owner`.
unsafe fn children<T>(_owner: &T, ptr: *mut *mut T, count: i64) -> exn::Result<&[*mut T], IoError> {
    let count = table_len(ptr, count)?;
    if count == 0 {
        return Ok(&[]);
    }
    // SAFETY: `table_len` verified `ptr` is non-null, aligned, and within `isize::MAX` bytes,
    // and the Arrow C descriptor guarantees `count` initialized entries for `_owner`'s lifetime.
    Ok(unsafe { std::slice::from_raw_parts(ptr, count) })
}

/// # Safety
/// When non-null, `ptr` must reference a live NUL-terminated C string for `'a`.
unsafe fn opt_c_str<'a>(
    ptr: *const c_char,
    utf8_err: &'static str,
) -> exn::Result<Option<&'a str>, IoError> {
    if ptr.is_null() {
        return Ok(None);
    }
    // SAFETY: Caller guarantees non-null `ptr` points to a live NUL-terminated C string for `'a`.
    let cstr = unsafe { CStr::from_ptr(ptr) };
    cstr.to_str()
        .map(Some)
        .map_err(|_| IoError::data_corruption(utf8_err).into())
}

struct MetadataCursor<'a> {
    base: *const u8,
    offset: usize,
    _marker: PhantomData<&'a [u8]>,
}

impl<'a> MetadataCursor<'a> {
    /// # Safety
    /// `base` must be non-null and point to an Arrow schema metadata byte stream valid for `'a`
    /// through all declared key/value pairs or the first negative length prefix.
    unsafe fn new(base: *const u8) -> Self {
        debug_assert!(!base.is_null());
        Self {
            base,
            offset: 0,
            _marker: PhantomData,
        }
    }

    fn advance(&mut self, len: usize) -> exn::Result<*const u8, IoError> {
        let next = self
            .offset
            .checked_add(len)
            .filter(|&end| end <= isize::MAX as usize)
            .ok_or_else(|| {
                IoError::data_corruption("Arrow schema metadata exceeds addressable extent")
            })?;
        // SAFETY: `self.base` is non-null, `self.offset + len <= isize::MAX`, and the Arrow
        // metadata contract guarantees readable bytes through the declared pairs.
        let ptr = unsafe { self.base.add(self.offset) };
        self.offset = next;
        Ok(ptr)
    }

    fn read_i32(&mut self) -> exn::Result<i32, IoError> {
        let ptr = self.advance(size_of::<i32>())?;
        // SAFETY: `advance(4)` verified an in-bounds 4-byte window; Arrow metadata lengths are
        // native-endian 32-bit integers that may be unaligned.
        Ok(unsafe { ptr.cast::<i32>().read_unaligned() })
    }

    fn read_string(&mut self, neg_len_err: &'static str) -> exn::Result<String, IoError> {
        let raw_len = self.read_i32()?;
        let len = usize::try_from(raw_len).map_err(|_| IoError::data_corruption(neg_len_err))?;
        if len == 0 {
            return Ok(String::new());
        }
        let ptr = self.advance(len)?;
        // SAFETY: `advance(len)` verified non-null `ptr` and `len <= isize::MAX`, and each
        // non-negative length prefix in Arrow metadata is followed by `len` readable bytes.
        let bytes = unsafe { std::slice::from_raw_parts(ptr, len) };
        Ok(String::from_utf8_lossy(bytes).into_owned())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct ArrowSchemaView<'a> {
    raw: &'a ArrowSchema,
    children: &'a [*mut ArrowSchema],
    pub(crate) format: &'a str,
    pub(crate) name: Option<&'a str>,
}

impl<'a> ArrowSchemaView<'a> {
    /// # Safety
    /// The tree must satisfy the storage contract of `import_arrow_schema` for `'a`.
    pub(crate) unsafe fn new(raw: &'a ArrowSchema) -> exn::Result<Self, IoError> {
        // Borrowed descriptors can omit a release callback. A cleared slot has no format.
        if raw.is_released() && !raw.private_data.is_null() {
            exn::bail!(IoError::data_corruption("Released ArrowSchema"));
        }
        // SAFETY: The producer supplies live NUL-terminated strings and a live child table.
        unsafe {
            let format = opt_c_str(raw.format, "Invalid Arrow field format")?
                .ok_or_else(|| IoError::data_corruption("ArrowSchema has null format pointer"))?;
            let name = opt_c_str(raw.name, "ArrowSchema child name is not UTF-8")?;
            Ok(Self {
                raw,
                children: children(raw, raw.children, raw.n_children)?,
                format,
                name,
            })
        }
    }

    pub(crate) fn has_dictionary(self) -> bool {
        !self.raw.dictionary.is_null()
    }

    pub(crate) fn flags(self) -> i64 {
        self.raw.flags
    }

    fn child(self, ptr: *mut ArrowSchema) -> exn::Result<Self, IoError> {
        if ptr.is_null() || !ptr.is_aligned() {
            exn::bail!(IoError::data_corruption("Missing Arrow field"));
        }
        // SAFETY: `ptr` is non-null and aligned, and child/dictionary descriptors share the
        // parent's lifetime and storage contract.
        let child = unsafe { &*ptr };
        if !self.raw.is_released() && child.is_released() {
            exn::bail!(IoError::data_corruption("Released Arrow schema child"));
        }
        // SAFETY: `child` belongs to the same live schema tree.
        unsafe { Self::new(child) }
    }

    pub(crate) fn children(self) -> impl ExactSizeIterator<Item = exn::Result<Self, IoError>> {
        self.children.iter().map(move |&ptr| self.child(ptr))
    }

    pub(crate) fn dictionary(self) -> exn::Result<Option<Self>, IoError> {
        let ptr = self.raw.dictionary;
        (!ptr.is_null()).then(|| self.child(ptr)).transpose()
    }

    pub(crate) fn metadata(self) -> exn::Result<Vec<(String, String)>, IoError> {
        let base = self.raw.metadata.cast::<u8>();
        if base.is_null() {
            return Ok(Vec::new());
        }
        // SAFETY: Non-null `self.raw.metadata` satisfies the Arrow metadata layout for `'a`.
        let mut cur = unsafe { MetadataCursor::new(base) };
        let count = cur.read_i32()?;
        if !(0..=4096).contains(&count) {
            exn::bail!(IoError::data_corruption(format!(
                "Invalid Arrow schema metadata pair count: {count}"
            )));
        }
        let mut pairs = Vec::with_capacity(count as usize);
        for _ in 0..count {
            pairs.push((
                cur.read_string("Negative Arrow metadata key length")?,
                cur.read_string("Negative Arrow metadata value length")?,
            ));
        }
        Ok(pairs)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct ArrowArrayView<'a> {
    raw: &'a ArrowArray,
    children: &'a [*mut ArrowArray],
    n_buffers: usize,
    offset: usize,
    len: usize,
}

impl<'a> ArrowArrayView<'a> {
    /// # Safety
    /// The tree and buffers must satisfy `import_arrow_batch`'s storage contract for `'a`.
    pub(crate) unsafe fn new(raw: &'a ArrowArray) -> exn::Result<Self, IoError> {
        // Caller-owned borrowed struct arrays may omit release, but a cleared root slot has no
        // buffer table or children.
        if raw.is_released() && raw.buffers.is_null() && raw.children.is_null() {
            exn::bail!(IoError::data_corruption("Released ArrowArray"));
        }
        // SAFETY: The root descriptor satisfies the caller's storage contract.
        unsafe { Self::new_node(raw) }
    }

    /// # Safety
    /// The child descriptor and its buffers must satisfy the parent's storage contract for `'a`.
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

    pub(crate) fn slice(self, start: usize, len: usize) -> exn::Result<Self, IoError> {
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

    pub(crate) fn len(self) -> usize {
        self.len
    }

    pub(crate) fn offset(self) -> usize {
        self.offset
    }

    pub(crate) fn n_buffers(self) -> usize {
        self.n_buffers
    }

    pub(crate) fn null_count(self) -> i64 {
        self.raw.null_count
    }

    pub(crate) fn has_dictionary(self) -> bool {
        !self.raw.dictionary.is_null()
    }

    fn child(self, ptr: *mut ArrowArray) -> exn::Result<Self, IoError> {
        if ptr.is_null() || !ptr.is_aligned() {
            exn::bail!(IoError::data_corruption("Missing Arrow array child"));
        }
        // SAFETY: `ptr` is non-null and aligned, and child/dictionary descriptors share the
        // parent's lifetime and storage contract.
        let child = unsafe { &*ptr };
        if !self.raw.is_released() && child.is_released() {
            exn::bail!(IoError::data_corruption("Released Arrow array child"));
        }
        // SAFETY: `child` belongs to the same live array tree.
        unsafe { Self::new_node(child) }
    }

    pub(crate) fn children(self) -> impl ExactSizeIterator<Item = exn::Result<Self, IoError>> {
        self.children.iter().map(move |&ptr| self.child(ptr))
    }

    pub(crate) fn nested_child(self, index: usize, expected: usize) -> exn::Result<Self, IoError> {
        if self.children.len() != expected || index >= expected {
            exn::bail!(IoError::data_corruption("Invalid Arrow nested child count"));
        }
        self.child(self.children[index])
    }

    pub(crate) fn dictionary(self) -> exn::Result<Self, IoError> {
        self.child(self.raw.dictionary)
    }

    fn buffer(self, slot: usize) -> exn::Result<*const c_void, IoError> {
        if slot >= self.n_buffers {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArray missing required buffer {slot} (n_buffers={})",
                self.n_buffers
            )));
        }
        debug_assert!(!self.raw.buffers.is_null() && self.raw.buffers.is_aligned());
        // SAFETY: `new_node` verified `self.raw.buffers` is non-null, aligned, and within
        // `isize::MAX` for `self.n_buffers` entries, and `slot < self.n_buffers`. Only the
        // requested slot is dereferenced.
        Ok(unsafe { *self.raw.buffers.add(slot) })
    }

    pub(crate) fn byte_buffer(self, slot: usize, len: usize) -> exn::Result<&'a [u8], IoError> {
        let ptr = self.buffer(slot)?;
        if len == 0 {
            return Ok(&[]);
        }
        if ptr.is_null() || len > isize::MAX as usize {
            exn::bail!(IoError::data_corruption("Invalid Arrow data buffer"));
        }
        // SAFETY: `ptr` is non-null, `u8` has alignment 1, `len <= isize::MAX`, and the validated
        // Arrow format/offsets/view extents guarantee `len` readable bytes for `'a`.
        Ok(unsafe { std::slice::from_raw_parts(ptr.cast(), len) })
    }

    fn typed_buffer<T: ArrowNativeType>(self, len: usize) -> exn::Result<Cow<'a, [T]>, IoError> {
        let bytes = self.fixed_range(size_of::<T>(), len)?;
        if bytes.is_empty() {
            return Ok(Cow::Borrowed(&[]));
        }
        let ptr = bytes.as_ptr().cast::<T>();
        if ptr.is_aligned() {
            // SAFETY: `fixed_range` verified `len * size_of::<T>()` readable bytes (`<=
            // isize::MAX`), `ptr` is non-null and aligned for `T`, and all bit patterns
            // are valid for `T`.
            return Ok(Cow::Borrowed(unsafe {
                std::slice::from_raw_parts(ptr, len)
            }));
        }
        // The C interface permits unaligned values. Never form an unaligned reference.
        Ok(Cow::Owned(
            bytes
                .chunks_exact(size_of::<T>())
                .map(|chunk| {
                    // SAFETY: `chunks_exact(size_of::<T>())` yields non-null slices of exact
                    // width `size_of::<T>()`, valid for unaligned native reads of `T`.
                    unsafe { chunk.as_ptr().cast::<T>().read_unaligned() }
                })
                .collect(),
        ))
    }

    pub(crate) fn values<T: ArrowNativeType>(self) -> exn::Result<Cow<'a, [T]>, IoError> {
        self.typed_buffer(self.len)
    }

    pub(crate) fn offsets<T: ArrowNativeType>(self) -> exn::Result<Cow<'a, [T]>, IoError> {
        self.typed_buffer(self.len + 1)
    }

    pub(crate) fn fixed_bytes(self, width: usize) -> exn::Result<&'a [u8], IoError> {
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

    pub(crate) fn has_validity(self) -> exn::Result<bool, IoError> {
        Ok(!self.buffer(0)?.is_null())
    }

    pub(crate) fn bitmap(self, slot: usize) -> exn::Result<Option<Bitmap>, IoError> {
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

    pub(crate) fn validity(self) -> exn::Result<Option<Bitmap>, IoError> {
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

/// Owned RAII consumer for an imported [`ArrowArrayStream`] encapsulating callback pointers and
/// C-string diagnostic reads.
pub(crate) struct ArrowStreamReader {
    owned: ArrowArrayStream,
    get_schema: unsafe extern "C" fn(*mut ArrowArrayStream, *mut ArrowSchema) -> c_int,
    get_next: unsafe extern "C" fn(*mut ArrowArrayStream, *mut ArrowArray) -> c_int,
}

impl ArrowStreamReader {
    /// # Safety
    /// `stream` must be null or a valid, aligned pointer to an initialized [`ArrowArrayStream`]
    /// transferred exclusively to this reader under the Apache Arrow C Stream contract.
    pub(crate) unsafe fn take(stream: *mut ArrowArrayStream) -> exn::Result<Self, IoError> {
        if stream.is_null() {
            exn::bail!(IoError::invalid_sql("Null ArrowArrayStream pointer"));
        }
        if !stream.is_aligned() {
            exn::bail!(IoError::data_corruption(
                "Unaligned ArrowArrayStream pointer"
            ));
        }
        // Move ownership into a local `ArrowArrayStream` so `Drop` guarantees `release` is called
        // on every return path, leaving the caller's slot marked released.
        // SAFETY: `stream` is non-null, aligned, and exclusively transferred by the caller.
        let owned = unsafe { ptr::replace(stream, ArrowArrayStream::empty()) };
        if owned.is_released() {
            exn::bail!(IoError::invalid_sql(
                "ArrowArrayStream has already been released"
            ));
        }
        let Some(get_schema) = owned.get_schema else {
            exn::bail!(IoError::data_corruption(
                "ArrowArrayStream missing get_schema callback"
            ));
        };
        let Some(get_next) = owned.get_next else {
            exn::bail!(IoError::data_corruption(
                "ArrowArrayStream missing get_next callback"
            ));
        };
        Ok(Self {
            owned,
            get_schema,
            get_next,
        })
    }

    fn last_error(&mut self, rc: c_int) -> String {
        if let Some(err_fn) = self.owned.get_last_error {
            // SAFETY: `self.owned` is a live `ArrowArrayStream` under the C Stream contract.
            let cptr = unsafe { err_fn(ptr::from_mut(&mut self.owned)) };
            if !cptr.is_null() {
                // SAFETY: Non-null `get_last_error` pointer references a NUL-terminated C string
                // valid until the next callback or release on `self.owned`.
                return unsafe { CStr::from_ptr(cptr) }
                    .to_string_lossy()
                    .into_owned();
            }
        }
        format!("ArrowArrayStream error code {rc}")
    }

    pub(crate) fn schema<'a>(
        &mut self,
        slot: &'a mut ArrowSchema,
    ) -> exn::Result<ArrowSchemaView<'a>, IoError> {
        *slot = ArrowSchema::empty();
        // SAFETY: `self.owned` is live and `slot` is an initialized empty `ArrowSchema` slot.
        let rc = unsafe { (self.get_schema)(ptr::from_mut(&mut self.owned), ptr::from_mut(slot)) };
        if rc != 0 {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArrayStream::get_schema failed: {}",
                self.last_error(rc)
            )));
        }
        // SAFETY: A zero return code from `get_schema` populates a live schema tree in `slot`.
        unsafe { ArrowSchemaView::new(slot) }
    }

    pub(crate) fn next_batch<'a>(
        &mut self,
        slot: &'a mut ArrowArray,
    ) -> exn::Result<Option<ArrowArrayView<'a>>, IoError> {
        *slot = ArrowArray::empty();
        // SAFETY: `self.owned` is live and `slot` is an initialized empty `ArrowArray` slot.
        let rc = unsafe { (self.get_next)(ptr::from_mut(&mut self.owned), ptr::from_mut(slot)) };
        if rc != 0 {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArrayStream::get_next failed: {}",
                self.last_error(rc)
            )));
        }
        if slot.is_released() {
            return Ok(None);
        }
        // SAFETY: A non-released zero-status `get_next` output populates a live array tree.
        unsafe { ArrowArrayView::new(slot) }.map(Some)
    }
}

/// # Safety
/// When non-null and aligned, `slot` must be exclusively owned by the release callback and
/// `detach` must return at most once the `Box::into_raw` allocation of type `D` owned by `slot`.
pub(crate) unsafe fn release_owned_slot<T: Default, D>(
    slot: *mut T,
    detach: impl FnOnce(&mut T) -> Option<*mut D>,
) {
    if slot.is_null() || !slot.is_aligned() {
        return;
    }
    catch_ffi_panic(
        || {
            // SAFETY: Non-null, aligned `slot` is exclusively owned by this release invocation.
            let slot_ref = unsafe { &mut *slot };
            if let Some(data) = detach(slot_ref) {
                // Clear the descriptor before any child or payload destructor can panic.
                *slot_ref = T::default();
                if !data.is_null() && data.is_aligned() {
                    // SAFETY: Clearing `release` transferred sole ownership of `Box<D>`.
                    drop(unsafe { Box::from_raw(data) });
                }
            }
        },
        |_| (),
    );
}

/// # Safety
/// When non-null and aligned, `stream` must point to an `ArrowArrayStream` whose non-null
/// `private_data` while unreleased is a live `Box::into_raw` allocation of type `D`, and `out`
/// must point to a writable, non-aliasing `T` output slot.
pub(crate) unsafe fn with_exported_stream_out<T, D>(
    stream: *mut ArrowArrayStream,
    out: *mut T,
    body: impl FnOnce(&mut D) -> Result<T, (c_int, String)>,
    on_error: impl Fn(&mut D, String),
) -> c_int {
    if stream.is_null()
        || !stream.is_aligned()
        || out.is_null()
        || !out.is_aligned()
        || stream.cast_const().cast::<u8>() == out.cast_const().cast::<u8>()
    {
        return ERRNO_EINVAL;
    }
    // SAFETY: `stream` is non-null, aligned, and readable for header validation.
    let private_ptr = unsafe {
        let st = &*stream;
        if st.is_released() || st.private_data.is_null() {
            return ERRNO_EINVAL;
        }
        st.private_data.cast::<D>()
    };
    if !private_ptr.is_aligned() {
        return ERRNO_EINVAL;
    }
    catch_ffi_panic(
        || {
            // SAFETY: `private_ptr` is non-null, aligned, and exclusively borrowed for this
            // closure scope (ending before `on_panic` runs if a panic unwinds).
            let data = unsafe { &mut *private_ptr };
            match body(data) {
                Ok(val) => {
                    // SAFETY: `out` is non-null, aligned, and distinct from `stream`.
                    unsafe { ptr::write(out, val) };
                    0
                }
                Err((code, message)) => {
                    on_error(data, message);
                    code
                }
            }
        },
        |message| {
            // SAFETY: The `body` mutable borrow has unwound; `private_ptr` remains live.
            let data = unsafe { &mut *private_ptr };
            on_error(data, format!("Rust panic: {message}"));
            ERRNO_EIO
        },
    )
}

/// # Safety
/// When non-null and aligned, `stream` must point to an `ArrowArrayStream` whose non-null
/// `private_data` while unreleased is a live `Box::into_raw` allocation of type `D`.
pub(crate) unsafe fn with_exported_stream_ref<D, R: Copy>(
    stream: *mut ArrowArrayStream,
    default: R,
    f: impl FnOnce(&D) -> R,
) -> R {
    if stream.is_null() || !stream.is_aligned() {
        return default;
    }
    catch_ffi_panic(
        || {
            // SAFETY: `stream` is non-null and aligned for a shared header read.
            let st = unsafe { &*stream };
            let private_ptr = st.private_data.cast::<D>().cast_const();
            if st.is_released() || private_ptr.is_null() || !private_ptr.is_aligned() {
                return default;
            }
            // SAFETY: `private_ptr` is non-null, aligned, and live while `st` is unreleased.
            f(unsafe { &*private_ptr })
        },
        |_| default,
    )
}
