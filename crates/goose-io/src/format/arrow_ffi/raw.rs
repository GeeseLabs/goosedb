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
//! All raw pointer dereferences, `slice::from_raw_parts` materializations, C-string reads,
//! unaligned buffer decodes, exported `Box` ownership transitions, and C `release` / stream
//! callback wrappers live in this module behind validated safe views and RAII adapters.

use std::any::Any;
use std::borrow::Cow;
use std::ffi::CStr;
use std::ffi::CString;
use std::ffi::c_void;
use std::marker::PhantomData;
use std::os::raw::c_char;
use std::os::raw::c_int;
use std::ptr;
use std::ptr::NonNull;

use goose_vector::Bitmap;
use goose_vector::MutableBitmap;

use crate::IoError;
use crate::arrow_ffi::ArrowArray;
use crate::arrow_ffi::ArrowArrayStream;
use crate::arrow_ffi::ArrowSchema;
use crate::arrow_ffi::ERRNO_EINVAL;
use crate::arrow_ffi::ERRNO_EIO;
use crate::arrow_ffi::catch_ffi_panic;

/// Sealed fixed-width primitive types whose every bit pattern of `[u8; size_of::<Self>()]` is a
/// valid value, permitting zero-copy aligned slice views and safe unaligned byte decoding.
pub(crate) trait FfiScalar: Copy + Default + 'static {
    fn from_ne_slice(bytes: &[u8]) -> Self;
}

macro_rules! impl_ffi_scalar {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl FfiScalar for $ty {
                #[inline]
                fn from_ne_slice(bytes: &[u8]) -> Self {
                    let arr: [u8; size_of::<$ty>()] =
                        bytes.try_into().expect("exact FfiScalar byte width");
                    <$ty>::from_ne_bytes(arr)
                }
            }
        )+
    };
}

impl_ffi_scalar!(i8, u8, i16, u16, i32, u32, i64, u64, i128, f32, f64);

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

/// Validates and dereferences a non-null, aligned borrowed descriptor pointer for lifetime `'a`.
///
/// # Safety
/// When `ptr` is non-null and aligned, it must reference an initialized `T` live for `'a`.
unsafe fn deref_descriptor<'a, T>(ptr: *const T, err: &'static str) -> exn::Result<&'a T, IoError> {
    if ptr.is_null() || !ptr.is_aligned() {
        exn::bail!(IoError::data_corruption(err));
    }
    // SAFETY: `ptr` was verified non-null and aligned for `T`, and the caller guarantees liveness
    // for `'a` under the Arrow C Data Interface descriptor tree contract.
    Ok(unsafe { &*ptr })
}

/// Materializes a byte slice of `len` bytes from `ptr`, tolerating a null pointer when `len == 0`.
///
/// # Safety
/// When `len > 0` and `ptr` is non-null with `len <= isize::MAX`, `ptr` must reference `len`
/// initialized readable bytes live for `'a`.
unsafe fn raw_byte_slice<'a>(
    ptr: *const u8,
    len: usize,
    err: &'static str,
) -> exn::Result<&'a [u8], IoError> {
    if len == 0 {
        return Ok(&[]);
    }
    if ptr.is_null() || len > isize::MAX as usize {
        exn::bail!(IoError::data_corruption(err));
    }
    // SAFETY: `len > 0`, `len <= isize::MAX`, `ptr` is non-null, `u8` has alignment 1, and the
    // caller guarantees `len` initialized bytes live for `'a`.
    Ok(unsafe { std::slice::from_raw_parts(ptr, len) })
}

/// Reads an optional NUL-terminated UTF-8 C string.
///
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

/// Validated C pointer table (`children` or `buffers`) that reads individual slots on demand
/// without forming a Rust slice over uninspected trailing entries.
#[derive(Clone, Copy)]
struct ValidatedPtrTable<'a, T: Copy> {
    ptr: *const T,
    len: usize,
    _marker: PhantomData<&'a [T]>,
}

impl<'a, T: Copy> ValidatedPtrTable<'a, T> {
    /// # Safety
    /// Whenever `raw_count > 0` and `ptr` is non-null and aligned, every slot read via
    /// [`Self::get`] must be initialized and live for `'a`.
    unsafe fn new(ptr: *const T, raw_count: i64) -> exn::Result<Self, IoError> {
        let len = usize::try_from(raw_count)
            .ok()
            .filter(|&n| n <= isize::MAX as usize / size_of::<T>())
            .ok_or_else(|| IoError::data_corruption("Invalid Arrow pointer count"))?;
        if len > 0 && (ptr.is_null() || !ptr.is_aligned()) {
            exn::bail!(IoError::data_corruption("Invalid Arrow pointer table"));
        }
        Ok(Self {
            ptr,
            len,
            _marker: PhantomData,
        })
    }

    #[inline]
    fn len(self) -> usize {
        self.len
    }

    #[inline]
    fn get(self, index: usize) -> Option<T> {
        if index >= self.len {
            return None;
        }
        debug_assert!(!self.ptr.is_null() && self.ptr.is_aligned());
        // SAFETY: `ValidatedPtrTable::new` verified `self.ptr` is non-null, aligned for `T`, and
        // `self.len * size_of::<T>() <= isize::MAX`. `index < self.len` stays within the table
        // without materializing a slice over unreferenced slots.
        Some(unsafe { *self.ptr.add(index) })
    }
}

struct MetadataCursor<'a> {
    base: NonNull<u8>,
    offset: usize,
    _marker: PhantomData<&'a [u8]>,
}

impl<'a> MetadataCursor<'a> {
    fn take_bytes(&mut self, len: usize) -> exn::Result<&'a [u8], IoError> {
        if len == 0 {
            return Ok(&[]);
        }
        let next = self
            .offset
            .checked_add(len)
            .filter(|&end| end <= isize::MAX as usize)
            .ok_or_else(|| {
                IoError::data_corruption("Arrow schema metadata exceeds addressable extent")
            })?;
        // SAFETY: `self.base` points to an `ArrowSchema::metadata` byte stream valid for `'a`,
        // `self.offset + len <= isize::MAX`, and Arrow metadata framing guarantees `len` readable
        // bytes for each declared header and key/value entry.
        let bytes = unsafe {
            raw_byte_slice(
                self.base.as_ptr().add(self.offset),
                len,
                "Invalid Arrow schema metadata buffer",
            )?
        };
        self.offset = next;
        Ok(bytes)
    }

    fn read_i32(&mut self) -> exn::Result<i32, IoError> {
        let bytes: [u8; 4] = self
            .take_bytes(size_of::<i32>())?
            .try_into()
            .expect("exact 4-byte metadata length");
        Ok(i32::from_ne_bytes(bytes))
    }

    fn read_string(&mut self, neg_len_err: &'static str) -> exn::Result<String, IoError> {
        let raw_len = self.read_i32()?;
        let len = usize::try_from(raw_len).map_err(|_| IoError::data_corruption(neg_len_err))?;
        let bytes = self.take_bytes(len)?;
        Ok(String::from_utf8_lossy(bytes).into_owned())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct ArrowSchemaView<'a> {
    raw: &'a ArrowSchema,
    children: ValidatedPtrTable<'a, *mut ArrowSchema>,
    metadata: Option<NonNull<u8>>,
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
        // SAFETY: The producer supplies live NUL-terminated strings and a live child table for
        // `'a`.
        let (format, name, children) = unsafe {
            let format = opt_c_str(raw.format, "Invalid Arrow field format")?
                .ok_or_else(|| IoError::data_corruption("ArrowSchema has null format pointer"))?;
            let name = opt_c_str(raw.name, "ArrowSchema child name is not UTF-8")?;
            let children = ValidatedPtrTable::new(raw.children.cast_const(), raw.n_children)?;
            (format, name, children)
        };
        Ok(Self {
            raw,
            children,
            metadata: NonNull::new(raw.metadata.cast_mut().cast::<u8>()),
            format,
            name,
        })
    }

    pub(crate) fn has_dictionary(self) -> bool {
        !self.raw.dictionary.is_null()
    }

    pub(crate) fn flags(self) -> i64 {
        self.raw.flags
    }

    fn child(self, ptr: *mut ArrowSchema) -> exn::Result<Self, IoError> {
        // SAFETY: Child and dictionary schema pointers share the parent's lifetime and storage
        // contract; `deref_descriptor` validates non-nullness and alignment first.
        unsafe {
            let child = deref_descriptor(ptr.cast_const(), "Missing Arrow field")?;
            if !self.raw.is_released() && child.is_released() {
                exn::bail!(IoError::data_corruption("Released Arrow schema child"));
            }
            Self::new(child)
        }
    }

    pub(crate) fn children(self) -> impl ExactSizeIterator<Item = exn::Result<Self, IoError>> {
        (0..self.children.len()).map(move |idx| {
            let ptr = self
                .children
                .get(idx)
                .expect("child index within validated n_children");
            self.child(ptr)
        })
    }

    pub(crate) fn dictionary(self) -> exn::Result<Option<Self>, IoError> {
        let ptr = self.raw.dictionary;
        (!ptr.is_null()).then(|| self.child(ptr)).transpose()
    }

    pub(crate) fn metadata(self) -> exn::Result<Vec<(String, String)>, IoError> {
        let Some(base) = self.metadata else {
            return Ok(Vec::new());
        };
        let mut cur = MetadataCursor {
            base,
            offset: 0,
            _marker: PhantomData,
        };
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
    children: ValidatedPtrTable<'a, *mut ArrowArray>,
    buffers: ValidatedPtrTable<'a, *const c_void>,
    offset: usize,
    len: usize,
}

impl<'a> ArrowArrayView<'a> {
    /// # Safety
    /// The tree and buffers must satisfy `import_arrow_batch`'s storage contract for `'a`.
    pub(crate) unsafe fn new(raw: &'a ArrowArray) -> exn::Result<Self, IoError> {
        // SAFETY: Caller guarantees the root descriptor satisfies the Arrow C storage contract.
        unsafe { Self::from_raw(raw, true) }
    }

    /// # Safety
    /// `raw` and its referenced buffers/children must remain live and adhere to the Arrow C Data
    /// Interface contract for `'a`.
    unsafe fn from_raw(raw: &'a ArrowArray, is_root: bool) -> exn::Result<Self, IoError> {
        // Caller-owned borrowed struct arrays may omit `release`, whereas an empty cleared root
        // slot has neither buffer table nor children. Borrowed child `Null` arrays (`n_buffers ==
        // 0`, `n_children == 0`) are permitted when `!is_root`, while any released
        // descriptor still retaining `private_data` is corrupt.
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
        if !(-1..=raw.length).contains(&raw.null_count) {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArray null_count {} is outside -1..={}",
                raw.null_count, raw.length
            )));
        }
        // SAFETY: Both pointer tables belong to the live ArrowArray descriptor for `'a`.
        let (children, buffers) = unsafe {
            (
                ValidatedPtrTable::new(raw.children.cast_const(), raw.n_children)?,
                ValidatedPtrTable::new(raw.buffers.cast_const(), raw.n_buffers)?,
            )
        };
        Ok(Self {
            raw,
            children,
            buffers,
            offset,
            len,
        })
    }

    pub(crate) fn slice(self, start: usize, len: usize) -> exn::Result<Self, IoError> {
        if start.checked_add(len).is_none_or(|end| end > self.len) {
            exn::bail!(IoError::data_corruption(
                "ArrowArray child does not cover the struct slice"
            ));
        }
        let offset = self
            .offset
            .checked_add(start)
            .filter(|off| {
                off.checked_add(len)
                    .is_some_and(|end| end <= isize::MAX as usize)
            })
            .ok_or_else(|| IoError::data_corruption("ArrowArray slice offset overflow"))?;
        Ok(Self {
            offset,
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
        self.buffers.len()
    }

    pub(crate) fn require_buffers(self, min_count: usize) -> exn::Result<(), IoError> {
        if self.buffers.len() < min_count {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArray missing required buffer {} (n_buffers={})",
                self.buffers.len(),
                self.buffers.len()
            )));
        }
        Ok(())
    }

    pub(crate) fn null_count(self) -> i64 {
        self.raw.null_count
    }

    pub(crate) fn has_dictionary(self) -> bool {
        !self.raw.dictionary.is_null()
    }

    fn child(self, ptr: *mut ArrowArray) -> exn::Result<Self, IoError> {
        // SAFETY: Child and dictionary array pointers share the parent's lifetime and storage
        // contract; `deref_descriptor` validates non-nullness and alignment first.
        unsafe {
            let child = deref_descriptor(ptr.cast_const(), "Missing Arrow array child")?;
            if !self.raw.is_released() && child.is_released() {
                exn::bail!(IoError::data_corruption("Released Arrow array child"));
            }
            Self::from_raw(child, false)
        }
    }

    pub(crate) fn children(self) -> impl ExactSizeIterator<Item = exn::Result<Self, IoError>> {
        (0..self.children.len()).map(move |idx| {
            let ptr = self
                .children
                .get(idx)
                .expect("child index within validated n_children");
            self.child(ptr)
        })
    }

    pub(crate) fn nested_child(self, index: usize, expected: usize) -> exn::Result<Self, IoError> {
        if self.children.len() != expected || index >= expected {
            exn::bail!(IoError::data_corruption("Invalid Arrow nested child count"));
        }
        let ptr = self
            .children
            .get(index)
            .expect("child index within expected");
        self.child(ptr)
    }

    pub(crate) fn dictionary(self) -> exn::Result<Self, IoError> {
        self.child(self.raw.dictionary)
    }

    fn buffer(self, slot: usize) -> exn::Result<*const c_void, IoError> {
        Ok(self.buffers.get(slot).ok_or_else(|| {
            IoError::data_corruption(format!(
                "ArrowArray missing required buffer {slot} (n_buffers={})",
                self.buffers.len()
            ))
        })?)
    }

    pub(crate) fn byte_buffer(self, slot: usize, len: usize) -> exn::Result<&'a [u8], IoError> {
        let ptr = self.buffer(slot)?;
        // SAFETY: Validated Arrow format/offset/view bounds guarantee `len` readable bytes at
        // `ptr` when `len > 0`; `raw_byte_slice` enforces null tolerance for `len == 0` and
        // non-null + `<= isize::MAX` for `len > 0`.
        unsafe { raw_byte_slice(ptr.cast::<u8>(), len, "Invalid Arrow data buffer") }
    }

    fn typed_buffer<T: FfiScalar>(self, count: usize) -> exn::Result<Cow<'a, [T]>, IoError> {
        let bytes = self.fixed_range(size_of::<T>(), count)?;
        if bytes.is_empty() {
            return Ok(Cow::Borrowed(&[]));
        }
        let ptr = bytes.as_ptr().cast::<T>();
        if ptr.is_aligned() {
            // SAFETY: `fixed_range` verified `count * size_of::<T>()` readable bytes (`<=
            // isize::MAX`), `ptr` is non-null and aligned for `T`, and `T: FfiScalar` guarantees
            // every bit pattern is a valid value of `T`.
            return Ok(Cow::Borrowed(unsafe {
                std::slice::from_raw_parts(ptr, count)
            }));
        }
        // The C interface permits unaligned buffers; decode native-endian bytes without forming an
        // unaligned reference.
        Ok(Cow::Owned(
            bytes
                .chunks_exact(size_of::<T>())
                .map(T::from_ne_slice)
                .collect(),
        ))
    }

    pub(crate) fn values<T: FfiScalar>(self) -> exn::Result<Cow<'a, [T]>, IoError> {
        self.typed_buffer(self.len)
    }

    pub(crate) fn offsets<T: FfiScalar>(self) -> exn::Result<Cow<'a, [T]>, IoError> {
        let count = self
            .len
            .checked_add(1)
            .ok_or_else(|| IoError::data_corruption("Arrow offset count overflow"))?;
        self.typed_buffer(count)
    }

    pub(crate) fn fixed_bytes(self, width: usize) -> exn::Result<&'a [u8], IoError> {
        self.fixed_range(width, self.len)
    }

    pub(crate) fn check_elem_extent(
        self,
        width: usize,
        count: usize,
    ) -> exn::Result<(usize, usize), IoError> {
        let total_elems = self
            .offset
            .checked_add(count)
            .ok_or_else(|| IoError::data_corruption("Arrow fixed buffer extent overflow"))?;
        if width == 0 {
            return Ok((0, 0));
        }
        let start_byte = self
            .offset
            .checked_mul(width)
            .filter(|&n| n <= isize::MAX as usize)
            .ok_or_else(|| IoError::data_corruption("Arrow fixed buffer offset overflow"))?;
        let total_bytes = total_elems
            .checked_mul(width)
            .filter(|&n| n <= isize::MAX as usize)
            .ok_or_else(|| IoError::data_corruption("Arrow fixed buffer extent overflow"))?;
        Ok((start_byte, total_bytes))
    }

    fn fixed_range(self, width: usize, count: usize) -> exn::Result<&'a [u8], IoError> {
        self.require_buffers(2)?;
        let (start_byte, total_bytes) = self.check_elem_extent(width, count)?;
        if count == 0 || width == 0 {
            return Ok(&[]);
        }
        Ok(&self.byte_buffer(1, total_bytes)?[start_byte..])
    }

    pub(crate) fn has_validity(self) -> exn::Result<bool, IoError> {
        Ok(!self.buffer(0)?.is_null())
    }

    pub(crate) fn bitmap(self, slot: usize) -> exn::Result<Option<Bitmap>, IoError> {
        let ptr = self.buffer(slot)?;
        if self.len == 0 {
            return Ok(Some(Bitmap::empty()));
        }
        if ptr.is_null() {
            return Ok(None);
        }
        let end = self
            .offset
            .checked_add(self.len)
            .filter(|&e| e <= isize::MAX as usize)
            .ok_or_else(|| IoError::data_corruption("Arrow bitmap extent overflow"))?;
        let byte_len = (end / 8)
            .checked_add(usize::from(!end.is_multiple_of(8)))
            .ok_or_else(|| IoError::data_corruption("Arrow bitmap byte length overflow"))?;
        let bytes = self.byte_buffer(slot, byte_len)?;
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

/// Validates and borrows a paired `(ArrowSchema, ArrowArray)` root descriptor pair.
///
/// # Safety
/// Both descriptors and their referenced trees/buffers must satisfy `import_arrow_batch`'s
/// storage contract for `'a`.
pub(crate) unsafe fn borrow_schema_and_array<'a>(
    schema: &'a ArrowSchema,
    array: &'a ArrowArray,
) -> exn::Result<(ArrowSchemaView<'a>, ArrowArrayView<'a>), IoError> {
    // SAFETY: Caller guarantees both trees and backing buffers remain live for `'a`.
    unsafe { Ok((ArrowSchemaView::new(schema)?, ArrowArrayView::new(array)?)) }
}

/// Owned RAII consumer for an imported [`ArrowArrayStream`] encapsulating callback pointers and
/// C-string diagnostic reads.
pub(crate) struct ArrowStreamReader {
    owned: ArrowArrayStream,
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
        if owned.get_schema.is_none() {
            exn::bail!(IoError::data_corruption(
                "ArrowArrayStream missing get_schema callback"
            ));
        }
        if owned.get_next.is_none() {
            exn::bail!(IoError::data_corruption(
                "ArrowArrayStream missing get_next callback"
            ));
        }
        Ok(Self { owned })
    }

    fn last_error(&mut self, rc: c_int) -> String {
        if let Some(err_fn) = self.owned.get_last_error {
            // SAFETY: `self.owned` is a live `ArrowArrayStream` under the C Stream contract, and a
            // non-null `get_last_error` result points to a NUL-terminated C string valid until the
            // next stream callback or release.
            unsafe {
                let cptr = err_fn(ptr::from_mut(&mut self.owned));
                if !cptr.is_null() {
                    return CStr::from_ptr(cptr).to_string_lossy().into_owned();
                }
            }
        }
        format!("ArrowArrayStream error code {rc}")
    }

    pub(crate) fn schema<'a>(
        &mut self,
        slot: &'a mut ArrowSchema,
    ) -> exn::Result<ArrowSchemaView<'a>, IoError> {
        *slot = ArrowSchema::empty();
        let get_schema = self.owned.get_schema.expect("validated get_schema");
        // SAFETY: `self.owned` is live, `slot` is a writable empty `ArrowSchema`, and a zero
        // status from `get_schema` populates a valid schema tree in `slot` for `'a`.
        unsafe {
            let rc = get_schema(ptr::from_mut(&mut self.owned), ptr::from_mut(slot));
            if rc != 0 {
                exn::bail!(IoError::data_corruption(format!(
                    "ArrowArrayStream::get_schema failed: {}",
                    self.last_error(rc)
                )));
            }
            ArrowSchemaView::new(slot)
        }
    }

    pub(crate) fn next_batch<'a>(
        &mut self,
        slot: &'a mut ArrowArray,
    ) -> exn::Result<Option<ArrowArrayView<'a>>, IoError> {
        *slot = ArrowArray::empty();
        let get_next = self.owned.get_next.expect("validated get_next");
        // SAFETY: `self.owned` is live, `slot` is a writable empty `ArrowArray`, and a non-released
        // zero-status output from `get_next` populates a valid array tree in `slot` for `'a`.
        unsafe {
            let rc = get_next(ptr::from_mut(&mut self.owned), ptr::from_mut(slot));
            if rc != 0 {
                exn::bail!(IoError::data_corruption(format!(
                    "ArrowArrayStream::get_next failed: {}",
                    self.last_error(rc)
                )));
            }
            if slot.is_released() {
                return Ok(None);
            }
            ArrowArrayView::new(slot).map(Some)
        }
    }
}

/// A descriptor owns its payload, pointer tables and child descriptors together.
/// Dropping the boxed slice invokes each child's own release callback.
pub struct PrivateData<T, Payload, Buffers> {
    pub _kept_alive: Payload,
    pub _buffer_ptrs: Buffers,
    pub _children_ptrs: Vec<*mut T>,
    pub _children: Box<[T]>,
}

pub(crate) type SchemaPrivateData =
    PrivateData<ArrowSchema, (CString, CString, Option<Vec<u8>>), ()>;
pub type ArrayPrivateData = PrivateData<ArrowArray, Vec<Box<dyn Any>>, Vec<*const c_void>>;

impl<T, Payload, Buffers> PrivateData<T, Payload, Buffers> {
    fn new(payload: Payload, buffers: Buffers, children: Vec<T>) -> Box<Self> {
        Box::new(Self {
            _kept_alive: payload,
            _buffer_ptrs: buffers,
            _children_ptrs: Vec::with_capacity(children.len()),
            _children: children.into_boxed_slice(),
        })
    }

    fn children_ptr(&mut self) -> *mut *mut T {
        self._children_ptrs.clear();
        self._children_ptrs
            .extend(self._children.iter_mut().map(ptr::from_mut));
        table_ptr(&mut self._children_ptrs)
    }
}

fn table_ptr<T>(entries: &mut [T]) -> *mut T {
    if entries.is_empty() {
        ptr::null_mut()
    } else {
        entries.as_mut_ptr()
    }
}

/// Releases an exported descriptor slot idempotently, clearing the descriptor before dropping its
/// boxed private payload so panicking child/payload destructors leave a valid released header.
///
/// # Safety
/// When non-null and aligned, `slot` must be exclusively owned by the release callback and
/// `detach` must return at most once the `Box::into_raw` allocation of type `D` owned by `slot`.
unsafe fn release_owned_slot<T: Default, D>(
    slot: *mut T,
    detach: impl FnOnce(&mut T) -> Option<*mut D>,
) {
    if slot.is_null() || !slot.is_aligned() {
        return;
    }
    catch_ffi_panic(
        || {
            // SAFETY: Non-null, aligned `slot` is exclusively owned by this release call, and
            // clearing `*slot_ref` before `Box::from_raw` transfers sole ownership of `Box<D>`.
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

unsafe extern "C" fn release_arrow_schema(schema: *mut ArrowSchema) {
    // SAFETY: Installed exclusively by `into_exported_schema` with a boxed `SchemaPrivateData`.
    unsafe {
        release_owned_slot(schema, |s| {
            s.release
                .take()
                .map(|_| s.private_data.cast::<SchemaPrivateData>())
        });
    }
}

/// Allocates and wires an exported [`ArrowSchema`] backed by [`SchemaPrivateData`].
pub(crate) fn into_exported_schema(
    c_format: CString,
    c_name: CString,
    metadata: Option<Vec<u8>>,
    flags: i64,
    children: Vec<ArrowSchema>,
) -> ArrowSchema {
    // Derive all exported pointers after the final move; `release_arrow_schema` reclaims the box.
    let data = Box::leak(SchemaPrivateData::new(
        (c_format, c_name, metadata),
        (),
        children,
    ));
    let (format, name, metadata) = &data._kept_alive;
    ArrowSchema {
        format: format.as_ptr(),
        name: name.as_ptr(),
        metadata: metadata
            .as_ref()
            .map_or(ptr::null(), |m| m.as_ptr().cast::<c_char>()),
        flags,
        n_children: data._children.len() as i64,
        children: data.children_ptr(),
        dictionary: ptr::null_mut(),
        release: Some(release_arrow_schema),
        private_data: ptr::from_mut(data).cast(),
    }
}

/// Releases an exported [`ArrowArray`] backed by [`ArrayPrivateData`].
///
/// # Safety
/// `array` must be null or point to an [`ArrowArray`] produced by [`into_exported_array`] (or test
/// fixtures transferring an owned `Box<ArrayPrivateData>`).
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

/// Allocates and wires an exported [`ArrowArray`] backed by [`ArrayPrivateData`].
pub(crate) fn into_exported_array(
    length: i64,
    null_count: i64,
    buffer_ptrs: Vec<*const c_void>,
    kept_alive: Vec<Box<dyn Any>>,
    children: Vec<ArrowArray>,
) -> ArrowArray {
    let data = Box::leak(ArrayPrivateData::new(kept_alive, buffer_ptrs, children));
    ArrowArray {
        length,
        null_count,
        offset: 0,
        n_buffers: data._buffer_ptrs.len() as i64,
        n_children: data._children.len() as i64,
        buffers: table_ptr(&mut data._buffer_ptrs),
        children: data.children_ptr(),
        dictionary: ptr::null_mut(),
        release: Some(crate::arrow_ffi::export::release_arrow_array),
        private_data: ptr::from_mut(data).cast(),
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

/// Validates `(stream, out)`, runs `body` against `RawStreamState` under panic isolation, and
/// writes the exported descriptor into `out` on success.
///
/// # Safety
/// When non-null and aligned, `stream` must point to an [`ArrowArrayStream`] created by
/// [`into_exported_stream`] and `out` must point to a writable `T` slot.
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
            // SAFETY: `private_ptr` is non-null, aligned, and disjoint from `out`; its exclusive
            // borrow ends before `on_panic` executes if `body` unwinds, and `out` is writable.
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
            // SAFETY: `body`'s stack frame has unwound, so re-borrowing `private_ptr` to record
            // the diagnostic does not alias any live reference.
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
            // `private_data` points to the live `RawStreamState` created by `into_exported_stream`.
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
