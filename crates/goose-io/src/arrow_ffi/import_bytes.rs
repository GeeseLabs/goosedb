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

//! Variable-width byte, UTF-8, view, fixed-size binary, and Variant JSON Arrow C imports.

use std::collections::BTreeMap;
use std::collections::btree_map;
use std::ptr;
use std::sync::Arc;

use goose_ir::VariantBuilder;
use goose_ir::variant::parse_json_into;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::VariantVectorBuilder;
use goose_vector::vector::StringViewBuilder;

use super::ArrowArray;
use super::import::check_offsets_extent;
use super::import::read_buffer_ptr;
use super::import_schema::ImportedColKind;
use crate::IoError;

pub(super) trait ArrowOffset: Copy {
    const LABEL: &'static str;
    fn into_non_neg_usize(self) -> Option<usize>;
}

impl ArrowOffset for i32 {
    const LABEL: &'static str = "Utf8";
    fn into_non_neg_usize(self) -> Option<usize> {
        usize::try_from(self).ok()
    }
}

impl ArrowOffset for i64 {
    const LABEL: &'static str = "LargeUtf8";
    fn into_non_neg_usize(self) -> Option<usize> {
        usize::try_from(self).ok()
    }
}

pub(super) trait ByteColumnSink {
    fn append_null(&mut self);
    fn append_bytes(&mut self, bytes: &[u8], offset_label: &str) -> exn::Result<(), IoError>;
    fn finish(self) -> FlatVector;
}

impl ByteColumnSink for StringViewBuilder {
    fn append_null(&mut self) {
        self.append_null();
    }

    fn append_bytes(&mut self, bytes: &[u8], offset_label: &str) -> exn::Result<(), IoError> {
        let s = std::str::from_utf8(bytes).map_err(|e| {
            IoError::data_corruption(format!("Invalid UTF-8 in Arrow {offset_label}: {e}"))
        })?;
        self.try_append_str(s).map_err(IoError::from_vector)
    }

    fn finish(self) -> FlatVector {
        self.finish()
    }
}

impl ByteColumnSink for BinaryViewBuilder {
    fn append_null(&mut self) {
        self.append_null();
    }

    fn append_bytes(&mut self, bytes: &[u8], _offset_label: &str) -> exn::Result<(), IoError> {
        self.try_append(bytes).map_err(IoError::from_vector)
    }

    fn finish(self) -> FlatVector {
        self.finish()
    }
}

pub(super) struct VariantJsonSink {
    pub(super) builder: VariantVectorBuilder,
    pub(super) scratch: VariantBuilder,
}

impl ByteColumnSink for VariantJsonSink {
    fn append_null(&mut self) {
        self.builder.append_null();
    }

    fn append_bytes(&mut self, bytes: &[u8], _offset_label: &str) -> exn::Result<(), IoError> {
        let s = std::str::from_utf8(bytes).map_err(|e| {
            IoError::data_corruption(format!("Invalid UTF-8 in Variant Arrow column: {e}"))
        })?;
        parse_json_into(s, &mut self.scratch).map_err(|e| {
            IoError::data_corruption(format!("Invalid JSON in goose.variant_json column: {e}"))
        })?;
        self.builder
            .try_append_builder(&mut self.scratch)
            .map_err(IoError::from_vector)
    }

    fn finish(self) -> FlatVector {
        self.builder.finish()
    }
}

/// Copy bytes into the output slabs while the producer owns its variadic buffers.
/// Inline values live in the view descriptor immediately after its length.
struct ViewSlab<'a> {
    bytes: &'a [u8],
    copied: Option<(u32, Option<&'a str>)>,
}

type ImportedViews<T> = (AlignedBuffer<T>, Arc<Vec<StringBuffer>>);

/// Borrows variadic data buffer `k` of a view array.
///
/// # Safety
/// `k` must be below the array's variadic buffer count and `sizes` must hold its sizes.
unsafe fn view_slab<'a>(
    array: &'a ArrowArray,
    sizes: *const i64,
    k: usize,
) -> exn::Result<ViewSlab<'a>, IoError> {
    // SAFETY: The sizes buffer contains one size per variadic buffer.
    let size = usize::try_from(unsafe { sizes.add(k).read_unaligned() })
        .ok()
        .filter(|&v| v <= isize::MAX as usize)
        .ok_or_else(|| IoError::data_corruption("Invalid Arrow byte view buffer size"))?;
    let raw = unsafe { read_buffer_ptr(array, k + 2)? }.cast::<u8>();
    let bytes = if size == 0 {
        &[]
    } else {
        if raw.is_null() {
            exn::bail!(IoError::data_corruption("Missing Arrow byte view data"));
        }
        // SAFETY: The producer supplies size readable bytes through release of this batch.
        unsafe { std::slice::from_raw_parts(raw, size) }
    };
    Ok(ViewSlab {
        bytes,
        copied: None,
    })
}

pub(super) unsafe fn import_views<T: Copy + Default + Send + Sync + 'static>(
    array: &ArrowArray,
    offset: usize,
    len: usize,
    nulls: Option<&Bitmap>,
    text: bool,
    convert: impl Fn(StringView) -> T,
) -> exn::Result<ImportedViews<T>, IoError> {
    if array.n_buffers < 2 {
        exn::bail!(IoError::data_corruption(
            "Arrow view requires validity and view buffers"
        ));
    }
    let data = unsafe { read_buffer_ptr(array, 1)? }.cast::<u8>();
    if len != 0 && (data.is_null() || offset + len > isize::MAX as usize / 16) {
        exn::bail!(IoError::data_corruption("Invalid Arrow byte view buffer"));
    }
    // Buffers are validity, views, `n` variadic data buffers and their sizes. Inline-only
    // producers may omit the empty sizes buffer. Views address data buffers with an `i32`.
    let n = usize::try_from(array.n_buffers)
        .unwrap_or(0)
        .saturating_sub(3);
    if n > i32::MAX as usize {
        exn::bail!(IoError::data_corruption("Too many Arrow byte view buffers"));
    }
    let sizes = if n > 0 {
        unsafe { read_buffer_ptr(array, n + 2)? }.cast::<i64>()
    } else {
        std::ptr::null()
    };
    if n > 0 && sizes.is_null() {
        exn::bail!(IoError::data_corruption("Missing Arrow byte view sizes"));
    }
    // The declared buffer count is untrusted, so resolve only the buffers that views reference.
    let mut slabs = BTreeMap::<usize, ViewSlab<'_>>::new();
    let mut buffers = Vec::new();
    let mut views = MutableBuffer::with_capacity(len);
    for row in 0..len {
        if nulls.is_some_and(|valid| !valid.is_set(row)) {
            views.push(T::default());
            continue;
        }
        // SAFETY: Every non-null row has a complete, possibly unaligned 16-byte Arrow view.
        let view = unsafe { data.add(16 * (offset + row)) };
        let word = |n: usize| {
            usize::try_from(unsafe { view.add(n * 4).cast::<i32>().read_unaligned() })
                .map_err(|_| IoError::data_corruption("Negative Arrow byte view extent"))
        };
        let size = word(0)?;
        let value = if size <= StringView::INLINE_MAX {
            let bytes = unsafe { std::slice::from_raw_parts(view.add(4), size) };
            if text {
                std::str::from_utf8(bytes)
                    .map_err(|_| IoError::data_corruption("Invalid inline Arrow UTF-8 view"))?;
            }
            StringView::new_inline(bytes)
        } else {
            let k = word(2)?;
            if k >= n {
                exn::bail!(IoError::data_corruption("Missing Arrow byte view buffer"));
            }
            let slab = match slabs.entry(k) {
                btree_map::Entry::Occupied(slab) => slab.into_mut(),
                // SAFETY: `k < n`, so data buffer `k + 2` and size slot `k` exist.
                btree_map::Entry::Vacant(slot) => {
                    slot.insert(unsafe { view_slab(array, sizes, k)? })
                }
            };
            let pos = word(3)?;
            let end = pos
                .checked_add(size)
                .filter(|&v| v <= slab.bytes.len())
                .ok_or_else(|| IoError::data_corruption("Arrow byte view exceeds buffer"))?;
            let (id, utf8) = *slab.copied.get_or_insert_with(|| {
                let id = buffers.len() as u32;
                buffers.push(StringBuffer::Aligned(AlignedBuffer::from_slice(slab.bytes)));
                (
                    id,
                    if text {
                        std::str::from_utf8(slab.bytes).ok()
                    } else {
                        None
                    },
                )
            });
            let bytes = &slab.bytes[pos..end];
            if text
                && !utf8.map_or_else(
                    || std::str::from_utf8(bytes).is_ok(),
                    |s| s.is_char_boundary(pos) && s.is_char_boundary(end),
                )
            {
                exn::bail!(IoError::data_corruption(
                    "Invalid out-of-line Arrow UTF-8 view"
                ));
            }
            StringView::try_new_out_of_line(bytes, id, pos as u32).map_err(IoError::from_vector)?
        };
        views.push(convert(value));
    }
    Ok((views.freeze(), Arc::new(buffers)))
}

unsafe fn fill_byte_sink<O: ArrowOffset, S: ByteColumnSink>(
    mut sink: S,
    off_ptr: *const O,
    data_ptr: *const u8,
    offset: usize,
    len: usize,
    nulls: Option<&Bitmap>,
) -> exn::Result<FlatVector, IoError> {
    let label = O::LABEL;
    for i in 0..len {
        if nulls.is_some_and(|b| !b.is_set(i)) {
            sink.append_null();
            continue;
        }
        // SAFETY: `offset + i + 1 <= array.offset + array.length`.
        let start = unsafe { ptr::read_unaligned(off_ptr.add(offset + i)) };
        let end = unsafe { ptr::read_unaligned(off_ptr.add(offset + i + 1)) };
        let (Some(start), Some(end)) = (start.into_non_neg_usize(), end.into_non_neg_usize())
        else {
            exn::bail!(IoError::data_corruption(format!(
                "Invalid ArrowArray {label} offset range"
            )));
        };
        if end < start {
            exn::bail!(IoError::data_corruption(format!(
                "Invalid ArrowArray {label} offset range"
            )));
        }
        if end > isize::MAX as usize {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArray {label} data extent overflow"
            )));
        }
        let slice_len = end - start;
        let bytes = if slice_len == 0 {
            &[][..]
        } else {
            if data_ptr.is_null() {
                exn::bail!(IoError::data_corruption(format!(
                    "ArrowArray {label} data buffer is null for non-empty string"
                )));
            }
            // SAFETY: Offset range is valid within Arrow string data buffer.
            unsafe { std::slice::from_raw_parts(data_ptr.add(start), slice_len) }
        };
        sink.append_bytes(bytes, label)?;
    }
    Ok(sink.finish())
}

pub(super) unsafe fn import_arrow_bytes<O: ArrowOffset>(
    array: &ArrowArray,
    offset: usize,
    len: usize,
    nulls: Option<&Bitmap>,
    kind: &ImportedColKind,
) -> exn::Result<FlatVector, IoError> {
    let as_variant = matches!(
        kind,
        ImportedColKind::VariantJsonUtf8 | ImportedColKind::VariantJsonLargeUtf8
    );
    let as_binary = matches!(kind, ImportedColKind::Binary | ImportedColKind::LargeBinary);
    if len == 0 {
        return Ok(if as_variant {
            VariantVectorBuilder::with_capacity(0).finish()
        } else if as_binary {
            BinaryViewBuilder::with_capacity(0).finish()
        } else {
            StringViewBuilder::with_capacity(0).finish()
        });
    }
    check_offsets_extent::<O>(offset, len)?;
    // SAFETY: Buffer 1 = `O` offsets (length >= offset + len + 1), Buffer 2 = UTF-8 bytes.
    let off_ptr = unsafe { read_buffer_ptr(array, 1)? } as *const O;
    let data_ptr = unsafe { read_buffer_ptr(array, 2)? } as *const u8;
    if off_ptr.is_null() {
        exn::bail!(IoError::data_corruption(format!(
            "ArrowArray {} offsets buffer is null",
            O::LABEL
        )));
    }
    if as_variant {
        let sink = VariantJsonSink {
            builder: VariantVectorBuilder::with_capacity(len),
            scratch: VariantBuilder::new(),
        };
        // SAFETY: `off_ptr` and `data_ptr` validated above and bounds match Arrow C layout.
        unsafe { fill_byte_sink(sink, off_ptr, data_ptr, offset, len, nulls) }
    } else {
        if as_binary {
            // SAFETY: Buffers and offsets follow Arrow C variable-width layout.
            return unsafe {
                fill_byte_sink(
                    BinaryViewBuilder::with_capacity(len),
                    off_ptr,
                    data_ptr,
                    offset,
                    len,
                    nulls,
                )
            };
        }
        let sink = StringViewBuilder::with_capacity(len);
        // SAFETY: `off_ptr` and `data_ptr` validated above and bounds match Arrow C layout.
        unsafe { fill_byte_sink(sink, off_ptr, data_ptr, offset, len, nulls) }
    }
}
