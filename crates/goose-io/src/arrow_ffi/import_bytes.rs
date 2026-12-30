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

use crate::IoError;
use crate::arrow_ffi::import_schema::ImportedColKind;
use crate::arrow_ffi::raw::ArrowArrayView;
use crate::arrow_ffi::raw::FfiScalar;

pub(crate) trait ArrowOffset: FfiScalar {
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

pub(crate) trait ByteColumnSink {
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

pub(crate) struct VariantJsonSink {
    pub(crate) builder: VariantVectorBuilder,
    pub(crate) scratch: VariantBuilder,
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

pub(crate) fn import_views<T: Copy + Default + Send + Sync + 'static>(
    array: ArrowArrayView<'_>,
    nulls: Option<&Bitmap>,
    text: bool,
    convert: impl Fn(StringView) -> T,
) -> exn::Result<ImportedViews<T>, IoError> {
    let len = array.len();
    if array.n_buffers() < 2 {
        exn::bail!(IoError::data_corruption(
            "Arrow view requires validity and view buffers"
        ));
    }
    // Buffers are validity, views, `n` variadic data buffers and their sizes. Inline-only
    // producers may omit the empty sizes buffer. Views address data buffers with an `i32`.
    let n = array.n_buffers().saturating_sub(3);
    if n > i32::MAX as usize {
        exn::bail!(IoError::data_corruption("Too many Arrow byte view buffers"));
    }
    if len == 0 {
        array.check_elem_extent(16, 0)?;
        return Ok((MutableBuffer::new().freeze(), Arc::new(Vec::new())));
    }
    let sizes = if n > 0 {
        let bytes = n
            .checked_mul(8)
            .ok_or_else(|| IoError::data_corruption("Invalid Arrow byte view sizes"))?;
        array.byte_buffer(n + 2, bytes)?.as_chunks::<8>().0
    } else {
        &[]
    };
    let views_data = array.fixed_bytes(16)?;
    // The declared buffer count is untrusted, so resolve only the buffers that views reference.
    let mut slabs = BTreeMap::<usize, ViewSlab<'_>>::new();
    let mut buffers = Vec::new();
    let mut views = MutableBuffer::with_capacity(len);
    for (row, view) in views_data.as_chunks::<16>().0.iter().enumerate() {
        if nulls.is_some_and(|valid| !valid.is_set(row)) {
            views.push(T::default());
            continue;
        }
        let words = view.as_chunks::<4>().0;
        let word = |n: usize| {
            usize::try_from(i32::from_ne_bytes(words[n]))
                .map_err(|_| IoError::data_corruption("Negative Arrow byte view extent"))
        };
        let size = word(0)?;
        let value = if size <= StringView::INLINE_MAX {
            let bytes = &view[4..4 + size];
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
                btree_map::Entry::Vacant(slot) => {
                    let len = usize::try_from(i64::from_ne_bytes(sizes[k])).map_err(|_| {
                        IoError::data_corruption("Invalid Arrow byte view buffer size")
                    })?;
                    slot.insert(ViewSlab {
                        bytes: array.byte_buffer(k + 2, len)?,
                        copied: None,
                    })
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

fn fill_byte_sink<O: ArrowOffset, S: ByteColumnSink>(
    mut sink: S,
    offsets: &[O],
    data: &[u8],
    nulls: Option<&Bitmap>,
) -> exn::Result<FlatVector, IoError> {
    let label = O::LABEL;
    for (i, pair) in offsets.windows(2).enumerate() {
        let bytes = pair[0]
            .into_non_neg_usize()
            .zip(pair[1].into_non_neg_usize())
            .and_then(|(start, end)| data.get(start..end))
            .ok_or_else(|| {
                IoError::data_corruption(format!("Invalid ArrowArray {label} offset range"))
            })?;
        if nulls.is_some_and(|b| !b.is_set(i)) {
            sink.append_null();
        } else {
            sink.append_bytes(bytes, label)?;
        }
    }
    Ok(sink.finish())
}

pub(crate) fn import_arrow_bytes<O: ArrowOffset>(
    array: ArrowArrayView<'_>,
    nulls: Option<&Bitmap>,
    kind: &ImportedColKind,
) -> exn::Result<FlatVector, IoError> {
    let len = array.len();
    let as_variant = matches!(
        kind,
        ImportedColKind::VariantJsonUtf8 | ImportedColKind::VariantJsonLargeUtf8
    );
    let as_binary = matches!(kind, ImportedColKind::Binary | ImportedColKind::LargeBinary);
    array.require_buffers(3)?;
    if len == 0 {
        array.check_elem_extent(size_of::<O>(), 1)?;
        return Ok(if as_variant {
            VariantVectorBuilder::with_capacity(0).finish()
        } else if as_binary {
            BinaryViewBuilder::with_capacity(0).finish()
        } else {
            StringViewBuilder::with_capacity(0).finish()
        });
    }
    let offsets = array.offsets::<O>()?;
    let end = offsets[len]
        .into_non_neg_usize()
        .ok_or_else(|| IoError::data_corruption("Invalid ArrowArray final offset"))?;
    let data = array.byte_buffer(2, end)?;
    if as_variant {
        let sink = VariantJsonSink {
            builder: VariantVectorBuilder::with_capacity(len),
            scratch: VariantBuilder::new(),
        };
        fill_byte_sink(sink, &offsets, data, nulls)
    } else if as_binary {
        fill_byte_sink(BinaryViewBuilder::with_capacity(len), &offsets, data, nulls)
    } else {
        fill_byte_sink(StringViewBuilder::with_capacity(len), &offsets, data, nulls)
    }
}
