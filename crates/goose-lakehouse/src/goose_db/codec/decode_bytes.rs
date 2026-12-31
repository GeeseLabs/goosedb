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

//! Thin `goose_vector::Vector` adapters over `goose_format::paged` dictionary and byte decoders.

use std::sync::Arc;
use std::sync::OnceLock;

use exn::Result;
use goose_format::FormatError;
use goose_format::paged::ByteViewSink;
use goose_format::paged::IntKind;
use goose_format::paged::PageDecodeScratch;
use goose_format::paged::decode_dict_codes_into;
use goose_format::paged::decode_dict_codes_selected_into;
use goose_format::paged::decode_dict_header;
use goose_format::paged::decode_dict_i64s;
use goose_format::paged::decode_plain_bytes_into;
use goose_format::paged::parse_plain_bytes_header;
use goose_format::paged::select_dict_codes_words;
use goose_format::paged::visit_dict_bytes;
use goose_format::paged::visit_plain_bytes;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantRef;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryView;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::ConstantVector;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::decode::decode_null_header;
use crate::goose_db::codec::decode::int_kind_from_data_type;
use crate::goose_db::codec::decode::selection_from_words;
use crate::goose_db::codec::decode::vector_from_int_kind_i64;
use crate::goose_db::codec::encode::bit_slice;
use crate::goose_db::codec::error::FormatResultExt as _;

pub(crate) struct OwnedViewSink<V: Copy + Default + From<StringView> + Send + Sync + 'static>(
    pub(crate) MutableBuffer<V>,
);

impl<V: Copy + Default + From<StringView> + Send + Sync + 'static> ByteViewSink
    for OwnedViewSink<V>
{
    #[inline]
    fn push_null(&mut self) {
        self.0.push(V::default());
    }

    #[inline]
    fn push_inline(&mut self, bytes: &[u8]) {
        self.0.push(V::from(StringView::new_inline(bytes)));
    }

    #[inline]
    fn push_out_of_line(&mut self, bytes: &[u8], slab_offset: u32) -> Result<(), FormatError> {
        let sv = StringView::try_new_out_of_line(bytes, 0, slab_offset)
            .map_err(|e| FormatError::internal(e.to_string()))?;
        self.0.push(V::from(sv));
        Ok(())
    }
}

pub(crate) struct ViewSink<'a, V: Copy + Default + From<StringView> + Send + Sync + 'static>(
    pub(crate) &'a mut MutableBuffer<V>,
);

impl<V: Copy + Default + From<StringView> + Send + Sync + 'static> ByteViewSink
    for ViewSink<'_, V>
{
    #[inline]
    fn push_null(&mut self) {
        self.0.push(V::default());
    }

    #[inline]
    fn push_inline(&mut self, bytes: &[u8]) {
        self.0.push(V::from(StringView::new_inline(bytes)));
    }

    #[inline]
    fn push_out_of_line(&mut self, bytes: &[u8], slab_offset: u32) -> Result<(), FormatError> {
        let sv = StringView::try_new_out_of_line(bytes, 0, slab_offset)
            .map_err(|e| FormatError::internal(e.to_string()))?;
        self.0.push(V::from(sv));
        Ok(())
    }
}

pub fn decode_dict_vector(
    bytes: &[u8],
    data_type: &DataType,
    narrow_decimal_i64: bool,
) -> Result<Vector, IoError> {
    let (count, body) = decode_dict_header(bytes).into_io()?;
    match data_type {
        DataType::Utf8 => {
            let mut b = StringViewBuilder::with_capacity(count);
            visit_dict_bytes(&body, count, "Utf8", |entry| {
                let s = std::str::from_utf8(entry)
                    .map_err(|_| FormatError::data_corruption("Invalid UTF-8 in Goose dict"))?;
                b.try_append_str(s)
                    .map_err(|e| FormatError::internal(e.to_string()))?;
                Ok(())
            })
            .into_io()?;
            Ok(Vector::Flat(b.finish()))
        }
        DataType::Binary => {
            let mut b = BinaryViewBuilder::with_capacity(count);
            visit_dict_bytes(&body, count, "Binary", |entry| {
                b.try_append(entry)
                    .map_err(|e| FormatError::internal(e.to_string()))?;
                Ok(())
            })
            .into_io()?;
            Ok(Vector::Flat(b.finish()))
        }
        dt => {
            let (kind, err_msg) = match dt {
                DataType::Decimal(precision, scale) if narrow_decimal_i64 => (
                    IntKind::NarrowDecimal {
                        precision: *precision,
                        scale: *scale,
                    },
                    "Invalid Decimal dict length",
                ),
                _ => (
                    int_kind_from_data_type(dt).ok_or_else(|| {
                        IoError::data_corruption("Unsupported data type for Goose dict")
                    })?,
                    "Invalid integer dict length",
                ),
            };
            let vals = decode_dict_i64s(&body, count, err_msg).into_io()?;
            Ok(vector_from_int_kind_i64(kind, &vals, None))
        }
    }
}

pub fn select_dict_codes(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    mask: &[bool],
    nulls: Option<&Bitmap>,
    initial_active: Option<&SelectivityVector>,
    tmp: &mut Vec<u64>,
) -> Result<SelectivityVector, IoError> {
    let sparse_rows = initial_active
        .filter(|s| s.active_count().saturating_mul(4) < num_rows)
        .map(SelectivityVector::to_indices);
    let active_bm = initial_active.and_then(SelectivityVector::bitmap);
    let words = select_dict_codes_words(
        body,
        num_rows,
        dict_len,
        mask,
        nulls.map(bit_slice),
        active_bm.map(bit_slice),
        sparse_rows.as_deref(),
        tmp,
    )
    .into_io()?;
    Ok(selection_from_words(words))
}

pub fn decode_dict_codes(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
) -> Result<AlignedBuffer<u32>, IoError> {
    let mut buf = MutableBuffer::<u32>::with_capacity(num_rows);
    buf.resize(num_rows, 0);
    decode_dict_codes_into(body, num_rows, dict_len, buf.as_mut_slice()).into_io()?;
    Ok(buf.freeze())
}

pub fn decode_dict_codes_selected(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    active_rows: &[u32],
) -> Result<AlignedBuffer<u32>, IoError> {
    let mut buf = MutableBuffer::<u32>::with_capacity(active_rows.len());
    buf.resize(active_rows.len(), 0);
    decode_dict_codes_selected_into(body, num_rows, dict_len, active_rows, buf.as_mut_slice())
        .into_io()?;
    Ok(buf.freeze())
}

pub fn decode_plain_bytes_owned(
    raw: Vec<u8>,
    num_rows: usize,
    data_type: &DataType,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let is_utf8 = match data_type {
        DataType::Utf8 => true,
        DataType::Binary => false,
        DataType::Variant => {
            let (nulls, body_start, all_null) = decode_null_header(&raw, num_rows)?;
            if all_null {
                return Ok(Vector::Constant(ConstantVector::new(
                    ScalarValue::Null(DataType::Variant),
                    num_rows,
                )));
            }
            return decode_plain_variant_to_vector(
                &raw[body_start..],
                num_rows,
                nulls,
                None,
                &mut scratch.tmp_u64,
            );
        }
        _ => exn::bail!(IoError::data_corruption(
            "Plain owned byte decoder called on non-bytes column"
        )),
    };
    let (nulls, body_start, all_null) = decode_null_header(&raw, num_rows)?;
    if all_null {
        return Ok(Vector::Constant(ConstantVector::new(
            ScalarValue::Null(data_type.clone()),
            num_rows,
        )));
    }
    let body = &raw[body_start..];
    let (_, _, data_start) = parse_plain_bytes_header(body, num_rows).into_io()?;
    let slab_base = body_start + data_start;
    if is_utf8 {
        let mut views = MutableBuffer::<StringView>::with_capacity(num_rows);
        let (_, used_slab, is_ascii) = decode_plain_bytes_into(
            body,
            slab_base,
            num_rows,
            nulls.as_ref().map(bit_slice),
            true,
            &mut scratch.tmp_u64,
            &mut ViewSink(&mut views),
        )
        .into_io()?;
        let buffers = if used_slab {
            Arc::new(vec![StringBuffer::Owned(Arc::new(raw))])
        } else {
            Arc::new(Vec::new())
        };
        Ok(Vector::Flat(FlatVector::Utf8 {
            views: views.freeze(),
            buffers,
            nulls,
            is_ascii,
        }))
    } else {
        let mut views = MutableBuffer::<BinaryView>::with_capacity(num_rows);
        let (_, used_slab, _) = decode_plain_bytes_into(
            body,
            slab_base,
            num_rows,
            nulls.as_ref().map(bit_slice),
            false,
            &mut scratch.tmp_u64,
            &mut ViewSink(&mut views),
        )
        .into_io()?;
        let buffers = if used_slab {
            Arc::new(vec![StringBuffer::Owned(Arc::new(raw))])
        } else {
            Arc::new(Vec::new())
        };
        Ok(Vector::Flat(FlatVector::Binary {
            views: views.freeze(),
            buffers,
            nulls,
        }))
    }
}

pub(crate) fn decode_plain_variant_to_vector(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
    active_rows: Option<&[u32]>,
    tmp: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    let init_bytes = if active_rows.is_none() { body.len() } else { 0 };
    let mut builder = VariantVectorBuilder::with_capacity_and_bytes(out_rows, init_bytes);
    visit_plain_bytes(
        body,
        num_rows,
        nulls.as_ref().map(bit_slice),
        active_rows,
        tmp,
        |row| {
            match row {
                None => builder.append_null(),
                Some(bytes) => {
                    let v = VariantRef::from_bytes(bytes).map_err(|_| {
                        FormatError::data_corruption("Invalid Variant payload in Goose page")
                    })?;
                    builder
                        .try_append_variant(v)
                        .map_err(|e| FormatError::internal(e.to_string()))?;
                }
            }
            Ok(())
        },
    )
    .into_io()?;
    Ok(Vector::Flat(builder.finish()))
}

/// Decoded stripe-level dictionary paired with a single shared `Arc<FlatVector>` for
/// dictionary-encoded `Utf8` pages and its precomputed allocation size.
#[derive(Clone, Debug)]
pub struct SharedDict {
    vector: Vector,
    utf8_values: Option<Arc<FlatVector>>,
    alloc_bytes: usize,
    byte_len_values: OnceLock<Option<Arc<FlatVector>>>,
    char_len_values: OnceLock<Option<Arc<FlatVector>>>,
}

impl SharedDict {
    pub fn from_vector(vector: Vector) -> Self {
        let (utf8_values, alloc_bytes) = match &vector {
            Vector::Flat(flat @ FlatVector::Utf8 { .. }) => {
                let mut bytes = 0usize;
                vector.visit_allocations(&mut |_, size| bytes = bytes.saturating_add(size));
                (Some(Arc::new(flat.clone())), bytes)
            }
            _ => (None, 0),
        };
        Self {
            vector,
            utf8_values,
            alloc_bytes,
            byte_len_values: OnceLock::new(),
            char_len_values: OnceLock::new(),
        }
    }

    #[inline]
    pub fn vector(&self) -> &Vector {
        &self.vector
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.vector.len()
    }

    #[inline]
    #[cfg_attr(
        not(feature = "test-utils"),
        expect(
            dead_code,
            reason = "Paired with len() for ColumnProjection dictionary evaluation"
        )
    )]
    pub fn is_empty(&self) -> bool {
        self.vector.is_empty()
    }

    #[inline]
    pub fn data_type(&self) -> DataType {
        self.vector.data_type()
    }

    #[inline]
    #[cfg_attr(
        not(feature = "test-utils"),
        expect(
            dead_code,
            reason = "Used by goose-lakehouse tests and ColumnProjection dictionary evaluation"
        )
    )]
    pub fn utf8_values(&self) -> Option<&Arc<FlatVector>> {
        self.utf8_values.as_ref()
    }

    /// Returns cached `O(|D|)` `ByteLen` (`char_length = false`) or `CharLen`
    /// (`char_length = true`) values computed once per stripe dictionary.
    pub fn length_values(&self, char_length: bool) -> Result<Option<Arc<FlatVector>>, IoError> {
        let slot = if char_length {
            &self.char_len_values
        } else {
            &self.byte_len_values
        };
        if let Some(cached) = slot.get() {
            return Ok(cached.clone());
        }
        let computed = self.compute_length_values(char_length)?;
        let _ = slot.set(computed.clone());
        Ok(computed)
    }

    fn compute_length_values(&self, char_length: bool) -> Result<Option<Arc<FlatVector>>, IoError> {
        let to_i32 = |n: usize| -> Result<i32, IoError> {
            i32::try_from(n).map_err(|_| IoError::overflow("String length exceeds INT").into())
        };
        match &self.vector {
            Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                is_ascii,
                ..
            }) => {
                let mut out = MutableBuffer::<i32>::with_capacity(views.len());
                if !char_length || *is_ascii {
                    for v in views.as_slice() {
                        out.push(to_i32(v.len as usize)?);
                    }
                } else {
                    for v in views.as_slice() {
                        let s = v.as_str(buffers);
                        let count = if s.is_ascii() {
                            s.len()
                        } else {
                            s.chars().count()
                        };
                        out.push(to_i32(count)?);
                    }
                }
                Ok(Some(Arc::new(FlatVector::Int32 {
                    values: out.freeze(),
                    nulls: None,
                })))
            }
            Vector::Flat(FlatVector::Binary { views, .. }) => {
                let mut out = MutableBuffer::<i32>::with_capacity(views.len());
                for v in views.as_slice() {
                    out.push(to_i32(v.0.len as usize)?);
                }
                Ok(Some(Arc::new(FlatVector::Int32 {
                    values: out.freeze(),
                    nulls: None,
                })))
            }
            _ => Ok(None),
        }
    }
}

pub(crate) fn materialize_dict_vector(
    dict: &SharedDict,
    indices: AlignedBuffer<u32>,
    nulls: Option<Bitmap>,
    narrow: bool,
) -> Vector {
    let nulls = nulls.filter(|bits| !bits.all_set());
    if let Some(shared_utf8) = &dict.utf8_values
        && dict.len() < indices.len()
    {
        let flat_width = std::mem::size_of::<StringView>();
        let bytes = indices
            .len()
            .saturating_mul(std::mem::size_of::<u32>())
            .saturating_add(dict.alloc_bytes);
        if bytes <= indices.len().saturating_mul(flat_width) {
            return Vector::Dictionary(DictionaryVector {
                indices,
                values: Arc::clone(shared_utf8),
                nulls,
            });
        }
    }
    let dict_vec = dict.vector();
    #[inline(always)]
    fn gather_flat<T: Copy + Default + Send + Sync + 'static>(
        d: &[T],
        codes: &[u32],
    ) -> AlignedBuffer<T> {
        let mut out = MutableBuffer::<T>::with_capacity(codes.len());
        out.resize(codes.len(), T::default());
        for (dst, &c) in out.as_mut_slice().iter_mut().zip(codes) {
            *dst = d[c as usize];
        }
        out.freeze()
    }
    let codes = indices.as_slice();
    match dict_vec {
        Vector::Flat(FlatVector::Int32 { values, .. }) => Vector::Flat(FlatVector::Int32 {
            values: gather_flat(values.as_slice(), codes),
            nulls,
        }),
        Vector::Flat(FlatVector::Int64 { values, .. }) => Vector::Flat(FlatVector::Int64 {
            values: gather_flat(values.as_slice(), codes),
            nulls,
        }),
        Vector::Flat(FlatVector::Date32 { values, .. }) => Vector::Flat(FlatVector::Date32 {
            values: gather_flat(values.as_slice(), codes),
            nulls,
        }),
        Vector::Flat(FlatVector::Decimal128 { values, .. }) if narrow => {
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_fn(codes.len(), |i| values[codes[i] as usize] as i64),
                nulls,
            })
        }
        Vector::Flat(FlatVector::Decimal128 {
            values,
            precision,
            scale,
            ..
        }) => Vector::Flat(FlatVector::Decimal128 {
            values: gather_flat(values.as_slice(), codes),
            precision: *precision,
            scale: *scale,
            nulls,
        }),
        _ => Vector::Flat(
            Vector::from_dictionary(indices, dict_vec.clone(), nulls)
                .expect("valid paged dictionary")
                .to_flat(),
        ),
    }
}
