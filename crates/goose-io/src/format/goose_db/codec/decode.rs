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

//! Thin zero-copy `goose_vector::Vector` page, dictionary, sub-column, `GOF1` offsets, and
//! `VariantShredded` decoding bridge over `goose-format`.

use std::sync::Arc;
use std::sync::OnceLock;

use exn::Result;
use goose_format::FormatError;
use goose_format::fsst::FsstTable;
use goose_format::paged::BitSlice;
use goose_format::paged::ByteViewSink;
use goose_format::paged::ConstantRaw;
use goose_format::paged::DecodedPageOffsets;
use goose_format::paged::DecodedShreddedVariantPage;
pub use goose_format::paged::IntKind;
use goose_format::paged::IntSliceOut;
use goose_format::paged::NullHeaderRaw;
use goose_format::paged::OffsetsBoolOut;
use goose_format::paged::OffsetsLengthOut;
use goose_format::paged::PageDecodeOutput;
pub use goose_format::paged::PageDecodeScratch;
use goose_format::paged::PageDecompressor;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageEntry;
use goose_format::paged::SelectionWords;
use goose_format::paged::ShredScalar;
use goose_format::paged::StripeDecomp;
use goose_format::paged::SubBlockEntry;
use goose_format::paged::ValidityMask;
#[cfg(feature = "test-utils")]
use goose_format::paged::decode_byte_stream_split_with_output;
use goose_format::paged::decode_dict_codes_into;
use goose_format::paged::decode_dict_codes_selected_into;
use goose_format::paged::decode_dict_header;
use goose_format::paged::decode_dict_i64s;
use goose_format::paged::decode_null_header_is_valid_out;
use goose_format::paged::decode_null_header_raw;
use goose_format::paged::decode_page_with_output;
use goose_format::paged::decode_pfor_with_output;
use goose_format::paged::decode_plain_bytes_owned_with_output;
use goose_format::paged::decode_utf8_fsst_with_output;
use goose_format::paged::decompress_sub_block;
use goose_format::paged::fill_selected_words_from_le_bytes;
use goose_format::paged::fill_words_from_le_bytes;
use goose_format::paged::select_dict_codes_words;
use goose_format::paged::visit_dict_bytes;
use goose_format::paged::visit_plain_bytes;
use goose_format::schema::GooseField;
use goose_format::schema::PhysicalType;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::eval_early_predicates;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::VariantBuilder;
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
use goose_vector::VariantSlice;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::encode::bit_slice;
use crate::goose_db::codec::predicates::to_format_predicates;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::codec::schema::format_scalar_to_ir;
use crate::goose_db::codec::schema::goose_field_from_ir;

#[inline]
pub(crate) fn bitmap_from_words(words: Vec<u64>, len: usize) -> Bitmap {
    Bitmap::from_raw_words(AlignedBuffer::from_slice(&words), len)
}

#[inline]
fn bitmap_from_fill(len: usize, fill: impl FnOnce(&mut [u64])) -> Bitmap {
    let mut buf = MutableBuffer::<u64>::zeroed(len.div_ceil(64));
    fill(buf.as_mut_slice());
    Bitmap::from_raw_words(buf.freeze(), len)
}

#[inline]
pub(crate) fn bitmap_from_validity_mask(mask: &ValidityMask) -> Bitmap {
    bitmap_from_fill(mask.len(), |dst| {
        fill_words_from_le_bytes(mask.as_bytes(), mask.len(), dst);
    })
}

#[inline]
pub(crate) fn selection_from_words(sel: SelectionWords) -> SelectivityVector {
    match sel {
        SelectionWords::Empty { len } => SelectivityVector::empty(len),
        SelectionWords::All { len } => SelectivityVector::all(len),
        SelectionWords::Words { words, len } => {
            SelectivityVector::from_bitmap(bitmap_from_words(words, len))
        }
    }
}

pub(crate) fn decode_null_header(
    raw: &[u8],
    num_rows: usize,
) -> Result<(Option<Bitmap>, usize, bool), IoError> {
    match decode_null_header_raw(raw, num_rows).into_io()? {
        (NullHeaderRaw::AllValid, end) => Ok((None, end, false)),
        (NullHeaderRaw::AllNull, end) => Ok((Some(Bitmap::new_all_unset(num_rows)), end, true)),
        (NullHeaderRaw::Bitmap(bytes), end) => Ok((
            Some(bitmap_from_fill(num_rows, |dst| {
                fill_words_from_le_bytes(bytes, num_rows, dst);
            })),
            end,
            false,
        )),
    }
}

pub(crate) fn decode_null_header_selected(
    raw: &[u8],
    num_rows: usize,
    active_rows: &[u32],
) -> Result<(Option<Bitmap>, usize, bool), IoError> {
    match decode_null_header_raw(raw, num_rows).into_io()? {
        (NullHeaderRaw::AllValid, end) => Ok((None, end, false)),
        (NullHeaderRaw::AllNull, end) => {
            Ok((Some(Bitmap::new_all_unset(active_rows.len())), end, true))
        }
        (NullHeaderRaw::Bitmap(bytes), end) => {
            let mut any_null = false;
            let mut any_valid = false;
            let bm = bitmap_from_fill(active_rows.len(), |dst| {
                (any_null, any_valid) = fill_selected_words_from_le_bytes(bytes, active_rows, dst);
            });
            if !any_valid {
                Ok((Some(bm), end, true))
            } else if !any_null {
                Ok((None, end, false))
            } else {
                Ok((Some(bm), end, false))
            }
        }
    }
}

pub fn int_kind_from_data_type(dt: &DataType) -> Option<IntKind> {
    Some(match *dt {
        DataType::Int8 => IntKind::Int8,
        DataType::Int16 => IntKind::Int16,
        DataType::Int32 => IntKind::Int32,
        DataType::Int64 => IntKind::Int64,
        DataType::UInt8 => IntKind::UInt8,
        DataType::UInt16 => IntKind::UInt16,
        DataType::UInt32 => IntKind::UInt32,
        DataType::Date32 => IntKind::Date32,
        DataType::TimestampMicros => IntKind::TimestampMicros,
        _ => return None,
    })
}

pub(crate) fn int_like_kind(field: &Field, physical_type: PhysicalType) -> Option<IntKind> {
    match &field.data_type {
        DataType::Decimal(precision, scale) if physical_type == PhysicalType::Int64 => {
            Some(IntKind::NarrowDecimal {
                precision: *precision,
                scale: *scale,
            })
        }
        DataType::TimestampMicros if physical_type == PhysicalType::Int128 => None,
        dt => int_kind_from_data_type(dt),
    }
}

fn fill_int_kind_vector(
    kind: IntKind,
    len: usize,
    nulls: Option<Bitmap>,
    fill: impl FnOnce(&mut IntSliceOut<'_>) -> Result<(), FormatError>,
) -> Result<Vector, FormatError> {
    macro_rules! fill_prim {
        ($ty:ty, $slice_var:ident, $flat_var:ident) => {{
            let mut b = MutableBuffer::<$ty>::zeroed(len);
            fill(&mut IntSliceOut::$slice_var(b.as_mut_slice()))?;
            FlatVector::$flat_var {
                values: b.freeze(),
                nulls,
            }
        }};
    }
    let flat = match kind {
        IntKind::Int8 => fill_prim!(i8, I8, Int8),
        IntKind::Int16 => fill_prim!(i16, I16, Int16),
        IntKind::Int32 => fill_prim!(i32, I32, Int32),
        IntKind::Int64 => fill_prim!(i64, I64, Int64),
        IntKind::UInt8 => fill_prim!(u8, U8, UInt8),
        IntKind::UInt16 => fill_prim!(u16, U16, UInt16),
        IntKind::UInt32 => fill_prim!(u32, U32, UInt32),
        IntKind::Date32 => fill_prim!(i32, I32, Date32),
        IntKind::TimestampMicros => fill_prim!(i64, TimestampMicros, TimestampMicros),
        IntKind::NarrowDecimal { precision, scale } => {
            let mut b = MutableBuffer::<i128>::zeroed(len);
            fill(&mut IntSliceOut::Decimal128(b.as_mut_slice()))?;
            FlatVector::Decimal128 {
                values: b.freeze(),
                precision,
                scale,
                nulls,
            }
        }
    };
    Ok(Vector::Flat(flat))
}

pub fn vector_from_int_kind_i64(kind: IntKind, vals: &[i64], nulls: Option<Bitmap>) -> Vector {
    if matches!(kind, IntKind::Int64) {
        return Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(vals),
            nulls,
        });
    }
    fill_int_kind_vector(kind, vals.len(), nulls, |dst| {
        dst.fill_from_i64(vals);
        Ok(())
    })
    .expect("infallible slice fill")
}

// =============================================================================
// Zero-copy ByteViewSink, SharedDict, and VariantShredded assembly
// =============================================================================

struct OwnedViewSink<V: Copy + Default + From<StringView> + Send + Sync + 'static>(
    MutableBuffer<V>,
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

#[inline]
fn slab_buffers(slab: Option<Vec<u8>>) -> Arc<Vec<StringBuffer>> {
    match slab {
        Some(s) if !s.is_empty() => Arc::new(vec![StringBuffer::Owned(Arc::new(s))]),
        _ => Arc::new(Vec::new()),
    }
}

macro_rules! decode_bytes_vec {
    ($is_utf8:expr, $rows:expr, $nulls:expr, |$null_slice:ident, $sink:ident| $body:block) => {{
        let $null_slice = $nulls.as_ref().map(bit_slice);
        if $is_utf8 {
            let mut $sink = OwnedViewSink(MutableBuffer::<StringView>::with_capacity($rows));
            let (slab, is_ascii): (Option<Vec<u8>>, bool) = $body?;
            Ok(Vector::Flat(FlatVector::Utf8 {
                views: $sink.0.freeze(),
                buffers: slab_buffers(slab),
                nulls: $nulls,
                is_ascii,
            }))
        } else {
            let mut $sink = OwnedViewSink(MutableBuffer::<BinaryView>::with_capacity($rows));
            let (slab, _): (Option<Vec<u8>>, bool) = $body?;
            Ok(Vector::Flat(FlatVector::Binary {
                views: $sink.0.freeze(),
                buffers: slab_buffers(slab),
                nulls: $nulls,
            }))
        }
    }};
}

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

    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.vector.is_empty()
    }

    #[inline]
    pub(crate) fn data_type(&self) -> DataType {
        self.vector.data_type()
    }

    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn utf8_values(&self) -> Option<&Arc<FlatVector>> {
        self.utf8_values.as_ref()
    }

    pub fn length_values(&self, char_length: bool) -> Result<Option<Arc<FlatVector>>, IoError> {
        let slot = if char_length {
            &self.char_len_values
        } else {
            &self.byte_len_values
        };
        if let Some(cached) = slot.get() {
            return Ok(cached.clone());
        }
        let to_i32 = |n: usize| -> Result<i32, IoError> {
            i32::try_from(n).map_err(|_| IoError::overflow("String length exceeds INT").into())
        };
        let computed = match &self.vector {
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
                        let c = if s.is_ascii() {
                            s.len()
                        } else {
                            s.chars().count()
                        };
                        out.push(to_i32(c)?);
                    }
                }
                Some(Arc::new(FlatVector::Int32 {
                    values: out.freeze(),
                    nulls: None,
                }))
            }
            Vector::Flat(FlatVector::Binary { views, .. }) => {
                let mut out = MutableBuffer::<i32>::with_capacity(views.len());
                for v in views.as_slice() {
                    out.push(to_i32(v.0.len as usize)?);
                }
                Some(Arc::new(FlatVector::Int32 {
                    values: out.freeze(),
                    nulls: None,
                }))
            }
            _ => None,
        };
        let _ = slot.set(computed.clone());
        Ok(computed)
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

pub fn decode_dict_codes(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
) -> Result<AlignedBuffer<u32>, IoError> {
    let mut buf = MutableBuffer::<u32>::zeroed(num_rows);
    decode_dict_codes_into(body, num_rows, dict_len, buf.as_mut_slice()).into_io()?;
    Ok(buf.freeze())
}

pub fn decode_dict_codes_selected(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    active_rows: &[u32],
) -> Result<AlignedBuffer<u32>, IoError> {
    let mut buf = MutableBuffer::<u32>::zeroed(active_rows.len());
    decode_dict_codes_selected_into(body, num_rows, dict_len, active_rows, buf.as_mut_slice())
        .into_io()?;
    Ok(buf.freeze())
}

pub(crate) fn select_dict_codes(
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

pub(crate) fn materialize_dict_vector(
    dict: &SharedDict,
    indices: AlignedBuffer<u32>,
    nulls: Option<Bitmap>,
    narrow: bool,
) -> Vector {
    let nulls = nulls.filter(|bits| !bits.all_set());
    if let Some(shared_utf8) = &dict.utf8_values
        && dict.len() < indices.len()
        && indices
            .len()
            .saturating_mul(std::mem::size_of::<u32>())
            .saturating_add(dict.alloc_bytes)
            <= indices
                .len()
                .saturating_mul(std::mem::size_of::<StringView>())
    {
        return Vector::Dictionary(DictionaryVector {
            indices,
            values: Arc::clone(shared_utf8),
            nulls,
        });
    }
    let dict_vec = dict.vector();
    fn gather_flat<T: Copy + Default + Send + Sync + 'static>(
        d: &[T],
        codes: &[u32],
    ) -> AlignedBuffer<T> {
        AlignedBuffer::from_fn(codes.len(), |i| d[codes[i] as usize])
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

fn assemble_shredded_variant(
    decoded: DecodedShreddedVariantPage<'_>,
    num_rows: usize,
    active: Option<&[u32]>,
) -> Result<Vector, FormatError> {
    let invalid = || FormatError::data_corruption("Invalid Goose shredded Variant page");
    let len = active.map_or(num_rows, <[u32]>::len);
    let mut result = VariantVectorBuilder::with_capacity_and_bytes(len, 0);
    let mut builder = VariantBuilder::new();
    for i in 0..len {
        let row = active.map_or(i, |rows| rows[i] as usize);
        let mut keys = 0;
        if let Some(offset) = decoded.residual_offsets[row] {
            let parsed = decoded.residual_rows[offset as usize]
                .map(|b| VariantRef::from_bytes(b).map_err(|_| invalid()))
                .transpose()?;
            let Some(VariantRef::Object(object)) = parsed else {
                if decoded.columns.iter().any(|c| !c.is_null(i)) {
                    exn::bail!(invalid());
                }
                match parsed {
                    Some(v) => result
                        .try_append_variant(v)
                        .map_err(|e| FormatError::internal(e.to_string()))?,
                    None => result.append_null(),
                }
                continue;
            };
            builder.begin_object();
            for (key, v) in object.iter() {
                builder
                    .add_string(key)
                    .map_err(|e| FormatError::internal(e.to_string()))?;
                builder
                    .add_value(v)
                    .map_err(|e| FormatError::internal(e.to_string()))?;
                keys += 1;
            }
        } else {
            builder.begin_object();
        }
        for column in &decoded.columns {
            if !column.is_null(i) {
                builder
                    .add_string(column.key)
                    .map_err(|e| FormatError::internal(e.to_string()))?;
                match column.value_at(i)? {
                    ShredScalar::Int(v) => builder.add_i64(v),
                    ShredScalar::UInt(v) => builder.add_u64(v),
                    ShredScalar::Float(v) => builder.add_f64(v),
                    ShredScalar::Bool(v) => builder.add_bool(v),
                    ShredScalar::String(s) => builder
                        .add_string(s)
                        .map_err(|e| FormatError::internal(e.to_string()))?,
                    ShredScalar::Decimal(value, scale) => {
                        goose_ir::decimal::check_unbounded(value, scale).map_err(|_| invalid())?;
                        builder.add_decimal128(value, scale);
                    }
                }
                keys += 1;
            }
        }
        if builder
            .end_object_with_key_count()
            .map_err(|e| FormatError::internal(e.to_string()))?
            != keys
        {
            exn::bail!(invalid());
        }
        result
            .try_append_builder(&mut builder)
            .map_err(|e| FormatError::internal(e.to_string()))?;
    }
    Ok(Vector::Flat(result.finish()))
}

// =============================================================================
// Zero-copy PageDecodeOutput implementation
// =============================================================================

struct VectorPageOutput<'a> {
    data_type: &'a DataType,
    dict: Option<&'a SharedDict>,
}

impl<'a> VectorPageOutput<'a> {
    fn new(data_type: &'a DataType, dict: Option<&'a SharedDict>) -> Self {
        Self { data_type, dict }
    }
}

fn vec_from_bool_out(out: OffsetsBoolOut) -> Vector {
    match out {
        OffsetsBoolOut::AllNull { rows } => Vector::new_null(DataType::Boolean, rows),
        OffsetsBoolOut::Constant { value, rows, nulls } => match nulls {
            None => Vector::Constant(ConstantVector::new(ScalarValue::Boolean(value), rows)),
            Some(w) => Vector::Flat(FlatVector::Boolean {
                values: if value {
                    Bitmap::new_all_set(rows)
                } else {
                    Bitmap::new_all_unset(rows)
                },
                nulls: Some(bitmap_from_words(w, rows)),
            }),
        },
        OffsetsBoolOut::Flat { words, rows, nulls } => Vector::Flat(FlatVector::Boolean {
            values: bitmap_from_words(words, rows),
            nulls: nulls.map(|w| bitmap_from_words(w, rows)),
        }),
    }
}

macro_rules! prim_fill_method {
    ($fn_name:ident, $ty:ty, $flat_var:ident) => {
        fn $fn_name(
            &mut self,
            rows: usize,
            nulls: Option<Bitmap>,
            fill: impl FnOnce(&mut [$ty]) -> Result<(), FormatError>,
        ) -> Result<Vector, FormatError> {
            let mut b = MutableBuffer::<$ty>::zeroed(rows);
            fill(b.as_mut_slice())?;
            Ok(Vector::Flat(FlatVector::$flat_var {
                values: b.freeze(),
                nulls,
            }))
        }
    };
}

fn fill_const_prim<T: Copy + Default + Send + Sync + 'static>(
    val: T,
    rows: usize,
) -> AlignedBuffer<T> {
    let mut b = MutableBuffer::<T>::with_capacity(rows);
    b.resize(rows, val);
    b.freeze()
}

fn nullable_constant_vector(
    scalar: ScalarValue,
    rows: usize,
    nulls: Bitmap,
) -> Result<Vector, FormatError> {
    macro_rules! prim_const {
        ($v:expr, $var:ident) => {
            FlatVector::$var {
                values: fill_const_prim($v, rows),
                nulls: Some(nulls),
            }
        };
    }
    let flat = match scalar {
        ScalarValue::Null(dt) => return Ok(Vector::new_null(dt, rows)),
        ScalarValue::Boolean(v) => FlatVector::Boolean {
            values: if v {
                Bitmap::new_all_set(rows)
            } else {
                Bitmap::new_all_unset(rows)
            },
            nulls: Some(nulls),
        },
        ScalarValue::Int8(v) => prim_const!(v, Int8),
        ScalarValue::Int16(v) => prim_const!(v, Int16),
        ScalarValue::Int32(v) => prim_const!(v, Int32),
        ScalarValue::Int64(v) => prim_const!(v, Int64),
        ScalarValue::UInt8(v) => prim_const!(v, UInt8),
        ScalarValue::UInt16(v) => prim_const!(v, UInt16),
        ScalarValue::UInt32(v) => prim_const!(v, UInt32),
        ScalarValue::UInt64(v) => prim_const!(v, UInt64),
        ScalarValue::Float32(v) => prim_const!(v, Float32),
        ScalarValue::Float64(v) => prim_const!(v, Float64),
        ScalarValue::Date32(v) => prim_const!(v, Date32),
        ScalarValue::TimestampMicros(v) => prim_const!(v, TimestampMicros),
        ScalarValue::Decimal128(v, precision, scale) => FlatVector::Decimal128 {
            values: fill_const_prim(v, rows),
            precision,
            scale,
            nulls: Some(nulls),
        },
        ScalarValue::Utf8(s) => {
            let bytes = s.as_bytes();
            let is_ascii = s.is_ascii();
            let (view, buffers) = if bytes.len() <= StringView::INLINE_MAX {
                (StringView::new_inline(bytes), Vec::new())
            } else {
                let view = StringView::try_new_out_of_line(bytes, 0, 0)
                    .map_err(|e| FormatError::internal(e.to_string()))?;
                (view, vec![StringBuffer::from(s.into_bytes())])
            };
            FlatVector::Utf8 {
                views: fill_const_prim(view, rows),
                buffers: std::sync::Arc::new(buffers),
                nulls: Some(nulls),
                is_ascii,
            }
        }
        ScalarValue::Binary(b) => {
            let (view, buffers) = if b.len() <= StringView::INLINE_MAX {
                (BinaryView(StringView::new_inline(&b)), Vec::new())
            } else {
                let view = BinaryView(
                    StringView::try_new_out_of_line(&b, 0, 0)
                        .map_err(|e| FormatError::internal(e.to_string()))?,
                );
                (view, vec![StringBuffer::from(b)])
            };
            FlatVector::Binary {
                views: fill_const_prim(view, rows),
                buffers: std::sync::Arc::new(buffers),
                nulls: Some(nulls),
            }
        }
        ScalarValue::Variant(v) => {
            let bytes = v.as_bytes();
            let len = u32::try_from(bytes.len())
                .map_err(|_| FormatError::data_corruption("Constant Variant exceeds u32 length"))?;
            let slice = VariantSlice { offset: 0, len };
            FlatVector::Variant {
                slices: fill_const_prim(slice, rows),
                arena: AlignedBuffer::from_slice(bytes),
                nulls: Some(nulls),
            }
        }
        other => {
            exn::bail!(FormatError::data_corruption(format!(
                "Unsupported nullable constant page type {:?}",
                other.data_type()
            )));
        }
    };
    Ok(Vector::Flat(flat))
}

impl PageDecodeOutput for VectorPageOutput<'_> {
    type Output = Vector;
    type Bitmap = Bitmap;
    type Utf8Sink = OwnedViewSink<StringView>;
    type BinarySink = OwnedViewSink<BinaryView>;

    fn bitmap_from_fill(&mut self, rows: usize, fill: impl FnOnce(&mut [u64])) -> Bitmap {
        bitmap_from_fill(rows, fill)
    }

    fn bitmap_slice(bitmap: &Bitmap) -> BitSlice<'_> {
        bit_slice(bitmap)
    }

    fn all_null(&mut self, rows: usize, _field: &GooseField, narrow_i64: bool) -> Vector {
        let dt = if narrow_i64 {
            &DataType::Int64
        } else {
            self.data_type
        };
        Vector::new_null(dt.clone(), rows)
    }

    fn constant(
        &mut self,
        value: ConstantRaw<'_>,
        rows: usize,
        nulls: Option<Bitmap>,
    ) -> Result<Vector, FormatError> {
        let scalar = match value {
            ConstantRaw::Scalar(s) => format_scalar_to_ir(s),
            ConstantRaw::Variant(b) => ScalarValue::Variant(
                VariantRef::from_bytes(b)
                    .map_err(|_| FormatError::data_corruption("Invalid Variant in Constant page"))?
                    .to_owned(),
            ),
        };
        let Some(bm) = nulls else {
            return Ok(Vector::Constant(ConstantVector::new(scalar, rows)));
        };
        nullable_constant_vector(scalar, rows, bm)
    }

    fn bool_bitmap(&mut self, values: Bitmap, nulls: Option<Bitmap>) -> Vector {
        Vector::Flat(FlatVector::Boolean { values, nulls })
    }

    fn int_kind_fill(
        &mut self,
        kind: IntKind,
        rows: usize,
        nulls: Option<Bitmap>,
        fill: impl FnOnce(&mut IntSliceOut<'_>) -> Result<(), FormatError>,
    ) -> Result<Vector, FormatError> {
        fill_int_kind_vector(kind, rows, nulls, fill)
    }

    prim_fill_method!(u64_fill, u64, UInt64);
    prim_fill_method!(f32_fill, f32, Float32);
    prim_fill_method!(f64_fill, f64, Float64);
    prim_fill_method!(timestamp_micros_fill, i64, TimestampMicros);

    fn f32_le_bytes(&mut self, le_bytes: &[u8], rows: usize, nulls: Option<Bitmap>) -> Vector {
        let mut b = MutableBuffer::<f32>::with_capacity(rows);
        b.extend_from_le_bytes(le_bytes);
        Vector::Flat(FlatVector::Float32 {
            values: b.freeze(),
            nulls,
        })
    }

    fn f64_le_bytes(&mut self, le_bytes: &[u8], rows: usize, nulls: Option<Bitmap>) -> Vector {
        let mut b = MutableBuffer::<f64>::with_capacity(rows);
        b.extend_from_le_bytes(le_bytes);
        Vector::Flat(FlatVector::Float64 {
            values: b.freeze(),
            nulls,
        })
    }

    fn decimal128_fill(
        &mut self,
        rows: usize,
        precision: u8,
        scale: i8,
        nulls: Option<Bitmap>,
        fill: impl FnOnce(&mut [i128]) -> Result<(), FormatError>,
    ) -> Result<Vector, FormatError> {
        let mut b = MutableBuffer::<i128>::zeroed(rows);
        fill(b.as_mut_slice())?;
        Ok(Vector::Flat(FlatVector::Decimal128 {
            values: b.freeze(),
            precision,
            scale,
            nulls,
        }))
    }

    fn dict_codes(
        &mut self,
        rows: usize,
        nulls: Option<Bitmap>,
        narrow_i64: bool,
        fill: impl FnOnce(&mut [u32]) -> Result<(), FormatError>,
    ) -> Result<Vector, FormatError> {
        let dict = self.dict.ok_or_else(|| {
            FormatError::data_corruption("Missing dictionary for DictBitPack page")
        })?;
        let mut buf = MutableBuffer::<u32>::zeroed(rows);
        fill(buf.as_mut_slice())?;
        Ok(materialize_dict_vector(
            dict,
            buf.freeze(),
            nulls,
            narrow_i64,
        ))
    }

    fn utf8_with_sink(
        &mut self,
        rows: usize,
        nulls: Option<Bitmap>,
        fill: impl FnOnce(
            &mut Self::Utf8Sink,
            Option<BitSlice<'_>>,
        ) -> Result<(Option<Vec<u8>>, bool), FormatError>,
    ) -> Result<Vector, FormatError> {
        let mut sink = OwnedViewSink(MutableBuffer::<StringView>::with_capacity(rows));
        let (slab, is_ascii) = fill(&mut sink, nulls.as_ref().map(bit_slice))?;
        Ok(Vector::Flat(FlatVector::Utf8 {
            views: sink.0.freeze(),
            buffers: slab_buffers(slab),
            nulls,
            is_ascii,
        }))
    }

    fn binary_with_sink(
        &mut self,
        rows: usize,
        nulls: Option<Bitmap>,
        fill: impl FnOnce(
            &mut Self::BinarySink,
            Option<BitSlice<'_>>,
        ) -> Result<Option<Vec<u8>>, FormatError>,
    ) -> Result<Vector, FormatError> {
        let mut sink = OwnedViewSink(MutableBuffer::<BinaryView>::with_capacity(rows));
        let slab = fill(&mut sink, nulls.as_ref().map(bit_slice))?;
        Ok(Vector::Flat(FlatVector::Binary {
            views: sink.0.freeze(),
            buffers: slab_buffers(slab),
            nulls,
        }))
    }

    fn variant_plain(
        &mut self,
        body: &[u8],
        num_rows: usize,
        nulls: Option<Bitmap>,
        active_rows: Option<&[u32]>,
        tmp: &mut Vec<u64>,
    ) -> Result<Vector, FormatError> {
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
        )?;
        Ok(Vector::Flat(builder.finish()))
    }

    fn variant_shredded(
        &mut self,
        decoded: DecodedShreddedVariantPage<'_>,
        num_rows: usize,
        active_rows: Option<&[u32]>,
    ) -> Result<Vector, FormatError> {
        assemble_shredded_variant(decoded, num_rows, active_rows)
    }
}

// =============================================================================
// Public page, sub-block, sub-column, and GOF1 offsets vector decoders
// =============================================================================

#[derive(Clone, Copy)]
pub struct ColumnDecodeContext<'a> {
    pub field: &'a Field,
    pub physical_type: PhysicalType,
    pub emit_narrow_i64: bool,
    pub dict: Option<&'a SharedDict>,
    pub fsst: Option<&'a FsstTable>,
    pub page_offsets: Option<&'a DecodedPageOffsets>,
}

impl ColumnDecodeContext<'_> {
    #[inline]
    pub(crate) fn is_narrow_decimal(&self) -> bool {
        matches!(self.field.data_type, DataType::Decimal(..))
            && self.physical_type == PhysicalType::Int64
    }
}

pub fn decode_plain_bytes_owned(
    raw: Vec<u8>,
    num_rows: usize,
    data_type: &DataType,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let field = goose_field_from_ir(1, &Field::new("x", data_type.clone(), true));
    let mut out = VectorPageOutput::new(data_type, None);
    decode_plain_bytes_owned_with_output(raw, num_rows, &field, scratch, &mut out).into_io()
}

pub(crate) fn decode_sub_block_raw(
    compressed: &[u8],
    sb: &SubBlockEntry,
    field: &Field,
    page_offsets: Option<(&DecodedPageOffsets, usize)>,
    decomp: &mut PageDecompressor,
    decomp_ctx: &mut StripeDecomp,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    if !matches!(
        field.data_type,
        DataType::Utf8 | DataType::Binary | DataType::Variant
    ) {
        exn::bail!(IoError::data_corruption(
            "SubBlocks page on non-bytes column"
        ));
    }
    let raw = decompress_sub_block(compressed, sb, decomp, decomp_ctx).into_io()?;
    if let Some((po, row_start)) = page_offsets {
        po.decode_sub_block_payload_owned(raw, row_start, sb.num_rows as usize)
    } else {
        decode_plain_bytes_owned(raw, sb.num_rows as usize, &field.data_type, scratch)
    }
}

pub fn decode_sub_blocks(
    raw: &[u8],
    entry: &PageEntry,
    field: &Field,
    page_offsets: Option<&DecodedPageOffsets>,
    decomp: &mut PageDecompressor,
    decomp_ctx: &mut StripeDecomp,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let sub_blocks = entry.sub_blocks();
    let mut parts = Vec::with_capacity(sub_blocks.len());
    let mut row_start = 0usize;
    for sb in sub_blocks {
        let start = sb.rel_offset as usize;
        let end = start
            .checked_add(sb.compressed_len as usize)
            .filter(|&e| e <= raw.len())
            .ok_or_else(|| IoError::data_corruption("Truncated Goose sub-block payload"))?;
        parts.push(decode_sub_block_raw(
            &raw[start..end],
            sb,
            field,
            page_offsets.map(|po| (po, row_start)),
            decomp,
            decomp_ctx,
            scratch,
        )?);
        row_start = row_start.saturating_add(sb.num_rows as usize);
    }
    if parts.len() == 1 {
        Ok(parts.pop().unwrap())
    } else {
        let refs: Vec<&Vector> = parts.iter().collect();
        Vector::concat(&field.data_type, &refs).map_err(IoError::from_vector)
    }
}

pub fn decode_page(
    raw: &[u8],
    entry: &PageEntry,
    ctx: ColumnDecodeContext<'_>,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let fmt_field = goose_field_from_ir(1, ctx.field);
    let mut out = VectorPageOutput::new(&ctx.field.data_type, ctx.dict);
    decode_page_with_output(
        raw,
        entry,
        &fmt_field,
        ctx.physical_type,
        ctx.emit_narrow_i64,
        ctx.dict.map(SharedDict::len),
        ctx.fsst,
        ctx.page_offsets,
        None,
        scratch,
        &mut out,
    )
    .into_io()
}

pub fn decode_page_selected(
    raw: &[u8],
    entry: &PageEntry,
    ctx: ColumnDecodeContext<'_>,
    active_rows: &[u32],
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    if matches!(
        entry.encoding(),
        PageEncoding::DeltaBitPack | PageEncoding::Rle | PageEncoding::SubBlocks
    ) {
        return Ok(decode_page(raw, entry, ctx, scratch)?.take(active_rows));
    }
    let fmt_field = goose_field_from_ir(1, ctx.field);
    let mut out = VectorPageOutput::new(&ctx.field.data_type, ctx.dict);
    decode_page_with_output(
        raw,
        entry,
        &fmt_field,
        ctx.physical_type,
        ctx.emit_narrow_i64,
        ctx.dict.map(SharedDict::len),
        ctx.fsst,
        ctx.page_offsets,
        Some(active_rows),
        scratch,
        &mut out,
    )
    .into_io()
}

pub fn decode_utf8_fsst_to_vector(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
    fsst: &FsstTable,
    tmp_u64: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let mut out = VectorPageOutput::new(&DataType::Utf8, None);
    decode_utf8_fsst_with_output(body, num_rows, None, nulls, fsst, tmp_u64, &mut out).into_io()
}

pub fn decode_pfor_to_vector(
    body: &[u8],
    num_rows: usize,
    kind: IntKind,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    let mut out = VectorPageOutput::new(&DataType::Int64, None);
    decode_pfor_with_output(body, num_rows, None, kind, nulls, &mut out).into_io()
}

pub(crate) fn decode_dict_sub_column_page(
    raw: &[u8],
    entry: &PageEntry,
    dict: &SharedDict,
    char_length: bool,
    active_rows: Option<&[u32]>,
) -> Result<Vector, IoError> {
    let num_rows = entry.num_rows as usize;
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    let len_flat = dict
        .length_values(char_length)?
        .ok_or_else(|| IoError::type_mismatch("Sub-column length requires Utf8 or Binary dict"))?;
    let (nulls, body_start, all_null) = match active_rows {
        None => decode_null_header(raw, num_rows)?,
        Some(rows) => decode_null_header_selected(raw, num_rows, rows)?,
    };
    if all_null {
        return Ok(Vector::new_null(DataType::Int32, out_rows));
    }
    let body = &raw[body_start..];
    let codes = match active_rows {
        None => decode_dict_codes(body, num_rows, dict.len())?,
        Some(rows) => decode_dict_codes_selected(body, num_rows, dict.len(), rows)?,
    };
    Ok(Vector::Dictionary(DictionaryVector {
        indices: codes,
        values: len_flat,
        nulls: nulls.filter(|bits| !bits.all_set()),
    }))
}

pub(crate) fn decode_null_header_is_valid(
    raw: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
) -> Result<Vector, IoError> {
    Ok(vec_from_bool_out(
        decode_null_header_is_valid_out(raw, num_rows, active_rows).into_io()?,
    ))
}

pub trait DecodedPageOffsetsExt {
    fn eval_length_vector(
        &self,
        char_length: bool,
        active_rows: Option<&[u32]>,
    ) -> Result<Vector, IoError>;
    #[cfg(feature = "test-utils")]
    fn eval_is_empty_vector(&self, negated: bool, active_rows: Option<&[u32]>) -> Vector;
    fn eval_is_null_vector(&self, negated: bool, active_rows: Option<&[u32]>) -> Vector;
    fn eval_predicates(
        &self,
        preds: &[EarlyPredicate],
        data_type: &DataType,
        initial_active: Option<&SelectivityVector>,
    ) -> Option<SelectivityVector>;
    fn eval_length_predicates(
        &self,
        char_length: bool,
        preds: &[EarlyPredicate],
        initial_active: Option<&SelectivityVector>,
        need_output_vector: bool,
    ) -> Result<(SelectivityVector, Option<Vector>), IoError>;
    fn eval_is_valid_predicates(
        &self,
        preds: &[EarlyPredicate],
        initial_active: Option<&SelectivityVector>,
        need_output_vector: bool,
    ) -> Result<(SelectivityVector, Option<Vector>), IoError>;
    fn decode_plain_payload_owned(&self, payload: Vec<u8>) -> Result<Vector, IoError>;
    fn decode_sub_block_payload_owned(
        &self,
        payload: Vec<u8>,
        row_start: usize,
        row_count: usize,
    ) -> Result<Vector, IoError>;
}

impl DecodedPageOffsetsExt for DecodedPageOffsets {
    fn eval_length_vector(
        &self,
        char_length: bool,
        active_rows: Option<&[u32]>,
    ) -> Result<Vector, IoError> {
        Ok(
            match self.eval_length(char_length, active_rows).into_io()? {
                OffsetsLengthOut::AllNull { rows } => Vector::new_null(DataType::Int32, rows),
                OffsetsLengthOut::Constant { value, rows, nulls } => match nulls {
                    None => Vector::Constant(ConstantVector::new(ScalarValue::Int32(value), rows)),
                    Some(w) => {
                        let mut values = MutableBuffer::<i32>::with_capacity(rows);
                        values.resize(rows, value);
                        Vector::Flat(FlatVector::Int32 {
                            values: values.freeze(),
                            nulls: Some(bitmap_from_words(w, rows)),
                        })
                    }
                },
                OffsetsLengthOut::Flat { values, nulls } => {
                    let len = values.len();
                    Vector::Flat(FlatVector::Int32 {
                        values: AlignedBuffer::from_slice(&values),
                        nulls: nulls.map(|w| bitmap_from_words(w, len)),
                    })
                }
            },
        )
    }

    #[cfg(feature = "test-utils")]
    fn eval_is_empty_vector(&self, negated: bool, active_rows: Option<&[u32]>) -> Vector {
        vec_from_bool_out(self.eval_is_empty(negated, active_rows))
    }

    fn eval_is_null_vector(&self, negated: bool, active_rows: Option<&[u32]>) -> Vector {
        vec_from_bool_out(self.eval_is_null(negated, active_rows))
    }

    fn eval_predicates(
        &self,
        preds: &[EarlyPredicate],
        data_type: &DataType,
        initial_active: Option<&SelectivityVector>,
    ) -> Option<SelectivityVector> {
        let fmt_preds = to_format_predicates(preds, data_type);
        let active_bm = initial_active.and_then(SelectivityVector::bitmap);
        self.eval_empty_predicates(&fmt_preds, active_bm.map(bit_slice))
            .map(selection_from_words)
    }

    fn eval_length_predicates(
        &self,
        char_length: bool,
        preds: &[EarlyPredicate],
        initial_active: Option<&SelectivityVector>,
        need_output_vector: bool,
    ) -> Result<(SelectivityVector, Option<Vector>), IoError> {
        if !need_output_vector {
            let fmt_preds = to_format_predicates(preds, &DataType::Int32);
            let active_bm = initial_active.and_then(SelectivityVector::bitmap);
            if let Some(words) = self
                .eval_length_predicates_fast(char_length, &fmt_preds, active_bm.map(bit_slice))
                .into_io()?
            {
                return Ok((selection_from_words(words), None));
            }
        }
        let vec = self.eval_length_vector(char_length, None)?;
        let sel = eval_early_predicates(preds, &vec, initial_active)?;
        let keep = need_output_vector && sel.active_count() > 0;
        Ok((sel, keep.then_some(vec)))
    }

    fn eval_is_valid_predicates(
        &self,
        preds: &[EarlyPredicate],
        initial_active: Option<&SelectivityVector>,
        need_output_vector: bool,
    ) -> Result<(SelectivityVector, Option<Vector>), IoError> {
        let vec = self.eval_is_null_vector(true, None);
        let sel = eval_early_predicates(preds, &vec, initial_active)?;
        let keep = need_output_vector && sel.active_count() > 0;
        Ok((sel, keep.then_some(vec)))
    }

    fn decode_plain_payload_owned(&self, payload: Vec<u8>) -> Result<Vector, IoError> {
        let dt = if self.is_utf8 {
            DataType::Utf8
        } else {
            DataType::Binary
        };
        if self.all_null {
            return Ok(Vector::Constant(ConstantVector::new(
                ScalarValue::Null(dt),
                self.num_rows,
            )));
        }
        let nulls = self.nulls.as_ref().map(bitmap_from_validity_mask);
        decode_bytes_vec!(self.is_utf8, self.num_rows, nulls, |_null_slice, sink| {
            let (used_slab, is_ascii) = self
                .decode_plain_payload_into(&payload, &mut sink)
                .into_io()?;
            Ok::<_, exn::Exn<IoError>>((used_slab.then_some(payload), is_ascii))
        })
    }

    fn decode_sub_block_payload_owned(
        &self,
        payload: Vec<u8>,
        row_start: usize,
        row_count: usize,
    ) -> Result<Vector, IoError> {
        let dt = if self.is_utf8 {
            DataType::Utf8
        } else {
            DataType::Binary
        };
        if self.all_null {
            return Ok(Vector::Constant(ConstantVector::new(
                ScalarValue::Null(dt),
                row_count,
            )));
        }
        let sub_nulls = self.sub_block_nulls_into(row_start, row_count, |rows, fill| {
            bitmap_from_fill(rows, |dst| fill(dst))
        });
        decode_bytes_vec!(self.is_utf8, row_count, sub_nulls, |null_slice, sink| {
            let (used_slab, is_ascii) = self
                .decode_sub_block_payload_into(
                    &payload, row_start, row_count, null_slice, &mut sink,
                )
                .into_io()?;
            Ok::<_, exn::Exn<IoError>>((used_slab.then_some(payload), is_ascii))
        })
    }
}

// =============================================================================
// Test-only decode shims
// =============================================================================

#[cfg(feature = "test-utils")]
pub fn decode_utf8_fsst_selected_to_vector(
    body: &[u8],
    num_rows: usize,
    selected_nulls: Option<Bitmap>,
    active_rows: &[u32],
    fsst: &FsstTable,
    tmp_u64: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let mut out = VectorPageOutput::new(&DataType::Utf8, None);
    decode_utf8_fsst_with_output(
        body,
        num_rows,
        Some(active_rows),
        selected_nulls,
        fsst,
        tmp_u64,
        &mut out,
    )
    .into_io()
}

#[cfg(feature = "test-utils")]
pub fn decode_pfor_selected(
    body: &[u8],
    num_rows: usize,
    active_rows: &[u32],
    kind: IntKind,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    let mut out = VectorPageOutput::new(&DataType::Int64, None);
    decode_pfor_with_output(body, num_rows, Some(active_rows), kind, nulls, &mut out).into_io()
}

#[cfg(feature = "test-utils")]
pub fn decode_byte_stream_split(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    data_type: &DataType,
    int_kind: Option<IntKind>,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    let field = goose_field_from_ir(1, &Field::new("x", data_type.clone(), true));
    let mut out = VectorPageOutput::new(data_type, None);
    decode_byte_stream_split_with_output(
        body,
        num_rows,
        active_rows,
        &field,
        int_kind,
        nulls,
        &mut out,
    )
    .into_io()
}
