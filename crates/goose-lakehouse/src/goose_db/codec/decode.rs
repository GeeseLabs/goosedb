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

//! Thin zero-copy `goose_vector::Vector` implementation of [`PageDecodeOutput`] plus page
//! predicate evaluation over `goose-format`.

use std::sync::Arc;

use exn::Result;
use goose_format::FormatError;
use goose_format::fsst::FsstTable;
use goose_format::fsst::decode_utf8_fsst_into;
use goose_format::fsst::decode_utf8_fsst_selected_into;
use goose_format::paged::ConstantRaw;
use goose_format::paged::DecodedPageOffsets;
use goose_format::paged::DecodedShreddedVariantPage;
pub use goose_format::paged::IntKind;
use goose_format::paged::IntSliceOut;
pub use goose_format::paged::PageDecodeOutput;
pub use goose_format::paged::PageDecodeScratch;
use goose_format::paged::PageDecompressor;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageEntry;
use goose_format::paged::SelectionWords;
use goose_format::paged::StripeDecomp;
use goose_format::paged::SubBlockEntry;
use goose_format::paged::ValidityMask;
#[cfg(feature = "test-utils")]
use goose_format::paged::decode_byte_stream_split_with_output;
use goose_format::paged::decode_null_header_selected_words;
use goose_format::paged::decode_null_header_words;
use goose_format::paged::decode_page_with_output;
use goose_format::paged::decode_pfor_into;
#[cfg(feature = "test-utils")]
use goose_format::paged::decode_pfor_selected_into;
use goose_format::paged::decompress_sub_block;
use goose_format::paged::words_from_le_bytes;
use goose_format::schema::GooseField;
use goose_format::schema::PhysicalType;
use goose_format::schema::nanos_to_micros;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::VariantRef;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryView;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::ConstantVector;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::decode_bytes::OwnedViewSink;
use crate::goose_db::codec::decode_bytes::SharedDict;
use crate::goose_db::codec::decode_bytes::ViewSink;
use crate::goose_db::codec::decode_bytes::decode_plain_bytes_owned;
use crate::goose_db::codec::decode_bytes::decode_plain_variant_to_vector;
use crate::goose_db::codec::decode_bytes::materialize_dict_vector;
use crate::goose_db::codec::encode::bit_slice;
use crate::goose_db::codec::error::FormatResultExt as _;
use crate::goose_db::codec::offsets::DecodedPageOffsetsExt as _;
use crate::goose_db::codec::schema::format_scalar_to_ir;
use crate::goose_db::codec::schema::goose_field_from_ir;

#[inline]
pub(crate) fn bitmap_from_words(words: Vec<u64>, len: usize) -> Bitmap {
    Bitmap::from_raw_words(AlignedBuffer::from_slice(&words), len)
}

#[inline]
pub(crate) fn bitmap_from_validity_mask(mask: &ValidityMask) -> Bitmap {
    bitmap_from_words(words_from_le_bytes(mask.as_bytes(), mask.len()), mask.len())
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
    let (words, end, all_null) = decode_null_header_words(raw, num_rows).into_io()?;
    Ok((words.map(|w| bitmap_from_words(w, num_rows)), end, all_null))
}

pub(crate) fn decode_null_header_selected(
    raw: &[u8],
    num_rows: usize,
    active_rows: &[u32],
) -> Result<(Option<Bitmap>, usize, bool), IoError> {
    let (words, end, all_null) =
        decode_null_header_selected_words(raw, num_rows, active_rows).into_io()?;
    Ok((
        words.map(|w| bitmap_from_words(w, active_rows.len())),
        end,
        all_null,
    ))
}

/// Maps an IR `DataType` to its signed-64-bit [`IntKind`].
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
    let flat = match kind {
        IntKind::Int8 => {
            let mut b = MutableBuffer::<i8>::zeroed(len);
            fill(&mut IntSliceOut::I8(b.as_mut_slice()))?;
            FlatVector::Int8 {
                values: b.freeze(),
                nulls,
            }
        }
        IntKind::Int16 => {
            let mut b = MutableBuffer::<i16>::zeroed(len);
            fill(&mut IntSliceOut::I16(b.as_mut_slice()))?;
            FlatVector::Int16 {
                values: b.freeze(),
                nulls,
            }
        }
        IntKind::Int32 => {
            let mut b = MutableBuffer::<i32>::zeroed(len);
            fill(&mut IntSliceOut::I32(b.as_mut_slice()))?;
            FlatVector::Int32 {
                values: b.freeze(),
                nulls,
            }
        }
        IntKind::Int64 => {
            let mut b = MutableBuffer::<i64>::zeroed(len);
            fill(&mut IntSliceOut::I64(b.as_mut_slice()))?;
            FlatVector::Int64 {
                values: b.freeze(),
                nulls,
            }
        }
        IntKind::UInt8 => {
            let mut b = MutableBuffer::<u8>::zeroed(len);
            fill(&mut IntSliceOut::U8(b.as_mut_slice()))?;
            FlatVector::UInt8 {
                values: b.freeze(),
                nulls,
            }
        }
        IntKind::UInt16 => {
            let mut b = MutableBuffer::<u16>::zeroed(len);
            fill(&mut IntSliceOut::U16(b.as_mut_slice()))?;
            FlatVector::UInt16 {
                values: b.freeze(),
                nulls,
            }
        }
        IntKind::UInt32 => {
            let mut b = MutableBuffer::<u32>::zeroed(len);
            fill(&mut IntSliceOut::U32(b.as_mut_slice()))?;
            FlatVector::UInt32 {
                values: b.freeze(),
                nulls,
            }
        }
        IntKind::Date32 => {
            let mut b = MutableBuffer::<i32>::zeroed(len);
            fill(&mut IntSliceOut::I32(b.as_mut_slice()))?;
            FlatVector::Date32 {
                values: b.freeze(),
                nulls,
            }
        }
        IntKind::TimestampMicros => {
            let mut b = MutableBuffer::<i64>::zeroed(len);
            fill(&mut IntSliceOut::TimestampMicros(b.as_mut_slice()))?;
            FlatVector::TimestampMicros {
                values: b.freeze(),
                nulls,
            }
        }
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
        match dst {
            IntSliceOut::I8(out) => {
                for (d, &v) in out.iter_mut().zip(vals) {
                    *d = v as i8;
                }
            }
            IntSliceOut::I16(out) => {
                for (d, &v) in out.iter_mut().zip(vals) {
                    *d = v as i16;
                }
            }
            IntSliceOut::I32(out) => {
                for (d, &v) in out.iter_mut().zip(vals) {
                    *d = v as i32;
                }
            }
            IntSliceOut::I64(out) => out.copy_from_slice(vals),
            IntSliceOut::U8(out) => {
                for (d, &v) in out.iter_mut().zip(vals) {
                    *d = v as u8;
                }
            }
            IntSliceOut::U16(out) => {
                for (d, &v) in out.iter_mut().zip(vals) {
                    *d = v as u16;
                }
            }
            IntSliceOut::U32(out) => {
                for (d, &v) in out.iter_mut().zip(vals) {
                    *d = v as u32;
                }
            }
            IntSliceOut::TimestampMicros(out) => {
                for (d, &v) in out.iter_mut().zip(vals) {
                    *d = nanos_to_micros(v);
                }
            }
            IntSliceOut::Decimal128(out) => {
                for (d, &v) in out.iter_mut().zip(vals) {
                    *d = i128::from(v);
                }
            }
        }
        Ok(())
    })
    .expect("infallible slice fill")
}

fn const_or_flat<T: Copy + Default + Send + Sync + 'static>(
    val: T,
    out_rows: usize,
    nulls: Option<Bitmap>,
    scalar: impl FnOnce(T) -> ScalarValue,
    flat: impl FnOnce(AlignedBuffer<T>, Option<Bitmap>) -> FlatVector,
) -> Vector {
    if nulls.is_none() {
        Vector::Constant(ConstantVector::new(scalar(val), out_rows))
    } else {
        let mut b = MutableBuffer::<T>::with_capacity(out_rows);
        b.resize(out_rows, val);
        Vector::Flat(flat(b.freeze(), nulls))
    }
}

/// Zero-copy [`PageDecodeOutput`] writing directly into 64-byte-aligned `goose_vector::Vector`s.
struct VectorPageOutput<'a> {
    data_type: &'a DataType,
    dict: Option<&'a SharedDict>,
}

impl<'a> VectorPageOutput<'a> {
    fn new(data_type: &'a DataType, dict: Option<&'a SharedDict>) -> Self {
        Self { data_type, dict }
    }
}

impl PageDecodeOutput for VectorPageOutput<'_> {
    type Output = Vector;
    type Utf8Sink = OwnedViewSink<StringView>;
    type BinarySink = OwnedViewSink<BinaryView>;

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
        _field: &GooseField,
        int_kind: Option<IntKind>,
        nulls: Option<Vec<u64>>,
    ) -> Result<Vector, FormatError> {
        let nulls = nulls.map(|w| bitmap_from_words(w, rows));
        if let Some(kind) = int_kind {
            let ConstantRaw::Int64(v) = value else {
                exn::bail!(FormatError::data_corruption("Truncated Constant int page"));
            };
            if nulls.is_none() {
                return Ok(Vector::Constant(ConstantVector::new(
                    format_scalar_to_ir(kind.to_format_scalar(v)),
                    rows,
                )));
            }
            return Ok(vector_from_int_kind_i64(kind, &vec![v; rows], nulls));
        }
        match (value, self.data_type) {
            (ConstantRaw::Int128(v), DataType::Decimal(p, s)) => Ok(const_or_flat(
                v,
                rows,
                nulls,
                |v| ScalarValue::Decimal128(v, *p, *s),
                |values, nulls| FlatVector::Decimal128 {
                    values,
                    precision: *p,
                    scale: *s,
                    nulls,
                },
            )),
            (ConstantRaw::UInt64(v), DataType::UInt64) => Ok(const_or_flat(
                v,
                rows,
                nulls,
                ScalarValue::UInt64,
                |values, nulls| FlatVector::UInt64 { values, nulls },
            )),
            (ConstantRaw::TimestampMicros(v), DataType::TimestampMicros) => Ok(const_or_flat(
                v,
                rows,
                nulls,
                ScalarValue::TimestampMicros,
                |values, nulls| FlatVector::TimestampMicros { values, nulls },
            )),
            (ConstantRaw::Float32(v), DataType::Float32) => Ok(const_or_flat(
                v,
                rows,
                nulls,
                ScalarValue::Float32,
                |values, nulls| FlatVector::Float32 { values, nulls },
            )),
            (ConstantRaw::Float64(v), DataType::Float64) => Ok(const_or_flat(
                v,
                rows,
                nulls,
                ScalarValue::Float64,
                |values, nulls| FlatVector::Float64 { values, nulls },
            )),
            (ConstantRaw::Boolean(v), DataType::Boolean) => {
                if nulls.is_none() {
                    Ok(Vector::Constant(ConstantVector::new(
                        ScalarValue::Boolean(v),
                        rows,
                    )))
                } else {
                    let values = if v {
                        Bitmap::new_all_set(rows)
                    } else {
                        Bitmap::new_all_unset(rows)
                    };
                    Ok(Vector::Flat(FlatVector::Boolean { values, nulls }))
                }
            }
            (ConstantRaw::Utf8(s), DataType::Utf8) => {
                if let Some(bm) = &nulls {
                    let mut b = StringViewBuilder::with_capacity(rows);
                    for i in 0..rows {
                        if bm.is_set(i) {
                            b.try_append_str(s)
                                .map_err(|e| FormatError::internal(e.to_string()))?;
                        } else {
                            b.append_null();
                        }
                    }
                    Ok(Vector::Flat(b.finish()))
                } else {
                    Ok(Vector::Constant(ConstantVector::new(
                        ScalarValue::Utf8(s.to_owned()),
                        rows,
                    )))
                }
            }
            (ConstantRaw::Binary(bytes), DataType::Binary) => {
                if let Some(bm) = &nulls {
                    let mut b = BinaryViewBuilder::with_capacity(rows);
                    for i in 0..rows {
                        if bm.is_set(i) {
                            b.try_append(bytes)
                                .map_err(|e| FormatError::internal(e.to_string()))?;
                        } else {
                            b.append_null();
                        }
                    }
                    Ok(Vector::Flat(b.finish()))
                } else {
                    Ok(Vector::Constant(ConstantVector::new(
                        ScalarValue::Binary(bytes.to_vec()),
                        rows,
                    )))
                }
            }
            (ConstantRaw::Variant(bytes), DataType::Variant) => {
                let v = VariantRef::from_bytes(bytes).map_err(|_| {
                    FormatError::data_corruption("Invalid Variant in Constant page")
                })?;
                if let Some(bm) = &nulls {
                    let mut b = VariantVectorBuilder::with_capacity_and_bytes(rows, 0);
                    for i in 0..rows {
                        if bm.is_set(i) {
                            b.try_append_variant(v)
                                .map_err(|e| FormatError::internal(e.to_string()))?;
                        } else {
                            b.append_null();
                        }
                    }
                    Ok(Vector::Flat(b.finish()))
                } else {
                    Ok(Vector::Constant(ConstantVector::new(
                        ScalarValue::Variant(v.to_owned()),
                        rows,
                    )))
                }
            }
            _ => exn::bail!(FormatError::data_corruption(
                "Unsupported Constant page type"
            )),
        }
    }

    fn bool_words(&mut self, words: Vec<u64>, rows: usize, nulls: Option<Vec<u64>>) -> Vector {
        Vector::Flat(FlatVector::Boolean {
            values: bitmap_from_words(words, rows),
            nulls: nulls.map(|w| bitmap_from_words(w, rows)),
        })
    }

    fn int_kind_fill(
        &mut self,
        kind: IntKind,
        rows: usize,
        nulls: Option<Vec<u64>>,
        fill: impl FnOnce(&mut IntSliceOut<'_>) -> Result<(), FormatError>,
    ) -> Result<Vector, FormatError> {
        fill_int_kind_vector(kind, rows, nulls.map(|w| bitmap_from_words(w, rows)), fill)
    }

    fn u64_fill(
        &mut self,
        rows: usize,
        nulls: Option<Vec<u64>>,
        fill: impl FnOnce(&mut [u64]) -> Result<(), FormatError>,
    ) -> Result<Vector, FormatError> {
        let mut b = MutableBuffer::<u64>::zeroed(rows);
        fill(b.as_mut_slice())?;
        Ok(Vector::Flat(FlatVector::UInt64 {
            values: b.freeze(),
            nulls: nulls.map(|w| bitmap_from_words(w, rows)),
        }))
    }

    fn f32_fill(
        &mut self,
        rows: usize,
        nulls: Option<Vec<u64>>,
        fill: impl FnOnce(&mut [f32]) -> Result<(), FormatError>,
    ) -> Result<Vector, FormatError> {
        let mut b = MutableBuffer::<f32>::zeroed(rows);
        fill(b.as_mut_slice())?;
        Ok(Vector::Flat(FlatVector::Float32 {
            values: b.freeze(),
            nulls: nulls.map(|w| bitmap_from_words(w, rows)),
        }))
    }

    fn f64_fill(
        &mut self,
        rows: usize,
        nulls: Option<Vec<u64>>,
        fill: impl FnOnce(&mut [f64]) -> Result<(), FormatError>,
    ) -> Result<Vector, FormatError> {
        let mut b = MutableBuffer::<f64>::zeroed(rows);
        fill(b.as_mut_slice())?;
        Ok(Vector::Flat(FlatVector::Float64 {
            values: b.freeze(),
            nulls: nulls.map(|w| bitmap_from_words(w, rows)),
        }))
    }

    fn f32_le_bytes(&mut self, le_bytes: &[u8], rows: usize, nulls: Option<Vec<u64>>) -> Vector {
        let mut b = MutableBuffer::<f32>::with_capacity(rows);
        b.extend_from_le_bytes(le_bytes);
        Vector::Flat(FlatVector::Float32 {
            values: b.freeze(),
            nulls: nulls.map(|w| bitmap_from_words(w, rows)),
        })
    }

    fn f64_le_bytes(&mut self, le_bytes: &[u8], rows: usize, nulls: Option<Vec<u64>>) -> Vector {
        let mut b = MutableBuffer::<f64>::with_capacity(rows);
        b.extend_from_le_bytes(le_bytes);
        Vector::Flat(FlatVector::Float64 {
            values: b.freeze(),
            nulls: nulls.map(|w| bitmap_from_words(w, rows)),
        })
    }

    fn decimal128_fill(
        &mut self,
        rows: usize,
        precision: u8,
        scale: i8,
        nulls: Option<Vec<u64>>,
        fill: impl FnOnce(&mut [i128]) -> Result<(), FormatError>,
    ) -> Result<Vector, FormatError> {
        let mut b = MutableBuffer::<i128>::zeroed(rows);
        fill(b.as_mut_slice())?;
        Ok(Vector::Flat(FlatVector::Decimal128 {
            values: b.freeze(),
            precision,
            scale,
            nulls: nulls.map(|w| bitmap_from_words(w, rows)),
        }))
    }

    fn timestamp_micros_fill(
        &mut self,
        rows: usize,
        nulls: Option<Vec<u64>>,
        fill: impl FnOnce(&mut [i64]) -> Result<(), FormatError>,
    ) -> Result<Vector, FormatError> {
        let mut b = MutableBuffer::<i64>::zeroed(rows);
        fill(b.as_mut_slice())?;
        Ok(Vector::Flat(FlatVector::TimestampMicros {
            values: b.freeze(),
            nulls: nulls.map(|w| bitmap_from_words(w, rows)),
        }))
    }

    fn dict_codes(
        &mut self,
        rows: usize,
        nulls: Option<Vec<u64>>,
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
            nulls.map(|w| bitmap_from_words(w, rows)),
            narrow_i64,
        ))
    }

    fn utf8_with_sink(
        &mut self,
        rows: usize,
        nulls: Option<Vec<u64>>,
        fill: impl FnOnce(&mut Self::Utf8Sink) -> Result<(Option<Vec<u8>>, bool), FormatError>,
    ) -> Result<Vector, FormatError> {
        let mut sink = OwnedViewSink(MutableBuffer::<StringView>::with_capacity(rows));
        let (slab, is_ascii) = fill(&mut sink)?;
        let buffers = match slab {
            Some(s) => Arc::new(vec![StringBuffer::Owned(Arc::new(s))]),
            None => Arc::new(Vec::new()),
        };
        Ok(Vector::Flat(FlatVector::Utf8 {
            views: sink.0.freeze(),
            buffers,
            nulls: nulls.map(|w| bitmap_from_words(w, rows)),
            is_ascii,
        }))
    }

    fn binary_with_sink(
        &mut self,
        rows: usize,
        nulls: Option<Vec<u64>>,
        fill: impl FnOnce(&mut Self::BinarySink) -> Result<Option<Vec<u8>>, FormatError>,
    ) -> Result<Vector, FormatError> {
        let mut sink = OwnedViewSink(MutableBuffer::<BinaryView>::with_capacity(rows));
        let slab = fill(&mut sink)?;
        let buffers = match slab {
            Some(s) => Arc::new(vec![StringBuffer::Owned(Arc::new(s))]),
            None => Arc::new(Vec::new()),
        };
        Ok(Vector::Flat(FlatVector::Binary {
            views: sink.0.freeze(),
            buffers,
            nulls: nulls.map(|w| bitmap_from_words(w, rows)),
        }))
    }

    fn variant_plain(
        &mut self,
        body: &[u8],
        num_rows: usize,
        nulls: Option<Vec<u64>>,
        active_rows: Option<&[u32]>,
        tmp: &mut Vec<u64>,
    ) -> Result<Vector, FormatError> {
        let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
        decode_plain_variant_to_vector(
            body,
            num_rows,
            nulls.map(|w| bitmap_from_words(w, out_rows)),
            active_rows,
            tmp,
        )
        .map_err(|e| exn::Exn::new(FormatError::data_corruption(e.message.clone())))
    }

    fn variant_shredded(
        &mut self,
        decoded: DecodedShreddedVariantPage<'_>,
        num_rows: usize,
        active_rows: Option<&[u32]>,
    ) -> Result<Vector, FormatError> {
        crate::goose_db::codec::variant::assemble_shredded(decoded, num_rows, active_rows)
    }
}

// =============================================================================
// FSST & PFOR vector decoders
// =============================================================================

pub fn decode_utf8_fsst_to_vector(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
    fsst: &FsstTable,
    tmp_u64: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let mut views = MutableBuffer::<StringView>::with_capacity(num_rows);
    let mut slab = Vec::new();
    let out_pos = decode_utf8_fsst_into(
        body,
        num_rows,
        nulls.as_ref().map(bit_slice),
        fsst,
        tmp_u64,
        &mut slab,
        &mut ViewSink(&mut views),
    )
    .into_io()?;
    slab.truncate(out_pos);
    let buffers = if out_pos > 0 {
        Arc::new(vec![StringBuffer::Owned(Arc::new(slab))])
    } else {
        Arc::new(Vec::new())
    };
    Ok(Vector::Flat(FlatVector::Utf8 {
        views: views.freeze(),
        buffers,
        nulls,
        is_ascii: false,
    }))
}

pub fn decode_utf8_fsst_selected_to_vector(
    body: &[u8],
    num_rows: usize,
    selected_nulls: Option<Bitmap>,
    active_rows: &[u32],
    fsst: &FsstTable,
    tmp_u64: &mut Vec<u64>,
) -> Result<Vector, IoError> {
    let mut views = MutableBuffer::<StringView>::with_capacity(active_rows.len());
    let mut slab = Vec::new();
    let out_pos = decode_utf8_fsst_selected_into(
        body,
        num_rows,
        selected_nulls.as_ref().map(bit_slice),
        active_rows,
        fsst,
        tmp_u64,
        &mut slab,
        &mut ViewSink(&mut views),
    )
    .into_io()?;
    slab.truncate(out_pos);
    let buffers = if out_pos > 0 {
        Arc::new(vec![StringBuffer::Owned(Arc::new(slab))])
    } else {
        Arc::new(Vec::new())
    };
    Ok(Vector::Flat(FlatVector::Utf8 {
        views: views.freeze(),
        buffers,
        nulls: selected_nulls,
        is_ascii: false,
    }))
}

pub fn decode_pfor_to_vector(
    body: &[u8],
    num_rows: usize,
    kind: IntKind,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    fill_int_kind_vector(kind, num_rows, nulls, |dst| match dst {
        IntSliceOut::I8(out) => decode_pfor_into(body, num_rows, out, |v| v as i8),
        IntSliceOut::I16(out) => decode_pfor_into(body, num_rows, out, |v| v as i16),
        IntSliceOut::I32(out) => decode_pfor_into(body, num_rows, out, |v| v as i32),
        IntSliceOut::I64(out) => decode_pfor_into(body, num_rows, out, |v| v),
        IntSliceOut::U8(out) => decode_pfor_into(body, num_rows, out, |v| v as u8),
        IntSliceOut::U16(out) => decode_pfor_into(body, num_rows, out, |v| v as u16),
        IntSliceOut::U32(out) => decode_pfor_into(body, num_rows, out, |v| v as u32),
        IntSliceOut::TimestampMicros(out) => decode_pfor_into(body, num_rows, out, nanos_to_micros),
        IntSliceOut::Decimal128(out) => decode_pfor_into(body, num_rows, out, i128::from),
    })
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
    fill_int_kind_vector(kind, active_rows.len(), nulls, |dst| match dst {
        IntSliceOut::I8(out) => {
            decode_pfor_selected_into(body, num_rows, active_rows, out, |v| v as i8)
        }
        IntSliceOut::I16(out) => {
            decode_pfor_selected_into(body, num_rows, active_rows, out, |v| v as i16)
        }
        IntSliceOut::I32(out) => {
            decode_pfor_selected_into(body, num_rows, active_rows, out, |v| v as i32)
        }
        IntSliceOut::I64(out) => decode_pfor_selected_into(body, num_rows, active_rows, out, |v| v),
        IntSliceOut::U8(out) => {
            decode_pfor_selected_into(body, num_rows, active_rows, out, |v| v as u8)
        }
        IntSliceOut::U16(out) => {
            decode_pfor_selected_into(body, num_rows, active_rows, out, |v| v as u16)
        }
        IntSliceOut::U32(out) => {
            decode_pfor_selected_into(body, num_rows, active_rows, out, |v| v as u32)
        }
        IntSliceOut::TimestampMicros(out) => {
            decode_pfor_selected_into(body, num_rows, active_rows, out, nanos_to_micros)
        }
        IntSliceOut::Decimal128(out) => {
            decode_pfor_selected_into(body, num_rows, active_rows, out, i128::from)
        }
    })
    .into_io()
}

// =============================================================================
// Core page & sub-block decoding (delegated to goose_format::paged)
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

pub fn decode_sub_block_raw(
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
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    let null_words = nulls.map(|bm| {
        let bs = bit_slice(&bm);
        (0..out_rows.div_ceil(64)).map(|w| bs.get_word(w)).collect()
    });
    let mut out = VectorPageOutput::new(data_type, None);
    decode_byte_stream_split_with_output(
        body,
        num_rows,
        active_rows,
        &field,
        int_kind,
        null_words,
        &mut out,
    )
    .into_io()
}

#[inline]
fn decode_page_inner(
    raw: &[u8],
    entry: &PageEntry,
    ctx: ColumnDecodeContext<'_>,
    active_rows: Option<&[u32]>,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let encoding = entry.encoding();
    let num_rows = entry.num_rows as usize;
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    if let Some(page_offsets) = ctx.page_offsets {
        match encoding {
            PageEncoding::Plain
                if matches!(ctx.field.data_type, DataType::Utf8 | DataType::Binary) =>
            {
                return page_offsets.decode_plain_payload(raw, active_rows);
            }
            PageEncoding::Fsst => {
                if ctx.field.data_type != DataType::Utf8 {
                    exn::bail!(IoError::data_corruption("FSST page on non-Utf8 column"));
                }
                if page_offsets.all_null {
                    return Ok(Vector::new_null(DataType::Utf8, out_rows));
                }
                let tbl = ctx
                    .fsst
                    .ok_or_else(|| IoError::data_corruption("Missing FSST table for FSST page"))?;
                let nulls = match active_rows {
                    None => page_offsets.nulls.as_ref().map(bitmap_from_validity_mask),
                    Some(rows) => page_offsets.selected_nulls(rows),
                };
                return match active_rows {
                    None => {
                        decode_utf8_fsst_to_vector(raw, num_rows, nulls, tbl, &mut scratch.tmp_u64)
                    }
                    Some(rows) => decode_utf8_fsst_selected_to_vector(
                        raw,
                        num_rows,
                        nulls,
                        rows,
                        tbl,
                        &mut scratch.tmp_u64,
                    ),
                };
            }
            _ => {}
        }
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
        active_rows,
        scratch,
        &mut out,
    )
    .into_io()
}

pub fn decode_page(
    raw: &[u8],
    entry: &PageEntry,
    ctx: ColumnDecodeContext<'_>,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    if entry.encoding() == PageEncoding::SubBlocks {
        exn::bail!(IoError::internal(
            "SubBlocks pages decode through decode_sub_blocks with the column decompressor"
        ));
    }
    decode_page_inner(raw, entry, ctx, None, scratch)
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
        let full = decode_page(raw, entry, ctx, scratch)?;
        return Ok(full.take(active_rows));
    }
    decode_page_inner(raw, entry, ctx, Some(active_rows), scratch)
}
