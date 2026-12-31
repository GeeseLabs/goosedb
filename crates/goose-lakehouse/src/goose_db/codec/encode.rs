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

//! Thin zero-copy `goose_vector::Vector` -> `goose_format::paged::ColumnInput` adapter.

#[cfg(feature = "test-utils")]
use std::io::Seek;
#[cfg(feature = "test-utils")]
use std::io::Write;

use exn::Result;
use goose_format::FormatError;
#[cfg(feature = "test-utils")]
use goose_format::catalog::EncoderProfile;
#[cfg(feature = "test-utils")]
use goose_format::encoding::CodecChoice;
#[cfg(feature = "test-utils")]
use goose_format::encoding::EncodingChoice;
use goose_format::paged::BitSlice;
use goose_format::paged::ByteSliceAccessor;
use goose_format::paged::ColumnInput;
#[cfg(feature = "test-utils")]
pub use goose_format::paged::PagedColumnWriteResult;
use goose_format::paged::VariantPageShredder;
#[cfg(feature = "test-utils")]
pub use goose_format::paged::WriteColOpts;
use goose_ir::DataType;
#[cfg(feature = "test-utils")]
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::StringView;
use goose_vector::Vector;

#[cfg(feature = "test-utils")]
use crate::IoError;
#[cfg(feature = "test-utils")]
use crate::goose_db::codec::error::FormatResultExt as _;
#[cfg(feature = "test-utils")]
use crate::goose_db::codec::schema::goose_field_from_ir;

#[inline]
pub(crate) fn bit_slice(bm: &Bitmap) -> BitSlice<'_> {
    let (words, bit_offset, len) = bm.raw_parts();
    BitSlice::from_raw_parts(words, bit_offset, len)
}

fn scalar_payload(value: &ScalarValue) -> usize {
    match value {
        ScalarValue::Utf8(s) if s.len() > StringView::INLINE_MAX => s.len(),
        ScalarValue::Binary(b) if b.len() > StringView::INLINE_MAX => b.len(),
        ScalarValue::Variant(v) => v.as_bytes().len(),
        _ => 0,
    }
}

pub(crate) fn lane_payload(vector: &Vector, row: usize) -> usize {
    match vector.decoded_row(row) {
        None => 0,
        Some(goose_vector::DecodedRow::Constant(v)) => scalar_payload(v),
        Some(goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, .. }, i)) => {
            if views[i].is_inline() {
                0
            } else {
                views[i].len as usize
            }
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Binary { views, .. }, i)) => {
            let view = views[i].0;
            if view.is_inline() {
                0
            } else {
                view.len as usize
            }
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, .. }, i)) => {
            slices[i].len as usize
        }
        Some(goose_vector::DecodedRow::Flat(_, _)) => 0,
    }
}

/// Zero-copy row accessor for variable-length `FlatVector` columns.
pub(crate) struct FlatBytesAccessor<'a>(&'a FlatVector);

impl ByteSliceAccessor for FlatBytesAccessor<'_> {
    #[inline]
    fn get(&self, row: usize) -> &[u8] {
        match self.0 {
            FlatVector::Utf8 { views, buffers, .. } => views[row].as_bytes(buffers),
            FlatVector::Binary { views, buffers, .. } => views[row].0.as_bytes(buffers),
            FlatVector::Variant { slices, arena, .. } => {
                let s = slices[row];
                let start = s.offset as usize;
                &arena[start..start + s.len as usize]
            }
            _ => unreachable!("FlatBytesAccessor only wraps Utf8/Binary/Variant"),
        }
    }
}

pub(crate) type VariantShredFn<'a> =
    Box<dyn Fn(usize, usize) -> Result<Option<Vec<u8>>, FormatError> + Sync + 'a>;

/// Builds the zero-copy byte accessor and optional variant page shredder for `flat`.
pub(crate) fn flat_column_closures<'a>(
    flat: &'a FlatVector,
    vector: Option<&'a Vector>,
) -> (Option<FlatBytesAccessor<'a>>, Option<VariantShredFn<'a>>) {
    match flat {
        FlatVector::Utf8 { .. } | FlatVector::Binary { .. } => {
            (Some(FlatBytesAccessor(flat)), None)
        }
        FlatVector::Variant { .. } => {
            let shred: Option<VariantShredFn<'a>> = vector.map(|vec| {
                let f: VariantShredFn<'a> = Box::new(move |page_start, len| {
                    crate::goose_db::codec::variant::encode(&vec.slice(page_start, len))
                        .map_err(|e| exn::Exn::new(FormatError::internal(e.message.clone())))
                });
                f
            });
            (Some(FlatBytesAccessor(flat)), shred)
        }
        _ => (None, None),
    }
}

pub(crate) fn build_column_input<'a>(
    flat: &'a FlatVector,
    data_type: &DataType,
    getter: Option<&'a dyn ByteSliceAccessor>,
    shredder: Option<VariantPageShredder<'a>>,
) -> ColumnInput<'a> {
    build_column_input_with_nulls(flat, data_type, flat.nulls(), getter, shredder)
}

pub(crate) fn build_column_input_with_nulls<'a>(
    flat: &'a FlatVector,
    data_type: &DataType,
    nulls: Option<&'a Bitmap>,
    getter: Option<&'a dyn ByteSliceAccessor>,
    shredder: Option<VariantPageShredder<'a>>,
) -> ColumnInput<'a> {
    if *data_type == DataType::Null {
        return ColumnInput::Null { len: flat.len() };
    }
    let nulls = nulls.map(bit_slice);
    match flat {
        FlatVector::Int8 { values, .. } => ColumnInput::Int8 {
            values: values.as_slice(),
            nulls,
        },
        FlatVector::Int16 { values, .. } => ColumnInput::Int16 {
            values: values.as_slice(),
            nulls,
        },
        FlatVector::Int32 { values, .. } => ColumnInput::Int32 {
            values: values.as_slice(),
            nulls,
        },
        FlatVector::Date32 { values, .. } => ColumnInput::Date32 {
            values: values.as_slice(),
            nulls,
        },
        FlatVector::Int64 { values, .. } => ColumnInput::Int64 {
            values: values.as_slice(),
            nulls,
        },
        FlatVector::TimestampMicros { values, .. } => ColumnInput::TimestampMicros {
            values: values.as_slice(),
            nulls,
        },
        FlatVector::UInt8 { values, .. } => ColumnInput::UInt8 {
            values: values.as_slice(),
            nulls,
        },
        FlatVector::UInt16 { values, .. } => ColumnInput::UInt16 {
            values: values.as_slice(),
            nulls,
        },
        FlatVector::UInt32 { values, .. } => ColumnInput::UInt32 {
            values: values.as_slice(),
            nulls,
        },
        FlatVector::UInt64 { values, .. } => ColumnInput::UInt64 {
            values: values.as_slice(),
            nulls,
        },
        FlatVector::Float32 { values, .. } => ColumnInput::Float32 {
            values: values.as_slice(),
            nulls,
        },
        FlatVector::Float64 { values, .. } => ColumnInput::Float64 {
            values: values.as_slice(),
            nulls,
        },
        FlatVector::Boolean { values, .. } => ColumnInput::Bool {
            values: bit_slice(values),
            nulls,
        },
        FlatVector::Decimal128 {
            values,
            precision,
            scale,
            ..
        } => ColumnInput::Decimal128 {
            values: values.as_slice(),
            precision: *precision,
            scale: *scale,
            nulls,
        },
        FlatVector::Utf8 { views, .. } => ColumnInput::Utf8 {
            len: views.len(),
            nulls,
            get: getter.expect("Utf8 row getter"),
        },
        FlatVector::Binary { views, .. } => ColumnInput::Binary {
            len: views.len(),
            nulls,
            get: getter.expect("Binary row getter"),
        },
        FlatVector::Variant { slices, .. } => ColumnInput::Variant {
            len: slices.len(),
            nulls,
            get: getter.expect("Variant row getter"),
            shred_page: shredder,
        },
    }
}

#[cfg(feature = "test-utils")]
pub fn write_paged_column_with_pgi(
    out: &mut (impl Seek + Write),
    field: &Field,
    vector: &Vector,
    encoding_choice: EncodingChoice,
    codec_choice: CodecChoice,
    profile: EncoderProfile,
    page_rows: usize,
) -> Result<PagedColumnWriteResult, IoError> {
    let flat = vector.to_flat();
    let (getter, shredder) = flat_column_closures(&flat, Some(vector));
    let input = build_column_input(
        &flat,
        &field.data_type,
        getter.as_ref().map(|g| g as &dyn ByteSliceAccessor),
        shredder.as_deref(),
    );
    let fmt_field = goose_field_from_ir(1, field);
    goose_format::paged::write_paged_column_with_pgi(
        out,
        &fmt_field,
        &input,
        encoding_choice,
        codec_choice,
        profile,
        page_rows,
    )
    .into_io()
}

#[cfg(feature = "test-utils")]
pub fn write_u64_column_with_pgi(
    out: &mut (impl Seek + Write),
    vals: &[u64],
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    goose_format::paged::write_u64_column_with_pgi(out, vals, nulls.map(bit_slice), opts).into_io()
}

#[cfg(feature = "test-utils")]
pub fn write_bytes_column_with_pgi<'a>(
    out: &mut (impl Seek + Write),
    num_rows: usize,
    get_row: impl Fn(usize) -> &'a [u8],
    is_utf8: bool,
    nulls: Option<&Bitmap>,
    opts: WriteColOpts,
) -> Result<PagedColumnWriteResult, IoError> {
    goose_format::paged::write_bytes_column_with_pgi(
        out,
        num_rows,
        get_row,
        is_utf8,
        nulls.map(bit_slice),
        opts,
    )
    .into_io()
}

#[cfg(feature = "test-utils")]
pub fn encode_plain_page<'a>(
    start: usize,
    len: usize,
    nulls: Option<&Bitmap>,
    row: &impl Fn(usize) -> Option<&'a [u8]>,
    buf: &mut Vec<u8>,
) {
    goose_format::paged::encode_plain_page(start, len, nulls.map(bit_slice), row, buf);
}

#[cfg(feature = "test-utils")]
pub fn encode_null_header(
    num_rows: usize,
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) -> u32 {
    goose_format::paged::encode_null_header_with(
        num_rows,
        nulls.is_some(),
        |i| nulls.is_none_or(|bm| bm.is_set(start + i)),
        out,
    )
}

#[cfg(feature = "test-utils")]
pub fn encode_pfor_body(vals: &[i64], nulls: Option<&Bitmap>, start: usize, out: &mut Vec<u8>) {
    goose_format::paged::encode_pfor_body(vals, |i| nulls.is_none_or(|b| b.is_set(start + i)), out);
}
