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

//! Full `.goose` page encoding dispatcher (`decode_page_with_output`) backed by a zero-copy
//! caller-provided [`PageDecodeOutput`] sink.

use exn::Result;

use crate::FormatError;
use crate::fsst::FsstTable;
use crate::fsst::decode_utf8_fsst_into;
use crate::fsst::decode_utf8_fsst_selected_into;
use crate::paged::BitSlice;
use crate::paged::ByteViewSink;
use crate::paged::ConstantRaw;
use crate::paged::DecodedPageOffsets;
use crate::paged::DecodedShreddedVariantPage;
use crate::paged::DictRlePage;
use crate::paged::IntKind;
use crate::paged::PageDecodeScratch;
use crate::paged::PageEncoding;
use crate::paged::PageEntry;
use crate::paged::bitpack::NullHeaderRaw;
use crate::paged::decode::decode_for_i64_into;
use crate::paged::decode::decode_plain_fixed_into;
use crate::paged::decode_alp_f32_into;
use crate::paged::decode_alp_f32_selected_into;
use crate::paged::decode_alp_f64_into;
use crate::paged::decode_alp_f64_selected_into;
use crate::paged::decode_constant_raw;
use crate::paged::decode_dict_codes_into;
use crate::paged::decode_dict_codes_selected_into;
use crate::paged::decode_for_u64_into;
use crate::paged::decode_i64_delta_to_vec;
use crate::paged::decode_i64_rle_to_vec;
use crate::paged::decode_null_header_raw;
use crate::paged::decode_pfor_into;
use crate::paged::decode_plain_bytes_into;
use crate::paged::decode_plain_bytes_selected_into;
use crate::paged::decode_shredded_variant_page;
use crate::paged::fill_plain_bool_words;
use crate::paged::fill_selected_words_from_le_bytes;
use crate::paged::fill_words_from_le_bytes;
use crate::paged::gather_byte_stream_split_into;
use crate::paged::parse_plain_bytes_header;
use crate::paged::pfor::decode_pfor_selected_into;
use crate::schema::GooseField;
use crate::schema::GooseLogicalType;
use crate::schema::PhysicalType;
use crate::schema::nanos_i128_to_micros;
use crate::schema::nanos_to_micros;

/// Mutable typed integer slice passed from [`PageDecodeOutput::int_kind_fill`] back into
/// `goose-format` integer decoders for zero-copy decoding.
pub enum IntSliceOut<'a> {
    I8(&'a mut [i8]),
    I16(&'a mut [i16]),
    I32(&'a mut [i32]),
    I64(&'a mut [i64]),
    U8(&'a mut [u8]),
    U16(&'a mut [u16]),
    U32(&'a mut [u32]),
    TimestampMicros(&'a mut [i64]),
    Decimal128(&'a mut [i128]),
}

trait Int64Filler {
    fn fill<T: Copy>(
        &self,
        out: &mut [T],
        conv: impl Fn(i64) -> T + Copy,
    ) -> Result<(), FormatError>;
}

impl IntSliceOut<'_> {
    /// Populates the slice from signed `i64` values (converting timestamps from nanoseconds to
    /// microseconds and widening narrow decimals to `i128`).
    pub fn fill_from_i64(&mut self, vals: &[i64]) {
        self.apply(&SliceI64Filler(vals))
            .expect("infallible slice fill");
    }

    fn apply(&mut self, filler: &impl Int64Filler) -> Result<(), FormatError> {
        match self {
            Self::I8(out) => filler.fill(out, |v| v as i8),
            Self::I16(out) => filler.fill(out, |v| v as i16),
            Self::I32(out) => filler.fill(out, |v| v as i32),
            Self::I64(out) => filler.fill(out, |v| v),
            Self::U8(out) => filler.fill(out, |v| v as u8),
            Self::U16(out) => filler.fill(out, |v| v as u16),
            Self::U32(out) => filler.fill(out, |v| v as u32),
            Self::TimestampMicros(out) => filler.fill(out, nanos_to_micros),
            Self::Decimal128(out) => filler.fill(out, i128::from),
        }
    }
}

struct SliceI64Filler<'a>(&'a [i64]);

impl Int64Filler for SliceI64Filler<'_> {
    fn fill<T: Copy>(
        &self,
        out: &mut [T],
        conv: impl Fn(i64) -> T + Copy,
    ) -> Result<(), FormatError> {
        for (dst, &v) in out.iter_mut().zip(self.0) {
            *dst = conv(v);
        }
        Ok(())
    }
}

struct ForI64Filler<'a> {
    body: &'a [u8],
    num_rows: usize,
    active_rows: Option<&'a [u32]>,
}

impl Int64Filler for ForI64Filler<'_> {
    fn fill<T: Copy>(
        &self,
        out: &mut [T],
        conv: impl Fn(i64) -> T + Copy,
    ) -> Result<(), FormatError> {
        decode_for_i64_into(self.body, self.num_rows, self.active_rows, out, conv)
    }
}

struct PforFiller<'a> {
    body: &'a [u8],
    num_rows: usize,
    active_rows: Option<&'a [u32]>,
}

impl Int64Filler for PforFiller<'_> {
    fn fill<T: Copy>(
        &self,
        out: &mut [T],
        conv: impl Fn(i64) -> T + Copy,
    ) -> Result<(), FormatError> {
        match self.active_rows {
            None => decode_pfor_into(self.body, self.num_rows, out, conv),
            Some(rows) => decode_pfor_selected_into(self.body, self.num_rows, rows, out, conv),
        }
    }
}

struct BssI64Filler<'a> {
    body: &'a [u8],
    num_rows: usize,
    active_rows: Option<&'a [u32]>,
}

impl Int64Filler for BssI64Filler<'_> {
    fn fill<T: Copy>(
        &self,
        out: &mut [T],
        conv: impl Fn(i64) -> T + Copy,
    ) -> Result<(), FormatError> {
        gather_byte_stream_split_into(self.body, self.num_rows, self.active_rows, out, |b| {
            conv(i64::from_le_bytes(b))
        })
    }
}

/// Maps a [`GooseField`] + on-disk [`PhysicalType`] to its signed-64-bit [`IntKind`].
pub fn int_kind_for_field(field: &GooseField, physical_type: PhysicalType) -> Option<IntKind> {
    if physical_type != PhysicalType::Int64 {
        return None;
    }
    Some(match &field.logical_type {
        GooseLogicalType::Int {
            bit_width: 8,
            is_signed: true,
        } => IntKind::Int8,
        GooseLogicalType::Int {
            bit_width: 16,
            is_signed: true,
        } => IntKind::Int16,
        GooseLogicalType::Int {
            bit_width: 32,
            is_signed: true,
        } => IntKind::Int32,
        GooseLogicalType::Int {
            bit_width: 64,
            is_signed: true,
        }
        | GooseLogicalType::None => IntKind::Int64,
        GooseLogicalType::Int {
            bit_width: 8,
            is_signed: false,
        } => IntKind::UInt8,
        GooseLogicalType::Int {
            bit_width: 16,
            is_signed: false,
        } => IntKind::UInt16,
        GooseLogicalType::Int {
            bit_width: 32,
            is_signed: false,
        } => IntKind::UInt32,
        GooseLogicalType::Date => IntKind::Date32,
        GooseLogicalType::Timestamp { .. } => IntKind::TimestampMicros,
        GooseLogicalType::Decimal { precision, scale } => IntKind::NarrowDecimal {
            precision: *precision,
            scale: *scale,
        },
        _ => return None,
    })
}

/// Zero-copy output factory implemented by engine vector layers (`goose-vector`) so
/// `goose-format` decodes every `.goose` page encoding straight into caller-owned buffers.
pub trait PageDecodeOutput {
    type Output;
    type Bitmap;
    type Utf8Sink: ByteViewSink;
    type BinarySink: ByteViewSink;

    fn bitmap_from_fill(&mut self, rows: usize, fill: impl FnOnce(&mut [u64])) -> Self::Bitmap;

    fn bitmap_slice(bitmap: &Self::Bitmap) -> BitSlice<'_>;

    fn all_null(&mut self, rows: usize, field: &GooseField, narrow_i64: bool) -> Self::Output;

    fn constant(
        &mut self,
        value: ConstantRaw<'_>,
        rows: usize,
        nulls: Option<Self::Bitmap>,
    ) -> Result<Self::Output, FormatError>;

    fn bool_bitmap(&mut self, values: Self::Bitmap, nulls: Option<Self::Bitmap>) -> Self::Output;

    fn int_kind_fill(
        &mut self,
        kind: IntKind,
        rows: usize,
        nulls: Option<Self::Bitmap>,
        fill: impl FnOnce(&mut IntSliceOut<'_>) -> Result<(), FormatError>,
    ) -> Result<Self::Output, FormatError>;

    fn u64_fill(
        &mut self,
        rows: usize,
        nulls: Option<Self::Bitmap>,
        fill: impl FnOnce(&mut [u64]) -> Result<(), FormatError>,
    ) -> Result<Self::Output, FormatError>;

    fn f32_fill(
        &mut self,
        rows: usize,
        nulls: Option<Self::Bitmap>,
        fill: impl FnOnce(&mut [f32]) -> Result<(), FormatError>,
    ) -> Result<Self::Output, FormatError>;

    fn f64_fill(
        &mut self,
        rows: usize,
        nulls: Option<Self::Bitmap>,
        fill: impl FnOnce(&mut [f64]) -> Result<(), FormatError>,
    ) -> Result<Self::Output, FormatError>;

    fn f32_le_bytes(
        &mut self,
        le_bytes: &[u8],
        rows: usize,
        nulls: Option<Self::Bitmap>,
    ) -> Self::Output;

    fn f64_le_bytes(
        &mut self,
        le_bytes: &[u8],
        rows: usize,
        nulls: Option<Self::Bitmap>,
    ) -> Self::Output;

    fn decimal128_fill(
        &mut self,
        rows: usize,
        precision: u8,
        scale: i8,
        nulls: Option<Self::Bitmap>,
        fill: impl FnOnce(&mut [i128]) -> Result<(), FormatError>,
    ) -> Result<Self::Output, FormatError>;

    fn timestamp_micros_fill(
        &mut self,
        rows: usize,
        nulls: Option<Self::Bitmap>,
        fill: impl FnOnce(&mut [i64]) -> Result<(), FormatError>,
    ) -> Result<Self::Output, FormatError>;

    fn dict_codes(
        &mut self,
        rows: usize,
        nulls: Option<Self::Bitmap>,
        narrow_i64: bool,
        fill: impl FnOnce(&mut [u32]) -> Result<(), FormatError>,
    ) -> Result<Self::Output, FormatError>;

    fn utf8_with_sink(
        &mut self,
        rows: usize,
        nulls: Option<Self::Bitmap>,
        fill: impl FnOnce(
            &mut Self::Utf8Sink,
            Option<BitSlice<'_>>,
        ) -> Result<(Option<Vec<u8>>, bool), FormatError>,
    ) -> Result<Self::Output, FormatError>;

    fn binary_with_sink(
        &mut self,
        rows: usize,
        nulls: Option<Self::Bitmap>,
        fill: impl FnOnce(
            &mut Self::BinarySink,
            Option<BitSlice<'_>>,
        ) -> Result<Option<Vec<u8>>, FormatError>,
    ) -> Result<Self::Output, FormatError>;

    fn variant_plain(
        &mut self,
        body: &[u8],
        num_rows: usize,
        nulls: Option<Self::Bitmap>,
        active_rows: Option<&[u32]>,
        tmp: &mut Vec<u64>,
    ) -> Result<Self::Output, FormatError>;

    fn variant_shredded(
        &mut self,
        decoded: DecodedShreddedVariantPage<'_>,
        num_rows: usize,
        active_rows: Option<&[u32]>,
    ) -> Result<Self::Output, FormatError>;
}

fn decode_null_header_bitmap<O: PageDecodeOutput>(
    raw: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    out: &mut O,
) -> Result<(Option<O::Bitmap>, usize, bool), FormatError> {
    match decode_null_header_raw(raw, num_rows)? {
        (NullHeaderRaw::AllValid, end) => Ok((None, end, false)),
        (NullHeaderRaw::AllNull, end) => Ok((None, end, true)),
        (NullHeaderRaw::Bitmap(bytes), end) => match active_rows {
            None => {
                let bm = out.bitmap_from_fill(num_rows, |dst| {
                    fill_words_from_le_bytes(bytes, num_rows, dst);
                });
                Ok((Some(bm), end, false))
            }
            Some(rows) => {
                let mut any_null = false;
                let mut any_valid = false;
                let bm = out.bitmap_from_fill(rows.len(), |dst| {
                    (any_null, any_valid) = fill_selected_words_from_le_bytes(bytes, rows, dst);
                });
                if !any_valid {
                    Ok((None, end, true))
                } else if !any_null {
                    Ok((None, end, false))
                } else {
                    Ok((Some(bm), end, false))
                }
            }
        },
    }
}

/// Decodes a `PforFastLanes1024` integer body (full or `active_rows`) into `out`.
pub fn decode_pfor_with_output<O: PageDecodeOutput>(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    kind: IntKind,
    nulls: Option<O::Bitmap>,
    out: &mut O,
) -> Result<O::Output, FormatError> {
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    let filler = PforFiller {
        body,
        num_rows,
        active_rows,
    };
    out.int_kind_fill(kind, out_rows, nulls, |dst| dst.apply(&filler))
}

/// Decodes an `Fsst` UTF-8 body (full or `active_rows`) into `out`.
pub fn decode_utf8_fsst_with_output<O: PageDecodeOutput>(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    nulls: Option<O::Bitmap>,
    fsst: &FsstTable,
    tmp_u64: &mut Vec<u64>,
    out: &mut O,
) -> Result<O::Output, FormatError> {
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    out.utf8_with_sink(out_rows, nulls, |sink, null_slice| {
        let mut slab = Vec::new();
        let out_pos = match active_rows {
            None => {
                decode_utf8_fsst_into(body, num_rows, null_slice, fsst, tmp_u64, &mut slab, sink)?
            }
            Some(rows) => decode_utf8_fsst_selected_into(
                body, num_rows, null_slice, rows, fsst, tmp_u64, &mut slab, sink,
            )?,
        };
        slab.truncate(out_pos);
        Ok(((!slab.is_empty()).then_some(slab), false))
    })
}

/// Decodes a `ByteStreamSplit` page body (full or `active_rows`) into `out`.
pub fn decode_byte_stream_split_with_output<O: PageDecodeOutput>(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    field: &GooseField,
    int_kind: Option<IntKind>,
    nulls: Option<O::Bitmap>,
    out: &mut O,
) -> Result<O::Output, FormatError> {
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    if let Some(kind) = int_kind {
        let filler = BssI64Filler {
            body,
            num_rows,
            active_rows,
        };
        return out.int_kind_fill(kind, out_rows, nulls, |dst| dst.apply(&filler));
    }
    match (field.physical_type, &field.logical_type) {
        (PhysicalType::UInt64, _) => out.u64_fill(out_rows, nulls, |dst| {
            gather_byte_stream_split_into(body, num_rows, active_rows, dst, u64::from_le_bytes)
        }),
        (PhysicalType::Float64, GooseLogicalType::Float { bit_width: 32 }) => {
            out.f32_fill(out_rows, nulls, |dst| {
                gather_byte_stream_split_into(body, num_rows, active_rows, dst, f32::from_le_bytes)
            })
        }
        (PhysicalType::Float64, _) => out.f64_fill(out_rows, nulls, |dst| {
            gather_byte_stream_split_into(body, num_rows, active_rows, dst, f64::from_le_bytes)
        }),
        (PhysicalType::Int128, GooseLogicalType::Decimal { precision, scale }) => out
            .decimal128_fill(out_rows, *precision, *scale, nulls, |dst| {
                gather_byte_stream_split_into(body, num_rows, active_rows, dst, i128::from_le_bytes)
            }),
        (PhysicalType::Int128, GooseLogicalType::Timestamp { .. }) => {
            let mut nanos = vec![0i128; out_rows];
            gather_byte_stream_split_into(
                body,
                num_rows,
                active_rows,
                &mut nanos,
                i128::from_le_bytes,
            )?;
            let mut micros = Vec::with_capacity(out_rows);
            {
                let null_slice = nulls.as_ref().map(O::bitmap_slice);
                for (idx, &ns) in nanos.iter().enumerate() {
                    if null_slice.is_none_or(|b| b.is_set(idx)) {
                        micros.push(nanos_i128_to_micros(ns)?);
                    } else {
                        micros.push(0);
                    }
                }
            }
            out.timestamp_micros_fill(out_rows, nulls, |dst| {
                dst.copy_from_slice(&micros);
                Ok(())
            })
        }
        _ => exn::bail!(FormatError::data_corruption(
            "ByteStreamSplit page on unsupported type"
        )),
    }
}

/// Decodes a `Plain` page body (full or `active_rows`) into `out`.
#[expect(
    clippy::too_many_arguments,
    reason = "Matches zero-copy page decoder parameters without intermediate wrappers"
)]
pub fn decode_plain_page_with_output<O: PageDecodeOutput>(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    field: &GooseField,
    int_kind: Option<IntKind>,
    nulls: Option<O::Bitmap>,
    scratch: &mut PageDecodeScratch,
    out: &mut O,
) -> Result<O::Output, FormatError> {
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    if let Some(kind) = int_kind {
        scratch.tmp_i64.resize(out_rows, 0);
        decode_plain_fixed_into(
            body,
            num_rows,
            active_rows,
            "Truncated Plain int page",
            &mut scratch.tmp_i64,
            i64::from_le_bytes,
        )?;
        let filler = SliceI64Filler(&scratch.tmp_i64);
        return out.int_kind_fill(kind, out_rows, nulls, |dst| dst.apply(&filler));
    }
    match (field.physical_type, &field.logical_type) {
        (PhysicalType::Int128, GooseLogicalType::Decimal { precision, scale }) => out
            .decimal128_fill(out_rows, *precision, *scale, nulls, |dst| {
                decode_plain_fixed_into(
                    body,
                    num_rows,
                    active_rows,
                    "Truncated Plain Decimal page",
                    dst,
                    i128::from_le_bytes,
                )
            }),
        (PhysicalType::Int128, GooseLogicalType::Timestamp { .. }) => {
            let mut nanos = vec![0i128; out_rows];
            decode_plain_fixed_into(
                body,
                num_rows,
                active_rows,
                "Truncated Plain wide Timestamp page",
                &mut nanos,
                i128::from_le_bytes,
            )?;
            let mut micros = Vec::with_capacity(out_rows);
            {
                let null_slice = nulls.as_ref().map(O::bitmap_slice);
                for (idx, &ns) in nanos.iter().enumerate() {
                    if null_slice.is_none_or(|b| b.is_set(idx)) {
                        micros.push(nanos_i128_to_micros(ns)?);
                    } else {
                        micros.push(0);
                    }
                }
            }
            out.timestamp_micros_fill(out_rows, nulls, |dst| {
                dst.copy_from_slice(&micros);
                Ok(())
            })
        }
        (PhysicalType::Float64, GooseLogicalType::Float { bit_width: 32 }) => {
            if active_rows.is_none() {
                let needed = num_rows
                    .checked_mul(4)
                    .filter(|&n| n <= body.len())
                    .ok_or_else(|| FormatError::data_corruption("Truncated Plain Float32 page"))?;
                Ok(out.f32_le_bytes(&body[..needed], num_rows, nulls))
            } else {
                out.f32_fill(out_rows, nulls, |dst| {
                    decode_plain_fixed_into(
                        body,
                        num_rows,
                        active_rows,
                        "Truncated Plain Float32 page",
                        dst,
                        f32::from_le_bytes,
                    )
                })
            }
        }
        (PhysicalType::Float64, _) => {
            if active_rows.is_none() {
                let needed = num_rows
                    .checked_mul(8)
                    .filter(|&n| n <= body.len())
                    .ok_or_else(|| FormatError::data_corruption("Truncated Plain Float64 page"))?;
                Ok(out.f64_le_bytes(&body[..needed], num_rows, nulls))
            } else {
                out.f64_fill(out_rows, nulls, |dst| {
                    decode_plain_fixed_into(
                        body,
                        num_rows,
                        active_rows,
                        "Truncated Plain Float64 page",
                        dst,
                        f64::from_le_bytes,
                    )
                })
            }
        }
        (PhysicalType::UInt64, _) => out.u64_fill(out_rows, nulls, |dst| {
            decode_plain_fixed_into(
                body,
                num_rows,
                active_rows,
                "Truncated Plain UInt64 page",
                dst,
                u64::from_le_bytes,
            )
        }),
        (PhysicalType::Boolean, _) => {
            let mut res = Ok(());
            let values = out.bitmap_from_fill(out_rows, |dst| {
                res = fill_plain_bool_words(body, num_rows, active_rows, dst);
            });
            res?;
            Ok(out.bool_bitmap(values, nulls))
        }
        (PhysicalType::Binary, GooseLogicalType::Utf8) => {
            out.utf8_with_sink(out_rows, nulls, |sink, null_slice| match active_rows {
                None => {
                    let (data_start, used_slab, is_ascii) = decode_plain_bytes_into(
                        body,
                        0,
                        num_rows,
                        null_slice,
                        true,
                        &mut scratch.tmp_u64,
                        sink,
                    )?;
                    let slab = used_slab.then(|| body[data_start..].to_vec());
                    Ok((slab, is_ascii))
                }
                Some(rows) => {
                    let mut slab = Vec::new();
                    let is_ascii = decode_plain_bytes_selected_into(
                        body,
                        num_rows,
                        null_slice,
                        rows,
                        true,
                        &mut scratch.tmp_u64,
                        &mut slab,
                        sink,
                    )?;
                    Ok(((!slab.is_empty()).then_some(slab), is_ascii))
                }
            })
        }
        (PhysicalType::Binary, GooseLogicalType::Variant) => {
            out.variant_plain(body, num_rows, nulls, active_rows, &mut scratch.tmp_u64)
        }
        (PhysicalType::Binary, _) => {
            out.binary_with_sink(out_rows, nulls, |sink, null_slice| match active_rows {
                None => {
                    let (data_start, used_slab, _) = decode_plain_bytes_into(
                        body,
                        0,
                        num_rows,
                        null_slice,
                        false,
                        &mut scratch.tmp_u64,
                        sink,
                    )?;
                    Ok(used_slab.then(|| body[data_start..].to_vec()))
                }
                Some(rows) => {
                    let mut slab = Vec::new();
                    let _ = decode_plain_bytes_selected_into(
                        body,
                        num_rows,
                        null_slice,
                        rows,
                        false,
                        &mut scratch.tmp_u64,
                        &mut slab,
                        sink,
                    )?;
                    Ok((!slab.is_empty()).then_some(slab))
                }
            })
        }
        _ => exn::bail!(FormatError::data_corruption("Unsupported Plain page type")),
    }
}

/// Zero-copy decoder for an owned decompressed `PageEncoding::Plain` Utf8/Binary/Variant page.
pub fn decode_plain_bytes_owned_with_output<O: PageDecodeOutput>(
    raw: Vec<u8>,
    num_rows: usize,
    field: &GooseField,
    scratch: &mut PageDecodeScratch,
    out: &mut O,
) -> Result<O::Output, FormatError> {
    let is_utf8 = match (field.physical_type, &field.logical_type) {
        (PhysicalType::Binary, GooseLogicalType::Utf8) => true,
        (PhysicalType::Binary, GooseLogicalType::None) => false,
        (PhysicalType::Binary, GooseLogicalType::Variant) => {
            let (nulls, body_start, all_null) =
                decode_null_header_bitmap(&raw, num_rows, None, out)?;
            if all_null {
                return Ok(out.all_null(num_rows, field, false));
            }
            return out.variant_plain(
                &raw[body_start..],
                num_rows,
                nulls,
                None,
                &mut scratch.tmp_u64,
            );
        }
        _ => exn::bail!(FormatError::data_corruption(
            "Plain owned byte decoder called on non-bytes column"
        )),
    };
    let (nulls, body_start, all_null) = decode_null_header_bitmap(&raw, num_rows, None, out)?;
    if all_null {
        return Ok(out.all_null(num_rows, field, false));
    }
    let (_, _, data_start) = parse_plain_bytes_header(&raw[body_start..], num_rows)?;
    let slab_base = body_start + data_start;
    if is_utf8 {
        out.utf8_with_sink(num_rows, nulls, |sink, null_slice| {
            let (_, used_slab, is_ascii) = decode_plain_bytes_into(
                &raw[body_start..],
                slab_base,
                num_rows,
                null_slice,
                true,
                &mut scratch.tmp_u64,
                sink,
            )?;
            Ok((used_slab.then_some(raw), is_ascii))
        })
    } else {
        out.binary_with_sink(num_rows, nulls, |sink, null_slice| {
            let (_, used_slab, _) = decode_plain_bytes_into(
                &raw[body_start..],
                slab_base,
                num_rows,
                null_slice,
                false,
                &mut scratch.tmp_u64,
                sink,
            )?;
            Ok(used_slab.then_some(raw))
        })
    }
}

/// Decodes a `.goose` page (including split-stream `GOF1` offsets pages) into `out`.
#[expect(
    clippy::too_many_arguments,
    reason = "Avoids heap wrapper structs on the core page decode hot path"
)]
pub fn decode_page_with_output<O: PageDecodeOutput>(
    raw: &[u8],
    entry: &PageEntry,
    field: &GooseField,
    physical_type: PhysicalType,
    emit_narrow_i64: bool,
    dict_len: Option<usize>,
    fsst: Option<&FsstTable>,
    page_offsets: Option<&DecodedPageOffsets>,
    active_rows: Option<&[u32]>,
    scratch: &mut PageDecodeScratch,
    out: &mut O,
) -> Result<O::Output, FormatError> {
    let encoding = entry.encoding();
    let num_rows = entry.num_rows as usize;
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);

    if encoding == PageEncoding::VariantShredded {
        if field.logical_type != GooseLogicalType::Variant {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose shredded Variant page"
            ));
        }
        let decoded =
            decode_shredded_variant_page(raw, num_rows, active_rows, &mut scratch.tmp_u64)?;
        return out.variant_shredded(decoded, num_rows, active_rows);
    }

    if let Some(po) = page_offsets {
        match encoding {
            PageEncoding::Plain
                if physical_type == PhysicalType::Binary
                    && matches!(
                        field.logical_type,
                        GooseLogicalType::Utf8 | GooseLogicalType::None
                    ) =>
            {
                if po.all_null {
                    return Ok(out.all_null(out_rows, field, false));
                }
                let nulls = po.gather_nulls_into(active_rows, |rows, fill| {
                    out.bitmap_from_fill(rows, |dst| fill(dst))
                });
                if po.is_utf8 {
                    return out.utf8_with_sink(
                        out_rows,
                        nulls,
                        |sink, null_slice| match active_rows {
                            None => {
                                let (used_slab, is_ascii) =
                                    po.decode_plain_payload_into(raw, sink)?;
                                Ok((used_slab.then(|| raw.to_vec()), is_ascii))
                            }
                            Some(rows) => {
                                let mut slab = Vec::new();
                                let is_ascii = po.decode_plain_payload_selected_into(
                                    raw, rows, null_slice, &mut slab, sink,
                                )?;
                                Ok(((!slab.is_empty()).then_some(slab), is_ascii))
                            }
                        },
                    );
                }
                return out.binary_with_sink(
                    out_rows,
                    nulls,
                    |sink, null_slice| match active_rows {
                        None => {
                            let (used_slab, _) = po.decode_plain_payload_into(raw, sink)?;
                            Ok(used_slab.then(|| raw.to_vec()))
                        }
                        Some(rows) => {
                            let mut slab = Vec::new();
                            let _ = po.decode_plain_payload_selected_into(
                                raw, rows, null_slice, &mut slab, sink,
                            )?;
                            Ok((!slab.is_empty()).then_some(slab))
                        }
                    },
                );
            }
            PageEncoding::Fsst => {
                if field.logical_type != GooseLogicalType::Utf8 {
                    exn::bail!(FormatError::data_corruption("FSST page on non-Utf8 column"));
                }
                if po.all_null {
                    return Ok(out.all_null(out_rows, field, false));
                }
                let tbl = fsst.ok_or_else(|| {
                    FormatError::data_corruption("Missing FSST table for FSST page")
                })?;
                let nulls = po.gather_nulls_into(active_rows, |rows, fill| {
                    out.bitmap_from_fill(rows, |dst| fill(dst))
                });
                return out.utf8_with_sink(out_rows, nulls, |sink, null_slice| {
                    let mut slab = Vec::new();
                    let out_pos = match active_rows {
                        None => decode_utf8_fsst_into(
                            raw,
                            num_rows,
                            null_slice,
                            tbl,
                            &mut scratch.tmp_u64,
                            &mut slab,
                            sink,
                        )?,
                        Some(rows) => decode_utf8_fsst_selected_into(
                            raw,
                            num_rows,
                            null_slice,
                            rows,
                            tbl,
                            &mut scratch.tmp_u64,
                            &mut slab,
                            sink,
                        )?,
                    };
                    slab.truncate(out_pos);
                    Ok(((!slab.is_empty()).then_some(slab), false))
                });
            }
            _ => {}
        }
    }

    let (nulls, body_start, all_null) = decode_null_header_bitmap(raw, num_rows, active_rows, out)?;
    let int_kind = match int_kind_for_field(field, physical_type) {
        Some(IntKind::NarrowDecimal { .. }) if emit_narrow_i64 => Some(IntKind::Int64),
        kind => kind,
    };
    let narrow_i64 = matches!(int_kind, Some(IntKind::Int64))
        && matches!(field.logical_type, GooseLogicalType::Decimal { .. });
    if all_null {
        return Ok(out.all_null(out_rows, field, narrow_i64));
    }
    let body = &raw[body_start..];
    let mut effective_field = field.clone();
    effective_field.physical_type = physical_type;

    match encoding {
        PageEncoding::Constant => {
            let val = decode_constant_raw(body, physical_type, &field.logical_type, int_kind)?;
            out.constant(val, out_rows, nulls)
        }
        PageEncoding::DictBitPack => {
            let dlen = dict_len.ok_or_else(|| {
                FormatError::data_corruption("Missing dictionary for DictBitPack page")
            })?;
            out.dict_codes(out_rows, nulls, narrow_i64, |dst| match active_rows {
                None => decode_dict_codes_into(body, num_rows, dlen, dst),
                Some(rows) => decode_dict_codes_selected_into(body, num_rows, dlen, rows, dst),
            })
        }
        PageEncoding::DictRle => {
            let dlen = dict_len.ok_or_else(|| {
                FormatError::data_corruption("Missing dictionary for DictRle page")
            })?;
            let page = DictRlePage::parse_body(body, num_rows, dlen)?;
            out.dict_codes(out_rows, nulls, narrow_i64, |dst| {
                match active_rows {
                    None => page.decode_all_into(dst),
                    Some(rows) => page.decode_selected_into(rows, dst),
                }
                Ok(())
            })
        }
        PageEncoding::ForBitPack => {
            if physical_type == PhysicalType::UInt64 {
                return out.u64_fill(out_rows, nulls, |dst| {
                    decode_for_u64_into(body, num_rows, active_rows, &mut scratch.tmp_u64, dst)
                });
            }
            let kind = int_kind.ok_or_else(|| {
                FormatError::data_corruption("ForBitPack page on non-integer type")
            })?;
            let filler = ForI64Filler {
                body,
                num_rows,
                active_rows,
            };
            out.int_kind_fill(kind, out_rows, nulls, |dst| dst.apply(&filler))
        }
        PageEncoding::PforFastLanes1024 => {
            let kind = int_kind
                .ok_or_else(|| FormatError::data_corruption("PFOR page on non-integer type"))?;
            decode_pfor_with_output(body, num_rows, active_rows, kind, nulls, out)
        }
        PageEncoding::AlpFloat => match &field.logical_type {
            GooseLogicalType::Float { bit_width: 32 } => {
                out.f32_fill(out_rows, nulls, |dst| match active_rows {
                    None => decode_alp_f32_into(body, dst),
                    Some(rows) => decode_alp_f32_selected_into(body, num_rows, rows, dst),
                })
            }
            _ if physical_type == PhysicalType::Float64 => {
                out.f64_fill(out_rows, nulls, |dst| match active_rows {
                    None => decode_alp_f64_into(body, dst),
                    Some(rows) => decode_alp_f64_selected_into(body, num_rows, rows, dst),
                })
            }
            _ => exn::bail!(FormatError::data_corruption(
                "AlpFloat page on non-float type"
            )),
        },
        PageEncoding::DeltaBitPack => {
            let kind = int_kind.ok_or_else(|| {
                FormatError::data_corruption("DeltaBitPack page on non-integer type")
            })?;
            decode_i64_delta_to_vec(body, num_rows, &mut scratch.tmp_u64, &mut scratch.tmp_i64)?;
            let filler = SliceI64Filler(&scratch.tmp_i64);
            out.int_kind_fill(kind, out_rows, nulls, |dst| dst.apply(&filler))
        }
        PageEncoding::Rle => {
            let kind = int_kind
                .ok_or_else(|| FormatError::data_corruption("Rle page on non-integer type"))?;
            decode_i64_rle_to_vec(body, num_rows, &mut scratch.tmp_u64, &mut scratch.tmp_i64)?;
            let filler = SliceI64Filler(&scratch.tmp_i64);
            out.int_kind_fill(kind, out_rows, nulls, |dst| dst.apply(&filler))
        }
        PageEncoding::Fsst => {
            if field.logical_type != GooseLogicalType::Utf8 {
                exn::bail!(FormatError::data_corruption("FSST page on non-Utf8 column"));
            }
            let tbl = fsst
                .ok_or_else(|| FormatError::data_corruption("Missing FSST table for FSST page"))?;
            decode_utf8_fsst_with_output(
                body,
                num_rows,
                active_rows,
                nulls,
                tbl,
                &mut scratch.tmp_u64,
                out,
            )
        }
        PageEncoding::Plain => decode_plain_page_with_output(
            body,
            num_rows,
            active_rows,
            &effective_field,
            int_kind,
            nulls,
            scratch,
            out,
        ),
        PageEncoding::ByteStreamSplit => decode_byte_stream_split_with_output(
            body,
            num_rows,
            active_rows,
            &effective_field,
            int_kind,
            nulls,
            out,
        ),
        PageEncoding::SubBlocks => exn::bail!(FormatError::internal(
            "SubBlocks pages decode through decode_sub_blocks with the column decompressor"
        )),
        PageEncoding::VariantShredded => unreachable!("handled above"),
    }
}
