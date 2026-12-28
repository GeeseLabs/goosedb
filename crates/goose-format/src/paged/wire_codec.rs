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

//! [`WireColumnCodec`] adapter over `goose-format`'s existing paged column encoders and decoders
//! (`ForBitPack`, `DeltaBitPack`, `PforFastLanes1024`, `Rle`).

use std::cell::RefCell;

use goose_ir::DataType;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::VectorError;
use goose_vector::WireColumnCodec;
use goose_vector::WireColumnEncoding;

use super::bitpack::unpack_u64_lanes;
use super::decode::ForBitPackValues;
use super::decode::check_packed_bytes;
use super::decode::decode_i64_delta_to_vec;
use super::decode::decode_i64_rle_to_vec;
use super::decode::for_bitpack_header;
use super::int_like::IntLikeFill;
use super::int_like::encode_i64_delta_body;
use super::int_like::encode_i64_for_body;
use super::int_like::encode_i64_rle_body;
use super::int_like::encode_u64_for_body;
use super::pfor::PforPage;
use super::pfor::PforRows;
use super::pfor::encode_pfor_body;
use crate::IoError;

const MAX_RETAINED_SCRATCH_ELEMS: usize = 65_536;

#[derive(Default)]
struct WireScratch {
    tmp_u64: Vec<u64>,
    tmp_i64: Vec<i64>,
}

thread_local! {
    static WIRE_SCRATCH: RefCell<WireScratch> = RefCell::new(WireScratch::default());
}

fn with_wire_scratch<R>(f: impl FnOnce(&mut WireScratch) -> R) -> R {
    WIRE_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        let res = f(&mut scratch);
        if scratch.tmp_u64.capacity() > MAX_RETAINED_SCRATCH_ELEMS {
            scratch.tmp_u64 = Vec::new();
        }
        if scratch.tmp_i64.capacity() > MAX_RETAINED_SCRATCH_ELEMS {
            scratch.tmp_i64 = Vec::new();
        }
        res
    })
}

fn map_decode_err(err: exn::Exn<IoError>) -> exn::Exn<VectorError> {
    exn::Exn::new(VectorError::data_corruption(err.to_string()))
}

struct SliceFill<'a>(&'a [i64]);

impl IntLikeFill for SliceFill<'_> {
    #[inline(always)]
    fn fill<T: Copy>(
        &self,
        out: &mut [T],
        conv: impl Fn(i64) -> T + Copy,
    ) -> exn::Result<(), IoError> {
        for (dst, &v) in out.iter_mut().zip(self.0) {
            *dst = conv(v);
        }
        Ok(())
    }
}

fn encode_i64_slice(
    vals: &[i64],
    nulls: Option<&Bitmap>,
    encoding: WireColumnEncoding,
    out: &mut Vec<u8>,
) {
    match encoding {
        WireColumnEncoding::ForBitPack => encode_i64_for_body(vals, nulls, 0, out),
        WireColumnEncoding::DeltaBitPack => encode_i64_delta_body(vals, nulls, 0, out),
        WireColumnEncoding::PforFastLanes1024 => encode_pfor_body(vals, nulls, 0, out),
        WireColumnEncoding::Rle => encode_i64_rle_body(vals, nulls, 0, out),
    }
}

fn exact_packed_body_len(
    header_len: usize,
    count: usize,
    bw: u8,
) -> exn::Result<usize, VectorError> {
    let bits = count
        .checked_mul(usize::from(bw))
        .ok_or_else(|| VectorError::data_corruption("Wire bit-packed bit count overflow"))?;
    header_len
        .checked_add(bits.div_ceil(8))
        .ok_or_else(|| VectorError::data_corruption("Wire bit-packed byte length overflow").into())
}

fn fill_buffer<T: Copy + Default + Send + Sync + 'static>(
    len: usize,
    src: &impl IntLikeFill,
    conv: impl Fn(i64) -> T + Copy,
) -> exn::Result<AlignedBuffer<T>, VectorError> {
    let mut buf = MutableBuffer::<T>::zeroed(len);
    src.fill(buf.as_mut_slice(), conv).map_err(map_decode_err)?;
    Ok(buf.freeze())
}

/// Builds a wire [`FlatVector`] from decoded `i64` values. Unlike `.goose` file pages, wire
/// `TimestampMicros` carries raw `i64` microseconds with no unit conversion.
fn fill_wire_flat_vector(
    dt: &DataType,
    len: usize,
    nulls: Option<Bitmap>,
    src: &impl IntLikeFill,
    validate_untrusted: bool,
) -> exn::Result<FlatVector, VectorError> {
    Ok(match *dt {
        DataType::Int8 => FlatVector::Int8 {
            values: fill_buffer(len, src, |v| v as i8)?,
            nulls,
        },
        DataType::Int16 => FlatVector::Int16 {
            values: fill_buffer(len, src, |v| v as i16)?,
            nulls,
        },
        DataType::Int32 => FlatVector::Int32 {
            values: fill_buffer(len, src, |v| v as i32)?,
            nulls,
        },
        DataType::Int64 => FlatVector::Int64 {
            values: fill_buffer(len, src, |v| v)?,
            nulls,
        },
        DataType::UInt8 => FlatVector::UInt8 {
            values: fill_buffer(len, src, |v| v as u8)?,
            nulls,
        },
        DataType::UInt16 => FlatVector::UInt16 {
            values: fill_buffer(len, src, |v| v as u16)?,
            nulls,
        },
        DataType::UInt32 => FlatVector::UInt32 {
            values: fill_buffer(len, src, |v| v as u32)?,
            nulls,
        },
        DataType::Date32 => FlatVector::Date32 {
            values: fill_buffer(len, src, |v| v as i32)?,
            nulls,
        },
        DataType::TimestampMicros => FlatVector::TimestampMicros {
            values: fill_buffer(len, src, |v| v)?,
            nulls,
        },
        DataType::Decimal(precision, scale) => {
            let values = fill_buffer(len, src, i128::from)?;
            if validate_untrusted {
                for (row, &v) in values.as_slice().iter().enumerate() {
                    if nulls.as_ref().is_none_or(|n| n.is_set(row)) {
                        goose_ir::decimal::checked(v, precision, scale)
                            .map_err(|e| VectorError::data_corruption(e.to_string()))?;
                    }
                }
            }
            FlatVector::Decimal128 {
                values,
                precision,
                scale,
                nulls,
            }
        }
        _ => exn::bail!(VectorError::data_corruption(format!(
            "Unsupported DataType {dt:?} for wire column encoding"
        ))),
    })
}

fn decode_u64_for_wire(
    body: &[u8],
    num_rows: usize,
    nulls: Option<Bitmap>,
) -> exn::Result<FlatVector, VectorError> {
    if body.len() < 9 {
        exn::bail!(VectorError::data_corruption(
            "Truncated UInt64 wire FOR column"
        ));
    }
    let min_v = u64::from_le_bytes(body[0..8].try_into().unwrap());
    let bw = body[8];
    if bw > 64 {
        exn::bail!(VectorError::data_corruption(
            "Invalid UInt64 wire FOR bit width"
        ));
    }
    check_packed_bytes(body.len(), 9, num_rows, bw).map_err(map_decode_err)?;
    let expected = exact_packed_body_len(9, num_rows, bw)?;
    if body.len() != expected {
        exn::bail!(VectorError::data_corruption(format!(
            "Trailing bytes in UInt64 wire FOR column: {} != {expected}",
            body.len()
        )));
    }
    let values = with_wire_scratch(|scratch| {
        unpack_u64_lanes(&body[9..], num_rows, bw, &mut scratch.tmp_u64);
        let mut buf = MutableBuffer::<u64>::with_capacity(num_rows);
        buf.resize(num_rows, 0);
        for (dst, &delta) in buf.iter_mut().zip(scratch.tmp_u64.iter()) {
            *dst = min_v.wrapping_add(delta);
        }
        buf.freeze()
    });
    Ok(FlatVector::UInt64 { values, nulls })
}

/// [`WireColumnCodec`] backed by `goose-format`'s `ForBitPack`, `DeltaBitPack`,
/// `PforFastLanes1024`, and `Rle` encoders and decoders.
#[derive(Debug, Default)]
pub struct FormatWireColumnCodec;

impl WireColumnCodec for FormatWireColumnCodec {
    fn encode_flat_values(
        &self,
        flat: &FlatVector,
        encoding: WireColumnEncoding,
        out: &mut Vec<u8>,
    ) -> exn::Result<bool, VectorError> {
        match flat {
            FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
                encode_i64_slice(values.as_slice(), nulls.as_ref(), encoding, out);
                Ok(true)
            }
            FlatVector::UInt64 { values, nulls } => {
                if encoding != WireColumnEncoding::ForBitPack {
                    return Ok(false);
                }
                encode_u64_for_body(values.as_slice(), nulls.as_ref(), 0, out);
                Ok(true)
            }
            FlatVector::Int8 { values, nulls } => {
                with_wire_scratch(|s| {
                    s.tmp_i64.clear();
                    s.tmp_i64
                        .extend(values.as_slice().iter().map(|&v| i64::from(v)));
                    encode_i64_slice(&s.tmp_i64, nulls.as_ref(), encoding, out);
                });
                Ok(true)
            }
            FlatVector::Int16 { values, nulls } => {
                with_wire_scratch(|s| {
                    s.tmp_i64.clear();
                    s.tmp_i64
                        .extend(values.as_slice().iter().map(|&v| i64::from(v)));
                    encode_i64_slice(&s.tmp_i64, nulls.as_ref(), encoding, out);
                });
                Ok(true)
            }
            FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
                with_wire_scratch(|s| {
                    s.tmp_i64.clear();
                    s.tmp_i64
                        .extend(values.as_slice().iter().map(|&v| i64::from(v)));
                    encode_i64_slice(&s.tmp_i64, nulls.as_ref(), encoding, out);
                });
                Ok(true)
            }
            FlatVector::UInt8 { values, nulls } => {
                with_wire_scratch(|s| {
                    s.tmp_i64.clear();
                    s.tmp_i64
                        .extend(values.as_slice().iter().map(|&v| i64::from(v)));
                    encode_i64_slice(&s.tmp_i64, nulls.as_ref(), encoding, out);
                });
                Ok(true)
            }
            FlatVector::UInt16 { values, nulls } => {
                with_wire_scratch(|s| {
                    s.tmp_i64.clear();
                    s.tmp_i64
                        .extend(values.as_slice().iter().map(|&v| i64::from(v)));
                    encode_i64_slice(&s.tmp_i64, nulls.as_ref(), encoding, out);
                });
                Ok(true)
            }
            FlatVector::UInt32 { values, nulls } => {
                with_wire_scratch(|s| {
                    s.tmp_i64.clear();
                    s.tmp_i64
                        .extend(values.as_slice().iter().map(|&v| i64::from(v)));
                    encode_i64_slice(&s.tmp_i64, nulls.as_ref(), encoding, out);
                });
                Ok(true)
            }
            FlatVector::Decimal128 { values, nulls, .. } => {
                let encoded = with_wire_scratch(|s| {
                    s.tmp_i64.clear();
                    s.tmp_i64.reserve(values.len());
                    for (row, &v) in values.as_slice().iter().enumerate() {
                        if nulls.as_ref().is_none_or(|b| b.is_set(row)) {
                            let Ok(narrow) = i64::try_from(v) else {
                                return false;
                            };
                            s.tmp_i64.push(narrow);
                        } else {
                            s.tmp_i64.push(0);
                        }
                    }
                    encode_i64_slice(&s.tmp_i64, nulls.as_ref(), encoding, out);
                    true
                });
                Ok(encoded)
            }
            _ => Ok(false),
        }
    }

    fn decode_flat_values(
        &self,
        encoding: WireColumnEncoding,
        dt: &DataType,
        num_rows: usize,
        nulls: Option<Bitmap>,
        body: &[u8],
        validate_untrusted: bool,
    ) -> exn::Result<FlatVector, VectorError> {
        if *dt == DataType::UInt64 {
            if encoding != WireColumnEncoding::ForBitPack {
                exn::bail!(VectorError::data_corruption(format!(
                    "Unsupported wire column encoding {encoding:?} for UInt64"
                )));
            }
            return decode_u64_for_wire(body, num_rows, nulls);
        }

        match encoding {
            WireColumnEncoding::ForBitPack => {
                let (min_v, bw, packed) =
                    for_bitpack_header(body, num_rows).map_err(map_decode_err)?;
                let expected = exact_packed_body_len(9, num_rows, bw)?;
                if body.len() != expected {
                    exn::bail!(VectorError::data_corruption(format!(
                        "Trailing bytes in wire FOR column: {} != {expected}",
                        body.len()
                    )));
                }
                let values = ForBitPackValues {
                    min_v,
                    bw,
                    packed,
                    rows: None,
                };
                fill_wire_flat_vector(dt, num_rows, nulls, &values, validate_untrusted)
            }
            WireColumnEncoding::PforFastLanes1024 => {
                let page = PforPage::parse(body, num_rows).map_err(map_decode_err)?;
                let expected = page.encoded_byte_len();
                if body.len() != expected {
                    exn::bail!(VectorError::data_corruption(format!(
                        "Trailing bytes in wire PFOR column: {} != {expected}",
                        body.len()
                    )));
                }
                fill_wire_flat_vector(dt, num_rows, nulls, &PforRows(page), validate_untrusted)
            }
            WireColumnEncoding::DeltaBitPack => with_wire_scratch(|scratch| {
                let consumed = decode_i64_delta_to_vec(
                    body,
                    num_rows,
                    &mut scratch.tmp_u64,
                    &mut scratch.tmp_i64,
                )
                .map_err(map_decode_err)?;
                if consumed != body.len() {
                    exn::bail!(VectorError::data_corruption(format!(
                        "Trailing bytes in wire Delta column: {} != {consumed}",
                        body.len()
                    )));
                }
                fill_wire_flat_vector(
                    dt,
                    num_rows,
                    nulls,
                    &SliceFill(&scratch.tmp_i64),
                    validate_untrusted,
                )
            }),
            WireColumnEncoding::Rle => with_wire_scratch(|scratch| {
                let consumed = decode_i64_rle_to_vec(
                    body,
                    num_rows,
                    &mut scratch.tmp_u64,
                    &mut scratch.tmp_i64,
                )
                .map_err(map_decode_err)?;
                if consumed != body.len() {
                    exn::bail!(VectorError::data_corruption(format!(
                        "Trailing bytes in wire RLE column: {} != {consumed}",
                        body.len()
                    )));
                }
                if num_rows > 0 {
                    let nruns = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
                    let vlen = u32::from_le_bytes(body[4..8].try_into().unwrap()) as usize;
                    let for_bw = body[8 + 8];
                    let expected_vlen = exact_packed_body_len(9, nruns, for_bw)?;
                    if vlen != expected_vlen {
                        exn::bail!(VectorError::data_corruption(format!(
                            "Trailing bytes in wire RLE run values: {vlen} != {expected_vlen}"
                        )));
                    }
                }
                fill_wire_flat_vector(
                    dt,
                    num_rows,
                    nulls,
                    &SliceFill(&scratch.tmp_i64),
                    validate_untrusted,
                )
            }),
        }
    }
}
