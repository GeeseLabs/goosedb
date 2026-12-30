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
//!
//! All four decoders stream directly into the target [`MutableBuffer<T>`] with zero intermediate
//! heap scratch (`0 B` amplification above `decoded_column_bytes`).

use std::cell::RefCell;

use goose_ir::DataType;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::RowVectorChunkEncoder;
use goose_vector::VectorError;
use goose_vector::WireChunkCompression;
use goose_vector::WireColumnCodec;
use goose_vector::WireColumnEncoding;

use crate::IoError;
use crate::paged::PAGE_ROWS;
use crate::paged::bitpack::low_bits_mask;
use crate::paged::bitpack::read_packed_bits;
use crate::paged::bitpack::read_varint_u32;
use crate::paged::bitpack::unpack_bits_with;
use crate::paged::bitpack::zigzag_decode;
use crate::paged::decode::ForBitPackValues;
use crate::paged::decode::check_packed_bytes;
use crate::paged::decode::for_bitpack_header;
use crate::paged::int_like::IntLikeFill;
use crate::paged::int_like::encode_i64_delta_body;
use crate::paged::int_like::encode_i64_for_body;
use crate::paged::int_like::encode_i64_rle_body;
use crate::paged::int_like::encode_u64_for_body;
use crate::paged::pfor::PforPage;
use crate::paged::pfor::PforRows;
use crate::paged::pfor::encode_pfor_body;

/// Cap encode-only TLS `Vec<i64>` retention at one page (`4,096 * 8 = 32 KiB`).
const MAX_RETAINED_ENCODE_SCRATCH_ELEMS: usize = PAGE_ROWS;

thread_local! {
    static ENCODE_I64_SCRATCH: RefCell<Vec<i64>> = const { RefCell::new(Vec::new()) };
}

fn with_encode_i64_scratch<R>(f: impl FnOnce(&mut Vec<i64>) -> R) -> R {
    ENCODE_I64_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        let res = f(&mut scratch);
        if scratch.capacity() > MAX_RETAINED_ENCODE_SCRATCH_ELEMS {
            *scratch = Vec::new();
        }
        res
    })
}

fn map_decode_err(err: exn::Exn<IoError>) -> exn::Exn<VectorError> {
    exn::Exn::new(VectorError::data_corruption(err.to_string()))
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

/// Zero-scratch streaming `DeltaBitPack` decoder over `bitpack::unpack_bits_with`.
struct DeltaBitPackValues<'a> {
    first: i64,
    bw: u8,
    packed: &'a [u8],
}

impl IntLikeFill for DeltaBitPackValues<'_> {
    fn fill<T: Copy>(
        &self,
        out: &mut [T],
        conv: impl Fn(i64) -> T + Copy,
    ) -> exn::Result<(), IoError> {
        if out.is_empty() {
            return Ok(());
        }
        let mut cur = self.first;
        out[0] = conv(cur);
        unpack_bits_with(self.packed, out.len() - 1, self.bw, |i, z| {
            cur = cur.wrapping_add(zigzag_decode(z));
            out[i + 1] = conv(cur);
        });
        Ok(())
    }
}

/// Zero-scratch streaming `Rle` decoder reading each run value directly from its FOR-bitpacked
/// run table via `read_packed_bits` and filling the target output slice in place.
struct RleBitPackValues<'a> {
    nruns: usize,
    min_v: i64,
    for_bw: u8,
    packed_vals: &'a [u8],
    varints: &'a [u8],
}

impl<'a> RleBitPackValues<'a> {
    fn parse(body: &'a [u8], num_rows: usize) -> exn::Result<Self, VectorError> {
        if body.len() < 4 {
            exn::bail!(VectorError::data_corruption(
                "Truncated wire RLE column header"
            ));
        }
        let nruns = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
        if nruns == 0 {
            if num_rows != 0 || body.len() != 4 {
                exn::bail!(VectorError::data_corruption(
                    "Invalid empty wire RLE column"
                ));
            }
            return Ok(Self {
                nruns: 0,
                min_v: 0,
                for_bw: 0,
                packed_vals: &[],
                varints: &[],
            });
        }
        if nruns > num_rows {
            exn::bail!(VectorError::data_corruption(
                "Wire RLE run count exceeds row count"
            ));
        }
        if body.len() < 8 {
            exn::bail!(VectorError::data_corruption(
                "Truncated wire RLE value length"
            ));
        }
        let vlen = u32::from_le_bytes(body[4..8].try_into().unwrap()) as usize;
        let vend = 8usize
            .checked_add(vlen)
            .filter(|&e| e <= body.len())
            .ok_or_else(|| VectorError::data_corruption("Truncated wire RLE run values"))?;
        let (min_v, for_bw, packed_vals) =
            for_bitpack_header(&body[8..vend], nruns).map_err(map_decode_err)?;
        let expected_vlen = exact_packed_body_len(9, nruns, for_bw)?;
        if vlen != expected_vlen {
            exn::bail!(VectorError::data_corruption(format!(
                "Trailing bytes in wire RLE run values: {vlen} != {expected_vlen}"
            )));
        }
        // Validate every run length and exact byte consumption BEFORE allocating output buffer.
        let varints = &body[vend..];
        let mut pos = 0usize;
        let mut total_rows = 0usize;
        for _ in 0..nruns {
            let cnt = read_varint_u32(varints, &mut pos).map_err(map_decode_err)? as usize + 1;
            total_rows = total_rows.saturating_add(cnt);
            if total_rows > num_rows {
                exn::bail!(VectorError::data_corruption(
                    "Wire RLE run lengths exceed row count"
                ));
            }
        }
        if total_rows != num_rows || pos != varints.len() {
            exn::bail!(VectorError::data_corruption(
                "Wire RLE row count or byte length mismatch"
            ));
        }
        Ok(Self {
            nruns,
            min_v,
            for_bw,
            packed_vals,
            varints,
        })
    }
}

impl IntLikeFill for RleBitPackValues<'_> {
    fn fill<T: Copy>(
        &self,
        out: &mut [T],
        conv: impl Fn(i64) -> T + Copy,
    ) -> exn::Result<(), IoError> {
        let mask = low_bits_mask(self.for_bw);
        let bw = usize::from(self.for_bw);
        let mut vpos = 0usize;
        let mut row = 0usize;
        for run_idx in 0..self.nruns {
            let d = read_packed_bits(self.packed_vals, run_idx * bw, mask);
            let val = conv((self.min_v as u64).wrapping_add(d) as i64);
            let cnt = read_varint_u32(self.varints, &mut vpos)? as usize + 1;
            out[row..row + cnt].fill(val);
            row += cnt;
        }
        Ok(())
    }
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
    let mut buf = MutableBuffer::<u64>::zeroed(num_rows);
    let out = buf.as_mut_slice();
    unpack_bits_with(&body[9..], num_rows, bw, |i, delta| {
        out[i] = min_v.wrapping_add(delta);
    });
    Ok(FlatVector::UInt64 {
        values: buf.freeze(),
        nulls,
    })
}

/// Upper bound (`256 MiB`) on decompressed wire chunk size to reject corrupt or malicious headers.
pub const MAX_DECOMPRESSED_CHUNK_BYTES: usize = 256 * 1024 * 1024;

/// `lz4_flex`-backed [`WireChunkCompression`] codec shared across execution, distributed
/// exchange, and storage layers without global runtime registration.
#[derive(Debug, Default)]
pub struct Lz4WireChunkCompression;

impl WireChunkCompression for Lz4WireChunkCompression {
    fn compress(&self, raw: &[u8]) -> Option<Vec<u8>> {
        if raw.is_empty() || raw.len() > MAX_DECOMPRESSED_CHUNK_BYTES {
            return None;
        }
        Some(lz4_flex::block::compress(raw))
    }

    fn decompress(&self, src: &[u8], uncompressed_len: usize) -> exn::Result<Vec<u8>, VectorError> {
        if uncompressed_len > MAX_DECOMPRESSED_CHUNK_BYTES {
            exn::bail!(VectorError::data_corruption(format!(
                "Compressed wire chunk uncompressed length {uncompressed_len} exceeds {MAX_DECOMPRESSED_CHUNK_BYTES} bytes"
            )));
        }
        let mut out = vec![0u8; uncompressed_len];
        self.decompress_into(src, &mut out)?;
        Ok(out)
    }

    fn decompress_into(&self, src: &[u8], dst: &mut [u8]) -> exn::Result<(), VectorError> {
        let uncompressed_len = dst.len();
        if uncompressed_len > MAX_DECOMPRESSED_CHUNK_BYTES {
            exn::bail!(VectorError::data_corruption(format!(
                "Compressed wire chunk uncompressed length {uncompressed_len} exceeds {MAX_DECOMPRESSED_CHUNK_BYTES} bytes"
            )));
        }
        let written = lz4_flex::block::decompress_into(src, dst).map_err(|e| {
            exn::Exn::new(VectorError::data_corruption(format!(
                "LZ4 wire chunk decompression failed: {e}"
            )))
        })?;
        if written != uncompressed_len {
            exn::bail!(VectorError::data_corruption(format!(
                "LZ4 wire chunk decompressed {written} bytes, expected {uncompressed_len}"
            )));
        }
        Ok(())
    }
}

/// Finalizes a [`RowVectorChunkEncoder`], applying outer LZ4 compression via
/// [`Lz4WireChunkCompression`] when `compress` is `true` and beneficial.
#[inline]
pub fn finish_wire_chunk(encoder: RowVectorChunkEncoder, compress: bool) -> Vec<u8> {
    encoder.finish_with_compression(compress.then_some(&Lz4WireChunkCompression))
}

/// Decodes a wire `RowVector` chunk using `goose-format`'s static column and LZ4 block codecs.
pub fn decode_wire_chunk(data: &[u8]) -> exn::Result<Vec<RowVector>, VectorError> {
    goose_vector::decode_row_vector_chunk_with_codecs(
        data,
        Some(&FormatWireColumnCodec),
        Some(&Lz4WireChunkCompression),
    )
}

/// Encodes `batches` into a compressed wire `RowVector` chunk using [`Lz4WireChunkCompression`].
pub fn try_encode_wire_chunk_compressed(
    batches: &[RowVector],
) -> exn::Result<Vec<u8>, VectorError> {
    let mut chunk = RowVectorChunkEncoder::default();
    for batch in batches {
        chunk.try_push(batch)?;
    }
    Ok(finish_wire_chunk(chunk, true))
}

/// Encodes `batches` into a compressed wire `RowVector` chunk, panicking on invalid dimensions.
pub fn encode_wire_chunk_compressed(batches: &[RowVector]) -> Vec<u8> {
    try_encode_wire_chunk_compressed(batches).expect("validated wire chunk dimensions")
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
                with_encode_i64_scratch(|tmp| {
                    tmp.clear();
                    tmp.extend(values.as_slice().iter().map(|&v| i64::from(v)));
                    encode_i64_slice(tmp, nulls.as_ref(), encoding, out);
                });
                Ok(true)
            }
            FlatVector::Int16 { values, nulls } => {
                with_encode_i64_scratch(|tmp| {
                    tmp.clear();
                    tmp.extend(values.as_slice().iter().map(|&v| i64::from(v)));
                    encode_i64_slice(tmp, nulls.as_ref(), encoding, out);
                });
                Ok(true)
            }
            FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
                with_encode_i64_scratch(|tmp| {
                    tmp.clear();
                    tmp.extend(values.as_slice().iter().map(|&v| i64::from(v)));
                    encode_i64_slice(tmp, nulls.as_ref(), encoding, out);
                });
                Ok(true)
            }
            FlatVector::UInt8 { values, nulls } => {
                with_encode_i64_scratch(|tmp| {
                    tmp.clear();
                    tmp.extend(values.as_slice().iter().map(|&v| i64::from(v)));
                    encode_i64_slice(tmp, nulls.as_ref(), encoding, out);
                });
                Ok(true)
            }
            FlatVector::UInt16 { values, nulls } => {
                with_encode_i64_scratch(|tmp| {
                    tmp.clear();
                    tmp.extend(values.as_slice().iter().map(|&v| i64::from(v)));
                    encode_i64_slice(tmp, nulls.as_ref(), encoding, out);
                });
                Ok(true)
            }
            FlatVector::UInt32 { values, nulls } => {
                with_encode_i64_scratch(|tmp| {
                    tmp.clear();
                    tmp.extend(values.as_slice().iter().map(|&v| i64::from(v)));
                    encode_i64_slice(tmp, nulls.as_ref(), encoding, out);
                });
                Ok(true)
            }
            FlatVector::Decimal128 { values, nulls, .. } => {
                let encoded = with_encode_i64_scratch(|tmp| {
                    tmp.clear();
                    tmp.reserve(values.len());
                    for (row, &v) in values.as_slice().iter().enumerate() {
                        if nulls.as_ref().is_none_or(|b| b.is_set(row)) {
                            let Ok(narrow) = i64::try_from(v) else {
                                return false;
                            };
                            tmp.push(narrow);
                        } else {
                            tmp.push(0);
                        }
                    }
                    encode_i64_slice(tmp, nulls.as_ref(), encoding, out);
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
            WireColumnEncoding::DeltaBitPack => {
                if body.len() < 9 {
                    exn::bail!(VectorError::data_corruption(
                        "Truncated wire Delta column header"
                    ));
                }
                let first = i64::from_le_bytes(body[0..8].try_into().unwrap());
                let bw = body[8];
                if bw > 64 || (num_rows == 0 && bw != 0) {
                    exn::bail!(VectorError::data_corruption("Invalid wire Delta bit width"));
                }
                let delta_count = num_rows.saturating_sub(1);
                check_packed_bytes(body.len(), 9, delta_count, bw).map_err(map_decode_err)?;
                let expected = exact_packed_body_len(9, delta_count, bw)?;
                if body.len() != expected {
                    exn::bail!(VectorError::data_corruption(format!(
                        "Trailing bytes in wire Delta column: {} != {expected}",
                        body.len()
                    )));
                }
                let values = DeltaBitPackValues {
                    first,
                    bw,
                    packed: &body[9..],
                };
                fill_wire_flat_vector(dt, num_rows, nulls, &values, validate_untrusted)
            }
            WireColumnEncoding::Rle => {
                let values = RleBitPackValues::parse(body, num_rows)?;
                fill_wire_flat_vector(dt, num_rows, nulls, &values, validate_untrusted)
            }
        }
    }
}
