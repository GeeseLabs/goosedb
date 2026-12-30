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

//! Integer-backed physical column kind dispatch (`i64` storage) and FOR/Delta/RLE body encoders.

use exn::Result;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::Vector;

use crate::IoError;
use crate::paged::bitpack::bit_width_u64;
use crate::paged::bitpack::pack_u64_lanes;
use crate::paged::bitpack::write_varint_u32;
use crate::paged::bitpack::zigzag_encode;
use crate::schema::PhysicalType;
use crate::schema::nanos_to_micros;

pub(crate) fn encode_u64_for_body(
    vals: &[u64],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) {
    if vals.is_empty() {
        out.extend_from_slice(&0u64.to_le_bytes());
        out.push(0);
        return;
    }
    let mut min_v = u64::MAX;
    let mut max_v = 0u64;
    let mut any = false;
    for (i, &v) in vals.iter().enumerate() {
        if nulls.is_none_or(|b| b.is_set(start + i)) {
            min_v = min_v.min(v);
            max_v = max_v.max(v);
            any = true;
        }
    }
    if !any {
        min_v = 0;
        max_v = 0;
    }
    let bw = bit_width_u64(max_v - min_v);
    out.extend_from_slice(&min_v.to_le_bytes());
    out.push(bw);
    let deltas: Vec<u64> = vals
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            if nulls.is_none_or(|b| b.is_set(start + i)) {
                v - min_v
            } else {
                0
            }
        })
        .collect();
    pack_u64_lanes(&deltas, bw, out);
}

pub(crate) fn encode_i64_for_body(
    vals: &[i64],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) {
    if vals.is_empty() {
        out.extend_from_slice(&0i64.to_le_bytes());
        out.push(0);
        return;
    }
    let mut min_v = i64::MAX;
    let mut max_v = i64::MIN;
    let mut any = false;
    for (i, &v) in vals.iter().enumerate() {
        if nulls.is_none_or(|b| b.is_set(start + i)) {
            min_v = min_v.min(v);
            max_v = max_v.max(v);
            any = true;
        }
    }
    if !any {
        min_v = 0;
        max_v = 0;
    }
    let range = (max_v as u64).wrapping_sub(min_v as u64);
    let bw = bit_width_u64(range);
    out.extend_from_slice(&min_v.to_le_bytes());
    out.push(bw);
    let deltas: Vec<u64> = vals
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            if nulls.is_none_or(|b| b.is_set(start + i)) {
                (v as u64).wrapping_sub(min_v as u64)
            } else {
                0
            }
        })
        .collect();
    pack_u64_lanes(&deltas, bw, out);
}

pub(crate) fn encode_i64_delta_body(
    vals: &[i64],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) {
    if vals.is_empty() {
        out.extend_from_slice(&0i64.to_le_bytes());
        out.push(0);
        return;
    }
    let first = vals
        .iter()
        .enumerate()
        .find(|&(i, _)| nulls.is_none_or(|b| b.is_set(start + i)))
        .map_or(0, |(_, &v)| v);
    let mut zdeltas = Vec::with_capacity(vals.len().saturating_sub(1));
    let mut max_z = 0u64;
    let mut prev = first;
    for (i, &v) in vals.iter().enumerate().skip(1) {
        let cur = if nulls.is_none_or(|b| b.is_set(start + i)) {
            v
        } else {
            prev
        };
        let z = zigzag_encode(cur.wrapping_sub(prev));
        max_z |= z;
        zdeltas.push(z);
        prev = cur;
    }
    let bw = bit_width_u64(max_z);
    out.extend_from_slice(&first.to_le_bytes());
    out.push(bw);
    pack_u64_lanes(&zdeltas, bw, out);
}

pub(crate) fn encode_i64_rle_body(
    vals: &[i64],
    nulls: Option<&Bitmap>,
    start: usize,
    out: &mut Vec<u8>,
) {
    if vals.is_empty() {
        out.extend_from_slice(&0u32.to_le_bytes());
        return;
    }
    let first = vals
        .iter()
        .enumerate()
        .find(|&(i, _)| nulls.is_none_or(|b| b.is_set(start + i)))
        .map_or(0, |(_, &v)| v);
    let mut run_vals: Vec<i64> = Vec::new();
    let mut run_lens: Vec<u32> = Vec::new();
    let mut prev = first;
    for (i, &v) in vals.iter().enumerate() {
        let cur = if nulls.is_none_or(|b| b.is_set(start + i)) {
            v
        } else {
            prev
        };
        prev = cur;
        if let Some(&last_v) = run_vals.last()
            && last_v == cur
        {
            *run_lens.last_mut().unwrap() += 1;
            continue;
        }
        run_vals.push(cur);
        run_lens.push(1);
    }
    let mut val_buf = Vec::new();
    encode_i64_for_body(&run_vals, None, 0, &mut val_buf);
    out.extend_from_slice(&(run_vals.len() as u32).to_le_bytes());
    out.extend_from_slice(&(val_buf.len() as u32).to_le_bytes());
    out.extend_from_slice(&val_buf);
    for cnt in run_lens {
        write_varint_u32(cnt - 1, out);
    }
}

#[derive(Clone, Copy, Debug)]
pub enum IntLikeKind {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    Date32,
    TimestampMicros,
    NarrowDecimal(u8, i8),
}

/// A page's integer values, written by the decoder straight into a typed output buffer.
pub(crate) trait IntLikeFill {
    /// Writes `conv(value)` into every slot of `out`, in order.
    fn fill<T: Copy>(&self, out: &mut [T], conv: impl Fn(i64) -> T + Copy) -> Result<(), IoError>;
}

struct SliceFill<'a>(&'a [i64]);

impl IntLikeFill for SliceFill<'_> {
    #[inline(always)]
    fn fill<T: Copy>(&self, out: &mut [T], conv: impl Fn(i64) -> T + Copy) -> Result<(), IoError> {
        for (dst, &v) in out.iter_mut().zip(self.0) {
            *dst = conv(v);
        }
        Ok(())
    }
}

impl IntLikeKind {
    pub fn from_data_type(dt: &DataType) -> Option<Self> {
        match *dt {
            DataType::Int8 => Some(Self::Int8),
            DataType::Int16 => Some(Self::Int16),
            DataType::Int32 => Some(Self::Int32),
            DataType::Int64 => Some(Self::Int64),
            DataType::UInt8 => Some(Self::UInt8),
            DataType::UInt16 => Some(Self::UInt16),
            DataType::UInt32 => Some(Self::UInt32),
            DataType::Date32 => Some(Self::Date32),
            DataType::TimestampMicros => Some(Self::TimestampMicros),
            _ => None,
        }
    }

    pub(crate) fn physical_type(self) -> PhysicalType {
        PhysicalType::Int64
    }

    pub fn to_scalar(self, v: i64) -> ScalarValue {
        match self {
            Self::Int8 => ScalarValue::Int8(v as i8),
            Self::Int16 => ScalarValue::Int16(v as i16),
            Self::Int32 => ScalarValue::Int32(v as i32),
            Self::Int64 => ScalarValue::Int64(v),
            Self::UInt8 => ScalarValue::UInt8(v as u8),
            Self::UInt16 => ScalarValue::UInt16(v as u16),
            Self::UInt32 => ScalarValue::UInt32(v as u32),
            Self::Date32 => ScalarValue::Date32(v as i32),
            Self::TimestampMicros => ScalarValue::TimestampMicros(nanos_to_micros(v)),
            Self::NarrowDecimal(p, s) => ScalarValue::Decimal128(i128::from(v), p, s),
        }
    }

    pub fn vector_from_i64(self, vals: &[i64], nulls: Option<Bitmap>) -> Vector {
        if matches!(self, Self::Int64) {
            return Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(vals),
                nulls,
            });
        }
        self.vector_from_fill(vals.len(), nulls, &SliceFill(vals))
            .expect("infallible slice fill")
    }

    /// Builds a `len`-row flat vector whose values `src` writes directly into the output
    /// buffer of this kind, without an intermediate `i64` buffer.
    pub(crate) fn vector_from_fill(
        self,
        len: usize,
        nulls: Option<Bitmap>,
        src: &impl IntLikeFill,
    ) -> Result<Vector, IoError> {
        fn values<T: Copy + Default + Send + Sync + 'static>(
            len: usize,
            src: &impl IntLikeFill,
            conv: impl Fn(i64) -> T + Copy,
        ) -> Result<AlignedBuffer<T>, IoError> {
            let mut buf = MutableBuffer::<T>::zeroed(len);
            src.fill(buf.as_mut_slice(), conv)?;
            Ok(buf.freeze())
        }
        Ok(Vector::Flat(match self {
            Self::Int8 => FlatVector::Int8 {
                values: values(len, src, |v| v as i8)?,
                nulls,
            },
            Self::Int16 => FlatVector::Int16 {
                values: values(len, src, |v| v as i16)?,
                nulls,
            },
            Self::Int32 => FlatVector::Int32 {
                values: values(len, src, |v| v as i32)?,
                nulls,
            },
            Self::Date32 => FlatVector::Date32 {
                values: values(len, src, |v| v as i32)?,
                nulls,
            },
            Self::Int64 => FlatVector::Int64 {
                values: values(len, src, |v| v)?,
                nulls,
            },
            Self::TimestampMicros => FlatVector::TimestampMicros {
                values: values(len, src, nanos_to_micros)?,
                nulls,
            },
            Self::UInt8 => FlatVector::UInt8 {
                values: values(len, src, |v| v as u8)?,
                nulls,
            },
            Self::UInt16 => FlatVector::UInt16 {
                values: values(len, src, |v| v as u16)?,
                nulls,
            },
            Self::UInt32 => FlatVector::UInt32 {
                values: values(len, src, |v| v as u32)?,
                nulls,
            },
            Self::NarrowDecimal(precision, scale) => FlatVector::Decimal128 {
                values: values(len, src, i128::from)?,
                precision,
                scale,
                nulls,
            },
        }))
    }
}
