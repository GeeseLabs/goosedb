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

use goose_ir::DataType;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::Vector;

pub trait FixedLe: Copy + Default + Send + Sync + 'static {
    const SIZE: usize;

    fn from_le_slice(bytes: &[u8]) -> Self;
    fn extend_le(out: &mut MutableBuffer<Self>, bytes: &[u8]);

    #[inline(always)]
    fn read_at(buf: &[u8], idx: usize) -> Self {
        let off = idx * Self::SIZE;
        Self::from_le_slice(&buf[off..off + Self::SIZE])
    }

    fn wrap_flat(values: AlignedBuffer<Self>, nulls: Option<Bitmap>, dt: &DataType) -> Vector;
}

impl FixedLe for i32 {
    fn extend_le(out: &mut MutableBuffer<Self>, bytes: &[u8]) {
        out.extend_from_le_bytes(bytes);
    }
    const SIZE: usize = 4;

    #[inline(always)]
    fn from_le_slice(bytes: &[u8]) -> Self {
        i32::from_le_bytes(bytes.try_into().unwrap())
    }

    fn wrap_flat(values: AlignedBuffer<Self>, nulls: Option<Bitmap>, dt: &DataType) -> Vector {
        if *dt == DataType::Date32 {
            Vector::Flat(FlatVector::Date32 { values, nulls })
        } else {
            Vector::Flat(FlatVector::Int32 { values, nulls })
        }
    }
}

impl FixedLe for i64 {
    fn extend_le(out: &mut MutableBuffer<Self>, bytes: &[u8]) {
        out.extend_from_le_bytes(bytes);
    }
    const SIZE: usize = 8;

    #[inline(always)]
    fn from_le_slice(bytes: &[u8]) -> Self {
        i64::from_le_bytes(bytes.try_into().unwrap())
    }

    fn wrap_flat(values: AlignedBuffer<Self>, nulls: Option<Bitmap>, dt: &DataType) -> Vector {
        if *dt == DataType::TimestampMicros {
            Vector::Flat(FlatVector::TimestampMicros { values, nulls })
        } else {
            Vector::Flat(FlatVector::Int64 { values, nulls })
        }
    }
}

impl FixedLe for f32 {
    fn extend_le(out: &mut MutableBuffer<Self>, bytes: &[u8]) {
        out.extend_from_le_bytes(bytes);
    }
    const SIZE: usize = 4;

    #[inline(always)]
    fn from_le_slice(bytes: &[u8]) -> Self {
        f32::from_le_bytes(bytes.try_into().unwrap())
    }

    fn wrap_flat(values: AlignedBuffer<Self>, nulls: Option<Bitmap>, _dt: &DataType) -> Vector {
        Vector::Flat(FlatVector::Float32 { values, nulls })
    }
}

impl FixedLe for f64 {
    fn extend_le(out: &mut MutableBuffer<Self>, bytes: &[u8]) {
        out.extend_from_le_bytes(bytes);
    }
    const SIZE: usize = 8;

    #[inline(always)]
    fn from_le_slice(bytes: &[u8]) -> Self {
        f64::from_le_bytes(bytes.try_into().unwrap())
    }

    fn wrap_flat(values: AlignedBuffer<Self>, nulls: Option<Bitmap>, _dt: &DataType) -> Vector {
        Vector::Flat(FlatVector::Float64 { values, nulls })
    }
}

/// Batched writer into `MutableBuffer<T>` using a 64-element stack staging array so
/// `MutableBuffer::extend_from_slice` is called once per 64 elements instead of `reserve(1)` per
/// element.
pub struct BufferedSink<T: FixedLe> {
    out: MutableBuffer<T>,
    stage: [T; 64],
    stage_len: usize,
    pub discard: bool,
}

impl<T: FixedLe> BufferedSink<T> {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            out: MutableBuffer::with_capacity(cap.min(65_536)),
            stage: [T::default(); 64],
            stage_len: 0,
            discard: false,
        }
    }

    pub(super) fn discard() -> Self {
        Self {
            out: MutableBuffer::with_capacity(0),
            stage: [T::default(); 64],
            stage_len: 0,
            discard: true,
        }
    }

    #[inline(always)]
    pub(super) fn push(&mut self, v: T) {
        if self.discard {
            return;
        }
        self.stage[self.stage_len] = v;
        self.stage_len += 1;
        if self.stage_len == 64 {
            self.out.extend_from_slice(&self.stage);
            self.stage_len = 0;
        }
    }

    #[inline]
    pub(super) fn extend_slice(&mut self, slice: &[T]) {
        if self.discard {
            return;
        }
        if self.stage_len > 0 {
            self.out.extend_from_slice(&self.stage[..self.stage_len]);
            self.stage_len = 0;
        }
        self.out.extend_from_slice(slice);
    }

    pub(super) fn extend_from_raw_le(&mut self, raw: &[u8], count: usize) {
        if count == 0 {
            return;
        }
        if self.stage_len > 0 {
            self.out.extend_from_slice(&self.stage[..self.stage_len]);
            self.stage_len = 0;
        }
        T::extend_le(&mut self.out, &raw[..count * T::SIZE]);
    }

    pub fn len(&self) -> usize {
        self.out.len() + self.stage_len
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn finish(mut self, nulls: Option<Bitmap>, dt: &DataType) -> Vector {
        if self.stage_len > 0 {
            self.out.extend_from_slice(&self.stage[..self.stage_len]);
            self.stage_len = 0;
        }
        T::wrap_flat(self.out.freeze(), nulls, dt)
    }
}

pub enum TypedSink {
    I32(BufferedSink<i32>),
    I64(BufferedSink<i64>),
    F32(BufferedSink<f32>),
    F64(BufferedSink<f64>),
}

impl TypedSink {
    pub(super) fn with_capacity(dt: &DataType, cap: usize) -> Option<Self> {
        match dt {
            DataType::Int32 | DataType::Date32 => Some(Self::I32(BufferedSink::with_capacity(cap))),
            DataType::Int64 | DataType::TimestampMicros => {
                Some(Self::I64(BufferedSink::with_capacity(cap)))
            }
            DataType::Float32 => Some(Self::F32(BufferedSink::with_capacity(cap))),
            DataType::Float64 => Some(Self::F64(BufferedSink::with_capacity(cap))),
            _ => None,
        }
    }

    pub fn with_capacity_or_discard(dt: &DataType, cap: usize, keep_values: bool) -> Option<Self> {
        if keep_values {
            Self::with_capacity(dt, cap)
        } else {
            match dt {
                DataType::Int32 | DataType::Date32 => Some(Self::I32(BufferedSink::discard())),
                DataType::Int64 | DataType::TimestampMicros => {
                    Some(Self::I64(BufferedSink::discard()))
                }
                DataType::Float32 => Some(Self::F32(BufferedSink::discard())),
                DataType::Float64 => Some(Self::F64(BufferedSink::discard())),
                _ => None,
            }
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::I32(s) => s.len(),
            Self::I64(s) => s.len(),
            Self::F32(s) => s.len(),
            Self::F64(s) => s.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        match self {
            Self::I32(s) => s.is_empty(),
            Self::I64(s) => s.is_empty(),
            Self::F32(s) => s.is_empty(),
            Self::F64(s) => s.is_empty(),
        }
    }

    pub(super) fn push_raw_dict_ids(&mut self, raw_buf: &[u8], ids: &[u32]) {
        match self {
            Self::I32(s) => {
                for &id in ids {
                    s.push(i32::read_at(raw_buf, id as usize));
                }
            }
            Self::I64(s) => {
                for &id in ids {
                    s.push(i64::read_at(raw_buf, id as usize));
                }
            }
            Self::F32(s) => {
                for &id in ids {
                    s.push(f32::read_at(raw_buf, id as usize));
                }
            }
            Self::F64(s) => {
                for &id in ids {
                    s.push(f64::read_at(raw_buf, id as usize));
                }
            }
        }
    }

    pub fn finish(self, nulls: Option<Bitmap>, dt: &DataType) -> Vector {
        match self {
            Self::I32(s) => s.finish(nulls, dt),
            Self::I64(s) => s.finish(nulls, dt),
            Self::F32(s) => s.finish(nulls, dt),
            Self::F64(s) => s.finish(nulls, dt),
        }
    }
}

/// Batched writer into `MutableBuffer<i128>` for single-pass integer-backed DECIMAL gather.
pub struct DecimalSink {
    out: MutableBuffer<i128>,
    stage: [i128; 64],
    stage_len: usize,
    precision: u8,
    scale: i8,
}

impl DecimalSink {
    pub fn with_capacity(cap: usize, precision: u8, scale: i8) -> Self {
        Self {
            out: MutableBuffer::with_capacity(cap),
            stage: [0; 64],
            stage_len: 0,
            precision,
            scale,
        }
    }

    #[inline(always)]
    pub(super) fn push(&mut self, v: i128) {
        self.stage[self.stage_len] = v;
        self.stage_len += 1;
        if self.stage_len == 64 {
            self.out.extend_from_slice(&self.stage);
            self.stage_len = 0;
        }
    }

    #[inline(always)]
    pub(super) fn extend_slice(&mut self, slice: &[i128]) {
        if self.stage_len > 0 {
            self.out.extend_from_slice(&self.stage[..self.stage_len]);
            self.stage_len = 0;
        }
        self.out.extend_from_slice(slice);
    }

    pub fn len(&self) -> usize {
        self.out.len() + self.stage_len
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn finish(mut self) -> Vector {
        if self.stage_len > 0 {
            self.out.extend_from_slice(&self.stage[..self.stage_len]);
            self.stage_len = 0;
        }
        Vector::Flat(FlatVector::Decimal128 {
            values: self.out.freeze(),
            precision: self.precision,
            scale: self.scale,
            nulls: None,
        })
    }
}

pub(super) fn flush_decimal_sink(sink: &mut Option<DecimalSink>, plain_pieces: &mut Vec<Vector>) {
    if let Some(s) = sink.take()
        && !s.is_empty()
    {
        plain_pieces.push(s.finish());
    }
}
