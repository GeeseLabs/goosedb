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

//! Pure in-memory little-endian byte buffer cursors (`BufWriter` / `BufReader`) and bounded
//! `rkyv` scalar serialization helpers shared by local aggregate state codecs and wire framing.

use std::num::NonZeroUsize;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::error::ExecError;

const MAX_ARCHIVE_DEPTH: usize = 256;

/// Little-endian byte buffer writer for compact in-memory and wire state encoding.
pub struct BufWriter {
    pub buf: Vec<u8>,
}

impl BufWriter {
    pub fn new() -> Self {
        Self {
            buf: Vec::with_capacity(1024),
        }
    }

    pub fn u8(&mut self, v: u8) {
        self.buf.push(v);
    }

    pub fn bool(&mut self, v: bool) {
        self.u8(u8::from(v));
    }

    #[cfg(feature = "test-utils")]
    pub fn i16(&mut self, v: i16) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn u16(&mut self, v: u16) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    #[cfg(feature = "test-utils")]
    pub fn i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn u64(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    #[cfg(feature = "test-utils")]
    pub fn f32(&mut self, v: f32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn f64(&mut self, v: f64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn str(&mut self, s: &str) {
        self.u32(s.len() as u32);
        self.buf.extend_from_slice(s.as_bytes());
    }

    pub fn bytes(&mut self, b: &[u8]) {
        self.u32(b.len() as u32);
        self.buf.extend_from_slice(b);
    }

    pub fn write_opt<T>(&mut self, value: Option<T>, write: impl FnOnce(&mut Self, T)) {
        match value {
            Some(v) => {
                self.u8(1);
                write(self, v);
            }
            None => self.u8(0),
        }
    }

    pub fn write_slice<T>(&mut self, items: &[T], mut write: impl FnMut(&mut Self, &T)) {
        self.u32(items.len() as u32);
        for item in items {
            write(self, item);
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn opt_str(&mut self, s: Option<&str>) {
        self.write_opt(s, Self::str);
    }

    #[cfg(feature = "test-utils")]
    pub fn opt_u32(&mut self, v: Option<u32>) {
        self.write_opt(v, Self::u32);
    }

    #[cfg(feature = "test-utils")]
    pub fn opt_u64(&mut self, v: Option<u64>) {
        self.write_opt(v, Self::u64);
    }
}

impl Default for BufWriter {
    fn default() -> Self {
        Self::new()
    }
}

/// Bounds-checked little-endian byte slice reader with anti-amplification preallocation caps.
pub struct BufReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> BufReader<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    #[inline]
    pub fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    pub fn u8(&mut self) -> exn::Result<u8, ExecError> {
        if self.pos >= self.data.len() {
            return Err(exn::Exn::new(ExecError::data_corruption("EOF reading u8")));
        }
        let v = self.data[self.pos];
        self.pos += 1;
        Ok(v)
    }

    pub fn bool(&mut self) -> exn::Result<bool, ExecError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(exn::Exn::new(ExecError::data_corruption(
                "Invalid boolean tag",
            ))),
        }
    }

    pub fn u16(&mut self) -> exn::Result<u16, ExecError> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes(b.try_into().unwrap()))
    }

    #[cfg(feature = "test-utils")]
    pub fn i32(&mut self) -> exn::Result<i32, ExecError> {
        let b = self.take(4)?;
        Ok(i32::from_le_bytes(b.try_into().unwrap()))
    }

    pub fn i64(&mut self) -> exn::Result<i64, ExecError> {
        let b = self.take(8)?;
        Ok(i64::from_le_bytes(b.try_into().unwrap()))
    }

    pub fn u32(&mut self) -> exn::Result<u32, ExecError> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes(b.try_into().unwrap()))
    }

    pub fn u64(&mut self) -> exn::Result<u64, ExecError> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes(b.try_into().unwrap()))
    }

    #[cfg(feature = "test-utils")]
    pub fn f32(&mut self) -> exn::Result<f32, ExecError> {
        let b = self.take(4)?;
        Ok(f32::from_le_bytes(b.try_into().unwrap()))
    }

    pub fn f64(&mut self) -> exn::Result<f64, ExecError> {
        let b = self.take(8)?;
        Ok(f64::from_le_bytes(b.try_into().unwrap()))
    }

    pub fn take(&mut self, len: usize) -> exn::Result<&'a [u8], ExecError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| ExecError::data_corruption("Wire offset overflow"))?;
        let bytes = self
            .data
            .get(self.pos..end)
            .ok_or_else(|| ExecError::data_corruption("Unexpected EOF"))?;
        self.pos = end;
        Ok(bytes)
    }

    pub fn collection_len(&mut self) -> exn::Result<usize, ExecError> {
        const MAX_ITEMS: usize = 1_048_576;
        let len = self.u32()? as usize;
        if len > MAX_ITEMS || len > self.remaining() {
            return Err(exn::Exn::new(ExecError::data_corruption(
                "Wire collection length exceeds the available input or item limit",
            )));
        }
        Ok(len)
    }

    /// Initial capacity for `len` decoded values of `T`. A claimed count reserves at most as
    /// much memory as the remaining encoded input (and never more than
    /// `MAX_PREALLOCATED_BYTES`), so a short payload cannot amplify into a large allocation.
    pub fn initial_capacity<T>(&self, len: usize) -> usize {
        const MAX_PREALLOCATED_BYTES: usize = 64 * 1024;
        len.min(self.remaining().min(MAX_PREALLOCATED_BYTES) / size_of::<T>().max(1))
    }

    pub fn read_opt<T>(
        &mut self,
        decode: impl FnOnce(&mut Self) -> exn::Result<T, ExecError>,
    ) -> exn::Result<Option<T>, ExecError> {
        if !self.bool()? {
            Ok(None)
        } else {
            Ok(Some(decode(self)?))
        }
    }

    pub fn read_vec<T>(
        &mut self,
        mut decode: impl FnMut(&mut Self) -> exn::Result<T, ExecError>,
    ) -> exn::Result<Vec<T>, ExecError> {
        let len = self.collection_len()?;
        let mut out = Vec::with_capacity(self.initial_capacity::<T>(len));
        for _ in 0..len {
            out.push(decode(self)?);
        }
        Ok(out)
    }

    pub fn str(&mut self) -> exn::Result<String, ExecError> {
        let len = self.u32()? as usize;
        let b = self.take(len)?;
        String::from_utf8(b.to_vec())
            .map_err(|e| exn::Exn::new(ExecError::data_corruption(format!("UTF-8 error: {e}"))))
    }

    pub fn bytes(&mut self) -> exn::Result<Vec<u8>, ExecError> {
        let len = self.u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }

    #[cfg(feature = "test-utils")]
    pub fn opt_str(&mut self) -> exn::Result<Option<String>, ExecError> {
        self.read_opt(Self::str)
    }

    #[cfg(feature = "test-utils")]
    pub fn opt_u32(&mut self) -> exn::Result<Option<u32>, ExecError> {
        self.read_opt(Self::u32)
    }

    #[cfg(feature = "test-utils")]
    pub fn opt_u64(&mut self) -> exn::Result<Option<u64>, ExecError> {
        self.read_opt(Self::u64)
    }
}

pub fn encode_rkyv_bytes<T>(value: &T) -> Vec<u8>
where
    T: for<'a> rkyv::Serialize<
            rkyv::api::high::HighSerializer<
                rkyv::util::AlignedVec,
                rkyv::ser::allocator::ArenaHandle<'a>,
                rkyv::rancor::Error,
            >,
        >,
{
    rkyv::to_bytes::<rkyv::rancor::Error>(value)
        .expect("in-memory rkyv serialization cannot fail")
        .into_vec()
}

pub fn decode_rkyv_bytes<T>(bytes: &[u8]) -> exn::Result<T, ExecError>
where
    T: rkyv::Archive,
    T::Archived: rkyv::Portable
        + for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
    aligned.extend_from_slice(bytes);
    let mut validator = rkyv::validation::Validator::new(
        rkyv::validation::archive::ArchiveValidator::with_max_depth(
            &aligned,
            NonZeroUsize::new(MAX_ARCHIVE_DEPTH),
        ),
        rkyv::validation::shared::SharedValidator::new(),
    );
    let archived = rkyv::api::access_with_context::<T::Archived, _, rkyv::rancor::Error>(
        &aligned,
        &mut validator,
    )
    .map_err(|e| ExecError::data_corruption(e.to_string()))?;
    let mut deserializer = rkyv::de::Pool::new();
    rkyv::api::deserialize_using::<T, _, rkyv::rancor::Error>(archived, &mut deserializer)
        .map_err(|e| ExecError::data_corruption(e.to_string()).into())
}

pub fn encode_rkyv_into<T>(w: &mut BufWriter, value: &T)
where
    T: for<'a> rkyv::Serialize<
            rkyv::api::high::HighSerializer<
                rkyv::util::AlignedVec,
                rkyv::ser::allocator::ArenaHandle<'a>,
                rkyv::rancor::Error,
            >,
        >,
{
    let bytes = encode_rkyv_bytes(value);
    w.bytes(&bytes);
}

pub fn decode_rkyv_from<T>(r: &mut BufReader<'_>) -> exn::Result<T, ExecError>
where
    T: rkyv::Archive,
    T::Archived: rkyv::Portable
        + for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>
        + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    let len = r.u32()? as usize;
    let slice = r.take(len)?;
    decode_rkyv_bytes(slice)
}

pub fn validate_datatype(dt: &DataType) -> exn::Result<(), ExecError> {
    if let DataType::Decimal(p, s) = dt {
        goose_ir::decimal::decimal_type(i32::from(*p), i32::from(*s))
            .map_err(|e| ExecError::data_corruption(e.to_string()))?;
    }
    Ok(())
}

pub fn validate_schema(schema: &Schema) -> exn::Result<(), ExecError> {
    for field in &schema.fields {
        validate_datatype(&field.data_type)?;
    }
    Ok(())
}

pub fn validate_scalar(sv: &ScalarValue) -> exn::Result<(), ExecError> {
    match sv {
        ScalarValue::Decimal128(v, p, s) => {
            goose_ir::decimal::checked(*v, *p, *s)
                .map_err(|e| ExecError::data_corruption(e.to_string()))?;
        }
        ScalarValue::Null(dt) => validate_datatype(dt)?,
        // `VariantValue` validates via `VariantValue::from_bytes` during rkyv deserialization.
        _ => {}
    }
    Ok(())
}

pub fn encode_scalar(w: &mut BufWriter, sv: &ScalarValue) {
    encode_rkyv_into(w, sv);
}

pub fn decode_scalar(r: &mut BufReader<'_>) -> exn::Result<ScalarValue, ExecError> {
    let sv: ScalarValue = decode_rkyv_from(r)?;
    validate_scalar(&sv)?;
    Ok(sv)
}
