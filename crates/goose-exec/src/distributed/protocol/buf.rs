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

use crate::distributed::DistributedError;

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

    #[cfg(feature = "test-utils")]
    pub(super) fn write_opt<T>(&mut self, value: Option<T>, write: impl FnOnce(&mut Self, T)) {
        match value {
            Some(v) => {
                self.u8(1);
                write(self, v);
            }
            None => self.u8(0),
        }
    }

    pub(in crate::distributed) fn write_slice<T>(
        &mut self,
        items: &[T],
        mut write: impl FnMut(&mut Self, &T),
    ) {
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

    pub fn u8(&mut self) -> exn::Result<u8, DistributedError> {
        if self.pos >= self.data.len() {
            return Err(exn::Exn::new(DistributedError::data_corruption(
                "EOF reading u8",
            )));
        }
        let v = self.data[self.pos];
        self.pos += 1;
        Ok(v)
    }

    pub fn bool(&mut self) -> exn::Result<bool, DistributedError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(exn::Exn::new(DistributedError::data_corruption(
                "Invalid boolean tag",
            ))),
        }
    }

    pub fn u16(&mut self) -> exn::Result<u16, DistributedError> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes(b.try_into().unwrap()))
    }

    #[cfg(feature = "test-utils")]
    pub fn i32(&mut self) -> exn::Result<i32, DistributedError> {
        let b = self.take(4)?;
        Ok(i32::from_le_bytes(b.try_into().unwrap()))
    }

    pub fn i64(&mut self) -> exn::Result<i64, DistributedError> {
        let b = self.take(8)?;
        Ok(i64::from_le_bytes(b.try_into().unwrap()))
    }

    pub fn u32(&mut self) -> exn::Result<u32, DistributedError> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes(b.try_into().unwrap()))
    }

    pub fn u64(&mut self) -> exn::Result<u64, DistributedError> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes(b.try_into().unwrap()))
    }

    #[cfg(feature = "test-utils")]
    pub fn f32(&mut self) -> exn::Result<f32, DistributedError> {
        let b = self.take(4)?;
        Ok(f32::from_le_bytes(b.try_into().unwrap()))
    }

    pub fn f64(&mut self) -> exn::Result<f64, DistributedError> {
        let b = self.take(8)?;
        Ok(f64::from_le_bytes(b.try_into().unwrap()))
    }

    pub fn take(&mut self, len: usize) -> exn::Result<&'a [u8], DistributedError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| DistributedError::data_corruption("Wire offset overflow"))?;
        let bytes = self
            .data
            .get(self.pos..end)
            .ok_or_else(|| DistributedError::data_corruption("Unexpected EOF"))?;
        self.pos = end;
        Ok(bytes)
    }

    pub(in crate::distributed) fn collection_len(
        &mut self,
    ) -> exn::Result<usize, DistributedError> {
        const MAX_ITEMS: usize = 1_048_576;
        let len = self.u32()? as usize;
        if len > MAX_ITEMS || len > self.remaining() {
            return Err(exn::Exn::new(DistributedError::data_corruption(
                "Wire collection length exceeds the available input or item limit",
            )));
        }
        Ok(len)
    }

    /// Initial capacity for `len` decoded values of `T`. A claimed count reserves at most as
    /// much memory as the remaining encoded input (and never more than
    /// `MAX_PREALLOCATED_BYTES`), so a short payload cannot amplify into a large allocation.
    /// Decoding grows the vector as elements actually arrive.
    pub(crate) fn initial_capacity<T>(&self, len: usize) -> usize {
        const MAX_PREALLOCATED_BYTES: usize = 64 * 1024;
        len.min(self.remaining().min(MAX_PREALLOCATED_BYTES) / size_of::<T>().max(1))
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn read_opt<T>(
        &mut self,
        decode: impl FnOnce(&mut Self) -> exn::Result<T, DistributedError>,
    ) -> exn::Result<Option<T>, DistributedError> {
        if !self.bool()? {
            Ok(None)
        } else {
            Ok(Some(decode(self)?))
        }
    }

    pub(in crate::distributed) fn read_vec<T>(
        &mut self,
        mut decode: impl FnMut(&mut Self) -> exn::Result<T, DistributedError>,
    ) -> exn::Result<Vec<T>, DistributedError> {
        let len = self.collection_len()?;
        let mut out = Vec::with_capacity(self.initial_capacity::<T>(len));
        for _ in 0..len {
            out.push(decode(self)?);
        }
        Ok(out)
    }

    pub fn str(&mut self) -> exn::Result<String, DistributedError> {
        let len = self.u32()? as usize;
        let b = self.take(len)?;
        String::from_utf8(b.to_vec()).map_err(|e| {
            exn::Exn::new(DistributedError::data_corruption(format!(
                "UTF-8 error: {e}"
            )))
        })
    }

    pub fn bytes(&mut self) -> exn::Result<Vec<u8>, DistributedError> {
        let len = self.u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }

    #[cfg(feature = "test-utils")]
    pub fn opt_str(&mut self) -> exn::Result<Option<String>, DistributedError> {
        self.read_opt(Self::str)
    }

    #[cfg(feature = "test-utils")]
    pub fn opt_u32(&mut self) -> exn::Result<Option<u32>, DistributedError> {
        self.read_opt(Self::u32)
    }

    #[cfg(feature = "test-utils")]
    pub fn opt_u64(&mut self) -> exn::Result<Option<u64>, DistributedError> {
        self.read_opt(Self::u64)
    }
}
