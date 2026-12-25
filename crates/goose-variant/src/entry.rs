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

//! Compact 8-byte tagged pointer (`Entry`) for the trailer-rooted `Variant` layout.

/// Compact 8-byte little-endian tagged entry:
/// - High 8 bits (`bits[56..64]`): value tag (`TAG_*`).
/// - Low 56 bits (`bits[0..56]`): payload byte offset relative to the enclosing container start (or
///   `0` for zero-payload inline tags `JsonNull`, `False`, `True`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct Entry(pub [u8; 8]);

impl Entry {
    pub const LEN_BITS: u32 = 56;
    pub const LEN_MASK: u64 = (1u64 << Self::LEN_BITS) - 1;

    pub const TAG_JSON_NULL: u8 = 0x00;
    pub const TAG_FALSE: u8 = 0x01;
    pub const TAG_TRUE: u8 = 0x02;
    pub const TAG_INT8: u8 = 0x03;
    pub const TAG_INT16: u8 = 0x04;
    pub const TAG_INT32: u8 = 0x05;
    pub const TAG_INT64: u8 = 0x06;
    pub const TAG_UINT8: u8 = 0x07;
    pub const TAG_UINT16: u8 = 0x08;
    pub const TAG_UINT32: u8 = 0x09;
    pub const TAG_UINT64: u8 = 0x0A;
    pub const TAG_FLOAT32: u8 = 0x0B;
    pub const TAG_FLOAT64: u8 = 0x0C;
    pub const TAG_DECIMAL128: u8 = 0x0D;
    pub const TAG_DATE32: u8 = 0x0E;
    pub const TAG_TIMESTAMP_MICROS: u8 = 0x0F;
    pub const TAG_STRING: u8 = 0x10;
    pub const TAG_BINARY: u8 = 0x11;
    pub const TAG_ARRAY: u8 = 0x20;
    pub const TAG_OBJECT: u8 = 0x21;

    #[inline]
    pub const fn new(tag: u8, offset: usize) -> Self {
        assert!((offset as u64) <= Self::LEN_MASK, "variant offset overflow");
        Self((((tag as u64) << Self::LEN_BITS) | (offset as u64)).to_le_bytes())
    }

    #[inline]
    pub const fn from_bytes(bytes: [u8; 8]) -> Self {
        Self(bytes)
    }

    #[inline]
    pub fn from_slice(slice: &[u8]) -> Option<Self> {
        let arr: [u8; 8] = slice.try_into().ok()?;
        Some(Self(arr))
    }

    #[inline]
    pub const fn tag(self) -> u8 {
        (u64::from_le_bytes(self.0) >> Self::LEN_BITS) as u8
    }

    #[inline]
    pub const fn offset(self) -> usize {
        (u64::from_le_bytes(self.0) & Self::LEN_MASK) as usize
    }

    #[inline]
    pub(crate) fn set_offset(&mut self, offset: usize) {
        *self = Self::new(self.tag(), offset);
    }

    #[inline]
    pub const fn as_bytes(&self) -> &[u8; 8] {
        &self.0
    }

    #[inline]
    pub const fn json_null() -> Self {
        Self::new(Self::TAG_JSON_NULL, 0)
    }

    #[inline]
    pub const fn boolean(v: bool) -> Self {
        if v {
            Self::new(Self::TAG_TRUE, 0)
        } else {
            Self::new(Self::TAG_FALSE, 0)
        }
    }

    #[inline]
    pub const fn i8(offset: usize) -> Self {
        Self::new(Self::TAG_INT8, offset)
    }

    #[inline]
    pub const fn i16(offset: usize) -> Self {
        Self::new(Self::TAG_INT16, offset)
    }

    #[inline]
    pub const fn i32(offset: usize) -> Self {
        Self::new(Self::TAG_INT32, offset)
    }

    #[inline]
    pub const fn i64(offset: usize) -> Self {
        Self::new(Self::TAG_INT64, offset)
    }

    #[inline]
    pub const fn u8(offset: usize) -> Self {
        Self::new(Self::TAG_UINT8, offset)
    }

    #[inline]
    pub const fn u16(offset: usize) -> Self {
        Self::new(Self::TAG_UINT16, offset)
    }

    #[inline]
    pub const fn u32(offset: usize) -> Self {
        Self::new(Self::TAG_UINT32, offset)
    }

    #[inline]
    pub const fn u64(offset: usize) -> Self {
        Self::new(Self::TAG_UINT64, offset)
    }

    #[inline]
    pub const fn f32(offset: usize) -> Self {
        Self::new(Self::TAG_FLOAT32, offset)
    }

    #[inline]
    pub const fn f64(offset: usize) -> Self {
        Self::new(Self::TAG_FLOAT64, offset)
    }

    #[inline]
    pub const fn decimal128(offset: usize) -> Self {
        Self::new(Self::TAG_DECIMAL128, offset)
    }

    #[inline]
    pub const fn date32(offset: usize) -> Self {
        Self::new(Self::TAG_DATE32, offset)
    }

    #[inline]
    pub const fn timestamp_micros(offset: usize) -> Self {
        Self::new(Self::TAG_TIMESTAMP_MICROS, offset)
    }

    #[inline]
    pub const fn string(offset: usize) -> Self {
        Self::new(Self::TAG_STRING, offset)
    }

    #[inline]
    pub const fn binary(offset: usize) -> Self {
        Self::new(Self::TAG_BINARY, offset)
    }

    #[inline]
    pub const fn array(offset: usize) -> Self {
        Self::new(Self::TAG_ARRAY, offset)
    }

    #[inline]
    pub const fn object(offset: usize) -> Self {
        Self::new(Self::TAG_OBJECT, offset)
    }

    #[inline]
    pub const fn is_string(self) -> bool {
        self.tag() == Self::TAG_STRING
    }

    #[inline]
    pub const fn is_binary(self) -> bool {
        self.tag() == Self::TAG_BINARY
    }

    #[inline]
    pub const fn is_array(self) -> bool {
        self.tag() == Self::TAG_ARRAY
    }

    #[inline]
    pub const fn is_object(self) -> bool {
        self.tag() == Self::TAG_OBJECT
    }

    /// Fixed payload byte width for fixed-size scalar tags; `None` for inline/varlen/container
    /// tags.
    #[inline]
    pub(crate) const fn fixed_payload_len(self) -> Option<usize> {
        match self.tag() {
            Self::TAG_INT8 | Self::TAG_UINT8 => Some(1),
            Self::TAG_INT16 | Self::TAG_UINT16 => Some(2),
            Self::TAG_INT32 | Self::TAG_UINT32 | Self::TAG_FLOAT32 | Self::TAG_DATE32 => Some(4),
            Self::TAG_INT64 | Self::TAG_UINT64 | Self::TAG_FLOAT64 | Self::TAG_TIMESTAMP_MICROS => {
                Some(8)
            }
            Self::TAG_DECIMAL128 => Some(17),
            _ => None,
        }
    }
}
