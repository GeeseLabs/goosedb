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

//! Single-pass binary builder for trailer-rooted [`VariantValue`] buffers.

use std::cmp::Ordering;

use goose_common::IrError;

use super::entry::Entry;
use super::value::VariantRef;
use super::value::VariantValue;

/// Single-pass binary builder for [`VariantValue`].
///
/// Supports integer/float narrowing, O(1) sub-container copying, and sorted last-wins deduplicated
/// object keys at [`Self::end_object`].
#[derive(Debug, Default, Clone)]
pub struct VariantBuilder {
    buffer: Vec<u8>,
    pointers: Vec<Entry>,
    container_starts: Vec<(usize, usize)>,
    indices: Vec<usize>,
    invalid_decimal: bool,
}

pub(crate) fn checked_payload_len(start: usize, added: usize) -> Result<u32, IrError> {
    start
        .checked_add(added)
        .and_then(|end| u32::try_from(end).ok())
        .ok_or_else(|| IrError::overflow("Variant exceeds 32-bit size limit"))
}

impl VariantBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            buffer: Vec::with_capacity(capacity),
            pointers: Vec::with_capacity(4),
            container_starts: Vec::new(),
            indices: Vec::new(),
            invalid_decimal: false,
        }
    }

    /// Heap held by the builder, including open container entries.
    pub fn allocated_bytes(&self) -> usize {
        self.buffer
            .capacity()
            .saturating_add(
                self.pointers
                    .capacity()
                    .saturating_mul(std::mem::size_of::<Entry>()),
            )
            .saturating_add(
                self.container_starts
                    .capacity()
                    .saturating_mul(std::mem::size_of::<(usize, usize)>()),
            )
            .saturating_add(
                self.indices
                    .capacity()
                    .saturating_mul(std::mem::size_of::<usize>()),
            )
    }

    pub fn clear(&mut self) {
        self.buffer.clear();
        self.pointers.clear();
        self.container_starts.clear();
        self.indices.clear();
        self.invalid_decimal = false;
    }

    #[inline]
    fn offset(&self) -> usize {
        self.buffer.len() - self.container_starts.last().map_or(0, |&(start, _)| start)
    }

    #[inline]
    pub fn add_json_null(&mut self) {
        self.pointers.push(Entry::json_null());
    }

    #[inline]
    pub fn add_bool(&mut self, v: bool) {
        self.pointers.push(Entry::boolean(v));
    }

    /// Appends a signed integer narrowed to the smallest fitting width (`Int8`..`Int64`).
    #[inline]
    pub fn add_i64(&mut self, v: i64) {
        let off = self.offset();
        if let Ok(x) = i8::try_from(v) {
            self.pointers.push(Entry::i8(off));
            self.buffer.push(x as u8);
        } else if let Ok(x) = i16::try_from(v) {
            self.pointers.push(Entry::i16(off));
            self.buffer.extend_from_slice(&x.to_le_bytes());
        } else if let Ok(x) = i32::try_from(v) {
            self.pointers.push(Entry::i32(off));
            self.buffer.extend_from_slice(&x.to_le_bytes());
        } else {
            self.pointers.push(Entry::i64(off));
            self.buffer.extend_from_slice(&v.to_le_bytes());
        }
    }

    /// Appends an unsigned integer narrowed to the smallest fitting width (`UInt8`..`UInt64`).
    #[inline]
    pub fn add_u64(&mut self, v: u64) {
        let off = self.offset();
        if let Ok(x) = u8::try_from(v) {
            self.pointers.push(Entry::u8(off));
            self.buffer.push(x);
        } else if let Ok(x) = u16::try_from(v) {
            self.pointers.push(Entry::u16(off));
            self.buffer.extend_from_slice(&x.to_le_bytes());
        } else if let Ok(x) = u32::try_from(v) {
            self.pointers.push(Entry::u32(off));
            self.buffer.extend_from_slice(&x.to_le_bytes());
        } else {
            self.pointers.push(Entry::u64(off));
            self.buffer.extend_from_slice(&v.to_le_bytes());
        }
    }

    /// Appends a float, narrowing losslessly to `Float32` when `(v as f32) as f64 == v`
    /// (normalizing `-0.0` to `+0.0` and canonical NaN bits).
    #[inline]
    pub fn add_f64(&mut self, v: f64) {
        let off = self.offset();
        let canonical = if v.is_nan() {
            f64::NAN
        } else if v == 0.0 {
            0.0
        } else {
            v
        };
        let as_f32 = canonical as f32;
        if canonical.is_nan() || (as_f32 as f64).to_bits() == canonical.to_bits() {
            let bits = if canonical.is_nan() {
                f32::NAN.to_bits()
            } else {
                as_f32.to_bits()
            };
            self.pointers.push(Entry::f32(off));
            self.buffer.extend_from_slice(&bits.to_le_bytes());
        } else {
            self.pointers.push(Entry::f64(off));
            self.buffer
                .extend_from_slice(&canonical.to_bits().to_le_bytes());
        }
    }

    #[inline]
    pub fn add_f32(&mut self, v: f32) {
        let off = self.offset();
        let bits = if v.is_nan() {
            f32::NAN.to_bits()
        } else if v == 0.0 {
            0.0_f32.to_bits()
        } else {
            v.to_bits()
        };
        self.pointers.push(Entry::f32(off));
        self.buffer.extend_from_slice(&bits.to_le_bytes());
    }

    #[inline]
    pub fn add_decimal128(&mut self, value: i128, scale: i8) {
        let off = self.offset();
        // Keep the infallible append API and reject the entire value at finalization.
        if goose_types::decimal::check_unbounded(value, scale).is_err() {
            self.invalid_decimal = true;
            self.pointers.push(Entry::json_null());
            return;
        }
        self.pointers.push(Entry::decimal128(off));
        self.buffer.push(scale as u8);
        self.buffer.extend_from_slice(&value.to_le_bytes());
    }

    #[inline]
    pub fn add_date32(&mut self, days: i32) {
        let off = self.offset();
        self.pointers.push(Entry::date32(off));
        self.buffer.extend_from_slice(&days.to_le_bytes());
    }

    #[inline]
    pub fn add_timestamp_micros(&mut self, micros: i64) {
        let off = self.offset();
        self.pointers.push(Entry::timestamp_micros(off));
        self.buffer.extend_from_slice(&micros.to_le_bytes());
    }

    #[inline]
    pub fn add_string(&mut self, v: &str) -> Result<(), IrError> {
        self.add_bytes(v.as_bytes(), Entry::string)
    }

    #[inline]
    pub fn add_binary(&mut self, v: &[u8]) -> Result<(), IrError> {
        self.add_bytes(v, Entry::binary)
    }

    #[inline]
    fn add_bytes(&mut self, bytes: &[u8], entry: fn(usize) -> Entry) -> Result<(), IrError> {
        let len = checked_payload_len(0, bytes.len())?;
        let added = checked_payload_len(bytes.len(), 4)? as usize;
        self.reserve_payload(added)?;
        self.pointers.push(entry(self.offset()));
        self.buffer.extend_from_slice(&len.to_le_bytes());
        self.buffer.extend_from_slice(bytes);
        Ok(())
    }

    fn reserve_payload(&mut self, added: usize) -> Result<(), IrError> {
        // Leave space for the trailer entry in a complete standalone value.
        checked_payload_len(checked_payload_len(self.buffer.len(), added)? as usize, 8)?;
        self.buffer
            .try_reserve(added)
            .map_err(|_| IrError::overflow("Could not reserve Variant payload"))
    }

    fn reserve_container(&mut self, entries: usize, width: usize) -> Result<(), IrError> {
        let added = entries
            .checked_mul(width)
            .and_then(|size| size.checked_add(8))
            .ok_or_else(|| IrError::overflow("Variant container exceeds address space"))?;
        self.reserve_payload(added)
    }

    /// Begins an array container. Push elements then call [`Self::end_array`].
    #[inline]
    pub fn begin_array(&mut self) {
        self.container_starts
            .push((self.buffer.len(), self.pointers.len()));
    }

    /// Finishes the innermost array container, emitting `| [Entry; len] | len: u32 | byte_size: u32
    /// |`.
    pub fn end_array(&mut self) -> Result<(), IrError> {
        let &(start, npointer) = self
            .container_starts
            .last()
            .ok_or_else(|| IrError::invalid_sql("Unmatched Variant array end"))?;
        let len = self.pointers.len() - npointer;
        let len_u32 = checked_payload_len(0, len)?;
        self.reserve_container(len, 8)?;
        self.container_starts.pop();
        for entry in self.pointers.drain(npointer..) {
            self.buffer.extend_from_slice(entry.as_bytes());
        }
        self.buffer.extend_from_slice(&len_u32.to_le_bytes());
        let total_byte_size = checked_payload_len(self.buffer.len() - start, 4)?;
        self.buffer
            .extend_from_slice(&total_byte_size.to_le_bytes());
        let off = self.offset();
        self.pointers.push(Entry::array(off));
        Ok(())
    }

    /// Begins an object container. Push alternating `(key_string, value)` pairs then call
    /// [`Self::end_object`].
    #[inline]
    pub fn begin_object(&mut self) {
        self.container_starts
            .push((self.buffer.len(), self.pointers.len()));
    }

    /// Finishes the innermost object container: sorts `(key_entry, val_entry)` pairs by UTF-8 key,
    /// deduplicates duplicate keys (last key wins, compacting dead payloads), and writes
    /// `| [(key_entry, val_entry); len] | len: u32 | byte_size: u32 |`.
    pub fn end_object(&mut self) -> Result<(), IrError> {
        self.end_object_with_key_count().map(|_| ())
    }

    /// Finish an object and return the number of distinct keys. Callers that
    /// require unique keys can compare this with the number of pairs they supplied.
    pub fn end_object_with_key_count(&mut self) -> Result<usize, IrError> {
        let &(start, npointer) = self
            .container_starts
            .last()
            .ok_or_else(|| IrError::invalid_sql("Unmatched Variant object end"))?;
        let count = self.pointers.len() - npointer;
        assert_eq!(
            count % 2,
            0,
            "end_object requires an even number of key/value entries"
        );
        let len = count / 2;
        self.reserve_container(len, 16)?;
        self.container_starts.pop();

        // Every child is already stored as an adjacent key/value pair. Sort those
        // entries in place; enclosing containers precede this slice.
        let (pairs, _) = self.pointers[npointer..].as_chunks_mut::<2>();
        assert!(
            pairs.iter().all(|[key, _]| key.is_string()),
            "variant object key must be a string"
        );

        let buf = &self.buffer;
        let key_bytes = |entry: Entry| -> &[u8] {
            let off = start + entry.offset();
            let klen = u32::from_le_bytes(buf[off..off + 4].try_into().unwrap()) as usize;
            &buf[off + 4..off + 4 + klen]
        };

        let mut unique_len = len;
        // Two keys need only one comparison to order them and detect duplicates.
        if let [first, second] = pairs {
            match key_bytes(first[0]).cmp(key_bytes(second[0])) {
                Ordering::Less => {}
                Ordering::Greater => std::mem::swap(first, second),
                Ordering::Equal => {
                    *first = *second;
                    unique_len = 1;
                }
            }
        } else if !pairs.is_sorted_by(|a, b| key_bytes(a[0]) < key_bytes(b[0])) {
            // Stable sort preserves insertion order among equal keys so last-wins deduplication is
            // exact.
            pairs.sort_by(|a, b| key_bytes(a[0]).cmp(key_bytes(b[0])));

            unique_len = 0;
            for i in 0..len {
                let cur_key = key_bytes(pairs[i][0]);
                if unique_len > 0 && key_bytes(pairs[unique_len - 1][0]) == cur_key {
                    pairs[unique_len - 1] = pairs[i];
                } else {
                    pairs[unique_len] = pairs[i];
                    unique_len += 1;
                }
            }
        }
        let pairs = &mut pairs[..unique_len];

        // If duplicates were overwritten, compact the object's payload region so dead bytes are
        // removed.
        if unique_len != len {
            let data = &mut self.buffer[start..];
            self.indices.clear();
            self.indices.extend(0..unique_len);
            self.indices.sort_unstable_by_key(|&i| pairs[i][0].offset());

            let mut new_offset = 0usize;
            for &i in &self.indices {
                let [k, v] = &mut pairs[i];
                let begin = k.offset();
                let end = if let Some(fixed) = v.fixed_payload_len() {
                    v.offset() + fixed
                } else if v.is_string() || v.is_binary() {
                    let voff = v.offset();
                    let vlen =
                        u32::from_le_bytes(data[voff..voff + 4].try_into().unwrap()) as usize;
                    voff + 4 + vlen
                } else if v.is_array() || v.is_object() {
                    v.offset()
                } else {
                    // Inline zero-payload value (`JsonNull`, `False`, `True`): span covers key
                    // only.
                    let klen =
                        u32::from_le_bytes(data[begin..begin + 4].try_into().unwrap()) as usize;
                    begin + 4 + klen
                };
                if begin != new_offset {
                    data.copy_within(begin..end, new_offset);
                    let delta = begin - new_offset;
                    k.set_offset(new_offset);
                    if v.fixed_payload_len().is_some()
                        || v.is_string()
                        || v.is_binary()
                        || v.is_array()
                        || v.is_object()
                    {
                        v.set_offset(v.offset() - delta);
                    }
                }
                new_offset += end - begin;
            }
            self.buffer.truncate(start + new_offset);
        }

        let unique_u32 = checked_payload_len(0, unique_len)?;
        for [kentry, ventry] in pairs.iter() {
            self.buffer.extend_from_slice(kentry.as_bytes());
            self.buffer.extend_from_slice(ventry.as_bytes());
        }
        self.buffer.extend_from_slice(&unique_u32.to_le_bytes());
        let total_byte_size = checked_payload_len(self.buffer.len() - start, 4)?;
        self.buffer
            .extend_from_slice(&total_byte_size.to_le_bytes());

        let off = self.offset();
        self.pointers.truncate(npointer);
        self.pointers.push(Entry::object(off));
        Ok(unique_len)
    }

    /// Appends an arbitrary [`VariantRef`]. Sub-arrays and sub-objects are copied in O(1) via a
    /// single contiguous `memcpy` thanks to relative container offsets.
    pub fn add_value(&mut self, value: VariantRef<'_>) -> Result<(), IrError> {
        match value {
            VariantRef::JsonNull => self.add_json_null(),
            VariantRef::Boolean(v) => self.add_bool(v),
            VariantRef::Int(v) => self.add_i64(v),
            VariantRef::UInt(v) => self.add_u64(v),
            VariantRef::Float(v) => self.add_f64(v),
            VariantRef::Decimal(v, s) => self.add_decimal128(v, s),
            VariantRef::Date32(d) => self.add_date32(d),
            VariantRef::TimestampMicros(us) => self.add_timestamp_micros(us),
            VariantRef::String(s) => self.add_string(s)?,
            VariantRef::Binary(b) => self.add_binary(b)?,
            VariantRef::Array(a) => {
                self.reserve_payload(a.as_slice().len())?;
                self.buffer.extend_from_slice(a.as_slice());
                let off = self.offset();
                self.pointers.push(Entry::array(off));
            }
            VariantRef::Object(o) => {
                self.reserve_payload(o.as_slice().len())?;
                self.buffer.extend_from_slice(o.as_slice());
                let off = self.offset();
                self.pointers.push(Entry::object(off));
            }
        }
        Ok(())
    }

    /// Finalizes the built value into a self-contained trailer-rooted [`VariantValue`].
    pub fn finish(mut self) -> Result<VariantValue, IrError> {
        let bytes = self.finish_into_vec()?;
        Ok(VariantValue::from_trusted_bytes(bytes.into_boxed_slice()))
    }

    /// Finalizes the current value into a standalone buffer and resets the builder.
    pub fn finish_into_vec(&mut self) -> Result<Vec<u8>, IrError> {
        let root = self.checked_root()?;
        self.buffer
            .try_reserve(8)
            .map_err(|_| IrError::overflow("Could not reserve Variant trailer"))?;
        self.buffer.extend_from_slice(root.as_bytes());
        self.pointers.clear();
        Ok(std::mem::take(&mut self.buffer))
    }

    fn checked_root(&mut self) -> Result<Entry, IrError> {
        if self.invalid_decimal {
            return Err(IrError::invalid_sql(
                "Invalid Variant decimal scale or coefficient",
            ));
        }
        if !self.container_starts.is_empty() || self.pointers.len() != 1 {
            return Err(IrError::invalid_sql("Expected one complete Variant value"));
        }
        checked_payload_len(self.buffer.len(), 8)?;
        Ok(self.pointers[0])
    }

    /// Appends the finalized value directly to an existing vector arena.
    #[inline]
    pub fn finish_append_to(&mut self, dst: &mut Vec<u8>) -> Result<usize, IrError> {
        let root = self.checked_root()?;
        let len = checked_payload_len(self.buffer.len(), 8)? as usize;
        checked_payload_len(dst.len(), len)?;
        dst.try_reserve(len)
            .map_err(|_| IrError::overflow("Could not reserve Variant arena"))?;
        dst.extend_from_slice(&self.buffer);
        dst.extend_from_slice(root.as_bytes());
        self.buffer.clear();
        self.pointers.clear();
        Ok(len)
    }
}
