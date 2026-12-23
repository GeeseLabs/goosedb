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

//! Bounded, compressed cross-node runtime filter serialization primitives.
//!
//! Enforces the protocol runtime-filter hard byte ceiling while preserving coordinator-budgeted
//! high-cardinality Bloom filters (up to `KeyRange::MAX_WORDS` = 128 MiB):
//! - Caps each filter key's wire footprint at the caller's `max_bytes` (protocol ceiling
//!   [`MAX_RF_WIRE_BYTES`]).
//! - Oversized blocked Bloom filters are folded down to a smaller power-of-two width via exact
//!   OR-folding (`folded[i & (target - 1)] |= words[i]`), preserving zero false negatives because
//!   `BloomFilter::block_probe` indexes `hash & (len - 1)` with a length-independent probe mask.
//! - Oversized exact rings are converted to a bounded Bloom filter (or exact MinMax + 64-bit
//!   residue mask if the resulting Bloom exceeds 50% bit density).
//! - Payloads at or above [`RF_COMPRESS_MIN_BYTES`] are compressed via the installed
//!   `WireChunkCompression` codec (LZ4) whenever compression shrinks the wire image.
//! - Decode pre-charges `MemoryReservation` before allocating word buffers.

use std::borrow::Cow;
use std::sync::Arc;

use goose_ir::ScalarValue;

use super::DistributedError;
use super::protocol::BufReader;
use super::protocol::BufWriter;
use super::protocol::KeyRange;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

/// Protocol per-key wire byte ceiling for cross-node runtime filters (`KeyRange::MAX_WORDS * 8`).
pub const MAX_RF_WIRE_BYTES: usize = KeyRange::MAX_WORDS * 8;

/// Minimum raw word payload size (bytes) eligible for LZ4 wire compression.
pub const RF_COMPRESS_MIN_BYTES: usize = 4 * 1024;

/// Maximum serialized byte length for one variable-width scalar runtime-filter bound.
pub const MAX_TYPED_BOUND_BYTES: usize = 1024;

const FLAG_IS_BLOOM: u8 = 0x01;
const FLAG_COMPRESSED: u8 = 0x02;
const FLAG_TYPED_BOUNDS: u8 = 0x04;
const FLAG_TYPED_BOUNDS_DROPPED: u8 = 0x08;
const KNOWN_FLAGS_MASK: u8 =
    FLAG_IS_BLOOM | FLAG_COMPRESSED | FLAG_TYPED_BOUNDS | FLAG_TYPED_BOUNDS_DROPPED;

const BOUND_TAG_I8: u8 = 1;
const BOUND_TAG_I16: u8 = 2;
const BOUND_TAG_I32: u8 = 3;
const BOUND_TAG_I64: u8 = 4;
const BOUND_TAG_U8: u8 = 5;
const BOUND_TAG_U16: u8 = 6;
const BOUND_TAG_U32: u8 = 7;
const BOUND_TAG_U64: u8 = 8;
const BOUND_TAG_DATE32: u8 = 9;
const BOUND_TAG_TS_MICROS: u8 = 10;
const BOUND_TAG_DECIMAL128: u8 = 11;
const BOUND_TAG_UTF8: u8 = 12;
const BOUND_TAG_BINARY: u8 = 13;

fn write_scalar_bound(sv: &ScalarValue, w: &mut BufWriter) -> bool {
    match sv {
        ScalarValue::Int8(v) => {
            w.u8(BOUND_TAG_I8);
            w.u8(*v as u8);
        }
        ScalarValue::Int16(v) => {
            w.u8(BOUND_TAG_I16);
            w.u16(*v as u16);
        }
        ScalarValue::Int32(v) => {
            w.u8(BOUND_TAG_I32);
            w.u32(*v as u32);
        }
        ScalarValue::Int64(v) => {
            w.u8(BOUND_TAG_I64);
            w.i64(*v);
        }
        ScalarValue::UInt8(v) => {
            w.u8(BOUND_TAG_U8);
            w.u8(*v);
        }
        ScalarValue::UInt16(v) => {
            w.u8(BOUND_TAG_U16);
            w.u16(*v);
        }
        ScalarValue::UInt32(v) => {
            w.u8(BOUND_TAG_U32);
            w.u32(*v);
        }
        ScalarValue::UInt64(v) => {
            w.u8(BOUND_TAG_U64);
            w.u64(*v);
        }
        ScalarValue::Date32(v) => {
            w.u8(BOUND_TAG_DATE32);
            w.u32(*v as u32);
        }
        ScalarValue::TimestampMicros(v) => {
            w.u8(BOUND_TAG_TS_MICROS);
            w.i64(*v);
        }
        ScalarValue::Decimal128(v, p, s) => {
            w.u8(BOUND_TAG_DECIMAL128);
            w.u8(*p);
            w.u8(*s as u8);
            w.u64(*v as u64);
            w.u64((*v >> 64) as u64);
        }
        ScalarValue::Utf8(s) => {
            w.u8(BOUND_TAG_UTF8);
            w.bytes(s.as_bytes());
        }
        ScalarValue::Binary(b) => {
            w.u8(BOUND_TAG_BINARY);
            w.bytes(b);
        }
        _ => return false,
    }
    true
}

fn read_scalar_bound(r: &mut BufReader<'_>) -> exn::Result<ScalarValue, DistributedError> {
    match r.u8()? {
        BOUND_TAG_I8 => Ok(ScalarValue::Int8(r.u8()? as i8)),
        BOUND_TAG_I16 => Ok(ScalarValue::Int16(r.u16()? as i16)),
        BOUND_TAG_I32 => Ok(ScalarValue::Int32(r.u32()? as i32)),
        BOUND_TAG_I64 => Ok(ScalarValue::Int64(r.i64()?)),
        BOUND_TAG_U8 => Ok(ScalarValue::UInt8(r.u8()?)),
        BOUND_TAG_U16 => Ok(ScalarValue::UInt16(r.u16()?)),
        BOUND_TAG_U32 => Ok(ScalarValue::UInt32(r.u32()?)),
        BOUND_TAG_U64 => Ok(ScalarValue::UInt64(r.u64()?)),
        BOUND_TAG_DATE32 => Ok(ScalarValue::Date32(r.u32()? as i32)),
        BOUND_TAG_TS_MICROS => Ok(ScalarValue::TimestampMicros(r.i64()?)),
        BOUND_TAG_DECIMAL128 => {
            let p = r.u8()?;
            let s = r.u8()? as i8;
            let lo = r.u64()? as u128;
            let hi = r.u64()? as u128;
            let v = (lo | (hi << 64)) as i128;
            goose_ir::decimal::checked(v, p, s)
                .map_err(|e| DistributedError::data_corruption(e.to_string()))?;
            Ok(ScalarValue::Decimal128(v, p, s))
        }
        tag @ (BOUND_TAG_UTF8 | BOUND_TAG_BINARY) => {
            let len = r.u32()? as usize;
            if len > MAX_TYPED_BOUND_BYTES {
                exn::bail!(DistributedError::data_corruption(
                    "Runtime filter bound exceeds length limit"
                ));
            }
            let bytes = r.take(len)?.to_vec();
            if tag == BOUND_TAG_BINARY {
                return Ok(ScalarValue::Binary(bytes));
            }
            String::from_utf8(bytes)
                .map(ScalarValue::Utf8)
                .map_err(|_| {
                    DistributedError::data_corruption("Invalid UTF-8 runtime filter bound").into()
                })
        }
        _ => exn::bail!(DistributedError::data_corruption(
            "Unknown runtime filter scalar bound tag"
        )),
    }
}

fn is_bloom_saturated(words: &[u64]) -> bool {
    let total_bits = words.len().saturating_mul(64);
    let set_bits: usize = words.iter().map(|w| w.count_ones() as usize).sum();
    set_bits.saturating_mul(2) > total_bits
}

fn wire_span(min: i64, max: i64, mask: u64, capacity: usize, is_bloom: bool) -> (usize, usize) {
    if capacity == 0 || mask == 0 {
        return (0, 0);
    }
    let span = max.div_euclid(64).abs_diff(min.div_euclid(64)) + 1;
    if is_bloom || span > capacity as u64 {
        (0, capacity)
    } else {
        (min.div_euclid(64) as usize & (capacity - 1), span as usize)
    }
}

/// Compacts `range` so its membership word buffer never exceeds `max_bytes` while preserving
/// exact zero-false-negative pruning semantics (`min`, `max`, `typed_bounds`, and 64-bit `mask`
/// always survive).
pub fn compact_key_range_for_wire(range: &KeyRange, max_bytes: usize) -> KeyRange {
    if range.mask == 0 {
        return KeyRange {
            min: range.min,
            max: range.max,
            mask: 0,
            is_bloom: false,
            words: Vec::new(),
            typed_bounds: None,
            typed_bounds_dropped: false,
        };
    }
    let raw_bytes = range.words.len().saturating_mul(8);
    if range.words.is_empty() || raw_bytes <= max_bytes {
        return range.clone();
    }

    let max_words = (max_bytes / 8).min(KeyRange::MAX_WORDS);
    if max_words == 0 {
        return KeyRange {
            min: range.min,
            max: range.max,
            mask: range.mask,
            is_bloom: false,
            words: Vec::new(),
            typed_bounds: range.typed_bounds.clone(),
            typed_bounds_dropped: range.typed_bounds_dropped,
        };
    }
    // `max_words >= 1`, so `prev_power_of_two` is `1 << max_words.ilog2()`.
    let target_words = 1usize << max_words.ilog2();
    let mut folded = vec![0u64; target_words];

    if range.is_bloom {
        if !range.words.len().is_power_of_two() {
            // Non-power-of-two Bloom cannot fold safely; fall back to exact MinMax + mask.
            return KeyRange {
                min: range.min,
                max: range.max,
                mask: range.mask,
                is_bloom: false,
                words: Vec::new(),
                typed_bounds: range.typed_bounds.clone(),
                typed_bounds_dropped: range.typed_bounds_dropped,
            };
        }
        let target_mask = target_words - 1;
        for (idx, &word) in range.words.iter().enumerate() {
            folded[idx & target_mask] |= word;
        }
    } else {
        let cap = range.words.len();
        let span = range.max.div_euclid(64).abs_diff(range.min.div_euclid(64)) + 1;
        if !cap.is_power_of_two() || span > cap as u64 {
            return KeyRange {
                min: range.min,
                max: range.max,
                mask: range.mask,
                is_bloom: false,
                words: Vec::new(),
                typed_bounds: range.typed_bounds.clone(),
                typed_bounds_dropped: range.typed_bounds_dropped,
            };
        }
        let cap_mask = cap - 1;
        for word_idx in range.min.div_euclid(64)..=range.max.div_euclid(64) {
            let mut bits = range.words[(word_idx as usize) & cap_mask];
            while bits != 0 {
                let bit = bits.trailing_zeros();
                let key = word_idx.saturating_mul(64).saturating_add(i64::from(bit));
                goose_vector::BloomFilter::insert_block_hash(
                    &mut folded,
                    goose_ir::hash::hash_u64(key as u64),
                );
                bits &= bits - 1;
            }
        }
    }

    if is_bloom_saturated(&folded) {
        return KeyRange {
            min: range.min,
            max: range.max,
            mask: range.mask,
            is_bloom: false,
            words: Vec::new(),
            typed_bounds: range.typed_bounds.clone(),
            typed_bounds_dropped: range.typed_bounds_dropped,
        };
    }

    KeyRange {
        min: range.min,
        max: range.max,
        mask: range.mask,
        is_bloom: true,
        words: folded,
        typed_bounds: range.typed_bounds.clone(),
        typed_bounds_dropped: range.typed_bounds_dropped,
    }
}

/// Encodes a [`KeyRange`] with hard byte cap (`max_bytes`) and optional LZ4 compression.
pub fn encode_bounded_key_range(range: &KeyRange, max_bytes: usize, w: &mut BufWriter) {
    if range.mask == 0 {
        w.i64(range.min);
        w.i64(range.max);
        w.u64(0);
        w.u8(0);
        w.u32(0);
        return;
    }
    // Reserve the fixed header (two endpoints, mask, flags, capacity) and
    // length prefix before sizing a typed Bloom. Bounds are optional as a pair.
    let mut bounds = BufWriter { buf: Vec::new() };
    let typed = range.typed_bounds.is_some() || range.typed_bounds_dropped;
    let mut budget = max_bytes.min(MAX_RF_WIRE_BYTES);
    if typed {
        const HEADER_BYTES: usize = 3 * 8 + 1 + 4;
        budget = budget.saturating_sub(HEADER_BYTES);
        if let Some((lo, hi)) = &range.typed_bounds
            && (!write_scalar_bound(lo, &mut bounds)
                || !write_scalar_bound(hi, &mut bounds)
                || bounds.buf.len() > budget)
        {
            bounds.buf.clear();
        }
        budget = budget.saturating_sub(bounds.buf.len() + 4);
    }
    // Borrow directly when already within budget to avoid cloning multi-MiB Bloom buffers.
    let compacted: Cow<'_, KeyRange> = if range.words.len().saturating_mul(8) <= budget {
        Cow::Borrowed(range)
    } else {
        Cow::Owned(compact_key_range_for_wire(range, budget))
    };
    w.i64(compacted.min);
    w.i64(compacted.max);
    w.u64(compacted.mask);
    // Unequal capacities discard membership across all participating workers.
    let capacity = if typed && is_bloom_saturated(&compacted.words) {
        0
    } else {
        compacted.words.len()
    };
    let (start, count) = wire_span(
        compacted.min,
        compacted.max,
        compacted.mask,
        capacity,
        compacted.is_bloom,
    );
    let mut flags = if compacted.is_bloom { FLAG_IS_BLOOM } else { 0 };
    if typed {
        flags |= if bounds.buf.is_empty() {
            FLAG_TYPED_BOUNDS_DROPPED
        } else {
            FLAG_TYPED_BOUNDS
        };
    }
    if count == 0 {
        w.u8(flags);
        w.u32(0);
        w.buf.extend_from_slice(&bounds.buf);
        return;
    }

    let mut raw = Vec::with_capacity(count * 8);
    let cap_mask = capacity - 1;
    for i in 0..count {
        raw.extend_from_slice(&compacted.words[(start + i) & cap_mask].to_le_bytes());
    }
    let compressed = (raw.len() >= RF_COMPRESS_MIN_BYTES)
        .then(goose_vector::wire_chunk_compression)
        .flatten()
        .and_then(|codec| codec.compress(&raw))
        .filter(|buf| buf.len() < raw.len());

    if let Some(payload) = compressed {
        flags |= FLAG_COMPRESSED;
        w.u8(flags);
        w.u32(capacity as u32);
        w.bytes(&payload);
    } else {
        w.u8(flags);
        w.u32(capacity as u32);
        w.bytes(&raw);
    }
    w.buf.extend_from_slice(&bounds.buf);
}

/// Decodes a bounded [`KeyRange`], pre-charging word memory to `pool` before allocating.
pub fn decode_bounded_key_range(
    r: &mut BufReader<'_>,
    max_bytes: usize,
    pool: Option<&Arc<MemoryPool>>,
) -> exn::Result<(KeyRange, MemoryReservation), DistributedError> {
    let min = r.i64()?;
    let max = r.i64()?;
    let mask = r.u64()?;
    let flags = r.u8()?;
    let capacity = r.u32()? as usize;

    if flags & !KNOWN_FLAGS_MASK != 0 {
        return Err(DistributedError::data_corruption("Unknown runtime filter wire flags").into());
    }
    let is_bloom = (flags & FLAG_IS_BLOOM) != 0;
    let is_compressed = (flags & FLAG_COMPRESSED) != 0;
    let has_typed_bounds = (flags & FLAG_TYPED_BOUNDS) != 0;
    let typed_bounds_dropped = (flags & FLAG_TYPED_BOUNDS_DROPPED) != 0;
    if has_typed_bounds && typed_bounds_dropped {
        return Err(DistributedError::data_corruption(
            "Conflicting typed bounds flags in runtime filter",
        )
        .into());
    }

    let max_words = (max_bytes / 8).min(KeyRange::MAX_WORDS);
    if (mask != 0 && min > max)
        || capacity > max_words
        || (capacity != 0 && !capacity.is_power_of_two())
    {
        return Err(
            DistributedError::data_corruption("Invalid bounded runtime filter range").into(),
        );
    }

    let mut reservation = MemoryReservation::new(pool.cloned(), "BoundedRuntimeFilterDecode");
    let words = if mask == 0 || capacity == 0 {
        Vec::new()
    } else {
        let (start, count) = wire_span(min, max, mask, capacity, is_bloom);
        let expected_raw_len = count.checked_mul(8).ok_or_else(|| {
            DistributedError::data_corruption("Runtime filter byte length overflow")
        })?;
        let len = r.u32()? as usize;
        if len > expected_raw_len {
            exn::bail!(DistributedError::data_corruption(
                "Oversized runtime filter payload"
            ));
        }
        let payload = r.take(len)?;

        let raw_bytes = if is_compressed {
            let codec = goose_vector::wire_chunk_compression().ok_or_else(|| {
                DistributedError::internal(
                    "Received compressed runtime filter without WireChunkCompression installed",
                )
            })?;
            // Charge temporary decompression buffer + final word ring.
            let word_bytes = capacity.saturating_mul(8);
            reservation
                .try_grow(expected_raw_len.saturating_add(word_bytes))
                .map_err(|e| DistributedError::from_exec_value(&e))?;
            let mut decoded = vec![0u8; expected_raw_len];
            codec
                .decompress_into(payload, &mut decoded)
                .map_err(|e| DistributedError::from_vector_value(&e))?;
            Cow::Owned(decoded)
        } else {
            if payload.len() != expected_raw_len {
                return Err(DistributedError::data_corruption(format!(
                    "Runtime filter payload length {} does not match expected {expected_raw_len}",
                    payload.len()
                ))
                .into());
            }
            reservation
                .try_grow(capacity.saturating_mul(8))
                .map_err(|e| DistributedError::from_exec_value(&e))?;
            Cow::Borrowed(payload)
        };

        let mut words = vec![0u64; capacity];
        let cap_mask = capacity - 1;
        for (i, chunk) in raw_bytes.as_chunks::<8>().0.iter().enumerate() {
            words[(start + i) & cap_mask] = u64::from_le_bytes(*chunk);
        }
        if is_compressed {
            reservation.shrink(expected_raw_len);
        }
        words
    };

    let typed_bounds = if has_typed_bounds && mask != 0 {
        let lo = read_scalar_bound(r)?;
        let hi = read_scalar_bound(r)?;
        if lo.data_type() != hi.data_type()
            || lo
                .sql_partial_cmp(&hi)
                .is_none_or(|ord| ord == std::cmp::Ordering::Greater)
        {
            return Err(DistributedError::data_corruption(
                "Invalid typed scalar bounds in runtime filter",
            )
            .into());
        }
        Some((lo, hi))
    } else {
        None
    };

    Ok((
        KeyRange {
            min,
            max,
            mask,
            is_bloom,
            words,
            typed_bounds,
            typed_bounds_dropped,
        },
        reservation,
    ))
}
