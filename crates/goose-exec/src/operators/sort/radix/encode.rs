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

//! Order-preserving normalized radix key layout planning and encoding.

use goose_ir::SortExpr;
use goose_vector::FlatVector;
use goose_vector::StringView;

use super::super::super::ordering::encode_f32_ord;
use super::super::super::ordering::encode_f64_ord;
use super::MAX_KEY_BYTES;

/// Encoding scheme for a single sort key column.
#[derive(Clone, Copy, Debug)]
pub enum ColEncoding {
    Boolean,
    Int8,
    UInt8,
    Int16,
    UInt16,
    Int32,
    UInt32,
    Int64,
    UInt64,

    Float32,
    Float64,
    Decimal128,

    /// Lossless short `Utf8`/`Binary`: `prefix_len` zero-padded bytes followed by 1 length byte.
    BytesExact {
        prefix_len: usize,
        is_binary: bool,
    },
    /// Monotone `Utf8`/`Binary` prefix of `prefix_len` zero-padded bytes (ties resolved later).
    /// When `has_lcp` is true, 1 leading order-preserving tag byte (`0x00` `< lcp`, `0x80`
    /// `starts_with(lcp)`, `0xFF` `> lcp`) precedes `prefix_len` bytes sliced past `lcp` for
    /// matching rows (or from byte 0 for outliers).
    BytesPrefix {
        prefix_len: usize,
        has_lcp: bool,
        is_binary: bool,
    },
}

impl ColEncoding {
    #[inline]
    pub fn value_bytes(self) -> usize {
        match self {
            Self::Boolean | Self::Int8 | Self::UInt8 => 1,
            Self::Int16 | Self::UInt16 => 2,
            Self::Int32 | Self::UInt32 | Self::Float32 => 4,
            Self::Int64 | Self::UInt64 | Self::Float64 => 8,
            Self::Decimal128 => 16,
            Self::BytesExact { prefix_len, .. } => {
                if prefix_len == 0 {
                    0
                } else {
                    prefix_len + 1
                }
            }
            Self::BytesPrefix {
                prefix_len,
                has_lcp,
                ..
            } => prefix_len + usize::from(has_lcp),
        }
    }
}

/// Layout of one column inside a multi-column normalized sort key.
#[derive(Clone, Copy, Debug)]
pub struct ColKeyLayout {
    pub col_index: usize,
    pub offset: usize,
    pub has_nulls: bool,
    pub asc: bool,
    pub nulls_first: bool,
    pub encoding: ColEncoding,
}

impl ColKeyLayout {
    #[inline]
    pub fn total_bytes(&self) -> usize {
        usize::from(self.has_nulls) + self.encoding.value_bytes()
    }
}

/// Planned normalized binary sort key layout for a set of sort columns.
#[derive(Clone, Debug)]
pub struct KeyLayout {
    pub cols: Vec<ColKeyLayout>,
    pub total_bytes: usize,
    /// True when normalized key equality guarantees full SQL key equality across all sort columns.
    pub exact: bool,
    /// Sampled common prefix for the trailing `BytesPrefix` column (empty when unused).
    pub lcp_prefix: Vec<u8>,
}

impl KeyLayout {
    /// Plans a normalized sort key layout for a single batch of flat sort key columns.
    pub fn plan(keys: &[FlatVector], specs: &[SortExpr]) -> Option<Self> {
        Self::plan_with_cap(keys, specs, MAX_KEY_BYTES)
    }

    /// Plans a normalized sort key layout capped to `max_bytes`.
    pub fn plan_with_cap(
        keys: &[FlatVector],
        specs: &[SortExpr],
        max_bytes: usize,
    ) -> Option<Self> {
        Self::plan_multi(std::slice::from_ref(&keys), specs, max_bytes)
    }

    /// Plans a batch-invariant normalized key layout covering a leading prefix of fixed-width
    /// sort columns with unconditional null-tag bytes (`0x00`/`0x80`/`0xFF`), safe to reuse
    /// across streaming batches whose null bitmaps vary per batch.
    pub fn plan_fixed_nullable(
        keys: &[FlatVector],
        specs: &[SortExpr],
        max_bytes: usize,
    ) -> Option<Self> {
        let mut cols = Vec::with_capacity(specs.len());
        let mut offset = 0usize;
        for (col_idx, spec) in specs.iter().enumerate() {
            let encoding = match keys.get(col_idx)? {
                FlatVector::Boolean { .. } => ColEncoding::Boolean,
                FlatVector::Int8 { .. } => ColEncoding::Int8,
                FlatVector::UInt8 { .. } => ColEncoding::UInt8,
                FlatVector::Int16 { .. } => ColEncoding::Int16,
                FlatVector::UInt16 { .. } => ColEncoding::UInt16,
                FlatVector::Int32 { .. } | FlatVector::Date32 { .. } => ColEncoding::Int32,
                FlatVector::UInt32 { .. } => ColEncoding::UInt32,
                FlatVector::Int64 { .. } | FlatVector::TimestampMicros { .. } => ColEncoding::Int64,
                FlatVector::UInt64 { .. } => ColEncoding::UInt64,
                FlatVector::Float32 { .. } => ColEncoding::Float32,
                FlatVector::Float64 { .. } => ColEncoding::Float64,
                FlatVector::Decimal128 { .. } => ColEncoding::Decimal128,
                _ => break,
            };
            let width = 1 + encoding.value_bytes();
            if offset + width > max_bytes {
                break;
            }
            cols.push(ColKeyLayout {
                col_index: col_idx,
                offset,
                has_nulls: true,
                asc: spec.asc,
                nulls_first: spec.nulls_first,
                encoding,
            });
            offset += width;
        }
        if cols.is_empty() {
            return None;
        }
        Some(Self {
            exact: cols.len() == specs.len(),
            cols,
            total_bytes: offset,
            lcp_prefix: Vec::new(),
        })
    }

    /// Plans a unified normalized sort key layout across multiple batches of flat sort key columns.
    pub fn plan_multi<S: AsRef<[FlatVector]>>(
        batch_keys: &[S],
        specs: &[SortExpr],
        max_bytes: usize,
    ) -> Option<Self> {
        if specs.is_empty() || batch_keys.is_empty() {
            return None;
        }
        let mut cols = Vec::with_capacity(specs.len());
        let mut offset = 0usize;
        let mut exact = true;
        let mut lcp_prefix = Vec::new();

        for (col_idx, spec) in specs.iter().enumerate() {
            let first = batch_keys[0].as_ref().get(col_idx)?;
            let has_nulls = batch_keys
                .iter()
                .any(|bk| bk.as_ref()[col_idx].nulls().is_some());
            let null_bytes = usize::from(has_nulls);
            let remaining = max_bytes.saturating_sub(offset);
            if remaining < null_bytes {
                exact = false;
                break;
            }
            let val_budget = remaining - null_bytes;
            let (encoding, col_exact) = match first {
                FlatVector::Boolean { .. } if val_budget >= 1 => (ColEncoding::Boolean, true),
                FlatVector::Int8 { .. } if val_budget >= 1 => (ColEncoding::Int8, true),
                FlatVector::UInt8 { .. } if val_budget >= 1 => (ColEncoding::UInt8, true),
                FlatVector::Int16 { .. } if val_budget >= 2 => (ColEncoding::Int16, true),
                FlatVector::UInt16 { .. } if val_budget >= 2 => (ColEncoding::UInt16, true),
                FlatVector::Int32 { .. } | FlatVector::Date32 { .. } if val_budget >= 4 => {
                    (ColEncoding::Int32, true)
                }
                FlatVector::UInt32 { .. } if val_budget >= 4 => (ColEncoding::UInt32, true),
                FlatVector::Int64 { .. } | FlatVector::TimestampMicros { .. }
                    if val_budget >= 8 =>
                {
                    (ColEncoding::Int64, true)
                }
                FlatVector::UInt64 { .. } if val_budget >= 8 => (ColEncoding::UInt64, true),
                FlatVector::Float32 { .. } if val_budget >= 4 => (ColEncoding::Float32, true),
                FlatVector::Float64 { .. } if val_budget >= 8 => (ColEncoding::Float64, true),
                FlatVector::Decimal128 { .. } if val_budget >= 16 => {
                    (ColEncoding::Decimal128, true)
                }
                FlatVector::Utf8 { .. } | FlatVector::Binary { .. } => {
                    let is_binary = matches!(first, FlatVector::Binary { .. });
                    let max_len = max_byte_view_len(batch_keys, col_idx);
                    if max_len == 0 {
                        (
                            ColEncoding::BytesExact {
                                prefix_len: 0,
                                is_binary,
                            },
                            true,
                        )
                    } else if max_len <= StringView::INLINE_MAX && max_len < val_budget {
                        (
                            ColEncoding::BytesExact {
                                prefix_len: max_len,
                                is_binary,
                            },
                            true,
                        )
                    } else if val_budget >= 4 {
                        // Use remaining key budget (capped to keep a solo string key within 32B
                        // while still allowing up to 32B of suffix when following leading keys).
                        let col_cap = if offset == 0 {
                            val_budget
                                .min(32usize.saturating_sub(null_bytes))
                                .max(val_budget.min(4))
                        } else {
                            val_budget.min(32)
                        };
                        let sampled_lcp = if col_cap >= 5 {
                            sample_byte_view_lcp(batch_keys, col_idx, is_binary)
                        } else {
                            Vec::new()
                        };
                        if sampled_lcp.len() >= 2 && col_cap >= 5 {
                            lcp_prefix = sampled_lcp;
                            (
                                ColEncoding::BytesPrefix {
                                    prefix_len: col_cap - 1,
                                    has_lcp: true,
                                    is_binary,
                                },
                                false,
                            )
                        } else {
                            (
                                ColEncoding::BytesPrefix {
                                    prefix_len: col_cap,
                                    has_lcp: false,
                                    is_binary,
                                },
                                false,
                            )
                        }
                    } else {
                        exact = false;
                        break;
                    }
                }
                _ => {
                    exact = false;
                    break;
                }
            };
            let layout = ColKeyLayout {
                col_index: col_idx,
                offset,
                has_nulls,
                asc: spec.asc,
                nulls_first: spec.nulls_first,
                encoding,
            };
            offset += layout.total_bytes();
            exact &= col_exact;
            cols.push(layout);
            if !col_exact {
                // Subsequent columns cannot participate in the normalized key because a prefix
                // tie on this column must be resolved by this column's full value first.
                break;
            }
        }

        if cols.is_empty() {
            return None;
        }
        if cols.len() < specs.len() {
            exact = false;
        }
        Some(Self {
            cols,
            total_bytes: offset,
            exact,
            lcp_prefix,
        })
    }

    /// Encodes a single row into a big-endian byte buffer of length `>= self.total_bytes`.
    #[inline]
    pub fn encode_row_bytes(&self, keys: &[FlatVector], row: usize, dst: &mut [u8]) {
        for col in &self.cols {
            let vec = &keys[col.col_index];
            let mut pos = col.offset;
            let is_null = col.has_nulls && vec.nulls().is_some_and(|m| !m.is_set(row));
            if col.has_nulls {
                dst[pos] = if is_null {
                    if col.nulls_first { 0x00 } else { 0xFF }
                } else {
                    0x80
                };
                pos += 1;
            }
            let val_len = col.encoding.value_bytes();
            if val_len == 0 {
                continue;
            }
            if is_null {
                dst[pos..pos + val_len].fill(0);
                continue;
            }
            let slice = &mut dst[pos..pos + val_len];
            match col.encoding {
                ColEncoding::Boolean => {
                    let FlatVector::Boolean { values, .. } = vec else {
                        unreachable!()
                    };
                    slice[0] = u8::from(values.is_set(row));
                }
                ColEncoding::Int8 => {
                    let FlatVector::Int8 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice[0] = (values[row] as u8) ^ 0x80;
                }
                ColEncoding::UInt8 => {
                    let FlatVector::UInt8 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice[0] = values[row];
                }
                ColEncoding::Int16 => {
                    let FlatVector::Int16 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&((values[row] as u16) ^ 0x8000).to_be_bytes());
                }
                ColEncoding::UInt16 => {
                    let FlatVector::UInt16 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&values[row].to_be_bytes());
                }
                ColEncoding::Int32 => {
                    let v = match vec {
                        FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                            values[row]
                        }
                        _ => unreachable!(),
                    };
                    slice.copy_from_slice(&((v as u32) ^ 0x8000_0000).to_be_bytes());
                }
                ColEncoding::UInt32 => {
                    let FlatVector::UInt32 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&values[row].to_be_bytes());
                }
                ColEncoding::Int64 => {
                    let v = match vec {
                        FlatVector::Int64 { values, .. }
                        | FlatVector::TimestampMicros { values, .. } => values[row],
                        _ => unreachable!(),
                    };
                    slice.copy_from_slice(&((v as u64) ^ (1u64 << 63)).to_be_bytes());
                }
                ColEncoding::UInt64 => {
                    let FlatVector::UInt64 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&values[row].to_be_bytes());
                }
                ColEncoding::Float32 => {
                    let FlatVector::Float32 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&encode_f32_ord(values[row]).to_be_bytes());
                }
                ColEncoding::Float64 => {
                    let FlatVector::Float64 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&encode_f64_ord(values[row]).to_be_bytes());
                }
                ColEncoding::Decimal128 => {
                    let FlatVector::Decimal128 { values, .. } = vec else {
                        unreachable!()
                    };
                    slice.copy_from_slice(&((values[row] as u128) ^ (1u128 << 127)).to_be_bytes());
                }
                ColEncoding::BytesExact {
                    prefix_len,
                    is_binary,
                } => {
                    let bytes = byte_view_slice(vec, row, is_binary);
                    let copy_len = bytes.len().min(prefix_len);
                    slice[..copy_len].copy_from_slice(&bytes[..copy_len]);
                    if copy_len < prefix_len {
                        slice[copy_len..prefix_len].fill(0);
                    }
                    slice[prefix_len] = bytes.len() as u8;
                }
                ColEncoding::BytesPrefix {
                    prefix_len,
                    has_lcp,
                    is_binary,
                } => {
                    if !has_lcp && prefix_len == 4 {
                        let p = byte_view_prefix4(vec, row, is_binary);
                        slice.copy_from_slice(&p.to_be_bytes());
                    } else if has_lcp {
                        let bytes = byte_view_slice(vec, row, is_binary);
                        let lcp = self.lcp_prefix.as_slice();
                        let (tag, tail) = if bytes.starts_with(lcp) {
                            (0x80u8, &bytes[lcp.len()..])
                        } else if bytes < lcp {
                            (0x00u8, bytes)
                        } else {
                            (0xFFu8, bytes)
                        };
                        slice[0] = tag;
                        let copy_len = tail.len().min(prefix_len);
                        slice[1..1 + copy_len].copy_from_slice(&tail[..copy_len]);
                        if copy_len < prefix_len {
                            slice[1 + copy_len..1 + prefix_len].fill(0);
                        }
                    } else {
                        let bytes = byte_view_slice(vec, row, is_binary);
                        let copy_len = bytes.len().min(prefix_len);
                        slice[..copy_len].copy_from_slice(&bytes[..copy_len]);
                        if copy_len < prefix_len {
                            slice[copy_len..prefix_len].fill(0);
                        }
                    }
                }
            }
            if !col.asc {
                for b in slice.iter_mut() {
                    *b = !*b;
                }
            }
        }
    }

    /// Encodes a single row into a left-aligned `u64` (requires `total_bytes <= 8`).
    #[inline]
    pub fn encode_row_u64(&self, keys: &[FlatVector], row: usize) -> u64 {
        let mut buf = [0u8; 8];
        self.encode_row_bytes(keys, row, &mut buf);
        u64::from_be_bytes(buf)
    }

    /// Encodes a single row into a left-aligned `u128` (requires `total_bytes <= 16`).
    #[inline]
    pub fn encode_row_u128(&self, keys: &[FlatVector], row: usize) -> u128 {
        let mut buf = [0u8; 16];
        self.encode_row_bytes(keys, row, &mut buf);
        u128::from_be_bytes(buf)
    }

    /// Encodes a single row into a fixed `[u8; K]` buffer (requires `total_bytes <= K`).
    #[inline]
    pub fn encode_row_fixed<const K: usize>(&self, keys: &[FlatVector], row: usize) -> [u8; K] {
        let mut buf = [0u8; K];
        self.encode_row_bytes(keys, row, &mut buf);
        buf
    }

    /// Scratch bytes needed to hold `(Key, u32)` plus one parallel scatter buffer when `drivers >
    /// 1`.
    pub fn scratch_bytes(&self, n: usize, drivers: usize) -> usize {
        let elem = if self.total_bytes <= 8 {
            size_of::<(u64, u32)>()
        } else if self.total_bytes <= 16 {
            size_of::<(u128, u32)>()
        } else if self.total_bytes <= 24 {
            size_of::<([u8; 24], u32)>()
        } else if self.total_bytes <= 32 {
            size_of::<([u8; 32], u32)>()
        } else {
            size_of::<([u8; 48], u32)>()
        };
        let factor = if drivers > 1 || n >= 512 { 2 } else { 1 };
        n.saturating_mul(elem).saturating_mul(factor)
    }
}

fn max_byte_view_len<S: AsRef<[FlatVector]>>(batch_keys: &[S], col_idx: usize) -> usize {
    let mut max_len = 0usize;
    for bk in batch_keys {
        match &bk.as_ref()[col_idx] {
            FlatVector::Utf8 { views, nulls, .. } => {
                if let Some(valid) = nulls {
                    for (i, v) in views.as_slice().iter().enumerate() {
                        if valid.is_set(i) {
                            max_len = max_len.max(v.len as usize);
                            if max_len > StringView::INLINE_MAX {
                                return max_len;
                            }
                        }
                    }
                } else {
                    for v in views.as_slice() {
                        max_len = max_len.max(v.len as usize);
                        if max_len > StringView::INLINE_MAX {
                            return max_len;
                        }
                    }
                }
            }
            FlatVector::Binary { views, nulls, .. } => {
                if let Some(valid) = nulls {
                    for (i, v) in views.as_slice().iter().enumerate() {
                        if valid.is_set(i) {
                            max_len = max_len.max(v.0.len as usize);
                            if max_len > StringView::INLINE_MAX {
                                return max_len;
                            }
                        }
                    }
                } else {
                    for v in views.as_slice() {
                        max_len = max_len.max(v.0.len as usize);
                        if max_len > StringView::INLINE_MAX {
                            return max_len;
                        }
                    }
                }
            }
            _ => {}
        }
    }
    max_len
}

fn sample_byte_view_lcp<S: AsRef<[FlatVector]>>(
    batch_keys: &[S],
    col_idx: usize,
    is_binary: bool,
) -> Vec<u8> {
    const SAMPLE_TARGET: usize = 64;
    const MAX_LCP_BYTES: usize = 1024;

    let total_rows: usize = batch_keys.iter().map(|bk| bk.as_ref()[col_idx].len()).sum();
    if total_rows < 2 {
        return Vec::new();
    }
    let stride = (total_rows / SAMPLE_TARGET).max(1);
    let mut samples: Vec<&[u8]> = Vec::with_capacity(SAMPLE_TARGET);
    let mut global_pos = 0usize;
    let mut next_target = 0usize;

    for bk in batch_keys {
        let vec = &bk.as_ref()[col_idx];
        let n = vec.len();
        if n == 0 {
            continue;
        }
        let nulls = vec.nulls();
        while next_target < global_pos + n && samples.len() < SAMPLE_TARGET {
            let mut local = next_target - global_pos;
            if let Some(valid) = nulls {
                while local < n && !valid.is_set(local) {
                    local += 1;
                }
                if local >= n {
                    next_target = global_pos + n;
                    break;
                }
            }
            samples.push(byte_view_slice(vec, local, is_binary));
            next_target = (global_pos + local) + stride;
        }
        global_pos += n;
        if samples.len() >= SAMPLE_TARGET {
            break;
        }
    }
    let m = samples.len();
    if m < 2 {
        return Vec::new();
    }
    // Sort the sample and take the common prefix of the central 75% (`m/8 .. m-1-m/8`): because
    // lexicographical order preserves common prefixes across intervals, up to 12.5% low/high
    // outliers cannot destroy a dominant URL/path prefix, while our 3-bucket tag (`0x00`/`0x80`/
    // `0xFF`) keeps outliers strictly ordered around the prefix.
    samples.sort_unstable();
    let trim = if m >= 8 { m / 8 } else { 0 };
    let lo = samples[trim];
    let hi = samples[m - 1 - trim];
    let common = lo
        .iter()
        .zip(hi.iter())
        .take(MAX_LCP_BYTES)
        .take_while(|(a, b)| a == b)
        .count();
    if common < 2 {
        return Vec::new();
    }
    lo[..common].to_vec()
}

#[inline]
fn byte_view_slice(vec: &FlatVector, row: usize, is_binary: bool) -> &[u8] {
    if is_binary {
        let FlatVector::Binary { views, buffers, .. } = vec else {
            unreachable!()
        };
        views[row].0.as_bytes(buffers)
    } else {
        let FlatVector::Utf8 { views, buffers, .. } = vec else {
            unreachable!()
        };
        views[row].as_bytes(buffers)
    }
}

#[inline]
fn byte_view_prefix4(vec: &FlatVector, row: usize, is_binary: bool) -> u32 {
    if is_binary {
        let FlatVector::Binary { views, .. } = vec else {
            unreachable!()
        };
        views[row].0.prefix_u32_be()
    } else {
        let FlatVector::Utf8 { views, .. } = vec else {
            unreachable!()
        };
        views[row].prefix_u32_be()
    }
}

// =============================================================================
// Adaptive Parallel MSD + Per-Bucket LSD Radix Sort
// =============================================================================
