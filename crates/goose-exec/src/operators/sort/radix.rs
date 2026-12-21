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

//! Multi-column normalized big-endian binary sort keys and adaptive parallel MSD/LSD radix sort.
//!
//! Each sortable column encodes into order-preserving big-endian bytes covering `Boolean`, signed
//! and unsigned integers, canonical IEEE-754 floats (`-0.0 == +0.0`, `NaN > +inf`), `Decimal128`,
//! `Date32`, `TimestampMicros`, and inline/prefix `Utf8`/`Binary` with explicit `NULLS FIRST/LAST`
//! and `ASC`/`DESC` bit flipping.
//!
//! When all sort columns are losslessly encoded (`exact == true`), sorting runs purely on compact
//! `(Key, u32)` tuples via parallel 8-bit MSD scatter + cache-local per-bucket LSD radix sort with
//! zero virtual comparator callbacks. When long strings/binaries or unsupported trailing columns
//! require tie-breaking (`exact == false`), equal-prefix runs resolve ties using the full SQL
//! order.

use std::cmp::Ordering;
use std::mem::MaybeUninit;

use goose_ir::SortExpr;
use goose_vector::FlatVector;
use goose_vector::StringView;
use parking_lot::Mutex;

use super::super::ordering::encode_f32_ord;
use super::super::ordering::encode_f64_ord;
use super::super::ordering::sort_row_indices;
use crate::memory_pool::MemoryReservation;
use crate::pool::MorselThreadPool;

/// Maximum fixed-width normalized sort key byte width.
pub const MAX_KEY_BYTES: usize = 48;

/// Minimum row count to launch parallel MSD scatter.
const PARALLEL_RADIX_MIN_ROWS: usize = 16_384;

/// Maximum bucket size handled by insertion/comparison sort before LSD passes.
const SMALL_BUCKET_LIMIT: usize = 256;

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

type ScatterTargets<'a, T> = Vec<&'a mut [MaybeUninit<T>]>;
type BucketSlice<'a, T> = Mutex<&'a mut [T]>;

/// Scatters `items` into 256 per-bucket target slices through a stack-allocated software
/// write-combining buffer (`SLOTS` items per bucket), flushing contiguous cache-line blocks to
/// avoid L1 dTLB thrashing and set-associativity conflicts on 256-way scatter.
fn scatter_chunk_swcb<T: Copy, const SLOTS: usize>(
    items: &[T],
    targets: &mut [&mut [MaybeUninit<T>]],
    mut bucket_of: impl FnMut(&T) -> usize,
) {
    let mut buf = [[const { MaybeUninit::<T>::uninit() }; SLOTS]; 256];
    let mut fill = [0u8; 256];
    let mut pos = [0usize; 256];

    for item in items {
        let b = bucket_of(item);
        let f = fill[b] as usize;
        buf[b][f].write(*item);
        if f + 1 == SLOTS {
            let p = pos[b];
            targets[b][p..p + SLOTS].copy_from_slice(&buf[b]);
            pos[b] = p + SLOTS;
            fill[b] = 0;
        } else {
            fill[b] = (f + 1) as u8;
        }
    }
    for b in 0..256 {
        let f = fill[b] as usize;
        if f > 0 {
            let p = pos[b];
            targets[b][p..p + f].copy_from_slice(&buf[b][..f]);
        }
    }
}

/// Sorts `(u64, u32)` pairs in ascending `(key, row)` order, preserving input row order on ties
/// when `rows_ascending` is true.
pub fn radix_sort_u64(
    mut items: Vec<(u64, u32)>,
    rows_ascending: bool,
    drivers: usize,
) -> Vec<(u64, u32)> {
    let n = items.len();
    if n <= 1 {
        return items;
    }
    let (all_and, all_or, sorted) = scan_u64_stats(&items, rows_ascending);
    if sorted {
        return items;
    }
    let diff = all_and ^ all_or;
    if diff == 0 {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.1.cmp(&b.1));
        }
        return items;
    }
    if n <= SMALL_BUCKET_LIMIT {
        items.sort_unstable();
        return items;
    }
    let top_bit = 63 - diff.leading_zeros();
    let shift = top_bit.saturating_sub(7);
    let eff = MorselThreadPool::effective_workers(n, 32, drivers);
    if eff <= 1 || n < PARALLEL_RADIX_MIN_ROWS || !rows_ascending {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.cmp(b));
        } else {
            lsd_sort_u64_bucket(&mut items, 64);
        }
        return items;
    }
    let pool = MorselThreadPool::global();
    let num_chunks = eff.min(n / 4096).max(1);
    let chunk_size = n.div_ceil(num_chunks);
    let active_chunks = n.div_ceil(chunk_size);
    let hists: Vec<[usize; 256]> = pool.map(active_chunks, eff, |ci| {
        let start = ci * chunk_size;
        let end = (start + chunk_size).min(n);
        let mut h = [0usize; 256];
        for &(k, _) in &items[start..end] {
            h[((k >> shift) & 0xFF) as usize] += 1;
        }
        h
    });
    let mut bucket_lens = [0usize; 256];
    for h in &hists {
        for b in 0..256 {
            bucket_lens[b] += h[b];
        }
    }
    let mut spare: Vec<(u64, u32)> = Vec::with_capacity(n);
    {
        let mut rem = &mut spare.spare_capacity_mut()[..n];
        let mut chunk_targets: Vec<ScatterTargets<'_, (u64, u32)>> = (0..active_chunks)
            .map(|_| Vec::with_capacity(256))
            .collect();
        for b in 0..256 {
            let (mut b_rem, rest) = rem.split_at_mut(bucket_lens[b]);
            rem = rest;
            for ci in 0..active_chunks {
                let (part, tail) = b_rem.split_at_mut(hists[ci][b]);
                chunk_targets[ci].push(part);
                b_rem = tail;
            }
        }
        let target_locks: Vec<_> = chunk_targets.into_iter().map(Mutex::new).collect();
        pool.scope(active_chunks, &|ci| {
            let start = ci * chunk_size;
            let end = (start + chunk_size).min(n);
            let mut targets = target_locks[ci].lock();
            scatter_chunk_swcb::<(u64, u32), 8>(&items[start..end], &mut targets, |item| {
                ((item.0 >> shift) & 0xFF) as usize
            });
        });
    }
    // SAFETY: histograms partitioned `0..n` exactly and every chunk initialized its slots.
    unsafe { spare.set_len(n) };
    drop(items);
    if shift == 0 {
        return spare;
    }
    let mut normal: Vec<Mutex<&mut [(u64, u32)]>> = Vec::with_capacity(256);
    let mut heavy: Vec<&mut [(u64, u32)]> = Vec::new();
    let heavy_threshold = (n / eff).max(65_536);
    let mut rem = spare.as_mut_slice();
    for &blen in &bucket_lens {
        let (head, tail) = rem.split_at_mut(blen);
        rem = tail;
        if blen <= 1 {
            continue;
        }
        if blen >= heavy_threshold {
            heavy.push(head);
        } else {
            normal.push(Mutex::new(head));
        }
    }
    if !normal.is_empty() {
        pool.scope(normal.len(), &|i| {
            lsd_sort_u64_bucket(&mut normal[i].lock(), shift);
        });
    }
    drop(normal);
    for bucket in heavy {
        sort_row_indices(bucket, drivers, |a, b| a.cmp(b));
    }
    spare
}

fn scan_u64_stats(items: &[(u64, u32)], rows_ascending: bool) -> (u64, u64, bool) {
    let mut all_and = items[0].0;
    let mut all_or = all_and;
    let mut prev = items[0];
    let mut sorted = true;
    for &cur in &items[1..] {
        all_and &= cur.0;
        all_or |= cur.0;
        sorted &= if rows_ascending {
            prev.0 <= cur.0
        } else {
            prev <= cur
        };
        prev = cur;
    }
    (all_and, all_or, sorted)
}

fn msd_sort_u64_pingpong(
    src: &mut [(u64, u32)],
    dst: &mut [(u64, u32)],
    top_shift: u32,
    write_to_dst: bool,
) {
    let n = src.len();
    if n <= 1 {
        if write_to_dst && n == 1 {
            dst[0] = src[0];
        }
        return;
    }
    if n <= SMALL_BUCKET_LIMIT {
        src.sort_unstable();
        if write_to_dst {
            dst.copy_from_slice(src);
        }
        return;
    }
    let (all_and, all_or, sorted) = scan_u64_stats(src, true);
    let diff = all_and ^ all_or;
    let mask = if top_shift >= 64 {
        u64::MAX
    } else {
        (1u64 << top_shift) - 1
    };
    let rem_diff = diff & mask;
    if sorted || rem_diff == 0 {
        if write_to_dst {
            dst.copy_from_slice(src);
        }
        return;
    }
    let top_bit = 63 - rem_diff.leading_zeros();
    let shift = top_bit.saturating_sub(7);
    let mut counts = [0usize; 256];
    for &(k, _) in src.iter() {
        counts[((k >> shift) & 0xFF) as usize] += 1;
    }
    let mut offsets = [0usize; 256];
    let mut sum = 0usize;
    for b in 0..256 {
        offsets[b] = sum;
        sum += counts[b];
    }
    for &item in src.iter() {
        let b = ((item.0 >> shift) & 0xFF) as usize;
        dst[offsets[b]] = item;
        offsets[b] += 1;
    }
    if shift == 0 {
        if !write_to_dst {
            src.copy_from_slice(dst);
        }
        return;
    }
    let mut start = 0usize;
    for &c in &counts {
        if c == 1 {
            if !write_to_dst {
                src[start] = dst[start];
            }
        } else if c > 1 {
            msd_sort_u64_pingpong(
                &mut dst[start..start + c],
                &mut src[start..start + c],
                shift,
                !write_to_dst,
            );
        }
        start += c;
    }
}

fn lsd_sort_u64_bucket(bucket: &mut [(u64, u32)], top_shift: u32) {
    let n = bucket.len();
    if n <= 1 {
        return;
    }
    let (all_and, all_or, sorted) = scan_u64_stats(bucket, true);
    let diff = all_and ^ all_or;
    if sorted || diff == 0 {
        return;
    }
    if n <= SMALL_BUCKET_LIMIT {
        bucket.sort_unstable();
        return;
    }
    let mut passes = [0u32; 8];
    let mut num_passes = 0usize;
    let mut shift = 0u32;
    while shift < top_shift {
        if ((diff >> shift) & 0xFF) != 0 {
            passes[num_passes] = shift;
            num_passes += 1;
        }
        shift += 8;
    }
    if num_passes == 0 {
        return;
    }
    if num_passes > 2 && n >= 1024 {
        let mask = if top_shift >= 64 {
            u64::MAX
        } else {
            (1u64 << top_shift) - 1
        };
        let rem_diff = diff & mask;
        if rem_diff == 0 {
            return;
        }
        let top_bit = 63 - rem_diff.leading_zeros();
        let msd_shift = top_bit.saturating_sub(7);
        let mut counts = [0usize; 256];
        for &(k, _) in bucket.iter() {
            counts[((k >> msd_shift) & 0xFF) as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let mut tmp: Vec<(u64, u32)> = Vec::with_capacity(n);
        {
            let dst = &mut tmp.spare_capacity_mut()[..n];
            for &item in bucket.iter() {
                let b = ((item.0 >> msd_shift) & 0xFF) as usize;
                dst[offsets[b]].write(item);
                offsets[b] += 1;
            }
        }
        // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
        unsafe { tmp.set_len(n) };
        if msd_shift == 0 {
            bucket.copy_from_slice(&tmp);
            return;
        }
        let mut start = 0usize;
        for &c in &counts {
            if c == 1 {
                bucket[start] = tmp[start];
            } else if c > 1 {
                msd_sort_u64_pingpong(
                    &mut tmp[start..start + c],
                    &mut bucket[start..start + c],
                    msd_shift,
                    true,
                );
            }
            start += c;
        }
        return;
    }
    let mut tmp: Vec<(u64, u32)> = Vec::with_capacity(n);
    {
        let pass_shift = passes[0];
        let mut counts = [0usize; 256];
        for &(k, _) in bucket.iter() {
            counts[((k >> pass_shift) & 0xFF) as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let dst = &mut tmp.spare_capacity_mut()[..n];
        for &item in bucket.iter() {
            let b = ((item.0 >> pass_shift) & 0xFF) as usize;
            dst[offsets[b]].write(item);
            offsets[b] += 1;
        }
    }
    // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
    unsafe { tmp.set_len(n) };
    let mut src_is_bucket = false;
    for &pass_shift in &passes[1..num_passes] {
        let (src, dst) = if src_is_bucket {
            (&*bucket, tmp.as_mut_slice())
        } else {
            (tmp.as_slice(), &mut *bucket)
        };
        let mut counts = [0usize; 256];
        for &(k, _) in src {
            counts[((k >> pass_shift) & 0xFF) as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        for &item in src {
            let b = ((item.0 >> pass_shift) & 0xFF) as usize;
            dst[offsets[b]] = item;
            offsets[b] += 1;
        }
        src_is_bucket = !src_is_bucket;
    }
    if !src_is_bucket {
        bucket.copy_from_slice(&tmp);
    }
}

/// Sorts `(u128, u32)` pairs via adaptive parallel MSD scatter + per-bucket LSD radix sort.
pub fn radix_sort_u128(
    mut items: Vec<(u128, u32)>,
    rows_ascending: bool,
    drivers: usize,
) -> Vec<(u128, u32)> {
    let n = items.len();
    if n <= 1 {
        return items;
    }
    let (all_and, all_or, sorted) = scan_u128_stats(&items, rows_ascending);
    if sorted {
        return items;
    }
    let diff = all_and ^ all_or;
    if diff == 0 {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.1.cmp(&b.1));
        }
        return items;
    }
    if n <= SMALL_BUCKET_LIMIT {
        items.sort_unstable();
        return items;
    }
    let top_bit = 127 - diff.leading_zeros();
    let shift = top_bit.saturating_sub(7);
    let eff = MorselThreadPool::effective_workers(n, 32, drivers);
    if eff <= 1 || n < PARALLEL_RADIX_MIN_ROWS || !rows_ascending {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.cmp(b));
        } else {
            lsd_sort_u128_bucket(&mut items, 128);
        }
        return items;
    }
    let pool = MorselThreadPool::global();
    let num_chunks = eff.min(n / 4096).max(1);
    let chunk_size = n.div_ceil(num_chunks);
    let active_chunks = n.div_ceil(chunk_size);
    let hists: Vec<[usize; 256]> = pool.map(active_chunks, eff, |ci| {
        let start = ci * chunk_size;
        let end = (start + chunk_size).min(n);
        let mut h = [0usize; 256];
        for &(k, _) in &items[start..end] {
            h[((k >> shift) & 0xFF) as usize] += 1;
        }
        h
    });
    let mut bucket_lens = [0usize; 256];
    for h in &hists {
        for b in 0..256 {
            bucket_lens[b] += h[b];
        }
    }
    let mut spare: Vec<(u128, u32)> = Vec::with_capacity(n);
    {
        let mut rem = &mut spare.spare_capacity_mut()[..n];
        let mut chunk_targets: Vec<ScatterTargets<'_, (u128, u32)>> = (0..active_chunks)
            .map(|_| Vec::with_capacity(256))
            .collect();
        for b in 0..256 {
            let (mut b_rem, rest) = rem.split_at_mut(bucket_lens[b]);
            rem = rest;
            for ci in 0..active_chunks {
                let (part, tail) = b_rem.split_at_mut(hists[ci][b]);
                chunk_targets[ci].push(part);
                b_rem = tail;
            }
        }
        let target_locks: Vec<_> = chunk_targets.into_iter().map(Mutex::new).collect();
        pool.scope(active_chunks, &|ci| {
            let start = ci * chunk_size;
            let end = (start + chunk_size).min(n);
            let mut targets = target_locks[ci].lock();
            scatter_chunk_swcb::<(u128, u32), 4>(&items[start..end], &mut targets, |item| {
                ((item.0 >> shift) & 0xFF) as usize
            });
        });
    }
    // SAFETY: histograms partitioned `0..n` exactly and every chunk initialized its slots.
    unsafe { spare.set_len(n) };
    drop(items);
    if shift == 0 {
        return spare;
    }
    let mut normal: Vec<Mutex<&mut [(u128, u32)]>> = Vec::with_capacity(256);
    let mut heavy: Vec<&mut [(u128, u32)]> = Vec::new();
    let heavy_threshold = (n / eff).max(65_536);
    let mut rem = spare.as_mut_slice();
    for &blen in &bucket_lens {
        let (head, tail) = rem.split_at_mut(blen);
        rem = tail;
        if blen <= 1 {
            continue;
        }
        if blen >= heavy_threshold {
            heavy.push(head);
        } else {
            normal.push(Mutex::new(head));
        }
    }
    if !normal.is_empty() {
        pool.scope(normal.len(), &|i| {
            lsd_sort_u128_bucket(&mut normal[i].lock(), shift);
        });
    }
    drop(normal);
    for bucket in heavy {
        sort_row_indices(bucket, drivers, |a, b| a.cmp(b));
    }
    spare
}

fn scan_u128_stats(items: &[(u128, u32)], rows_ascending: bool) -> (u128, u128, bool) {
    let mut all_and = items[0].0;
    let mut all_or = all_and;
    let mut prev = items[0];
    let mut sorted = true;
    for &cur in &items[1..] {
        all_and &= cur.0;
        all_or |= cur.0;
        sorted &= if rows_ascending {
            prev.0 <= cur.0
        } else {
            prev <= cur
        };
        prev = cur;
    }
    (all_and, all_or, sorted)
}

fn msd_sort_u128_pingpong(
    src: &mut [(u128, u32)],
    dst: &mut [(u128, u32)],
    top_shift: u32,
    write_to_dst: bool,
) {
    let n = src.len();
    if n <= 1 {
        if write_to_dst && n == 1 {
            dst[0] = src[0];
        }
        return;
    }
    if n <= SMALL_BUCKET_LIMIT {
        src.sort_unstable();
        if write_to_dst {
            dst.copy_from_slice(src);
        }
        return;
    }
    let (all_and, all_or, sorted) = scan_u128_stats(src, true);
    let diff = all_and ^ all_or;
    let mask = if top_shift >= 128 {
        u128::MAX
    } else {
        (1u128 << top_shift) - 1
    };
    let rem_diff = diff & mask;
    if sorted || rem_diff == 0 {
        if write_to_dst {
            dst.copy_from_slice(src);
        }
        return;
    }
    let top_bit = 127 - rem_diff.leading_zeros();
    let shift = top_bit.saturating_sub(7);
    let mut counts = [0usize; 256];
    for &(k, _) in src.iter() {
        counts[((k >> shift) & 0xFF) as usize] += 1;
    }
    let mut offsets = [0usize; 256];
    let mut sum = 0usize;
    for b in 0..256 {
        offsets[b] = sum;
        sum += counts[b];
    }
    for &item in src.iter() {
        let b = ((item.0 >> shift) & 0xFF) as usize;
        dst[offsets[b]] = item;
        offsets[b] += 1;
    }
    if shift == 0 {
        if !write_to_dst {
            src.copy_from_slice(dst);
        }
        return;
    }
    let mut start = 0usize;
    for &c in &counts {
        if c == 1 {
            if !write_to_dst {
                src[start] = dst[start];
            }
        } else if c > 1 {
            msd_sort_u128_pingpong(
                &mut dst[start..start + c],
                &mut src[start..start + c],
                shift,
                !write_to_dst,
            );
        }
        start += c;
    }
}

fn lsd_sort_u128_bucket(bucket: &mut [(u128, u32)], top_shift: u32) {
    let n = bucket.len();
    if n <= 1 {
        return;
    }
    let (all_and, all_or, sorted) = scan_u128_stats(bucket, true);
    let diff = all_and ^ all_or;
    if sorted || diff == 0 {
        return;
    }
    if n <= SMALL_BUCKET_LIMIT {
        bucket.sort_unstable();
        return;
    }
    let mut passes = [0u32; 16];
    let mut num_passes = 0usize;
    let mut shift = 0u32;
    while shift < top_shift {
        if ((diff >> shift) & 0xFF) != 0 {
            passes[num_passes] = shift;
            num_passes += 1;
        }
        shift += 8;
    }
    if num_passes == 0 {
        return;
    }
    if num_passes > 2 && n >= 1024 {
        let mask = if top_shift >= 128 {
            u128::MAX
        } else {
            (1u128 << top_shift) - 1
        };
        let rem_diff = diff & mask;
        if rem_diff == 0 {
            return;
        }
        let top_bit = 127 - rem_diff.leading_zeros();
        let msd_shift = top_bit.saturating_sub(7);
        let mut counts = [0usize; 256];
        for &(k, _) in bucket.iter() {
            counts[((k >> msd_shift) & 0xFF) as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let mut tmp: Vec<(u128, u32)> = Vec::with_capacity(n);
        {
            let dst = &mut tmp.spare_capacity_mut()[..n];
            for &item in bucket.iter() {
                let b = ((item.0 >> msd_shift) & 0xFF) as usize;
                dst[offsets[b]].write(item);
                offsets[b] += 1;
            }
        }
        // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
        unsafe { tmp.set_len(n) };
        if msd_shift == 0 {
            bucket.copy_from_slice(&tmp);
            return;
        }
        let mut start = 0usize;
        for &c in &counts {
            if c == 1 {
                bucket[start] = tmp[start];
            } else if c > 1 {
                msd_sort_u128_pingpong(
                    &mut tmp[start..start + c],
                    &mut bucket[start..start + c],
                    msd_shift,
                    true,
                );
            }
            start += c;
        }
        return;
    }
    let mut tmp: Vec<(u128, u32)> = Vec::with_capacity(n);
    {
        let pass_shift = passes[0];
        let mut counts = [0usize; 256];
        for &(k, _) in bucket.iter() {
            counts[((k >> pass_shift) & 0xFF) as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let dst = &mut tmp.spare_capacity_mut()[..n];
        for &item in bucket.iter() {
            let b = ((item.0 >> pass_shift) & 0xFF) as usize;
            dst[offsets[b]].write(item);
            offsets[b] += 1;
        }
    }
    // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
    unsafe { tmp.set_len(n) };
    let mut src_is_bucket = false;
    for &pass_shift in &passes[1..num_passes] {
        let (src, dst) = if src_is_bucket {
            (&*bucket, tmp.as_mut_slice())
        } else {
            (tmp.as_slice(), &mut *bucket)
        };
        let mut counts = [0usize; 256];
        for &(k, _) in src {
            counts[((k >> pass_shift) & 0xFF) as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        for &item in src {
            let b = ((item.0 >> pass_shift) & 0xFF) as usize;
            dst[offsets[b]] = item;
            offsets[b] += 1;
        }
        src_is_bucket = !src_is_bucket;
    }
    if !src_is_bucket {
        bucket.copy_from_slice(&tmp);
    }
}

/// Sorts `([u8; K], u32)` pairs via adaptive parallel MSD scatter + per-bucket LSD radix sort.
pub fn radix_sort_fixed_bytes<const K: usize>(
    mut items: Vec<([u8; K], u32)>,
    active_bytes: usize,
    rows_ascending: bool,
    drivers: usize,
) -> Vec<([u8; K], u32)> {
    let n = items.len();
    let width = active_bytes.min(K);
    if n <= 1 || width == 0 {
        return items;
    }
    let (diff_mask, first_diff, sorted) = scan_bytes_stats(&items, width, rows_ascending);
    if sorted {
        return items;
    }
    let Some(msd_byte) = first_diff else {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.1.cmp(&b.1));
        }
        return items;
    };
    if n <= SMALL_BUCKET_LIMIT {
        items.sort_unstable();
        return items;
    }
    let eff = MorselThreadPool::effective_workers(n, 32, drivers);
    if eff <= 1 || n < PARALLEL_RADIX_MIN_ROWS || !rows_ascending {
        if !rows_ascending {
            sort_row_indices(&mut items, drivers, |a, b| a.cmp(b));
        } else {
            lsd_sort_bytes_bucket(&mut items, msd_byte, width, &diff_mask);
        }
        return items;
    }
    // Extract an 8-bit bit-aligned MSD digit starting at the highest differing bit so narrow
    // leading bytes (e.g. an integer with only 1–2 varying bits in `msd_byte`) still fan out
    // evenly across all 256 buckets instead of concentrating into 2 heavy buckets.
    let lead = diff_mask[msd_byte].leading_zeros();
    let digit_shift = 8 - lead;
    let msd_digit = |k: &[u8; K]| -> usize {
        if lead == 0 || msd_byte + 1 >= width {
            k[msd_byte] as usize
        } else {
            let w = u16::from_be_bytes([k[msd_byte], k[msd_byte + 1]]);
            ((w >> digit_shift) & 0xFF) as usize
        }
    };
    let pool = MorselThreadPool::global();
    let num_chunks = eff.min(n / 4096).max(1);
    let chunk_size = n.div_ceil(num_chunks);
    let active_chunks = n.div_ceil(chunk_size);
    let hists: Vec<[usize; 256]> = pool.map(active_chunks, eff, |ci| {
        let start = ci * chunk_size;
        let end = (start + chunk_size).min(n);
        let mut h = [0usize; 256];
        for (k, _) in &items[start..end] {
            h[msd_digit(k)] += 1;
        }
        h
    });
    let mut bucket_lens = [0usize; 256];
    for h in &hists {
        for b in 0..256 {
            bucket_lens[b] += h[b];
        }
    }
    let mut spare: Vec<([u8; K], u32)> = Vec::with_capacity(n);
    {
        let mut rem = &mut spare.spare_capacity_mut()[..n];
        let mut chunk_targets: Vec<ScatterTargets<'_, ([u8; K], u32)>> = (0..active_chunks)
            .map(|_| Vec::with_capacity(256))
            .collect();
        for b in 0..256 {
            let (mut b_rem, rest) = rem.split_at_mut(bucket_lens[b]);
            rem = rest;
            for ci in 0..active_chunks {
                let (part, tail) = b_rem.split_at_mut(hists[ci][b]);
                chunk_targets[ci].push(part);
                b_rem = tail;
            }
        }
        let target_locks: Vec<_> = chunk_targets.into_iter().map(Mutex::new).collect();
        pool.scope(active_chunks, &|ci| {
            let start = ci * chunk_size;
            let end = (start + chunk_size).min(n);
            let mut targets = target_locks[ci].lock();
            scatter_chunk_swcb::<([u8; K], u32), 4>(&items[start..end], &mut targets, |item| {
                msd_digit(&item.0)
            });
        });
    }
    // SAFETY: histograms partitioned `0..n` exactly and every chunk initialized its slots.
    unsafe { spare.set_len(n) };
    drop(items);
    if msd_byte + 1 >= width {
        return spare;
    }
    let mut normal: Vec<BucketSlice<'_, ([u8; K], u32)>> = Vec::with_capacity(256);
    let mut heavy: Vec<&mut [([u8; K], u32)]> = Vec::new();
    let heavy_threshold = (n / eff).max(65_536);
    let mut rem = spare.as_mut_slice();
    for &blen in &bucket_lens {
        let (head, tail) = rem.split_at_mut(blen);
        rem = tail;
        if blen <= 1 {
            continue;
        }
        if blen >= heavy_threshold {
            heavy.push(head);
        } else {
            normal.push(Mutex::new(head));
        }
    }
    if !normal.is_empty() {
        pool.scope(normal.len(), &|i| {
            let mut guard = normal[i].lock();
            let (b_diff, b_first, b_sorted) = scan_bytes_stats(&guard, width, true);
            if !b_sorted
                && let Some(start_byte) = b_first
                && start_byte >= msd_byte
            {
                lsd_sort_bytes_bucket(&mut guard, start_byte, width, &b_diff);
            }
        });
    }
    drop(normal);
    for bucket in heavy {
        sort_row_indices(bucket, drivers, |a, b| a.cmp(b));
    }
    spare
}

fn scan_bytes_stats<const K: usize>(
    items: &[([u8; K], u32)],
    width: usize,
    rows_ascending: bool,
) -> ([u8; K], Option<usize>, bool) {
    let mut all_and = items[0].0;
    let mut all_or = items[0].0;
    let mut prev = &items[0];
    let mut sorted = true;
    for cur in &items[1..] {
        for j in 0..width {
            all_and[j] &= cur.0[j];
            all_or[j] |= cur.0[j];
        }
        sorted &= if rows_ascending {
            prev.0[..width] <= cur.0[..width]
        } else {
            prev <= cur
        };
        prev = cur;
    }
    let mut diff = [0u8; K];
    let mut first = None;
    for j in 0..width {
        diff[j] = all_and[j] ^ all_or[j];
        if first.is_none() && diff[j] != 0 {
            first = Some(j);
        }
    }
    (diff, first, sorted)
}

fn lsd_sort_bytes_bucket<const K: usize>(
    bucket: &mut [([u8; K], u32)],
    start_byte: usize,
    width: usize,
    diff: &[u8; K],
) {
    let n = bucket.len();
    if n <= SMALL_BUCKET_LIMIT {
        bucket.sort_unstable();
        return;
    }
    let mut passes = [0usize; K];
    let mut num_passes = 0usize;
    for byte_idx in (start_byte..width).rev() {
        if diff[byte_idx] != 0 {
            passes[num_passes] = byte_idx;
            num_passes += 1;
        }
    }
    if num_passes == 0 {
        return;
    }
    // Recursive 8-bit MSD avoids scanning trailing key columns when leading bytes resolve ties.
    if num_passes > 2 && n >= 512 {
        let byte_idx = passes[num_passes - 1];
        let mut counts = [0usize; 256];
        for (k, _) in bucket.iter() {
            counts[k[byte_idx] as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let mut tmp: Vec<([u8; K], u32)> = Vec::with_capacity(n);
        {
            let dst = &mut tmp.spare_capacity_mut()[..n];
            for &item in bucket.iter() {
                let b = item.0[byte_idx] as usize;
                dst[offsets[b]].write(item);
                offsets[b] += 1;
            }
        }
        // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
        unsafe { tmp.set_len(n) };
        if byte_idx + 1 >= width {
            bucket.copy_from_slice(&tmp);
            return;
        }
        let mut start = 0usize;
        for &c in &counts {
            if c == 1 {
                bucket[start] = tmp[start];
            } else if c > 1 {
                msd_sort_bytes_pingpong(
                    &mut tmp[start..start + c],
                    &mut bucket[start..start + c],
                    byte_idx + 1,
                    width,
                    true,
                );
            }
            start += c;
        }
        return;
    }
    let mut tmp: Vec<([u8; K], u32)> = Vec::with_capacity(n);
    {
        let byte_idx = passes[0];
        let mut counts = [0usize; 256];
        for (k, _) in bucket.iter() {
            counts[k[byte_idx] as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        let dst = &mut tmp.spare_capacity_mut()[..n];
        for &item in bucket.iter() {
            let b = item.0[byte_idx] as usize;
            dst[offsets[b]].write(item);
            offsets[b] += 1;
        }
    }
    // SAFETY: `counts` partitioned `0..n` exactly and every slot in `0..n` was written.
    unsafe { tmp.set_len(n) };
    let mut src_is_bucket = false;
    for &byte_idx in &passes[1..num_passes] {
        let (src, dst) = if src_is_bucket {
            (&*bucket, tmp.as_mut_slice())
        } else {
            (tmp.as_slice(), &mut *bucket)
        };
        let mut counts = [0usize; 256];
        for (k, _) in src {
            counts[k[byte_idx] as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        for &item in src {
            let b = item.0[byte_idx] as usize;
            dst[offsets[b]] = item;
            offsets[b] += 1;
        }
        src_is_bucket = !src_is_bucket;
    }
    if !src_is_bucket {
        bucket.copy_from_slice(&tmp);
    }
}

fn msd_sort_bytes_pingpong<const K: usize>(
    src: &mut [([u8; K], u32)],
    dst: &mut [([u8; K], u32)],
    start_byte: usize,
    width: usize,
    write_to_dst: bool,
) {
    let n = src.len();
    if n <= 1 || start_byte >= width {
        if write_to_dst && n > 0 {
            dst.copy_from_slice(src);
        }
        return;
    }
    if n <= SMALL_BUCKET_LIMIT {
        src.sort_unstable();
        if write_to_dst {
            dst.copy_from_slice(src);
        }
        return;
    }
    // Find first differing byte starting at `start_byte`.
    let mut byte_idx = start_byte;
    while byte_idx < width {
        let first = src[0].0[byte_idx];
        if src[1..].iter().any(|(k, _)| k[byte_idx] != first) {
            break;
        }
        byte_idx += 1;
    }
    if byte_idx >= width {
        if write_to_dst {
            dst.copy_from_slice(src);
        }
        return;
    }
    let mut counts = [0usize; 256];
    for (k, _) in src.iter() {
        counts[k[byte_idx] as usize] += 1;
    }
    let mut offsets = [0usize; 256];
    let mut sum = 0usize;
    for b in 0..256 {
        offsets[b] = sum;
        sum += counts[b];
    }
    for &item in src.iter() {
        let b = item.0[byte_idx] as usize;
        dst[offsets[b]] = item;
        offsets[b] += 1;
    }
    if byte_idx + 1 >= width {
        if !write_to_dst {
            src.copy_from_slice(dst);
        }
        return;
    }
    let mut start = 0usize;
    for &c in &counts {
        if c == 1 {
            if !write_to_dst {
                src[start] = dst[start];
            }
        } else if c > 1 {
            msd_sort_bytes_pingpong(
                &mut dst[start..start + c],
                &mut src[start..start + c],
                byte_idx + 1,
                width,
                !write_to_dst,
            );
        }
        start += c;
    }
}

// =============================================================================
// High-Level Entry Points for Sort & Window
// =============================================================================

fn resolve_ties_in_place<K: Copy + Eq + Send + Sync>(
    items: &mut [(K, u32)],
    drivers: usize,
    tie_cmp: &(impl Fn(u32, u32) -> Ordering + Sync),
) {
    let n = items.len();
    if n <= 1 {
        return;
    }
    let mut runs: Vec<(usize, usize)> = Vec::new();
    let mut i = 0;
    while i < n {
        let key = items[i].0;
        let mut j = i + 1;
        while j < n && items[j].0 == key {
            j += 1;
        }
        if j - i > 1 {
            runs.push((i, j));
        }
        i = j;
    }
    if runs.is_empty() {
        return;
    }
    let cmp = |a: &(K, u32), b: &(K, u32)| tie_cmp(a.1, b.1).then_with(|| a.1.cmp(&b.1));
    if drivers <= 1 || runs.len() == 1 {
        for (lo, hi) in runs {
            sort_row_indices(&mut items[lo..hi], drivers, cmp);
        }
        return;
    }
    // Split out large runs so small tie groups execute in parallel without nested contention.
    let pool = MorselThreadPool::global();
    let mut small: Vec<Mutex<&mut [(K, u32)]>> = Vec::new();
    let mut large: Vec<&mut [(K, u32)]> = Vec::new();
    let mut cursor = 0usize;
    let mut rem = items;
    for (lo, hi) in runs {
        let (_, after_gap) = rem.split_at_mut(lo - cursor);
        let (run, rest) = after_gap.split_at_mut(hi - lo);
        rem = rest;
        cursor = hi;
        if hi - lo >= 8192 {
            large.push(run);
        } else {
            small.push(Mutex::new(run));
        }
    }
    if !small.is_empty() {
        pool.scope(small.len(), &|idx| {
            small[idx].lock().sort_unstable_by(cmp);
        });
    }
    drop(small);
    for run in large {
        sort_row_indices(run, drivers, cmp);
    }
}

fn select_and_sort_packed<K: Copy + Ord + Send + Sync>(
    mut items: Vec<(K, u32)>,
    start: usize,
    end: usize,
    exact: bool,
    drivers: usize,
    radix_full: impl FnOnce(Vec<(K, u32)>) -> Vec<(K, u32)>,
    tie_cmp: &(impl Fn(u32, u32) -> Ordering + Sync),
) -> Vec<u32> {
    let n = items.len();
    let partial = start > 0 || end < n;
    let sorted = if !partial || !exact || (end - start) * 2 >= n {
        let mut full = radix_full(items);
        if !exact {
            resolve_ties_in_place(&mut full, drivers, tie_cmp);
        }
        full
    } else {
        if start > 0 {
            items.select_nth_unstable(start);
        }
        let tail = &mut items[start..];
        if end < start + tail.len() {
            tail.select_nth_unstable(end - start);
        }
        sort_row_indices(&mut tail[..end - start], drivers, |a, b| a.cmp(b));
        items
    };
    sorted[start..end].iter().map(|&(_, r)| r).collect()
}

/// Builds normalized keys and sorts `0..n` for a single flat-key batch, returning the sorted row
/// indices in `start..end`. Returns `Ok(None)` if the sort keys cannot be encoded or do not fit in
/// `reservation`.
#[expect(
    clippy::too_many_arguments,
    reason = "Internal radix sort entry point threads layout, bounds, workers, tie-breaker, and memory reservation"
)]
pub fn try_radix_sort_single_batch(
    keys: &[FlatVector],
    specs: &[SortExpr],
    n: usize,
    start: usize,
    end: usize,
    drivers: usize,
    reservation: &mut MemoryReservation,
    tie_cmp: &(impl Fn(u32, u32) -> Ordering + Sync),
) -> Option<Vec<u32>> {
    if n < 256 || start >= end {
        return None;
    }
    let layout = KeyLayout::plan(keys, specs)?;
    let need = layout.scratch_bytes(n, drivers);
    if reservation.try_grow(need).is_err() {
        return None;
    }
    let out = sort_with_layout_single(&layout, keys, n, start, end, drivers, tie_cmp);
    reservation.shrink(need);
    Some(out)
}

fn sort_with_layout_single(
    layout: &KeyLayout,
    keys: &[FlatVector],
    n: usize,
    start: usize,
    end: usize,
    drivers: usize,
    tie_cmp: &(impl Fn(u32, u32) -> Ordering + Sync),
) -> Vec<u32> {
    let eff = MorselThreadPool::effective_workers(n, 32, drivers);
    if layout.total_bytes <= 8 {
        let items = build_single_parallel(n, eff, |r| (layout.encode_row_u64(keys, r), r as u32));
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_u64(v, true, drivers),
            tie_cmp,
        )
    } else if layout.total_bytes <= 16 {
        let items = build_single_parallel(n, eff, |r| (layout.encode_row_u128(keys, r), r as u32));
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_u128(v, true, drivers),
            tie_cmp,
        )
    } else if layout.total_bytes <= 24 {
        let items = build_single_parallel(n, eff, |r| {
            (layout.encode_row_fixed::<24>(keys, r), r as u32)
        });
        let width = layout.total_bytes;
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_fixed_bytes(v, width, true, drivers),
            tie_cmp,
        )
    } else if layout.total_bytes <= 32 {
        let items = build_single_parallel(n, eff, |r| {
            (layout.encode_row_fixed::<32>(keys, r), r as u32)
        });
        let width = layout.total_bytes;
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_fixed_bytes(v, width, true, drivers),
            tie_cmp,
        )
    } else {
        let items = build_single_parallel(n, eff, |r| {
            (layout.encode_row_fixed::<48>(keys, r), r as u32)
        });
        let width = layout.total_bytes;
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_fixed_bytes(v, width, true, drivers),
            tie_cmp,
        )
    }
}

fn build_single_parallel<T: Copy + Send + Sync>(
    n: usize,
    eff: usize,
    encode: impl Fn(usize) -> T + Sync,
) -> Vec<T> {
    if eff <= 1 || n < PARALLEL_RADIX_MIN_ROWS {
        return (0..n).map(encode).collect();
    }
    let pool = MorselThreadPool::global();
    let chunk = n.div_ceil(eff).max(4096);
    let mut out: Vec<T> = Vec::with_capacity(n);
    {
        let slices: Vec<Mutex<&mut [MaybeUninit<T>]>> = out.spare_capacity_mut()[..n]
            .chunks_mut(chunk)
            .map(Mutex::new)
            .collect();
        pool.scope(slices.len(), &|ci| {
            let base = ci * chunk;
            let mut slice = slices[ci].lock();
            for (i, slot) in slice.iter_mut().enumerate() {
                slot.write(encode(base + i));
            }
        });
    }
    // SAFETY: every slot in `0..n` was written exactly once.
    unsafe { out.set_len(n) };
    out
}

/// Builds normalized keys across multiple flat-key batches without concatenating payload columns,
/// returning global sorted row indices (`0..total_rows`) in `start..end`.
#[expect(
    clippy::too_many_arguments,
    reason = "Multi-batch radix sort coordinates per-batch keys, row offsets, selections, and reservation"
)]
pub fn try_radix_sort_multi_batch(
    batch_keys: &[Vec<FlatVector>],
    batch_selections: &[Option<Vec<u32>>],
    batch_offsets: &[usize],
    total_rows: usize,
    specs: &[SortExpr],
    start: usize,
    end: usize,
    drivers: usize,
    reservation: &mut MemoryReservation,
    tie_cmp: &(impl Fn(u32, u32) -> Ordering + Sync),
) -> Option<Vec<u32>> {
    if total_rows == 0 || start >= end {
        return Some(Vec::new());
    }
    let layout = KeyLayout::plan_multi(batch_keys, specs, MAX_KEY_BYTES)?;
    let need = layout.scratch_bytes(total_rows, drivers);
    if reservation.try_grow(need).is_err() {
        return None;
    }
    let eff = MorselThreadPool::effective_workers(total_rows, 32, drivers);
    let out = if layout.total_bytes <= 8 {
        let items = build_multi_parallel(
            batch_keys,
            batch_selections,
            batch_offsets,
            total_rows,
            eff,
            |keys, local, global| (layout.encode_row_u64(keys, local), global),
        );
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_u64(v, true, drivers),
            tie_cmp,
        )
    } else if layout.total_bytes <= 16 {
        let items = build_multi_parallel(
            batch_keys,
            batch_selections,
            batch_offsets,
            total_rows,
            eff,
            |keys, local, global| (layout.encode_row_u128(keys, local), global),
        );
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_u128(v, true, drivers),
            tie_cmp,
        )
    } else if layout.total_bytes <= 24 {
        let items = build_multi_parallel(
            batch_keys,
            batch_selections,
            batch_offsets,
            total_rows,
            eff,
            |keys, local, global| (layout.encode_row_fixed::<24>(keys, local), global),
        );
        let width = layout.total_bytes;
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_fixed_bytes(v, width, true, drivers),
            tie_cmp,
        )
    } else if layout.total_bytes <= 32 {
        let items = build_multi_parallel(
            batch_keys,
            batch_selections,
            batch_offsets,
            total_rows,
            eff,
            |keys, local, global| (layout.encode_row_fixed::<32>(keys, local), global),
        );
        let width = layout.total_bytes;
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_fixed_bytes(v, width, true, drivers),
            tie_cmp,
        )
    } else {
        let items = build_multi_parallel(
            batch_keys,
            batch_selections,
            batch_offsets,
            total_rows,
            eff,
            |keys, local, global| (layout.encode_row_fixed::<48>(keys, local), global),
        );
        let width = layout.total_bytes;
        select_and_sort_packed(
            items,
            start,
            end,
            layout.exact,
            drivers,
            |v| radix_sort_fixed_bytes(v, width, true, drivers),
            tie_cmp,
        )
    };
    reservation.shrink(need);
    Some(out)
}

fn build_multi_parallel<T: Copy + Send + Sync>(
    batch_keys: &[Vec<FlatVector>],
    batch_selections: &[Option<Vec<u32>>],
    batch_offsets: &[usize],
    total_rows: usize,
    eff: usize,
    encode: impl Fn(&[FlatVector], usize, u32) -> T + Sync,
) -> Vec<T> {
    let mut out: Vec<T> = Vec::with_capacity(total_rows);
    if eff <= 1 || batch_keys.len() <= 1 {
        for (bi, keys) in batch_keys.iter().enumerate() {
            let base = batch_offsets[bi];
            let count = batch_offsets[bi + 1] - base;
            if let Some(sel) = &batch_selections[bi] {
                for (i, &local) in sel.iter().enumerate() {
                    out.push(encode(keys, local as usize, (base + i) as u32));
                }
            } else {
                for local in 0..count {
                    out.push(encode(keys, local, (base + local) as u32));
                }
            }
        }
        return out;
    }
    let pool = MorselThreadPool::global();
    {
        let mut rem = &mut out.spare_capacity_mut()[..total_rows];
        let mut slices: Vec<Mutex<&mut [MaybeUninit<T>]>> = Vec::with_capacity(batch_keys.len());
        for bi in 0..batch_keys.len() {
            let count = batch_offsets[bi + 1] - batch_offsets[bi];
            let (part, rest) = rem.split_at_mut(count);
            rem = rest;
            slices.push(Mutex::new(part));
        }
        pool.scope(batch_keys.len(), &|bi| {
            let keys = &batch_keys[bi];
            let base = batch_offsets[bi];
            let mut slice = slices[bi].lock();
            if let Some(sel) = &batch_selections[bi] {
                for (i, (&local, slot)) in sel.iter().zip(slice.iter_mut()).enumerate() {
                    slot.write(encode(keys, local as usize, (base + i) as u32));
                }
            } else {
                for (local, slot) in slice.iter_mut().enumerate() {
                    slot.write(encode(keys, local, (base + local) as u32));
                }
            }
        });
    }
    // SAFETY: every batch initialized its exact contiguous slice covering `0..total_rows`.
    unsafe { out.set_len(total_rows) };
    out
}

/// Resolves a global row index into `(batch_idx, local_row)` using `batch_offsets` (`len == batches
/// + 1`).
#[inline]
pub fn locate_global_row(
    global_row: u32,
    batch_offsets: &[usize],
    batch_selections: &[Option<Vec<u32>>],
) -> (usize, usize) {
    let g = global_row as usize;
    let bi = batch_offsets
        .partition_point(|&off| off <= g)
        .saturating_sub(1);
    let rel = g - batch_offsets[bi];
    let local = batch_selections[bi]
        .as_ref()
        .map_or(rel, |sel| sel[rel] as usize);
    (bi, local)
}
