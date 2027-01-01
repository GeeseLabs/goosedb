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

//! Order-preserving normalized key planning and encoding shared by radix sort,
//! top-N, window prefilter, and window partition sorting.

use std::mem::MaybeUninit;

use goose_ir::SortExpr;
use goose_vector::FlatVector;
use goose_vector::StringView;
use parking_lot::Mutex;

use crate::pool::MorselThreadPool;
use crate::primitives::key_pack::KeyScalar;
use crate::primitives::key_pack::fixed_bits;

/// Maximum fixed-width normalized sort key byte width.
pub const MAX_KEY_BYTES: usize = 48;

/// Order-preserving fixed-width column encoder into `u64` words matching canonical SQL ordering
/// (`KeyScalar::order_key` for signed/unsigned integers, temporal types, and canonicalized floats).
#[derive(Clone, Copy)]
pub enum OrderedKeyCol<'a> {
    Int8(&'a [i8], bool),
    Int16(&'a [i16], bool),
    Int32(&'a [i32], bool),
    Int64(&'a [i64], bool),

    UInt8(&'a [u8], bool),
    UInt16(&'a [u16], bool),
    UInt32(&'a [u32], bool),
    UInt64(&'a [u64], bool),

    Float32(&'a [f32], bool),
    Float64(&'a [f64], bool),
}

impl<'a> OrderedKeyCol<'a> {
    /// Builds an encoder for a non-null fixed-width column.
    pub fn from_flat(v: &'a FlatVector, asc: bool) -> Option<Self> {
        if v.nulls().is_some() {
            return None;
        }
        Self::from_flat_values(v, asc)
    }

    /// Builds an encoder over `v`'s value buffer without checking `v.nulls()` (caller handles
    /// nulls separately).
    pub(crate) fn from_flat_values(v: &'a FlatVector, asc: bool) -> Option<Self> {
        Some(match v {
            FlatVector::Int8 { values, .. } => Self::Int8(values.as_slice(), asc),
            FlatVector::Int16 { values, .. } => Self::Int16(values.as_slice(), asc),
            FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                Self::Int32(values.as_slice(), asc)
            }
            FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                Self::Int64(values.as_slice(), asc)
            }
            FlatVector::UInt8 { values, .. } => Self::UInt8(values.as_slice(), asc),
            FlatVector::UInt16 { values, .. } => Self::UInt16(values.as_slice(), asc),
            FlatVector::UInt32 { values, .. } => Self::UInt32(values.as_slice(), asc),
            FlatVector::UInt64 { values, .. } => Self::UInt64(values.as_slice(), asc),
            FlatVector::Float32 { values, .. } => Self::Float32(values.as_slice(), asc),
            FlatVector::Float64 { values, .. } => Self::Float64(values.as_slice(), asc),
            _ => return None,
        })
    }

    #[inline]
    pub fn key(&self, row: usize) -> u64 {
        let (k, asc) = match *self {
            Self::Int8(s, asc) => (i64::from(s[row]).order_key(), asc),
            Self::Int16(s, asc) => (i64::from(s[row]).order_key(), asc),
            Self::Int32(s, asc) => (i64::from(s[row]).order_key(), asc),
            Self::Int64(s, asc) => (s[row].order_key(), asc),
            Self::UInt8(s, asc) => (u64::from(s[row]), asc),
            Self::UInt16(s, asc) => (u64::from(s[row]), asc),
            Self::UInt32(s, asc) => (u64::from(s[row]), asc),
            Self::UInt64(s, asc) => (s[row], asc),
            Self::Float32(s, asc) => (u64::from(s[row].order_key()), asc),
            Self::Float64(s, asc) => (s[row].order_key(), asc),
        };
        if asc { k } else { !k }
    }
}

/// Bounds and monotonic-order summary collected while packing a chunk of `(u64, u32)` pairs.
#[derive(Clone, Copy)]
struct OrderedChunkStats {
    min_key: u64,
    max_key: u64,
    first_key: u64,
    last_key: u64,
    first_row: u32,
    last_row: u32,
    sorted: bool,
    rows_asc: bool,
}

/// Packs a non-empty `rows` slice into `dst` as `(ordered_key, row)` pairs, initializing every
/// slot in `dst[..rows.len()]` and returning key bounds and monotonicity flags.
fn pack_ordered_u64_chunk(
    rows: &[u32],
    col: &OrderedKeyCol<'_>,
    dst: &mut [MaybeUninit<(u64, u32)>],
) -> OrderedChunkStats {
    debug_assert!(!rows.is_empty());
    debug_assert_eq!(rows.len(), dst.len());
    let first_row = rows[0];
    let first_key = col.key(first_row as usize);
    dst[0].write((first_key, first_row));
    let mut min_key = first_key;
    let mut max_key = first_key;
    let mut prev_key = first_key;
    let mut prev_row = first_row;
    let mut sorted = true;
    let mut rows_asc = true;
    for i in 1..rows.len() {
        let r = rows[i];
        let k = col.key(r as usize);
        dst[i].write((k, r));
        min_key = min_key.min(k);
        max_key = max_key.max(k);
        sorted &= prev_key < k || (prev_key == k && prev_row <= r);
        rows_asc &= prev_row < r;
        prev_key = k;
        prev_row = r;
    }
    OrderedChunkStats {
        min_key,
        max_key,
        first_key,
        last_key: prev_key,
        first_row,
        last_row: prev_row,
        sorted,
        rows_asc,
    }
}

/// Builds `(ordered_key, row)` pairs in parallel while tracking key bounds, sortedness, and
/// whether input row indices are already strictly ascending.
pub(crate) fn pack_ordered_u64_parallel(
    rows: &[u32],
    col: &OrderedKeyCol<'_>,
    parallel_min_rows: usize,
    workers: usize,
) -> (Vec<(u64, u32)>, u64, u64, bool, bool) {
    let n = rows.len();
    let mut buf: Vec<(u64, u32)> = Vec::with_capacity(n);
    if n == 0 {
        return (buf, 0, 0, true, true);
    }
    let eff = MorselThreadPool::effective_workers(n, 16, workers);
    if eff <= 1 || n < parallel_min_rows {
        let stats = pack_ordered_u64_chunk(rows, col, &mut buf.spare_capacity_mut()[..n]);
        // SAFETY: `pack_ordered_u64_chunk` initialized every slot in `0..n`.
        unsafe { buf.set_len(n) };
        return (
            buf,
            stats.min_key,
            stats.max_key,
            stats.sorted,
            stats.rows_asc,
        );
    }

    type OrderedSlot = MaybeUninit<(u64, u32)>;
    let chunk_size = n.div_ceil(eff);
    let num_chunks = n.div_ceil(chunk_size);
    let mut rem = &mut buf.spare_capacity_mut()[..n];
    let mut dst_chunks: Vec<Mutex<&mut [OrderedSlot]>> = Vec::with_capacity(num_chunks);
    for ci in 0..num_chunks {
        let len = chunk_size.min(n - ci * chunk_size);
        let (head, tail) = rem.split_at_mut(len);
        dst_chunks.push(Mutex::new(head));
        rem = tail;
    }
    let stats = MorselThreadPool::current().map(num_chunks, eff, |ci| {
        let start = ci * chunk_size;
        let end = (start + chunk_size).min(n);
        let mut dst = dst_chunks[ci].lock();
        pack_ordered_u64_chunk(&rows[start..end], col, &mut dst)
    });
    drop(dst_chunks);
    // SAFETY: disjoint chunk slices covered `0..n` and every worker wrote every slot.
    unsafe { buf.set_len(n) };

    let mut min_key = stats[0].min_key;
    let mut max_key = stats[0].max_key;
    let mut sorted = stats[0].sorted;
    let mut rows_asc = stats[0].rows_asc;
    for w in stats.windows(2) {
        let (prev, cur) = (w[0], w[1]);
        min_key = min_key.min(cur.min_key);
        max_key = max_key.max(cur.max_key);
        sorted &= cur.sorted
            && (prev.last_key < cur.first_key
                || (prev.last_key == cur.first_key && prev.last_row <= cur.first_row));
        rows_asc &= cur.rows_asc && prev.last_row < cur.first_row;
    }
    (buf, min_key, max_key, sorted, rows_asc)
}

/// Sort tags precede the payload and are independent of ascending or descending order.
#[inline]
pub(crate) fn order_tag(is_null: bool, nulls_first: bool) -> u8 {
    match (is_null, nulls_first) {
        (false, _) => 0x80,
        (true, true) => 0,
        (true, false) => 0xff,
    }
}

/// Write the ascending payload of a non-null field. Descending order complements
/// only these bytes, leaving the independent null placement unchanged.
#[inline]
pub(crate) fn write_ordered(vec: &FlatVector, row: usize, dst: &mut [u8]) {
    goose_vector::match_primitive_types!(|Kind, Prim|
        match vec {
            #(FlatVector::Kind { values, .. } => {
                dst.copy_from_slice(&values[row].order_key().to_be_bytes());
            },)*
            FlatVector::Boolean { values, .. } => dst[0] = u8::from(values.is_set(row)),
            FlatVector::Decimal128 { values, .. } => {
                dst.copy_from_slice(&values[row].order_key().to_be_bytes());
            }
            _ => unreachable!("expected fixed-width sort key"),
        }
    )
}

/// Encoding scheme for a single sort key column.
#[derive(Clone, Copy, Debug)]
pub enum ColEncoding {
    Fixed(usize),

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
            Self::Fixed(bytes) => bytes,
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
        Self::plan_prefix(std::slice::from_ref(&keys), specs, max_bytes, true)
    }

    /// Plans a unified normalized sort key layout across multiple batches of flat sort key columns.
    pub fn plan_multi<S: AsRef<[FlatVector]>>(
        batch_keys: &[S],
        specs: &[SortExpr],
        max_bytes: usize,
    ) -> Option<Self> {
        Self::plan_prefix(batch_keys, specs, max_bytes, false)
    }

    fn plan_prefix<S: AsRef<[FlatVector]>>(
        batch_keys: &[S],
        specs: &[SortExpr],
        max_bytes: usize,
        fixed_nullable: bool,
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
            let has_nulls = fixed_nullable
                || batch_keys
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
                FlatVector::Utf8 { .. } | FlatVector::Binary { .. } if !fixed_nullable => {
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
                    let Some(bits) = fixed_bits(&first.data_type()) else {
                        break;
                    };
                    let bytes = bits.div_ceil(8) as usize;
                    if bytes > val_budget {
                        break;
                    }
                    (ColEncoding::Fixed(bytes), true)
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
                dst[pos] = order_tag(is_null, col.nulls_first);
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
                ColEncoding::Fixed(_) => write_ordered(vec, row, slice),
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
