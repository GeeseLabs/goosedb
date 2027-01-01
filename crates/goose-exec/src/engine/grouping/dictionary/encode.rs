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

//! Serial and parallel UTF-8 build-payload dictionary encoding.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::hash::TableMap;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

use crate::engine::grouping::dictionary::PACKED_INLINE_STR_MAX;
use crate::engine::grouping::dictionary::PARALLEL_ENCODE_MIN_CHUNK_ROWS;
use crate::engine::grouping::dictionary::PARALLEL_ENCODE_MIN_ROWS;
use crate::memory_pool::MemoryReservation;

pub struct EncodedColumn {
    pub codes: Vector,
    pub code_type: DataType,
    pub labels: Vector,
    pub reservation: MemoryReservation,
}

pub(crate) fn build_label_vector(
    representatives: Vec<&str>,
    bytes: usize,
    reservation: &mut MemoryReservation,
) -> Option<Vector> {
    if representatives.is_empty() {
        return None;
    }
    // Copy only distinct strings. Recovery need not keep the join's build table alive.
    u32::try_from(bytes).ok()?; // One contiguous payload uses 32-bit view offsets.
    let n = representatives.len();
    reservation
        .try_grow(bytes.checked_add(n.checked_mul(20)?)?.checked_add(512)?)
        .ok()?;
    let mut label_views = MutableBuffer::<StringView>::with_capacity(n);
    let mut payload = Vec::with_capacity(bytes);
    for label in representatives {
        let value = label.as_bytes();
        let view = if value.len() <= StringView::INLINE_MAX {
            StringView::new_inline(value)
        } else {
            let view =
                StringView::try_new_out_of_line(value, 0, u32::try_from(payload.len()).ok()?)
                    .ok()?;
            payload.extend_from_slice(value);
            view
        };
        label_views.push(view);
    }
    Some(Vector::Flat(FlatVector::Utf8 {
        views: label_views.freeze(),
        buffers: Arc::new(vec![StringBuffer::from(payload)]),
        nulls: None,
        is_ascii: false,
    }))
}

fn narrow_codes<T: Copy + Default + Send + Sync + 'static>(
    codes: MutableBuffer<u32>,
    code_bytes: usize,
    reservation: &mut MemoryReservation,
    cast: impl Fn(u32) -> T,
) -> Option<goose_vector::AlignedBuffer<T>> {
    let row_count = codes.len();
    let narrow_bytes = row_count.checked_mul(size_of::<T>())?;
    reservation.try_grow(narrow_bytes).ok()?;
    let mut narrow = MutableBuffer::<T>::with_capacity(row_count);
    for &c in codes.as_slice() {
        narrow.push(cast(c));
    }
    drop(codes);
    reservation.shrink(code_bytes);
    Some(narrow.freeze())
}

pub(crate) fn finalize_encoded_column(
    representatives: Vec<&str>,
    codes: MutableBuffer<u32>,
    nulls: Option<Bitmap>,
    bytes: usize,
    code_bytes: usize,
    scratch: usize,
    mut reservation: MemoryReservation,
) -> Option<EncodedColumn> {
    let n = representatives.len();
    let labels = build_label_vector(representatives, bytes, &mut reservation)?;
    reservation.shrink(scratch);
    let (codes, code_type) = if n <= u8::MAX as usize + 1 {
        let values = narrow_codes(codes, code_bytes, &mut reservation, |c| c as u8)?;
        (
            Vector::Flat(FlatVector::UInt8 { values, nulls }),
            DataType::UInt8,
        )
    } else if n <= u16::MAX as usize + 1 {
        let values = narrow_codes(codes, code_bytes, &mut reservation, |c| c as u16)?;
        (
            Vector::Flat(FlatVector::UInt16 { values, nulls }),
            DataType::UInt16,
        )
    } else {
        (
            Vector::Flat(FlatVector::UInt32 {
                values: codes.freeze(),
                nulls,
            }),
            DataType::UInt32,
        )
    };
    finish_encoded_column(codes, code_type, labels, reservation)
}

pub(crate) fn finish_encoded_column(
    codes: Vector,
    code_type: DataType,
    labels: Vector,
    mut reservation: MemoryReservation,
) -> Option<EncodedColumn> {
    if reservation.pool().is_some() {
        let mut slabs = crate::memory_pool::SharedSlabs::default();
        labels.visit_allocations(&mut |id, size| {
            slabs.insert((id, size), size);
        });
        let mut codes_bytes = 0usize;
        codes.visit_allocations(&mut |_, size| {
            codes_bytes = codes_bytes.saturating_add(size);
        });
        reservation.resize_state(codes_bytes, slabs).ok()?;
    }
    Some(EncodedColumn {
        codes,
        code_type,
        labels,
        reservation,
    })
}

pub(crate) fn effective_max_labels(
    has_out_of_line: bool,
    has_wide_inline: bool,
    max_labels: usize,
    allow_inline: bool,
) -> Option<usize> {
    let limit = if has_out_of_line {
        max_labels
    } else if allow_inline && has_wide_inline {
        max_labels.min(u16::MAX as usize + 1)
    } else {
        return None;
    };
    (limit > 0).then_some(limit)
}

pub(crate) fn encode_scratch_bytes(max_labels: usize, extra: usize) -> Option<usize> {
    // The map holds (&str, u32) plus a control byte. It rounds its bucket
    // count up to a power of two. The reverse list holds one &str per label.
    let buckets = max_labels
        .checked_add(2)?
        .checked_mul(8)?
        .div_ceil(7)
        .checked_next_power_of_two()?;
    buckets
        .checked_mul(size_of::<(&str, u32)>() + 1)?
        .checked_add(max_labels.checked_mul(size_of::<&str>())?)?
        .checked_add(extra)?
        .checked_add(512)
}

pub(crate) struct LabelBuilder<'a> {
    map: TableMap<&'a str, u32>,
    representatives: Vec<&'a str>,
    max_labels: usize,
    reserved_cap: usize,
    scratch_bytes: usize,
    extra_scratch: usize,
}

impl<'a> LabelBuilder<'a> {
    fn new(
        max_labels: usize,
        extra_scratch: usize,
        reservation: &mut MemoryReservation,
    ) -> Option<Self> {
        let initial_cap = max_labels.min(1024);
        let scratch_bytes = encode_scratch_bytes(initial_cap, extra_scratch)?;
        reservation.try_grow(scratch_bytes).ok()?;
        Some(Self {
            map: TableMap::with_capacity_and_hasher(initial_cap, Default::default()),
            representatives: Vec::with_capacity(initial_cap),
            max_labels,
            reserved_cap: initial_cap,
            scratch_bytes,
            extra_scratch,
        })
    }

    fn intern(
        &mut self,
        label: &'a str,
        is_inline: bool,
        bytes: &mut usize,
        reservation: &mut MemoryReservation,
    ) -> Option<u32> {
        if let Some(&id) = self.map.get(label) {
            return Some(id);
        }
        let next = self.representatives.len();
        if next == self.max_labels {
            return None;
        }
        if next == self.reserved_cap {
            let new_cap = self.reserved_cap.saturating_mul(2).min(self.max_labels);
            let next_scratch = encode_scratch_bytes(new_cap, self.extra_scratch)?;
            reservation
                .try_grow(next_scratch.saturating_sub(self.scratch_bytes))
                .ok()?;
            self.map.reserve(new_cap - self.reserved_cap);
            self.representatives.reserve(new_cap - self.reserved_cap);
            self.reserved_cap = new_cap;
            self.scratch_bytes = next_scratch;
        }
        if !is_inline {
            *bytes = bytes.checked_add(label.len())?;
        }
        self.representatives.push(label);
        self.map.insert(label, next as u32);
        Some(next as u32)
    }

    pub(crate) fn finish(self) -> (Vec<&'a str>, usize) {
        let Self {
            map,
            representatives,
            scratch_bytes,
            ..
        } = self;
        drop(map);
        (representatives, scratch_bytes)
    }
}

pub(crate) fn encode_flat_utf8_parallel(
    views: &[StringView],
    buffers: &Arc<Vec<StringBuffer>>,
    nulls: &Option<Bitmap>,
    max_labels: usize,
    allow_inline: bool,
    pool: Option<Arc<crate::MemoryPool>>,
    num_drivers: usize,
) -> Option<EncodedColumn> {
    let row_count = views.len();
    let num_chunks = num_drivers
        .min(row_count.div_ceil(PARALLEL_ENCODE_MIN_CHUNK_ROWS))
        .max(1);
    let chunk_size = row_count.div_ceil(num_chunks);

    // Pre-scan string view widths in parallel before reserving code buffers or hashing so
    // all-short-inline columns bail out immediately with zero allocation.
    let found_out_of_line = AtomicBool::new(false);
    let width_flags: Vec<(bool, bool)> =
        crate::pool::MorselThreadPool::current().map(num_chunks, num_chunks, |c| {
            let start = c * chunk_size;
            let end = (start + chunk_size).min(row_count);
            if start >= end {
                return (false, false);
            }
            let mut has_wide_inline = false;
            for (offset, v) in views[start..end].iter().enumerate() {
                if (offset & 1023) == 0 && found_out_of_line.load(Ordering::Relaxed) {
                    return (true, has_wide_inline);
                }
                let row = start + offset;
                if nulls.as_ref().is_some_and(|mask| !mask.is_set(row)) {
                    continue;
                }
                if !v.is_inline() {
                    found_out_of_line.store(true, Ordering::Relaxed);
                    return (true, has_wide_inline);
                }
                if v.len > PACKED_INLINE_STR_MAX {
                    has_wide_inline = true;
                }
            }
            (false, has_wide_inline)
        });
    let has_out_of_line = width_flags.iter().any(|&(ool, _)| ool);
    let has_wide_inline = width_flags.iter().any(|&(_, wide)| wide);
    let eff_max = effective_max_labels(has_out_of_line, has_wide_inline, max_labels, allow_inline)?;

    let mut reservation = MemoryReservation::new(pool, "HashAggBuildDictionary");
    let code_bytes = row_count.checked_mul(size_of::<u32>())?;
    reservation.try_grow(code_bytes).ok()?;

    struct ChunkDict<'a> {
        reps: Vec<(&'a str, bool)>,
        codes: Vec<u32>,
    }

    let aborted = AtomicBool::new(false);
    let chunks: Vec<Option<ChunkDict<'_>>> =
        crate::pool::MorselThreadPool::current().map(num_chunks, num_chunks, |c| {
            let start = c * chunk_size;
            let end = (start + chunk_size).min(row_count);
            if start >= end {
                return Some(ChunkDict {
                    reps: Vec::new(),
                    codes: Vec::new(),
                });
            }
            let slice = &views[start..end];
            let mut map: TableMap<&str, u32> =
                TableMap::with_capacity_and_hasher(eff_max.min(256), Default::default());
            let mut reps: Vec<(&str, bool)> = Vec::with_capacity(eff_max.min(256));
            let mut codes = Vec::with_capacity(slice.len());
            for (offset, view) in slice.iter().enumerate() {
                if (offset & 1023) == 0 && aborted.load(Ordering::Relaxed) {
                    return None;
                }
                let row = start + offset;
                if nulls.as_ref().is_some_and(|mask| !mask.is_set(row)) {
                    codes.push(0);
                    continue;
                }
                let is_inline = view.is_inline();
                let label = view.as_str(buffers);
                let id = if let Some(&existing) = map.get(label) {
                    existing
                } else {
                    if reps.len() >= eff_max {
                        aborted.store(true, Ordering::Relaxed);
                        return None;
                    }
                    let next = reps.len() as u32;
                    reps.push((label, is_inline));
                    map.insert(label, next);
                    next
                };
                codes.push(id);
            }
            Some(ChunkDict { reps, codes })
        });

    let mut ready_chunks = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        ready_chunks.push(chunk?);
    }

    let mut builder = LabelBuilder::new(eff_max, 0, &mut reservation)?;
    let mut bytes = 0usize;
    let mut remaps: Vec<Vec<u32>> = Vec::with_capacity(ready_chunks.len());
    for chunk in &ready_chunks {
        let mut remap = Vec::with_capacity(chunk.reps.len());
        for &(label, is_inline) in &chunk.reps {
            let gid = builder.intern(label, is_inline, &mut bytes, &mut reservation)?;
            remap.push(gid);
        }
        remaps.push(remap);
    }
    let (representatives, scratch) = builder.finish();
    let n = representatives.len();
    let labels = build_label_vector(representatives, bytes, &mut reservation)?;
    reservation.shrink(scratch);

    fn remap_parallel_codes<T: Copy + Default + Send + Sync + 'static>(
        ready_chunks: Vec<ChunkDict<'_>>,
        remaps: &[Vec<u32>],
        row_count: usize,
        code_bytes: usize,
        reservation: &mut MemoryReservation,
        cast: impl Fn(u32) -> T + Sync,
    ) -> Option<goose_vector::AlignedBuffer<T>> {
        let active_chunks = ready_chunks.len();
        let out_bytes = row_count.checked_mul(size_of::<T>())?;
        reservation.try_grow(out_bytes).ok()?;
        let mapped: Vec<Vec<T>> =
            crate::pool::MorselThreadPool::current().map(active_chunks, active_chunks, |c| {
                let src = &ready_chunks[c].codes;
                let remap = &remaps[c];
                let mut out = Vec::with_capacity(src.len());
                for &lid in src {
                    out.push(cast(remap.get(lid as usize).copied().unwrap_or(0)));
                }
                out
            });
        drop(ready_chunks);
        if out_bytes != code_bytes {
            reservation.shrink(code_bytes);
            reservation.try_grow(out_bytes).ok()?;
        }
        let mut buf = MutableBuffer::<T>::with_capacity(row_count);
        for part in mapped {
            buf.extend_from_slice(&part);
        }
        reservation.shrink(out_bytes);
        Some(buf.freeze())
    }

    let (codes, code_type) = if n <= u8::MAX as usize + 1 {
        let values = remap_parallel_codes(
            ready_chunks,
            &remaps,
            row_count,
            code_bytes,
            &mut reservation,
            |id| id as u8,
        )?;
        (
            Vector::Flat(FlatVector::UInt8 {
                values,
                nulls: nulls.clone(),
            }),
            DataType::UInt8,
        )
    } else if n <= u16::MAX as usize + 1 {
        let values = remap_parallel_codes(
            ready_chunks,
            &remaps,
            row_count,
            code_bytes,
            &mut reservation,
            |id| id as u16,
        )?;
        (
            Vector::Flat(FlatVector::UInt16 {
                values,
                nulls: nulls.clone(),
            }),
            DataType::UInt16,
        )
    } else {
        let values = remap_parallel_codes(
            ready_chunks,
            &remaps,
            row_count,
            code_bytes,
            &mut reservation,
            |id| id,
        )?;
        (
            Vector::Flat(FlatVector::UInt32 {
                values,
                nulls: nulls.clone(),
            }),
            DataType::UInt32,
        )
    };
    finish_encoded_column(codes, code_type, labels, reservation)
}

pub fn encode(
    column: &Vector,
    max_labels: usize,
    allow_inline: bool,
    pool: Option<Arc<crate::MemoryPool>>,
) -> Option<EncodedColumn> {
    encode_with_drivers(column, max_labels, allow_inline, pool, 1)
}

pub fn encode_with_drivers(
    column: &Vector,
    max_labels: usize,
    allow_inline: bool,
    pool: Option<Arc<crate::MemoryPool>>,
    num_drivers: usize,
) -> Option<EncodedColumn> {
    match column {
        Vector::Flat(FlatVector::Utf8 {
            views,
            buffers,
            nulls,
            ..
        }) => {
            if num_drivers > 1 && views.len() >= PARALLEL_ENCODE_MIN_ROWS {
                return encode_flat_utf8_parallel(
                    views.as_slice(),
                    buffers,
                    nulls,
                    max_labels,
                    allow_inline,
                    pool,
                    num_drivers,
                );
            }
            let mut has_out_of_line = false;
            let mut has_wide_inline = false;
            for (row, v) in views.as_slice().iter().enumerate() {
                if nulls.as_ref().is_some_and(|mask| !mask.is_set(row)) {
                    continue;
                }
                if !v.is_inline() {
                    has_out_of_line = true;
                    break;
                }
                if v.len > PACKED_INLINE_STR_MAX {
                    has_wide_inline = true;
                }
            }
            let max_labels =
                effective_max_labels(has_out_of_line, has_wide_inline, max_labels, allow_inline)?;
            let mut reservation = MemoryReservation::new(pool, "HashAggBuildDictionary");
            let code_bytes = views.len().checked_mul(size_of::<u32>())?;
            reservation.try_grow(code_bytes).ok()?;
            let mut builder = LabelBuilder::new(max_labels, 0, &mut reservation)?;
            let mut codes = MutableBuffer::<u32>::with_capacity(views.len());
            let mut bytes = 0usize;
            for (row, view) in views.as_slice().iter().enumerate() {
                if nulls.as_ref().is_some_and(|mask| !mask.is_set(row)) {
                    codes.push(0);
                    continue;
                }
                let label = view.as_str(buffers);
                let id = builder.intern(label, view.is_inline(), &mut bytes, &mut reservation)?;
                codes.push(id);
            }
            let (representatives, scratch) = builder.finish();
            finalize_encoded_column(
                representatives,
                codes,
                nulls.clone(),
                bytes,
                code_bytes,
                scratch,
                reservation,
            )
        }
        Vector::Dictionary(dict) => {
            let FlatVector::Utf8 {
                views,
                buffers,
                nulls: val_nulls,
                ..
            } = dict.values.as_ref()
            else {
                return None;
            };
            let indices = dict.indices.as_slice();
            let values = views.as_slice();
            if indices.is_empty() || values.is_empty() {
                return None;
            }
            let mut has_out_of_line = false;
            let mut has_wide_inline = false;
            for (row, &idx) in indices.iter().enumerate() {
                if dict.nulls.as_ref().is_some_and(|mask| !mask.is_set(row)) {
                    continue;
                }
                let i = idx as usize;
                let view = *values.get(i)?;
                if val_nulls.as_ref().is_some_and(|mask| !mask.is_set(i)) {
                    continue;
                }
                if !view.is_inline() {
                    has_out_of_line = true;
                    break;
                }
                if view.len > PACKED_INLINE_STR_MAX {
                    has_wide_inline = true;
                }
            }
            let max_labels =
                effective_max_labels(has_out_of_line, has_wide_inline, max_labels, allow_inline)?;
            let use_remap = values.len() <= indices.len();
            let remap_bytes = if use_remap {
                values.len().checked_mul(size_of::<u32>())?
            } else {
                0
            };
            let null_bitmap_bytes = if val_nulls.is_some() {
                indices.len().div_ceil(8)
            } else {
                0
            };
            let mut reservation = MemoryReservation::new(pool, "HashAggBuildDictionary");
            let code_bytes = indices.len().checked_mul(size_of::<u32>())?;
            reservation
                .try_grow(code_bytes.checked_add(null_bitmap_bytes)?)
                .ok()?;
            let mut builder = LabelBuilder::new(max_labels, remap_bytes, &mut reservation)?;
            let mut codes = MutableBuffer::<u32>::with_capacity(indices.len());
            let mut remap = if use_remap {
                vec![u32::MAX; values.len()]
            } else {
                Vec::new()
            };
            let mut combined_nulls = val_nulls
                .is_some()
                .then(|| MutableBitmap::with_capacity(indices.len()));
            let mut all_valid = true;
            let mut bytes = 0usize;
            for (row, &idx) in indices.iter().enumerate() {
                let outer_valid = dict.nulls.as_ref().is_none_or(|mask| mask.is_set(row));
                let i = idx as usize;
                let valid = outer_valid
                    && i < values.len()
                    && val_nulls.as_ref().is_none_or(|mask| mask.is_set(i));
                if !valid {
                    codes.push(0);
                    all_valid = false;
                    if let Some(bm) = &mut combined_nulls {
                        bm.push(false);
                    }
                    continue;
                }
                if let Some(bm) = &mut combined_nulls {
                    bm.push(true);
                }
                if use_remap {
                    let cached = remap[i];
                    if cached != u32::MAX {
                        codes.push(cached);
                        continue;
                    }
                }
                let view = &values[i];
                let label = view.as_str(buffers);
                let id = builder.intern(label, view.is_inline(), &mut bytes, &mut reservation)?;
                if use_remap {
                    remap[i] = id;
                }
                codes.push(id);
            }
            let (representatives, scratch) = builder.finish();
            drop(remap);
            let out_nulls = match combined_nulls {
                Some(bm) if !all_valid => Some(bm.freeze()),
                Some(_) => {
                    reservation.shrink(null_bitmap_bytes);
                    None
                }
                None => dict.nulls.clone(),
            };
            finalize_encoded_column(
                representatives,
                codes,
                out_nulls,
                bytes,
                code_bytes,
                scratch,
                reservation,
            )
        }
        Vector::Constant(cv) => {
            let ScalarValue::Utf8(label) = cv.value() else {
                return None;
            };
            if cv.len == 0 {
                return None;
            }
            let value = label.as_bytes();
            let has_out_of_line = value.len() > StringView::INLINE_MAX;
            let has_wide_inline = value.len() > PACKED_INLINE_STR_MAX as usize;
            effective_max_labels(has_out_of_line, has_wide_inline, max_labels, allow_inline)?;
            let payload_bytes = if has_out_of_line { value.len() } else { 0 };
            let mut reservation = MemoryReservation::new(pool, "HashAggBuildDictionary");
            reservation.try_grow(cv.len).ok()?;
            let labels = build_label_vector(vec![label.as_str()], payload_bytes, &mut reservation)?;
            let codes = Vector::Flat(FlatVector::UInt8 {
                values: MutableBuffer::<u8>::zeroed(cv.len).freeze(),
                nulls: None,
            });
            finish_encoded_column(codes, DataType::UInt8, labels, reservation)
        }
        _ => None,
    }
}
